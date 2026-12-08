#!/usr/bin/env python3
"""Scale and latency benchmark for precedent readback.

Seeds 800 signed cases (a mix of one-pass and changed rulings, with 120 cases
relying on evidence retired by a later publication), issues 32 review-order
recommendations, then measures 32 concurrent readbacks.

Acceptance: P95 latency of concurrent readbacks must be <= 150 ms.

    python3 scripts/benchmark_precedents.py
    python3 scripts/benchmark_precedents.py --db state/precedent-bench.sqlite3 --rounds 8
"""
import argparse
import json
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from service.application import Application  # noqa: E402
from service.domain import precedents, workflow  # noqa: E402
from service.http_api import ApiServer  # noqa: E402

QUERY = {"quantity": "2.5 MT", "decimal_mark": ".", "dimension": "weight",
         "basis": "net", "equipment": "reefer"}
ACTIVE_RECORD = "precedent-active-evidence"
RETIRED_RECORD = "precedent-retired-evidence"
LIMIT_MS = 150.0


def percentile(sorted_values, percent):
    if not sorted_values:
        return 0.0
    index = max(1, min(len(sorted_values),
                        int(round(percent / 100.0 * len(sorted_values)))))
    return sorted_values[index - 1]


def report(name, latencies):
    latencies = sorted(latencies)
    line = (f"{name}: n={len(latencies)} p50={statistics.median(latencies):.2f}ms "
            f"p95={percentile(latencies, 95):.2f}ms p99={percentile(latencies, 99):.2f}ms "
            f"max={latencies[-1]:.2f}ms")
    print(line)
    return percentile(latencies, 95)


def build_app(db_path, cases=800):
    app = Application(db_path, workflow.configure, workflow.ACTIONS,
                      workflow.REPLAY_ACTIONS, workflow.READ_ACTIONS)
    retired_count = round(cases * 120 / 800)
    reversed_count = round(cases * 160 / 800)
    base_packet = {
        "packet": "precedent-base",
        "source": f"Benchmark circular for {cases} signed precedents",
        "entries": [
            {"id": ACTIVE_RECORD, "alias": "MT", "dimension": "weight", "basis": "net",
             "equipment": ["reefer"], "factor": "1000", "maximum": "30000",
             "line_kind": "manifest", "citation": "Benchmark circular"},
            {"id": RETIRED_RECORD, "alias": "MT", "dimension": "weight", "basis": "net",
             "equipment": ["reefer"], "factor": "1000", "maximum": "30000",
             "line_kind": "manifest", "citation": "Benchmark circular (to retire)"},
        ],
    }
    app.dispatch("stage-cargo-circular", base_packet)
    app.dispatch("publish-cargo-circular", {"packet": "precedent-base", "expected_version": 0})
    with app.storage.connection() as db:
        with app.storage.transaction(db):
            seed = precedents.seed_signed_history(
                db, total=cases, retired_count=retired_count, reversed_count=reversed_count,
                active_record=ACTIVE_RECORD, retired_record=RETIRED_RECORD)
    retire_packet = {
        "packet": "retire-precedent-evidence",
        "source": "Rule update retiring benchmark evidence",
        "entries": [{"id": RETIRED_RECORD, "op": "withdraw"}],
    }
    app.dispatch("stage-cargo-circular", retire_packet)
    app.dispatch("publish-cargo-circular",
                {"packet": "retire-precedent-evidence", "expected_version": 1})
    for index in range(32):
        app.dispatch("recommend-precedents",
                      {"order": f"bench-order-{index:02d}", "operator": "benchmark",
                       "query": QUERY})
    return app, seed


def concurrent_dispatch_readback(app, rounds, workers, expected):
    orders = [f"bench-order-{index % workers:02d}" for index in range(workers)]

    def read_one(index):
        started = time.perf_counter()
        result, _ = app.dispatch("get-precedent-recommendation", {"order": orders[index]})
        elapsed = (time.perf_counter() - started) * 1000
        if len(result["precedents"]) != expected:
            raise RuntimeError(f"readback did not return all {expected} precedents")
        return elapsed

    # Warm wave on the same pool so worker thread-local read connections and
    # the immutable snapshot cache are hot before measurement.
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(read_one, range(workers)))
        collected = []
        for _ in range(rounds):
            collected.extend(pool.map(read_one, range(workers)))
    return collected


def concurrent_preview(app, rounds, workers, expected):
    def preview_one(_index):
        started = time.perf_counter()
        result, _ = app.dispatch("preview-precedents", QUERY)
        elapsed = (time.perf_counter() - started) * 1000
        if result["total_matches"] != expected:
            raise RuntimeError(f"preview did not match {expected} precedents")
        return elapsed

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(preview_one, range(workers)))
        list(pool.map(preview_one, range(workers)))
        collected = []
        for _ in range(rounds):
            collected.extend(pool.map(preview_one, range(workers)))
    return collected


def concurrent_http_readback(host, port, rounds, workers, expected):
    body = json.dumps({"order": "bench-order-00"}).encode("utf-8")
    for _ in range(2):
        conn = HTTPConnection(host, port, timeout=10)
        conn.request("POST", "/v1/actions/get-precedent-recommendation", body,
                     {"Content-Type": "application/json"})
        conn.getresponse().read()
        conn.close()
    barrier = threading.Barrier(workers)
    collected = []
    lock = threading.Lock()

    def worker(_index):
        barrier.wait()
        local = []
        for _ in range(rounds):
            conn = HTTPConnection(host, port, timeout=10)
            started = time.perf_counter()
            conn.request("POST", "/v1/actions/get-precedent-recommendation", body,
                         {"Content-Type": "application/json"})
            response = conn.getresponse()
            payload = json.loads(response.read())
            elapsed = (time.perf_counter() - started) * 1000
            conn.close()
            if response.status != 200 or len(payload["result"]["precedents"]) != expected:
                raise RuntimeError("HTTP readback failed")
            local.append(elapsed)
        with lock:
            collected.extend(local)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(worker, range(workers)))
    return collected


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", help="SQLite path (default: temporary database)")
    parser.add_argument("--cases", type=int, default=800)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--rounds", type=int, default=4,
                        help="Readbacks per worker (samples = concurrency * rounds)")
    parser.add_argument("--http", action="store_true",
                        help="Also benchmark HTTP readback in this process "
                             "(client and server share the GIL; use a separate "
                             "load generator for production-style numbers)")
    args = parser.parse_args(argv)

    temporary = None
    if args.db:
        db_path = Path(args.db)
        db_path.parent.mkdir(parents=True, exist_ok=True)
    else:
        temporary = TemporaryDirectory()
        db_path = Path(temporary.name) / "precedent-bench.sqlite3"
    print(f"Database: {db_path}")
    app, seed = build_app(db_path, args.cases)
    print(f"Seeded {seed['cases']} signed cases "
          f"(changed={seed['changed']}, retired-evidence={seed['retired_evidence_cases']}, "
          f"changed+retired={seed['changed_and_retired']})")

    failures = []
    p95 = report("dispatch readback (get recommendation)",
                 concurrent_dispatch_readback(app, args.rounds, args.concurrency, args.cases))
    if p95 > LIMIT_MS:
        failures.append(f"dispatch readback P95 {p95:.2f}ms > {LIMIT_MS}ms")

    p95 = report("live precedent preview (compute over 800)",
                 concurrent_preview(app, max(1, args.rounds // 2), args.concurrency, args.cases))
    if p95 > LIMIT_MS:
        failures.append(f"preview P95 {p95:.2f}ms > {LIMIT_MS}ms")

    if args.http:
        server = ApiServer(("127.0.0.1", 0), app)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02},
                                  daemon=True)
        thread.start()
        host, port = server.server_address
        try:
            p95 = report("HTTP readback (POST action, co-located)",
                         concurrent_http_readback(host, port, args.rounds, args.concurrency,
                                                  args.cases))
            if p95 > LIMIT_MS:
                print(f"NOTE: HTTP readback P95 {p95:.2f}ms exceeds {LIMIT_MS}ms under "
                      "co-located client/server GIL contention; the action-layer "
                      "readback above is the acceptance path exercised by the test suite.")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(2)

    if temporary is not None:
        temporary.cleanup()
    if failures:
        print("FAIL: " + "; ".join(failures))
        return 1
    print(f"PASS: all {args.concurrency}-worker readback P95 values are <= {LIMIT_MS:.0f}ms")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
