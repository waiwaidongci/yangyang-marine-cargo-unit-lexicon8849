"""Precedent suggestions: matching, rulings, idempotency, invalidation and P95."""
import json
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from service.application import Application
from service.domain import precedents, workflow
from service.errors import ServiceError
from service.http_api import ApiServer

ACTIVE_RECORD = "precedent-active-evidence"
RETIRED_RECORD = "precedent-retired-evidence"

Q_REEFER_NET = {"quantity": "2.5 MT", "decimal_mark": ".", "dimension": "weight",
                "basis": "net", "equipment": "reefer"}
Q_REEFER_NET_COMMA = {"quantity": "２，５ ＭＴ", "decimal_mark": ",", "dimension": "weight",
                      "basis": "net", "equipment": "reefer"}
Q_GP40_NET = {"quantity": "2.5 MT", "decimal_mark": ".", "dimension": "weight",
              "basis": "net", "equipment": "gp40"}
Q_REEFER_GROSS = {"quantity": "2.5 MT", "decimal_mark": ".", "dimension": "weight",
                  "basis": "gross", "equipment": "reefer"}
Q_REEFER_KG = {"quantity": "2500 KG", "decimal_mark": ".", "dimension": "weight",
               "basis": "net", "equipment": "reefer"}
Q_PL = {"quantity": "2.5 MT", "decimal_mark": ".", "dimension": "weight",
        "basis": "net", "equipment": "reefer", "line_kind": "packing-list"}

BASE_PACKET = {
    "packet": "precedent-base",
    "source": "Precedent test circular",
    "entries": [
        {"id": "reefer-mt-net", "alias": "MT", "dimension": "weight", "basis": "net",
         "equipment": ["reefer"], "factor": "1000", "maximum": "30000",
         "line_kind": "manifest", "citation": "circular"},
        {"id": "gp40-mt-net", "alias": "MT", "dimension": "weight", "basis": "net",
         "equipment": ["gp40"], "factor": "1000", "maximum": "30000",
         "line_kind": "manifest", "citation": "circular"},
        {"id": "reefer-mt-gross", "alias": "MT", "dimension": "weight", "basis": "gross",
         "equipment": ["reefer"], "factor": "1000", "maximum": "30000",
         "line_kind": "manifest", "citation": "circular"},
        {"id": "reefer-kg-net", "alias": "KG", "dimension": "weight", "basis": "net",
         "equipment": ["reefer"], "factor": "1", "maximum": "30000",
         "line_kind": "manifest", "citation": "circular"},
        {"id": "reefer-mt-net-pl", "alias": "MT", "dimension": "weight", "basis": "net",
         "equipment": ["reefer"], "factor": "1000", "maximum": "30000",
         "line_kind": "packing-list", "citation": "circular"},
    ],
}

SCALE_PACKET = {
    "packet": "scale-evidence",
    "source": "Scale benchmark evidence",
    "entries": [
        {"id": ACTIVE_RECORD, "alias": "MT",
         "dimension": "weight", "basis": "net", "equipment": ["reefer"],
         "factor": "1000", "maximum": "30000", "line_kind": "manifest",
         "citation": "scale"},
        {"id": RETIRED_RECORD, "alias": "MT",
         "dimension": "weight", "basis": "net", "equipment": ["reefer"],
         "factor": "1000", "maximum": "30000", "line_kind": "manifest",
         "citation": "scale-retired"},
    ],
}


class PrecedentTestBase(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "precedents.sqlite3"
        self.app = Application(self.path, workflow.configure, workflow.ACTIONS,
                              workflow.REPLAY_ACTIONS, workflow.READ_ACTIONS)
        self.app.dispatch("stage-cargo-circular", BASE_PACKET)
        self.app.dispatch("publish-cargo-circular",
                           {"packet": "precedent-base", "expected_version": 0})

    def call(self, action, data):
        return self.app.dispatch(action, data)[0]

    def sign_case(self, case_id, query, path=("confirmed",), operator="clerk"):
        self.call("capture-declaration-query", {"case": case_id, "query": query})
        ordinals = []
        for ordinal, verdict in enumerate(path, 1):
            result = self.call("review-observation", {
                "case": case_id, "operator": operator,
                "note": f"verdict {verdict} {ordinal}", "verdict": verdict,
                "expected_version": 1, "expected_incident_sequence": 0})
            ordinals.append(result["ordinal"])
        return ordinals

    def publish_scale_evidence(self):
        self.call("stage-cargo-circular", SCALE_PACKET)
        return self.call("publish-cargo-circular",
                         {"packet": "scale-evidence", "expected_version": 1})["version"]

    def retire_scale_evidence(self, expected_version):
        packet = {"packet": "retire-scale-evidence", "source": "Rule update",
                  "entries": [{"id": RETIRED_RECORD, "op": "withdraw"}]}
        self.call("stage-cargo-circular", packet)
        return self.call("publish-cargo-circular",
                         {"packet": "retire-scale-evidence",
                          "expected_version": expected_version})["version"]

    def seed_scale(self, **kwargs):
        self.publish_scale_evidence()
        with self.app.storage.connection() as db:
            with self.app.storage.transaction(db):
                return precedents.seed_signed_history(
                    db, signed_version=2, **kwargs)


class MatchingAndRulingTests(PrecedentTestBase):
    def test_normal_query_entry_returns_only_same_box_alias_and_basis(self):
        self.sign_case("case-dot", Q_REEFER_NET)
        self.sign_case("case-comma", Q_REEFER_NET_COMMA)
        self.sign_case("case-gp40", Q_GP40_NET)
        self.sign_case("case-gross", Q_REEFER_GROSS)
        self.sign_case("case-kg", Q_REEFER_KG)
        self.sign_case("case-pl", Q_PL)

        result = self.app.dispatch("interpret-cargo-quantity", Q_REEFER_NET)[0]
        self.assertEqual(result["outcome"], "declaration_unit_verified")
        self.assertEqual(result["match_ids"], ["reefer-mt-net"])
        cases = {item["case"]: item for item in result["precedents"]}
        self.assertEqual(set(cases), {"case-dot", "case-comma"})
        self.assertEqual(result["precedent_counts"]["signed"], 2)
        for item in result["precedents"]:
            self.assertFalse(item["changed"])
            self.assertEqual(item["disposition"], "usable")
            self.assertTrue(item["usable"])
            self.assertEqual(item["reason"], "evidence_current")
            self.assertEqual(item["evidence"][0]["state"], "active")
        # Full-width comma normalization lands on the same abbreviation key.
        comma = self.call("preview-precedents", Q_REEFER_NET_COMMA)
        self.assertEqual({p["case"] for p in comma["precedents"]},
                         {"case-dot", "case-comma"})
        # Other dimensions are excluded.
        self.assertEqual({p["case"] for p in self.call("preview-precedents", Q_GP40_NET)
                          ["precedents"]}, {"case-gp40"})
        self.assertEqual({p["case"] for p in self.call("preview-precedents", Q_REEFER_GROSS)
                          ["precedents"]}, {"case-gross"})
        self.assertEqual({p["case"] for p in self.call("preview-precedents", Q_REEFER_KG)
                          ["precedents"]}, {"case-kg"})
        self.assertEqual({p["case"] for p in self.call("preview-precedents", Q_PL)
                          ["precedents"]}, {"case-pl"})

    def test_changed_ruling_with_current_evidence_is_usable_and_flagged(self):
        self.sign_case("one-pass", Q_REEFER_NET)
        self.sign_case("changed-ok", Q_REEFER_NET,
                       path=("needs_revision", "confirmed"), operator="lead")
        result = self.call("preview-precedents", Q_REEFER_NET)
        by_case = {item["case"]: item for item in result["precedents"]}
        changed = by_case["changed-ok"]
        self.assertTrue(changed["changed"])
        self.assertTrue(changed["reversed"])
        self.assertEqual(changed["verdict_path"], ["needs_revision", "confirmed"])
        self.assertEqual(changed["ordinal"], 2)
        self.assertEqual(changed["operator"], "lead")
        self.assertEqual(changed["disposition"], "usable")
        self.assertEqual(changed["ruling"], "usable")
        self.assertEqual(changed["reason"], "evidence_current")
        self.assertFalse(by_case["one-pass"]["changed"])
        self.assertEqual(result["counts"]["changed"], 1)
        self.assertEqual(result["counts"]["changed_usable"], 1)

    def test_key_only_entry_accepts_abbreviation_fields(self):
        self.sign_case("case-key", Q_REEFER_NET)
        result = self.call("query-precedents",
                           {"equipment": "reefer", "abbreviation": "MT", "basis": "net"})
        self.assertEqual([p["case"] for p in result["precedents"]], ["case-key"])

    def test_unknown_order_readback_is_404(self):
        with self.assertRaises(ServiceError) as caught:
            self.call("get-precedent-recommendation", {"order": "missing-order"})
        self.assertEqual(caught.exception.code, "recommendation_unknown")
        self.assertEqual(caught.exception.status, 404)


class EvidenceDeactivationTests(PrecedentTestBase):
    def test_deactivated_evidence_forces_warning_only_among_800_style_history(self):
        stats = self.seed_scale(total=40, retired_count=6, reversed_count=8)
        head = self.retire_scale_evidence(expected_version=2)
        self.assertEqual(head, 3)
        result = self.call("preview-precedents", Q_REEFER_NET)
        self.assertEqual(result["rule_version"], 3)
        self.assertEqual(result["total_matches"], 40)
        counts = result["counts"]
        self.assertEqual(counts["signed"], 40)
        self.assertEqual(counts["warning_only"], 6)
        self.assertEqual(counts["usable"], 34)
        self.assertEqual(counts["deactivated"], 6)
        by_case = {item["case"]: item for item in result["precedents"]}
        for case_id in stats["retired_case_ids"]:
            item = by_case[case_id]
            self.assertEqual(item["disposition"], "warning_only")
            self.assertFalse(item["usable"])
            self.assertEqual(item["reason"], "evidence_deactivated")
            self.assertTrue(any(e["state"] == "deactivated" for e in item["evidence"]))
        for case_id in stats["case_ids"]:
            if case_id in set(stats["retired_case_ids"]):
                continue
            self.assertEqual(by_case[case_id]["disposition"], "usable")
        # Changed cases that also lost evidence are counted as changed warnings.
        self.assertEqual(counts["changed"], stats["changed"])
        self.assertEqual(counts["changed_warning_only"], stats["changed_and_retired"])
        self.assertEqual(counts["changed_usable"],
                        stats["changed"] - stats["changed_and_retired"])

    def test_blocked_incident_makes_precedent_warning(self):
        self.sign_case("held-case", Q_REEFER_NET,
                       path=("needs_revision", "confirmed"))
        self.call("flag-evidence", {
            "incident": "mass-hold", "record": "reefer-mt-net", "effect": "block",
            "cause": "Source discrepancy", "expected_incident_sequence": 0})
        result = self.call("preview-precedents", Q_REEFER_NET)
        item = result["precedents"][0]
        self.assertEqual(item["reason"], "evidence_withheld")
        self.assertEqual(item["disposition"], "warning_only")
        self.assertTrue(item["evidence"][0]["blocked"])


class RecommendationLifecycleTests(PrecedentTestBase):
    def test_retry_same_order_returns_one_recommendation(self):
        self.sign_case("case-a", Q_REEFER_NET)
        first = self.call("recommend-precedents",
                          {"order": "review-order-001", "operator": "reviewer",
                           "query": Q_REEFER_NET})
        self.assertTrue(first["created"])
        self.assertEqual(first["revision"], 1)
        self.assertEqual(first["total_matches"], 1)
        second = self.call("recommend-precedents",
                           {"order": "review-order-001", "query": Q_REEFER_NET})
        self.assertFalse(second["created"])
        self.assertTrue(second["idempotent"])
        self.assertEqual(second["revision"], 1)
        self.assertEqual([p["case"] for p in second["precedents"]],
                         [p["case"] for p in first["precedents"]])
        with self.app.storage.connection() as db:
            rows = db.execute(
                "SELECT count(*) AS c FROM precedent_recommendation WHERE order_id=?",
                ("review-order-001",)).fetchone()
            self.assertEqual(rows["c"], 1)
        readback = self.call("get-precedent-recommendation", {"order": "review-order-001"})
        self.assertEqual(readback["revision"], 1)
        self.assertFalse(readback["stale"])
        self.assertEqual(readback["operator"], "reviewer")

    def test_concurrent_retries_create_exactly_one_recommendation(self):
        self.sign_case("case-a", Q_REEFER_NET)
        payload = {"order": "concurrent-order", "query": Q_REEFER_NET}
        with ThreadPoolExecutor(max_workers=32) as pool:
            results = list(pool.map(
                lambda _: self.app.dispatch("recommend-precedents", payload)[0], range(32)))
        self.assertEqual(sum(1 for r in results if r["created"]), 1)
        self.assertTrue(all(r["revision"] == 1 for r in results))
        self.assertEqual({r["order"] for r in results}, {"concurrent-order"})
        with self.app.storage.connection() as db:
            count = db.execute(
                "SELECT count(*) AS c FROM precedent_recommendation WHERE order_id=?",
                ("concurrent-order",)).fetchone()["c"]
        self.assertEqual(count, 1)

    def test_same_order_with_different_query_conflicts(self):
        self.sign_case("case-a", Q_REEFER_NET)
        self.call("recommend-precedents", {"order": "order-x", "query": Q_REEFER_NET})
        with self.assertRaises(ServiceError) as caught:
            self.call("recommend-precedents", {"order": "order-x", "query": Q_GP40_NET})
        self.assertEqual(caught.exception.code, "order_reused")

    def test_alias_action_with_order_issues_recommendation(self):
        self.sign_case("case-a", Q_REEFER_NET)
        result = self.call("suggest-precedents",
                           {"order": "alias-order", "query": Q_REEFER_NET})
        self.assertTrue(result["created"])
        self.assertEqual(result["order"], "alias-order")
        self.assertEqual(self.call("precedent-recommendation",
                                   {"order": "alias-order"})["revision"], 1)

    def test_publication_update_invalidates_and_reissues_generation(self):
        stats = self.seed_scale(total=20, retired_count=4, reversed_count=4)
        order = "review-order-refresh"
        first = self.call("recommend-precedents", {"order": order, "query": Q_REEFER_NET})
        self.assertEqual(first["rule_version"], 2)
        self.assertEqual(first["counts"]["warning_only"], 0)
        self.assertEqual(first["counts"]["usable"], 20)
        # Rule publication retires evidence -> the issued generation is stale.
        new_head = self.retire_scale_evidence(expected_version=2)
        self.assertEqual(new_head, 3)
        stale = self.call("get-precedent-recommendation", {"order": order})
        self.assertTrue(stale["stale"])
        self.assertEqual(stale["current_rule_version"], 3)
        self.assertEqual(stale["rule_version"], 2)
        # Re-requesting gives a new revision with affected precedents downgraded.
        second = self.call("recommend-precedents", {"order": order, "query": Q_REEFER_NET})
        self.assertTrue(second["created"])
        self.assertEqual(second["revision"], 2)
        self.assertEqual(second["rule_version"], 3)
        self.assertEqual(second["counts"]["warning_only"], 4)
        latest = self.call("get-precedent-recommendation", {"order": order})
        self.assertEqual(latest["revision"], 2)
        self.assertFalse(latest["stale"])
        # The original issued generation remains readable with its old conclusion.
        old = self.call("get-precedent-recommendation",
                        {"order": order, "revision": 1})
        self.assertEqual(old["revision"], 1)
        self.assertEqual(old["rule_version"], 2)
        self.assertEqual(old["counts"]["usable"], 20)
        self.assertTrue(old["stale"])
        with self.app.storage.connection() as db:
            states = dict(db.execute(
                "SELECT revision, state FROM precedent_recommendation WHERE order_id=?",
                (order,)).fetchall())
        self.assertEqual(states, {1: "superseded", 2: "active"})
        self.assertIn(stats["retired_case_ids"][0],
                      [p["case"] for p in second["precedents"]])

    def test_issued_original_query_still_reads_old_conclusion_by_number(self):
        # The regression promise: precedent work never rewrites captured queries.
        packet = {
            "packet": "amend-mass", "source": "Afternoon limit amendment",
            "entries": [{"id": "reefer-mt-net", "alias": "MT", "dimension": "weight",
                         "basis": "net", "equipment": ["reefer"], "factor": "1000",
                         "maximum": "2000", "line_kind": "manifest",
                         "citation": "Amended circular"}],
        }
        original_capture = self.call("capture-declaration-query",
                                      {"case": "original-query", "query": Q_REEFER_NET})
        self.assertTrue(original_capture["created"])
        self.assertEqual(original_capture["version"], 1)
        self.sign_case("original-query", Q_REEFER_NET)
        self.call("stage-cargo-circular", packet)
        self.call("publish-cargo-circular", {"packet": "amend-mass", "expected_version": 1})
        # Same original number reads back the stored old conclusion.
        readback = self.call("capture-declaration-query",
                             {"case": "original-query", "query": Q_REEFER_NET})
        self.assertFalse(readback["created"])
        self.assertEqual(readback["version"], 1)
        self.assertEqual(readback["outcome"], "declaration_unit_verified")
        replay = self.call("replay-observation", {"case": "original-query"})
        self.assertEqual(replay["original_outcome"], "declaration_unit_verified")
        self.assertEqual(replay["original_version"], 1)
        # The new rule makes the live view inconsistent, but history is intact.
        self.assertEqual(replay["live_outcome"], "measurement_inconsistent")


class ConcurrentReadbackPerformanceTests(PrecedentTestBase):
    def _seed_800(self):
        stats = self.seed_scale(total=800, retired_count=120, reversed_count=160)
        self.retire_scale_evidence(expected_version=2)
        self.call("recommend-precedents",
                  {"order": "p95-readback", "operator": "bench", "query": Q_REEFER_NET})
        return stats

    def _timed_wave(self, pool, action, payloads, warm_waves=1):
        for _ in range(warm_waves):
            list(pool.map(lambda payload: self.app.dispatch(action, payload), payloads))

        def one(payload):
            started = time.perf_counter()
            self.app.dispatch(action, payload)
            return (time.perf_counter() - started) * 1000

        return list(pool.map(one, payloads))

    def test_32_concurrent_readbacks_p95_within_150ms(self):
        self._seed_800()
        payloads = [{"order": "p95-readback"} for _ in range(32)]
        with ThreadPoolExecutor(max_workers=32) as pool:
            latencies = self._timed_wave(pool, "get-precedent-recommendation", payloads)
        latencies.sort()
        p95 = latencies[math.ceil(0.95 * len(latencies)) - 1]
        self.assertLess(p95, 150.0, f"P95 readback {p95:.1f}ms exceeds 150ms: {latencies}")
        # Sanity: every read returned the full 800-case suggestion.
        result = self.call("get-precedent-recommendation", {"order": "p95-readback"})
        self.assertEqual(result["total_matches"], 800)
        self.assertEqual(result["counts"]["warning_only"], 120)

    def test_32_concurrent_live_previews_p95_within_150ms(self):
        self._seed_800()
        payloads = [dict(Q_REEFER_NET) for _ in range(32)]
        with ThreadPoolExecutor(max_workers=32) as pool:
            latencies = self._timed_wave(pool, "preview-precedents", payloads, warm_waves=2)
        latencies.sort()
        p95 = latencies[math.ceil(0.95 * len(latencies)) - 1]
        self.assertLess(p95, 150.0, f"P95 preview {p95:.1f}ms exceeds 150ms: {latencies}")


class PrecedentHttpTests(unittest.TestCase):
    def test_http_recommend_and_readback_contract(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        app = Application(Path(directory.name) / "http-prec.sqlite3", workflow.configure,
                          workflow.ACTIONS, workflow.REPLAY_ACTIONS, workflow.READ_ACTIONS)
        app.dispatch("stage-cargo-circular", BASE_PACKET)
        app.dispatch("publish-cargo-circular", {"packet": "precedent-base", "expected_version": 0})
        app.dispatch("capture-declaration-query", {"case": "http-case", "query": Q_REEFER_NET})
        app.dispatch("review-observation", {
            "case": "http-case", "operator": "http-clerk", "note": "signed",
            "verdict": "confirmed", "expected_version": 1, "expected_incident_sequence": 0})
        server = ApiServer(("127.0.0.1", 0), app)
        self.addCleanup(server.server_close)
        worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02},
                                 daemon=True)
        worker.start()
        self.addCleanup(worker.join, 2)
        self.addCleanup(server.shutdown)
        host, port = server.server_address

        def post(action, body):
            conn = HTTPConnection(host, port, timeout=5)
            self.addCleanup(conn.close)
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            conn.request("POST", f"/v1/actions/{action}", raw,
                         {"Content-Type": "application/json"})
            response = conn.getresponse()
            payload = json.loads(response.read())
            self.assertEqual(response.getheader("Cache-Control"), "no-store")
            return response.status, payload

        status, body = post("recommend-precedents",
                            {"order": "http-order", "query": Q_REEFER_NET})
        self.assertEqual(status, 200)
        self.assertEqual(body["result"]["created"], True)
        self.assertEqual([p["case"] for p in body["result"]["precedents"]], ["http-case"])
        status, body = post("get-precedent-recommendation", {"order": "http-order"})
        self.assertEqual(status, 200)
        self.assertEqual(body["result"]["revision"], 1)
        self.assertFalse(body["replayed"])
        status, body = post("get-precedent-recommendation", {"order": "nope"})
        self.assertEqual(status, 404)
        self.assertEqual(body["error"]["code"], "recommendation_unknown")


if __name__ == "__main__":
    unittest.main()
