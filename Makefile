.PHONY: test demo precedent-demo bench run
test:
	python3 -m unittest
demo:
	python3 -m service demo
precedent-demo:
	python3 -m service --db state/precedent-demo.sqlite3 demo --scenario fixtures/precedent-demo.json
bench:
	python3 scripts/benchmark_precedents.py
run:
	python3 -m service serve
