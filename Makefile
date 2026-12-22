.PHONY: test demo lint web benchmark

test:
	python3 -m unittest discover -s tests -v

demo:
	python3 demo.py

lint:
	python3 -m ruff check . || python3 -m py_compile demo.py

web:
	python3 -m http.server 8080 --directory web

benchmark:
	python3 scripts/benchmark.py
