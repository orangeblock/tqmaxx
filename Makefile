.PHONY: serve test

serve:
	python3 scripts/serve.py

test:
	node --test
