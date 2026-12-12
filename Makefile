.PHONY: up demo-up down test e2e status benchmark
up demo-up down test e2e status benchmark:
	python scripts/manage.py $@
