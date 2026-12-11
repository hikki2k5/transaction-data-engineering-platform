.PHONY: up down test e2e status benchmark
up down test e2e status benchmark:
	python scripts/manage.py $@
