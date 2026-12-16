PYTHON ?= python

.PHONY: models up test verify stop status clean

models:
	$(PYTHON) scripts/download_models.py

up:
	$(PYTHON) scripts/bootstrap.py

test:
	$(PYTHON) tests/run_acceptance.py

verify:
	$(PYTHON) scripts/verify_checkpoints.py --save-evidence

stop:
	docker compose --profile core --profile data --profile agents --profile observability down

status:
	docker compose ps

clean:
	docker compose --profile core --profile data --profile agents --profile observability down -v

