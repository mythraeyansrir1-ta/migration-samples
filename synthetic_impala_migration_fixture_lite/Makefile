PYTHON ?= python3
DRY_RUN ?= 1
RUN_DT ?= $(shell date -d yesterday +%Y-%m-%d)

.PHONY: test lint package submit-exports clean

test:
	PYTHONPATH=src $(PYTHON) -m pytest tests

lint:
	$(PYTHON) -m flake8 src tests

package:
	mkdir -p dist && cd src && zip -qr ../dist/minimart.zip minimart -x "*__pycache__*"

submit-exports: package
	DRY_RUN=$(DRY_RUN) bash scripts/spark_submit_job.sh src/minimart/reporting/exports.py $(RUN_DT)

clean:
	rm -rf dist build *.egg-info .tox .pytest_cache
