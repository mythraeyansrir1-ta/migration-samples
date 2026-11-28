# -----------------------------------------------------------------------------------------
# store_analytics developer / release tasks
#
#   make test             all tests (spark tests need Java + pyspark; SA_SKIP_SPARK_TESTS=1 skips)
#   make test-unit        pure-python unit tests only (no SparkSession)
#   make lint             flake8 + isort check + pylint errors
#   make package          dist/store_analytics.zip for the cluster (--py-files)
#   make bundle           zip + jobs/ + sql/ + config/ + scripts/ + dags/ tarball
#   make deploy-dev       package and push to the dev cluster (scripts/deploy_artifacts.sh)
#   make oozie-deploy     push workflow/coordinator XML (SA_ENV=dev|qa|prod)
#
# Release deployments to qa/prod go through the Jenkins pipeline, not from laptops.
# -----------------------------------------------------------------------------------------
SHELL := /bin/bash
.DEFAULT_GOAL := help

PYTHON      ?= python3
PIP         ?= $(PYTHON) -m pip
PYTEST      ?= $(PYTHON) -m pytest
SA_ENV      ?= dev
VERSION     := $(shell sed -n 's/^__version__ = "\(.*\)"/\1/p' src/store_analytics/version.py)
GIT_SHA     := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_TS    := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
DIST_DIR    := dist
BUILD_DIR   := build/package
ZIP_NAME    := store_analytics.zip
BUNDLE_NAME := store_analytics-$(VERSION)-bundle.tar.gz
PYTEST_ARGS ?=

export SA_ENV
export SA_CONFIG_DIR := $(CURDIR)/config
export SA_SQL_ROOT   := $(CURDIR)/sql
export PYTHONPATH    := $(CURDIR)/src:$(CURDIR)/tests

# Python-2-only legacy modules: excluded from linting and from the byte-compile check
PY2_ONLY := src/store_analytics/legacy/old_sales_aggregator.py \
            src/store_analytics/legacy/legacy_report_mailer.py \
            src/store_analytics/legacy/broken_inventory_job.py \
            src/store_analytics/ingestion/legacy_ftp_pull.py

.PHONY: help install install-dev test test-unit test-spark test-integration test-sql test-ops \
        coverage lint compile-check package bundle deploy-dev deploy-qa oozie-deploy \
        print-spark-conf clean-package clean distclean

help:
	@echo "store_analytics $(VERSION) ($(GIT_SHA))"
	@grep -E '^#   make ' Makefile | sed 's/^#   /  /'

install:
	$(PIP) install -r requirements.txt

install-dev:
	$(PIP) install -r requirements-dev.txt
	$(PIP) install -e .[dev,local]

test:
	$(PYTEST) tests $(PYTEST_ARGS)

test-unit:
	SA_SKIP_SPARK_TESTS=1 $(PYTEST) -m "not spark and not integration" tests/unit $(PYTEST_ARGS)

test-spark:
	$(PYTEST) -m "spark" tests $(PYTEST_ARGS)

test-integration:
	$(PYTEST) tests/integration $(PYTEST_ARGS)

test-sql:
	$(PYTEST) tests/sql $(PYTEST_ARGS)

test-ops:
	$(PYTEST) tests/ops $(PYTEST_ARGS)

coverage:
	$(PYTEST) tests --cov=store_analytics --cov-report=term-missing --cov-report=html:build/htmlcov $(PYTEST_ARGS)

lint:
	$(PYTHON) -m flake8 src tests scripts
	$(PYTHON) -m isort --check-only --diff --recursive src tests
	$(PYTHON) -m pylint --rcfile=setup.cfg --errors-only src/store_analytics/common src/store_analytics/jobs

# every module except the Python-2-only ones must byte-compile on the parcel's Python 3.6
compile-check:
	@set -e; for f in $$(find src -name '*.py'); do \
	  case " $(PY2_ONLY) " in *" $$f "*) echo "skip (py2 only): $$f"; continue;; esac; \
	  $(PYTHON) -m py_compile "$$f"; \
	done; echo "compile-check OK"

package: clean-package compile-check
	@mkdir -p $(BUILD_DIR) $(DIST_DIR)
	cp -r src/store_analytics $(BUILD_DIR)/
	find $(BUILD_DIR) -name '__pycache__' -type d -prune -exec rm -rf {} +
	printf '{"version": "%s", "git_sha": "%s", "build_ts": "%s", "build_host": "%s"}\n' \
	  "$(VERSION)" "$(GIT_SHA)" "$(BUILD_TS)" "$$(hostname -f 2>/dev/null || hostname)" \
	  > $(BUILD_DIR)/store_analytics/_build_info.json
	cd $(BUILD_DIR) && rm -f $(CURDIR)/$(DIST_DIR)/$(ZIP_NAME) && zip -qr $(CURDIR)/$(DIST_DIR)/$(ZIP_NAME) store_analytics
	@echo "built $(DIST_DIR)/$(ZIP_NAME) ($(VERSION), $(GIT_SHA))"

# zip + entry points + SQL + config + scripts + Oozie XML: the payload of deploy_artifacts.sh
bundle: package
	tar -czf $(DIST_DIR)/$(BUNDLE_NAME) -C $(DIST_DIR) $(ZIP_NAME) \
	  -C $(CURDIR) src/store_analytics/jobs sql config scripts dags
	@echo "built $(DIST_DIR)/$(BUNDLE_NAME)"

deploy-dev: package
	bash scripts/deploy_artifacts.sh --env dev --zip $(DIST_DIR)/$(ZIP_NAME)

deploy-qa: package
	@if [ "$$CI" != "true" ]; then echo "qa deployments run from Jenkins (set CI=true to override)"; exit 1; fi
	bash scripts/deploy_artifacts.sh --env qa --zip $(DIST_DIR)/$(ZIP_NAME)

oozie-deploy:
	bash scripts/deploy_oozie.sh --env $(SA_ENV)

print-spark-conf:
	@test -n "$(JOB)" || (echo "usage: make print-spark-conf JOB=build_fact_sales [SA_ENV=prod]"; exit 2)
	$(PYTHON) -m store_analytics.common.spark_session --job $(JOB) --env $(SA_ENV) --format properties

clean-package:
	rm -rf $(BUILD_DIR)

clean: clean-package
	find . -name '__pycache__' -type d -prune -exec rm -rf {} +
	find . -name '*.pyc' -delete
	rm -rf .pytest_cache .coverage coverage.xml build/htmlcov spark-warehouse metastore_db derby.log src/*.egg-info

distclean: clean
	rm -rf $(DIST_DIR) .tox
