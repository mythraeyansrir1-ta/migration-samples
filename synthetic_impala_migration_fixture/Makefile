# Synthmart build helpers. Nothing here talks to a cluster unless DRY_RUN=0.
PYTHON   ?= python3
ENV      ?= dev
RUN_DATE ?= $(shell date -d yesterday +%Y-%m-%d)
DIST     := dist
DRY_RUN  ?= 1

.PHONY: help install test lint package deploy ddl clean

help:
	@echo "targets: install test lint package deploy ddl clean"

install:
	$(PYTHON) -m pip install -r requirements.txt -r requirements-dev.txt

test:
	PYTHONPATH=src $(PYTHON) -m pytest tests

lint:
	$(PYTHON) -m flake8 src tests

package:
	mkdir -p $(DIST)
	cd src && zip -qr ../$(DIST)/synthmart.zip synthmart -x 'synthmart/legacy/*' '*__pycache__*'

deploy: package
	DRY_RUN=$(DRY_RUN) ENV=$(ENV) bash scripts/deploy_to_hdfs.sh $(DIST)/synthmart.zip

ddl:
	for f in sql/ddl/*.hql; do DRY_RUN=$(DRY_RUN) bash scripts/beeline_run_hql.sh $$f $(RUN_DATE); done

clean:
	rm -rf $(DIST) build *.egg-info .tox .pytest_cache
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
