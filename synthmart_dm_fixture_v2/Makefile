# synthmart make targets
#   make dev        - editable install + dev requirements
#   make test       - unit tests with coverage
#   make publish    - build and upload the wheel (echo only unless DRY_RUN=0)

PYTHON      ?= python3
PIP         ?= $(PYTHON) -m pip
INDEX_URL   ?= https://pypi.synthcorp.invalid/simple
UPLOAD_URL  ?= https://pypi.synthcorp.invalid/upload
DRY_RUN     ?= 1
VERSION     := $(shell cat VERSION)
MODEL_NAME  := $(shell cat MODEL_NAME)

.PHONY: clean install dev lint test publish docs zip

clean:
	rm -rf build dist .eggs *.egg-info src/*.egg-info htmlcov .coverage .pytest_cache docs/_build
	find . -name "__pycache__" -type d -prune -exec rm -rf {} +
	find . -name "*.pyc" -delete

install:
	$(PIP) install --index-url $(INDEX_URL) -r requirements.txt
	$(PIP) install --index-url $(INDEX_URL) .

dev:
	$(PIP) install --index-url $(INDEX_URL) -r requirements-dev.txt
	$(PIP) install --index-url $(INDEX_URL) -e .

lint:
	$(PYTHON) -m flake8 src tests

test:
	DRY_RUN=1 PYTHONPATH=src $(PYTHON) -m pytest --cov=src/synthmart --cov-report=term-missing tests

docs:
	$(PYTHON) -m sphinx -b html docs docs/_build/html

# zip of the src packages for the Livy DAG (pyFiles)
zip:
	mkdir -p dist
	cd src && zip -qr ../dist/synthmart.zip synthmart sparkprofile lakeio hive_apply.py -x "*__pycache__*"

publish: clean
	$(PYTHON) setup.py sdist bdist_wheel
	@if [ "$(DRY_RUN)" != "0" ]; then \
		echo "DRY_RUN: twine upload --repository-url $(UPLOAD_URL) dist/* ($(MODEL_NAME) $(VERSION))"; \
	else \
		$(PYTHON) -m twine upload --repository-url $(UPLOAD_URL) dist/*; \
	fi
