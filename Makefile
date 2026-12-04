PYTHON ?= python
VENV_DIR ?= .venv
SAM_CONFIG_ENV ?= default

.PHONY: help install lint security test test-cov validate build deploy-dev deploy-prod clean

help:
	@echo "ServerlessVision Developer Targets"
	@echo "  make install     Install development, test, and validation packages"
	@echo "  make lint        Run Ruff static checks"
	@echo "  make security    Run Bandit static security analysis"
	@echo "  make test        Run pytest unit tests (mocked AWS via moto)"
	@echo "  make test-cov    Run unit tests with terminal coverage report"
	@echo "  make validate    Run cfn-lint and sam validate --lint"
	@echo "  make build       Build SAM Lambda packages with sam build"
	@echo "  make deploy-dev  Deploy dev stack via sam deploy"
	@echo "  make clean       Remove build and cache artifacts"

install:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -r requirements-dev.txt

lint:
	ruff check src tests

security:
	bandit -r src -c pyproject.toml

test:
	pytest -m unit

test-cov:
	pytest -m unit --cov=src --cov-report=term-missing

validate:
	cfn-lint template.yaml
	sam validate --template-file template.yaml --lint

build:
	sam build --template-file template.yaml

deploy-dev: validate build
	sam deploy --config-file samconfig.toml --config-env default

deploy-prod: validate build
	sam deploy --config-file samconfig.toml --config-env prod

clean:
	rm -rf .aws-sam .pytest_cache .ruff_cache htmlcov .coverage coverage.xml
