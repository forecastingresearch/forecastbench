export ROOT_DIR := $(abspath $(lastword $(MAKEFILE_LIST)))
ROOT_DIR := $(dir $(ROOT_DIR))

MAKE_FAILURE_LOG ?= .make_failures.log
export MAKE_FAILURE_LOG

# A top-level `make` empties the log unless every goal is one that logs no failure, so a `make
# lint` beside a running `make deploy`, or `make check-failures` after it, keeps its failures.
KEEP_FAILURE_LOG_GOALS := lint test clean setup-python-env install-requirements benchmark-jobs \
	check-failures
ifeq ($(MAKELEVEL),0)
ifneq (,$(filter-out $(KEEP_FAILURE_LOG_GOALS),$(MAKECMDGOALS)))
  $(shell : > $(MAKE_FAILURE_LOG))
endif
endif

.DEFAULT_GOAL := lint

-include variables.mk
export CLOUD_PROJECT
export QUESTION_BANK_BUCKET
export QUESTION_BANK_BUCKET_SERVICE_ACCOUNT
export QUESTION_SETS_BUCKET
export WORKFLOW_SERVICE_ACCOUNT
export LLM_BASELINE_SERVICE_ACCOUNT
export FORECAST_SETS_BUCKET
export FORECAST_SETS_TRANSCRIPTS_BUCKET
export PROCESSED_FORECAST_SETS_BUCKET
export PUBLIC_RELEASE_BUCKET
export WEBSITE_BUCKET
export WEBSITE_STAGING_ASSETS_BUCKET
export LLM_BASELINE_STAGING_BUCKET
export LLM_BASELINE_NEWS_BUCKET
export BUILD_ENV
export WORKSPACE_BUCKET

export CLOUD_DEPLOY_REGION := us-central1

export RUNTIME_STACK := google-24-full
export PYTHON_RUNTIME := python$(subst .,,$(strip $(shell cat $(ROOT_DIR).python-version)))

export LLM_BASELINE_DOCKER_IMAGE_NAME := llm-baselines
export LLM_BASELINE_DOCKER_REPO_NAME := llm-baselines
export LLM_BASELINE_PUB_SUB_TOPIC_NAME := run-llm-baselines

export BUCKET_MOUNT_POINT := /mnt

comma := ,
# SKIP_DATASETS_PUSH=1 in variables.mk: the deployment pushes nothing to the datasets repository.
export DEFAULT_CLOUD_FUNCTION_ENV_VARS=CLOUD_PROJECT=$(CLOUD_PROJECT),GOOGLE_CLOUD_PROJECT=$(CLOUD_PROJECT),QUESTION_BANK_BUCKET=$(QUESTION_BANK_BUCKET),QUESTION_SETS_BUCKET=$(QUESTION_SETS_BUCKET),FORECAST_SETS_BUCKET=$(FORECAST_SETS_BUCKET),FORECAST_SETS_TRANSCRIPTS_BUCKET=$(FORECAST_SETS_TRANSCRIPTS_BUCKET),PROCESSED_FORECAST_SETS_BUCKET=$(PROCESSED_FORECAST_SETS_BUCKET),PUBLIC_RELEASE_BUCKET=$(PUBLIC_RELEASE_BUCKET),WEBSITE_BUCKET=$(WEBSITE_BUCKET),WEBSITE_STAGING_ASSETS_BUCKET=$(WEBSITE_STAGING_ASSETS_BUCKET),CLOUD_DEPLOY_REGION=$(CLOUD_DEPLOY_REGION),LLM_BASELINE_DOCKER_IMAGE_NAME=$(LLM_BASELINE_DOCKER_IMAGE_NAME),LLM_BASELINE_DOCKER_REPO_NAME=$(LLM_BASELINE_DOCKER_REPO_NAME),LLM_BASELINE_STAGING_BUCKET=$(LLM_BASELINE_STAGING_BUCKET),LLM_BASELINE_SERVICE_ACCOUNT=$(LLM_BASELINE_SERVICE_ACCOUNT),LLM_BASELINE_PUB_SUB_TOPIC_NAME=$(LLM_BASELINE_PUB_SUB_TOPIC_NAME),RUNNING_LOCALLY=0,BUCKET_MOUNT_POINT=$(BUCKET_MOUNT_POINT),WORKSPACE_BUCKET=$(WORKSPACE_BUCKET)$(if $(SKIP_DATASETS_PUSH),$(comma)SKIP_DATASETS_PUSH=$(SKIP_DATASETS_PUSH))

.PHONY: all clean lint test deploy install-requirements setup-python-env benchmark-jobs \
	check-failures

MAKE_LINT_ERROR_OUT ?= 0
RUFF_CHECK_FLAGS := $(if $(filter 1,$(MAKE_LINT_ERROR_OUT)),,--fix --exit-zero)
RUFF_FORMAT_FLAGS := $(if $(filter 1,$(MAKE_LINT_ERROR_OUT)),--check,)
VENV_PYTHON := .venv/bin/python
ROOT_REQUIREMENTS_STAMP := .venv/.root-requirements-installed
ALL_REQUIREMENTS_STAMP := .venv/.all-requirements-installed
ROOT_REQUIREMENTS_NO_RUNTIME := .venv/.root-requirements-no-runtime.txt
SRC_REQUIREMENTS := $(shell find src -type f -name requirements.txt ! -path '*/upload/*')

# The import contracts of `pyproject.toml`, by id, in two runs. A broken contract of the blocking
# list fails the target. The warn list holds the contracts the sources still break: `lint-imports`
# reports them and the leading `-` keeps them from failing the target. The source phase moves the
# warn list into the blocking one. Every contract is in exactly one list.
IMPORT_CONTRACTS_BLOCKING := core-imports-nothing rules-pipeline-adapters-import-core \
	benchmarks-imports-core-rules-pipeline pipeline-never-imports-sources-benchmarks-main \
	no-infrastructure-libraries-in-benchmarks-core-pipeline-rules \
	only-main-imports-adapters-benchmarks-sources
IMPORT_CONTRACTS_WARN := sources-imports-core-and-rules no-infrastructure-libraries-in-sources

lint:
	ruff check $(RUFF_CHECK_FLAGS) .
	ruff format $(RUFF_FORMAT_FLAGS) .
	ruff check .
	PYTHONPATH=src lint-imports --no-logo $(addprefix --contract ,$(IMPORT_CONTRACTS_BLOCKING))
	-PYTHONPATH=src lint-imports --no-logo $(addprefix --contract ,$(IMPORT_CONTRACTS_WARN))
	mypy

test: setup-python-env
	@. ${ROOT_DIR}.venv/bin/activate && python -m pytest src/tests/ $(ARGS)

clean:
	@find src -type d -mindepth 1 | while read dir; do \
		if [ -f "$$dir/Makefile" ]; then \
			echo "Running make clean in $$dir"; \
			$(MAKE) -C $$dir clean; \
			echo ""; \
		fi ; \
	done

$(VENV_PYTHON):
	rm -rf .venv
	python3 -m venv .venv

.venv: $(VENV_PYTHON)

# The fri-utils pin on its own, then the image's requirements and the development tools together.
$(ROOT_REQUIREMENTS_STAMP): Makefile requirements.txt requirements.runtime.txt requirements-dev.txt | $(VENV_PYTHON)
	@grep -h -v -x -e "-r requirements.runtime.txt" -e "-r requirements.txt" requirements.txt requirements-dev.txt > $(ROOT_REQUIREMENTS_NO_RUNTIME)
	@. ${ROOT_DIR}.venv/bin/activate && python -m pip install -r requirements.runtime.txt
	@. ${ROOT_DIR}.venv/bin/activate && python -m pip install -r $(ROOT_REQUIREMENTS_NO_RUNTIME)
	@touch $@

$(ALL_REQUIREMENTS_STAMP): Makefile $(ROOT_REQUIREMENTS_STAMP) $(SRC_REQUIREMENTS)
	@find src -type d | while read dir; do \
		if [ -f "$$dir/Makefile" ] && [ -f "$$dir/requirements.txt" ]; then \
			echo "\nInstalling requirements in $$dir"; \
			(cd $$dir && . ${ROOT_DIR}/.venv/bin/activate && python -m pip install -r requirements.txt) || exit $$?; \
			echo "Installation complete in $$dir\n"; \
		fi; \
	done
	@touch $@

install-requirements: $(ALL_REQUIREMENTS_STAMP)

setup-python-env: install-requirements
	@:

# The one image and the job definition of each step of the graph and of the orchestrator, from
# `main.deploy`. `ARGS=--print` prints them as JSON and deploys nothing; what the environment's
# set-up prints goes to stderr, so stdout holds the JSON alone. Run alone, a failure fails `make`;
# within `deploy` it is logged as a sub-deploy's is, and fails `deploy` at the end.
benchmark-jobs:
	@$(MAKE) --no-print-directory setup-python-env >&2
	@. ${ROOT_DIR}.venv/bin/activate && PYTHONPATH=src python -m main.deploy $(ARGS)

check-failures:
	@echo "Checking for failures..."
	@if [ -f $(MAKE_FAILURE_LOG) ] && [ -s $(MAKE_FAILURE_LOG) ]; then \
		echo ""; \
		echo "=========================================="; \
		echo "FAILED RULES:"; \
		echo "=========================================="; \
		cat $(MAKE_FAILURE_LOG); \
		echo "=========================================="; \
		echo ""; \
		exit 1; \
	else \
		echo ""; \
		echo "=========================================="; \
		echo "All rules completed successfully :)"; \
		echo "=========================================="; \
		echo ""; \
	fi

all: deploy

# Every job: each legacy job's sub-deploy, then `benchmark-jobs`. A failed sub-deploy is logged to
# `$(MAKE_FAILURE_LOG)` and the others still run, `benchmark-jobs` included; then `check-failures`
# lists the failed rules and fails `make`. A legacy job's rule run alone, `make <rule>`, logs a
# failure the same way and exits 0: `make check-failures` after it says whether it failed.
deploy: orchestration questions metadata website
	$(MAKE) benchmark-jobs || echo "* benchmark-jobs" >> $(MAKE_FAILURE_LOG)
	@$(MAKE) --no-print-directory check-failures

questions: manifold metaculus acled infer kalshi yfinance polymarket wikipedia fred dbnomics serpapi

orchestration: compress_buckets

metadata: tag-questions validate-questions

website:
	$(MAKE) -C src/www.forecastbench.org || echo "* $@" >> $(MAKE_FAILURE_LOG)

manifold: manifold-update-questions

manifold-update-questions:
	$(MAKE) -C src/orchestration/func_manifold_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

metaculus: metaculus-fetch metaculus-update-questions

metaculus-fetch:
	$(MAKE) -C src/orchestration/func_metaculus_fetch || echo "* $@" >> $(MAKE_FAILURE_LOG)

metaculus-update-questions:
	$(MAKE) -C src/orchestration/func_metaculus_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

infer: infer-update-questions

infer-update-questions:
	$(MAKE) -C src/orchestration/func_infer_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

acled: acled-fetch acled-update-questions

acled-fetch:
	$(MAKE) -C src/orchestration/func_acled_fetch || echo "* $@" >> $(MAKE_FAILURE_LOG)

acled-update-questions:
	$(MAKE) -C src/orchestration/func_acled_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

kalshi: kalshi-fetch kalshi-update-questions

kalshi-fetch:
	$(MAKE) -C src/orchestration/func_kalshi_fetch || echo "* $@" >> $(MAKE_FAILURE_LOG)

kalshi-update-questions:
	$(MAKE) -C src/orchestration/func_kalshi_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

yfinance: yfinance-fetch yfinance-update-questions

yfinance-fetch:
	$(MAKE) -C src/orchestration/func_yfinance_fetch || echo "* $@" >> $(MAKE_FAILURE_LOG)

yfinance-update-questions:
	$(MAKE) -C src/orchestration/func_yfinance_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

polymarket: polymarket-fetch polymarket-update-questions

polymarket-fetch:
	$(MAKE) -C src/orchestration/func_polymarket_fetch || echo "* $@" >> $(MAKE_FAILURE_LOG)

polymarket-update-questions:
	$(MAKE) -C src/orchestration/func_polymarket_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

wikipedia: wikipedia-fetch wikipedia-update-questions

wikipedia-fetch:
	$(MAKE) -C src/orchestration/func_wikipedia_fetch || echo "* $@" >> $(MAKE_FAILURE_LOG)

wikipedia-update-questions:
	$(MAKE) -C src/orchestration/func_wikipedia_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

fred: fred-fetch fred-update-questions

fred-fetch:
	$(MAKE) -C src/orchestration/func_fred_fetch || echo "* $@" >> $(MAKE_FAILURE_LOG)

fred-update-questions:
	$(MAKE) -C src/orchestration/func_fred_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

dbnomics: dbnomics-fetch dbnomics-update-questions

dbnomics-fetch:
	$(MAKE) -C src/orchestration/func_dbnomics_fetch || echo "* $@" >> $(MAKE_FAILURE_LOG)

dbnomics-update-questions:
	$(MAKE) -C src/orchestration/func_dbnomics_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

serpapi: serpapi-fetch serpapi-update-questions

serpapi-fetch:
	$(MAKE) -C src/orchestration/func_serpapi_fetch || echo "* $@" >> $(MAKE_FAILURE_LOG)

serpapi-update-questions:
	$(MAKE) -C src/orchestration/func_serpapi_update || echo "* $@" >> $(MAKE_FAILURE_LOG)

tag-questions:
	$(MAKE) -C src/orchestration/func_metadata_tag || echo "* $@" >> $(MAKE_FAILURE_LOG)

validate-questions:
	$(MAKE) -C src/orchestration/func_metadata_validate || echo "* $@" >> $(MAKE_FAILURE_LOG)

compress_buckets:
	$(MAKE) -C src/nightly_update_workflow/compress_buckets || echo "* $@" >> $(MAKE_FAILURE_LOG)
