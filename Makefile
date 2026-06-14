.PHONY: help setup check produce stream demo test clean

VENV   ?= .venv
PY     ?= $(if $(wildcard $(VENV)/bin/python),$(VENV)/bin/python,python3)
PYTEST ?= $(if $(wildcard $(VENV)/bin/pytest),$(VENV)/bin/pytest,pytest)
# java_home -v treats the arg as a floor, not an exact match; verify it resolved to 17.x
JAVA17 := $(shell p=$$(/usr/libexec/java_home -v 17 2>/dev/null); \
  echo "$$p" | grep -q 'openjdk@\{0,1\}17' && echo "$$p" || \
  echo "$$(brew --prefix openjdk@17 2>/dev/null)/libexec/openjdk.jdk/Contents/Home")
export JAVA_HOME = $(JAVA17)

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS=":.*?## "}; {printf "  %-10s %s\n", $$1, $$2}'

setup:  ## install python deps into .venv
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -r requirements.txt

check:  ## verify Java 17 is resolvable
	@test -d "$(JAVA17)" || { echo "Java 17 not found. Run: brew install openjdk@17"; exit 1; }
	@echo "JAVA_HOME=$(JAVA17)"

produce: ## replay dataset into the watched directory
	$(PY) -m src.producer

stream: check ## start the Spark streaming job
	$(PY) -m src.streaming_job

demo: check ## start the job, then feed it (two terminals)
	@echo "Terminal 1: make stream"
	@echo "Terminal 2: make produce"

test:   ## run unit tests
	$(PYTEST) tests/ -q

clean:  ## remove stream output + caches
	rm -rf data/stream_in/* data/checkpoint data/elevated \
	       data/checkpoint_elevated data/checkpoint_alerts \
	       __pycache__ src/__pycache__ tests/__pycache__ .pytest_cache
