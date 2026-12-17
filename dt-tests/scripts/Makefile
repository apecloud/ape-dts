PYTHON ?= python3
VENV := .venv
PY := $(VENV)/bin/python
WORKFLOW := ../../.github/workflows/integration-tests.yml

.PHONY: help check-python install check-deps check test workflow check-workflow

help:
	@echo "check-python   Verify Python 3.10+"
	@echo "install        Create .venv and install requirements"
	@echo "check-deps     Verify installed packages"
	@echo "check          Validate the environment and all suites"
	@echo "test           Run Python unit tests"
	@echo "workflow       Regenerate the GitHub Actions job tree"
	@echo "check-workflow Verify the checked-in workflow matches test_suites.yaml"

check-python:
	@$(PYTHON) -c 'import sys; print(sys.version); sys.version_info >= (3, 10) or sys.exit("Python 3.10+ required")'

$(PY): | check-python
	@if $(PYTHON) -c 'import ensurepip' 2>/dev/null; then \
		$(PYTHON) -m venv $(VENV); \
	elif command -v uv >/dev/null; then \
		uv venv --seed --python "$$(command -v $(PYTHON))" $(VENV); \
	else \
		echo "Install Python venv with ensurepip or uv" >&2; exit 1; \
	fi

install: $(PY)
	$(PY) -m pip install -r requirements.txt

check-deps: check-python
	@test -x $(PY) || { echo "Run make install first" >&2; exit 1; }
	@installed="$$($(PY) -m pip list --format=freeze)" || exit 1; \
	while read -r requirement; do \
		echo "$$installed" | grep -Fixq "$$requirement" || \
			{ echo "Missing $$requirement. Run make install" >&2; exit 1; }; \
	done < requirements.txt
	@$(PY) -c 'import dotenv, jinja2, yaml; print("Jinja2", jinja2.__version__, "PyYAML", yaml.__version__)'
	@$(PY) -m pip check

check: check-workflow
	$(PY) integration_test.py validate

workflow: check-deps
	@set -e; trap 'rm -f $(WORKFLOW).tmp' EXIT; \
	$(PY) integration_test.py workflow > $(WORKFLOW).tmp; \
	mv $(WORKFLOW).tmp $(WORKFLOW)

check-workflow: check-deps
	@$(PY) integration_test.py workflow | diff -u $(WORKFLOW) - || \
		{ echo "Run make -C dt-tests/scripts workflow and commit the result" >&2; exit 1; }

test: check-deps
	$(PY) -m unittest discover -s tests -t . -v
