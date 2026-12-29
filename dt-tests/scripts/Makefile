PYTHON ?= python3
VENV := .venv
PY := $(VENV)/bin/python

.PHONY: help check-python install check-deps check test

help:
	@echo "check-python   Verify Python 3.10+"
	@echo "install        Create .venv and install requirements"
	@echo "check-deps     Verify installed packages"
	@echo "check          Validate the environment and all suites"
	@echo "test           Run Python unit tests"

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
	@$(PY) -c 'import dotenv, jinja2, psutil, yaml; print("Jinja2", jinja2.__version__, "PyYAML", yaml.__version__, "psutil", psutil.__version__)'
	@$(PY) -m pip check

check: check-deps
	$(PY) integration_test.py validate

test: check-deps
	$(PY) -m unittest discover -s tests -t . -v
