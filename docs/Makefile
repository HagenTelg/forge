PYTHON ?= $(if $(wildcard ../.venv-docs/bin/python),../.venv-docs/bin/python,python)
SPHINXBUILD ?= $(PYTHON) -m sphinx
BUILDDIR ?= _build/html
PORT ?= 8080

.PHONY: html serve
html:
	$(SPHINXBUILD) -W -n -b html . $(BUILDDIR)

serve: html
	$(PYTHON) -m http.server $(PORT) --bind 127.0.0.1 --directory $(BUILDDIR)
