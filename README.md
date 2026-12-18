# Forge Data System

Forge is NOAA GML's successor to CPD3 and CPX3. It collects and processes
station measurements and provides a web application for plotting, editing
and quality control. The [hosted application](https://gml.noaa.gov/aero/dataview/)
requires approval to access station data. The
[public example](https://gml.noaa.gov/aero/dataview/station/nil/example-basic)
uses generated measurements.

## Guides

- [Install on macOS or Linux and test the web server](docs/install.md)
- [Connect to the archive, run local services and configure the NOAA deployment](docs/archive.md)
- [Add a datastream to an existing station, plot it and save QC edits](docs/datastream.md)
- [Contribute to Forge and preview documentation changes](docs/contributing.md)

## Quick start

Use **Python 3.12 or newer** for the full walkthrough. From the repository
root, choose one of the following setups.

**Conda** installs the runtime dependencies from conda-forge, with three
pip fallbacks. Use `--no-deps` to install Forge without changing those packages.

```bash
conda env create -f environment.yml
conda activate forge-dev
python -m pip install --no-deps -e .
python -m pip check
```

To include the documentation tools in this environment, see the
[Conda setup options](docs/install.md#conda) before creating it.

**venv** uses your installed Python.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e .
```

With either environment active, launch the demo.

```bash
demo=$(mktemp -d)
cp forge/vis/example-settings.toml "$demo/settings.toml"
printf '\n[server]\noffline = true\n' >> "$demo/settings.toml"
(cd "$demo" && forge-vis --bind 127.0.0.1 --port 8000)
```

Open [the local demo](http://127.0.0.1:8000/station/nil/example-basic).
It needs no archive. Stop it with **Ctrl+C**.

For an end-to-end test with a disposable archive, keep the environment
active and run `python docs/examples/run_qc.py`. Open the printed URL
and follow the [BND walkthrough](docs/datastream.md). It uses synthetic
data and a temporary copy of the committed station code. The runnable
example includes the [archive settings](docs/examples/local.toml),
[NetCDF generator](docs/examples/make_r99.py) and
[station changes](docs/examples/bnd-r99.patch).

## Build the documentation

The [guide](docs/index.md) uses Sphinx, MyST Markdown and Furo.
[Set up the documentation tools](docs/contributing.md#preview-the-documentation)
with Conda or a venv, then run this from the repository root.

```bash
make -C docs html PYTHON=python
```

Open `docs/_build/html/index.html` or run `make -C docs serve PYTHON=python`
and visit [the documentation site](http://127.0.0.1:8080/). Rebuild after
changes. If you keep a separate `.venv-docs` with Sphinx installed, omit
`PYTHON=python` to use it.

For instrument driver development, see the
[acquisition instrument notes](forge/acquisition/instrument/README.md).
