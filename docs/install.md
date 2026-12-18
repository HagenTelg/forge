# Install Forge on macOS or Linux

Use **Python 3.12 or newer** for the full walkthrough. Both the QC example
launcher and the documentation builder require that minimum. Forge itself
declares a lower minimum in `setup.py`. The steps below assume Python, Git
and a browser are already available.

## Open the checkout

If you have the code, change to the directory containing `setup.py` and
`environment.yml`. To start from the default branch (`main`), run

```bash
git clone https://github.com/HagenTelg/forge.git
cd forge
```

## Choose one environment

Both options install Forge in editable mode, so Python loads Forge
directly from your checkout.

### Conda

The environment file installs Python and most runtime dependencies from
conda-forge, including NumPy, Numba, netCDF4 and Uvicorn's standard extras.
Conda then uses pip for three packages unavailable on that channel
(`asgi-ratelimit`, `aredis` and `crc`).

From the repository root, create the environment and install Forge.

```bash
conda env create -n forge -f environment.yml
conda activate forge
python -m pip install --no-deps -e .
```

The editable install links your checkout to `forge` (change to differenent environment name if you don't like it) and makes commands
like `forge-vis` available. Use `--no-deps` here because the environment
already provides all dependencies. In a new terminal, just run
`conda activate forge`.

**To include the documentation tools**, replace the first command above
with the following, then run the same activation and installation commands.

```bash
conda create -n forge -f environment.yml -f docs/environment.yml
```

If your version of Conda can't combine two environment files, create the
`forge` environment first, then [add the documentation tools](contributing.md#preview-the-documentation).

**Switching from a pip-based Conda environment?** Create a fresh environment
under a different name. Do the same when requirements change. For example,
use `conda env create -n forge-new -f environment.yml`, activate it with
`conda activate forge-new` and run the same editable installation command.
This keeps your existing environment available while you test the new one.

### Python venv

From the repository root, use the following commands. If your shell calls
Python `python3`, use that name for the first command.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e .
```

## Check the installation

With your chosen environment active, run

```bash
python --version
command -v forge-vis
python -m pip check
forge-vis --help
```

The command path should point into the active environment. Expect pip to
report no broken requirements and Forge to print its server options.
`setup.py` reads `requirements.txt` and registers the `forge-*` commands.
Installing the requirements alone omits these commands.

### Start a new terminal

Activate the same environment in each terminal before running a Forge
command. For example, when running several [archive services](archive.md),
activate the environment first, then change to the shared settings directory.

| Environment | Activate | Leave |
| --- | --- | --- |
| Conda | `conda activate forge` (or your existing name) | `conda deactivate` |
| venv | `source .venv/bin/activate` from the checkout | `deactivate` |

For a single command without activating Conda in the current shell, use
`conda run -n forge forge-vis --help`.

## Run a quick plot test

Start at the repository root. Use a fresh working directory so an existing
`settings.toml` and any local credentials stay untouched. The example grants
loopback clients access to station `nil` and modes matching `example-*`.
Offline mode uses the bundled browser assets.

```bash
demo=$(mktemp -d)
cp forge/vis/example-settings.toml "$demo/settings.toml"
printf '\n[server]\noffline = true\n' >> "$demo/settings.toml"
(cd "$demo" && forge-vis --bind 127.0.0.1 --port 8000)
```

Wait for Uvicorn to report startup. Open
[http://127.0.0.1:8000/](http://127.0.0.1:8000/). With the example settings,
Forge opens the [basic demo](http://127.0.0.1:8000/station/nil/example-basic)
without a login. Select **Second View** to see another generated time series.
You can also open
[Example Editing](http://127.0.0.1:8000/station/nil/example-editing)
to explore the controls.

In another terminal, verify that the web server is serving the intended mode.

```bash
curl -fsS http://127.0.0.1:8000/station/nil/example-basic | grep 'First View'
```

This checks HTML. The plotted lines also exercise the data WebSocket at
`/socket/data/nil`. Stop the server with **Ctrl+C**. The subshell returns
you to the checkout.

```{note}
The demo needs no archive or user database. `forge/vis/data/example.py`
generates its data. The example branches in `forge/vis/editing/save.py` and
`datapass.py` simulate saving and passing. To see a real saved directive,
run the [local QC exercise](datastream.md).
```

## Build the guide locally

See [preview the documentation](contributing.md#preview-the-documentation)
for the Conda and venv options.

## If the test fails

| Symptom | What to check |
| --- | --- |
| Conda asks about channels outside the environment file | Check `conda config --show channels default_channels`. Some installations also check their configured defaults. The recipe uses conda-forge and PyPI. |
| `forge-vis` is missing or imports the wrong code | Run `command -v forge-vis` and `python -c 'import forge; print(forge.__file__)'`. Check the active environment and editable install. |
| A package fails to build in a venv | Verify the interpreter with `python -V`, upgrade pip and check the compiler. Source builds can require additional system libraries. The Conda setup provides compiled packages for NumPy, Numba and netCDF4. |
| Port in use | Use `--port 8002` and change the URL to match. |
| `Invalid authentication` at `/station/nil` | Open the [basic demo directly](http://127.0.0.1:8000/station/nil/example-basic). Older servers can miss the example modes when choosing a default. Restart `forge-vis` after updating the checkout. |
| Login prompt or HTTP 403 at the direct demo URL | Use the exact loopback URL. Check the working directory, static access rule and any Dynaconf overrides. |
| Page loads without traces | Inspect the browser network panel for failed scripts and the WebSocket upgrade. Try `forge-vis --debug` from the same demo directory on loopback. |

For station data, continue with [the archive and service guide](archive.md).
