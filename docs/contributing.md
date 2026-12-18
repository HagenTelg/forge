# Contribute to Forge

1. Create a branch from an up-to-date `main`. If you don't have write
   access, fork the repository and work in your fork.
2. Keep the change focused. Run the relevant tests or try the feature
   locally and update any affected documentation.
3. Commit and push your branch. Open a pull request against
   [Forge's `main` branch](https://github.com/HagenTelg/forge/pulls).
   Explain what changed, why and how you tested it.

## Edit the documentation

Edit the Markdown files in `docs/`. Forge uses Sphinx with MyST Markdown.
For a new page, add its filename without `.md` to the `toctree` in
`docs/index.md`. Keep generated files in `docs/_build/` out of your commit.

If you change either `requirements.txt` or `docs/requirements.txt`, run
`python tools/generate_environment.py` from the repository root and commit
the updated environment files. CI checks that they match.

## Preview the documentation

You can build the guide without installing Forge. From the repository
root, choose one setup.

**Conda** users can add the documentation tools to the existing `forge`
environment. Skip the first command if you already
[included the documentation tools](install.md#conda).

```bash
conda env update -n forge -f docs/environment.yml
conda activate forge
```

**venv** users can activate their [Python venv](install.md#python-venv)
and install the documentation tools once.

```bash
python -m pip install -r docs/requirements.txt
```

Build and serve the guide using your active Python environment.

```bash
make -C docs serve PYTHON=python
```

Open [http://127.0.0.1:8080/](http://127.0.0.1:8080/) and check your page
and its links. If that port is busy, append `PORT=18080` to the command
and open [http://127.0.0.1:18080/](http://127.0.0.1:18080/).

After editing, run `make -C docs html PYTHON=python` from the repository
root in a second terminal with the same environment active. Refresh the
browser to see the changes. The build treats warnings as errors.
Stop the server with **Ctrl+C**.
