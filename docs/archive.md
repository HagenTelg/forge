# Connect the archive and run QC services

**One archive connection can serve many stations and instruments.** A socket
is the address of a running service. The archive server owns the files on
disk. Pointing the web app at a directory of NetCDF files won't import them.

| Connection | Who uses it | What it carries |
| --- | --- | --- |
| HTTP and WebSocket, usually `127.0.0.1:8000` in development | Browser ↔ `forge-vis` | Pages, edits, pass requests and plot streams such as `/socket/data/bnd` |
| Archive Unix socket or TCP endpoint | Web app, ingest tools and updaters ↔ `forge-archive-server` | Files, indexes, transactions, locks and change notifications |
| Edited and clean control sockets | Each `forge-archive-…-flush` command ↔ its matching updater | Requests to process pending ranges |
| Archive storage directory | Archive server alone | Persistent measurements, edit directives and passes |

`forge-vis --unix` selects the **web listener**. `forge-archive-server --socket`
selects the **archive listener**. `--control-socket` selects an updater's
control channel. Keep all three paths distinct.

## Choose the backend

The archive and web packages each instantiate Dynaconf. Start services from
their configuration directory, or set `ROOT_PATH_FOR_DYNACONF` to its absolute
path. Use `settings.toml` there. Restart processes after changing it.
Backend selection and several station mappings are evaluated at import time.

Set `[archive]` with `enable_forge = true` for native station data.
Without it, `forge/vis/station/cpd3.py` defaults to the legacy CPD3 backend
(`cpd3_forge_interface`). The stations `wpc` and `mrad` use CPD3 even when
`enable_forge` is true. The NIL demo bypasses both systems.

`Connection.default_connection()` in `forge/archive/client/connection.py`
chooses the first usable **setting** in this order. A connection failure at a
chosen endpoint doesn't cause automatic failover.

1. `archive.url`, for example `unix:///run/forge-archive.socket` or `tcp://archive.example.org:4046`.
2. `archive.server`, a URL, an absolute socket path or a hostname. A bare host uses `archive.port`, default `4046`.
3. `archive.socket`, the Unix socket path.
4. `FORGE_ARCHIVE`, only for callers that permit the environment fallback.
5. `/run/forge-archive.socket`.

```{important}
The visualization server passes `use_environ=False` for native streams,
edit saves, passes and CSV exports. An archive CLI can therefore work while
the web plots are empty. Give **the web process** an explicit `archive.url`
or `archive.socket`. A leftover URL takes priority over a local socket.
```

Some CLI programs also accept explicit `--server-socket` or
`--server-host` and `--server-port` arguments. These bypass the lookup.
Server binding is independent. A URL in a client config does not make the
server listen on TCP.

## Run a private archive locally

For the complete working example, activate the Forge environment at the repo
root and run `python docs/examples/run_qc.py`. It starts the following
components, loads ten synthetic values, and prints the local URL.
Follow [the BND walkthrough](datastream.md) to edit them.

To run the components individually with your own **test** files, start in the
repository root with the environment active. Use a fresh shell without
production Dynaconf overrides. Keep this setup isolated from live data.

```bash
lab=$(mktemp -d)
repo="$PWD"
cp docs/examples/local.toml "$lab/settings.toml"
mkdir "$lab/archive"
cd "$lab"
export ROOT_PATH_FOR_DYNACONF="$PWD"
unset FORGE_ARCHIVE
pwd
```

This is the complete {download}`local configuration <examples/local.toml>`.
All paths in it are relative to the same private working directory.

```{literalinclude} examples/local.toml
:language: toml
```

Use one terminal per long-running command. In each terminal
[activate the same environment](install.md#start-a-new-terminal), change
to the directory printed by `pwd`, and set
`export ROOT_PATH_FOR_DYNACONF="$PWD"`. Check the settings before any write.

```bash
python - <<'PY'
from forge.archive import CONFIGURATION as cfg
from forge.vis.station.cpd3 import use_cpd3
assert not use_cpd3("bnd")
assert not cfg.get("ARCHIVE.URL") and not cfg.get("ARCHIVE.SERVER")
assert cfg.get("ARCHIVE.SOCKET") == "archive.sock"
assert cfg.get("ARCHIVE.STORAGE_DIRECTORY") == "archive"
print("Native BND archive in this directory")
PY
```

| Start in order | Command | Ready when |
| --- | --- | --- |
| 1. Archive | `forge-archive-server` | `test -S archive.sock` succeeds |
| 2. Edited updater | `forge-archive-edited-updater` | `test -S edited.sock` succeeds |
| 3. Clean updater | `forge-archive-clean-updater` | `test -S clean.sock` succeeds |
| 4. Web | `forge-vis --bind 127.0.0.1 --port 8001` | Uvicorn reports startup |

From another shell in that directory, use the following for a **Forge-formatted**
BND file. Substitute your file and UTC dates. The explicit socket limits the
import to the local archive.

```bash
forge-archive-put --server-socket archive.sock --archive raw /path/to/BND-file.nc
forge-archive-instrument-history --server-socket archive.sock bnd 2025-06-01 2025-06-02
forge-archive-edited-flush --station bnd
```

Open [BND Raw](http://127.0.0.1:8001/station/bnd/radiation-raw), set the
time range to your file and choose a view that selects its variables.
The manual setup uses the station definitions in your checkout.
The tutorial launcher additionally applies the R99 example patch in its copy.

The edited updater listens for raw files and saved edits. The clean updater
listens for passes. Each keeps pending work in its own state directory.
Reading a pending range can trigger processing. A flush schedules pending work
and may return before files appear. After passing, run
`forge-archive-clean-flush --station bnd`, then verify Clean.
Stop the web app and both updaters before the archive with **Ctrl+C**.
Restart from the same directory to reuse your data and state.

### Use a local web client with an existing archive

For authorized read testing against a shared **test** archive, run only
`forge-vis` on the laptop. Use a separate working directory with a new
`settings.toml`. Replace the example URL with the approved address reachable
from your network. The archive server and updaters stay on their usual hosts.

```toml
[archive]
enable_forge = true
url = "tcp://archive-test.example.org:4046"

[[authentication.static]]
ip = "127.0.0.1"
station = "bnd"
mode = "radiation-*"
write = false
```

Start `forge-vis --bind 127.0.0.1 --port 8001` from that directory and
choose a time with known data. The read-only rule limits this web client.
It does not restrict archive CLI commands. For edits and imports use the
private archive above.

## Operate the NOAA processing deployment

The companion [forge-scripts checkout](https://github.com/HagenTelg/forge-scripts/tree/7a31c50a80d5583e1f7b7df15fd5fa25e1030589)
at revision `7a31c50` describes these roles. The actual service configuration,
archive filesystem and public reverse proxy are outside this repository.
Confirm the installed units
and current endpoint on the hosts before making changes.

| Role | Evidence in the companion project |
| --- | --- |
| Processing host | `update_forge_core` and `systemd/install.py` check for user `aerosol` on `aeroproc`. Services belong to the **user** systemd manager. |
| Archive endpoint | `systemd/env.sh` sets `FORGE_ARCHIVE=tcp://aerodb-e.cmdl.noaa.gov:4046`. A higher-priority setting in the service configuration can override it. |
| Service directories | Under `/aer/prg/forge/` the code is in `core`, the companion project in `scripts`, the Python environment in `forge-env` and the Dynaconf root in `service-config`. The updater units run from `/`. |
| Web application | The hosted entry point is [GML Data View](https://gml.noaa.gov/aero/dataview/). The processing units do not establish which host runs `forge-vis`. |

### Check an existing installation first

In the service account's login session on the processing host, inspect the
effective units and test a read for a known station and date. Use the
installed environment file after checking that it is the expected one.

```bash
hostname -s
id -un
cd /aer/prg/forge
(
  set -a
  . ./scripts/systemd/env.sh
  set +a
  ./forge-env/bin/forge-archive-instrument-history bnd 2025-06-01 2025-06-02
)
systemctl --user cat forge-archive-update-edited.service forge-archive-update-clean.service
systemctl --user status forge-archive-update-edited.service forge-archive-update-clean.service
systemctl --user list-timers 'forge-archive-flush-*'
journalctl --user -u forge-archive-update-edited.service -u forge-archive-update-clean.service -n 50
```

An empty history on a quiet date can still mean a successful connection.
A refused connection or protocol error needs investigation. These are
clients of an existing remote archive. Do not launch a second archive server
or point test updaters at that archive.

### Provision or repair processing on aeroproc

1. As the deployment owner, place the approved core and companion revisions
   in their expected directories. Create the Python environment if absent,
   install the service dependencies and the release from `core`. The companion
   requirements include `systemd-python` for `--systemd` and site-specific
   dependencies. Use the host's provisioned development libraries and package
   sources. The installed systemd units use absolute paths under
   `/aer/prg/forge/forge-env/bin`. Activating a local Conda environment in
   your shell does not change the interpreter those units run.

   ```bash
   cd /aer/prg/forge
   test -x forge-env/bin/python || python -m venv forge-env
   forge-env/bin/python -m pip install -r scripts/requirements.txt
   forge-env/bin/python -m pip install ./core
   forge-env/bin/python -m pip check
   ```

2. Restore the site's managed `service-config` files, including any dashboard
   database needed by the units' `--dashboard` options. Verify the archive
   endpoint against the read check above. Give the service account write
   access to `state/archive/edited` and `state/archive/clean`, and ensure its
   user manager has a runtime directory and runs after logout.
3. Review the unit files and overrides against the installed versions.
   `/aer/prg/forge/scripts/systemd/install.py` replaces matching user units
   and drop-ins under `/home/aer/aerosol/.config/systemd/user` and enables
   **all** units with an Install section. Use it only for an approved full
   deployment. For an existing installation with the units already in place,
   the relevant subset is

   ```bash
   systemctl --user daemon-reload
   systemctl --user enable --now forge-archive-update-edited.service forge-archive-update-clean.service
   systemctl --user enable --now forge-archive-flush-edited.timer forge-archive-flush-clean.timer
   ```

4. Repeat the status and log checks. The units override the control sockets.
   For a targeted flush after an authorized update, use the **runtime** paths.
   Run the clean command only after the data has been reviewed and passed.

   ```bash
   /aer/prg/forge/forge-env/bin/forge-archive-edited-flush \
     --control-socket "$XDG_RUNTIME_DIR/forge-archive-edited.socket" --station bnd
   /aer/prg/forge/forge-env/bin/forge-archive-clean-flush \
     --control-socket "$XDG_RUNTIME_DIR/forge-archive-clean.socket" --station bnd
   ```

The companion release helper `update_forge_core` stops processing, forcibly
checks out `origin/main`, installs a non-editable copy and restarts processing
when an update is needed. An experimental branch or uncommitted edits on
`aeroproc` will not survive that workflow. Deploy approved changes to the web
installation as well as to any host that runs the affected processing code.

### Configure the web host

Use the site-managed settings and secrets. This minimal example illustrates
the connection and authentication keys. Substitute the approved public
hostname, database URI and external URL. Keep the existing production user
database. The SQLite path below is a single-host example.

```toml
[archive]
enable_forge = true
url = "tcp://aerodb-e.cmdl.noaa.gov:4046"

[authentication]
trusted_hosts = ["gml.noaa.gov"]
database = "sqlite:////var/lib/forge/access.sqlite"

[authentication.request]
url = "https://gml.noaa.gov/aero/dataview/auth/confirm"
```

Set a stable, random `session.secret` shared by all workers in protected
configuration. Configure the site's login provider and mail delivery for
access confirmations. Never carry the tutorial's static write rule behind a
proxy. Forge checks the client IP presented to it, which can be the proxy's.

Run `forge-vis --bind 127.0.0.1 --port 8000` under a service manager on the
web host with its own Dynaconf root. A same-host proxy can alternatively
connect to `forge-vis --unix /run/forge/vis.sock`. Configure the proxy for
HTTPS, the deployed path prefix, the external Host and WebSocket upgrades
under `/socket/`. Confirm generated links and the WebSocket origin match the
external URL. Test with an authorized account.

Use `forge-vis-access list` from the same configuration to find the user ID.
For example, after approval, grant a reviewer read access to Raw and Clean
and write access to Editing. These commands initiate confirmation emails
by default. Replace the example ID with the verified account.

```bash
forge-vis-access grant --user 123 --read-only bnd radiation-raw radiation-clean
forge-vis-access grant --user 123 bnd radiation-editing
```

### If you operate the archive host

For a **new** deployment, provision an existing, writable persistent directory
(`archive.storage_directory`, default `/var/lib/forge/archive`). Back it up
and keep the storage lock enabled. Run one `forge-archive-server` per root.
The local listener defaults to `/run/forge-archive.socket`. For a separate
trusted host, `forge-archive-server --tcp 4046` binds a TCP listener.
The implementation in `forge/service.py` does not restrict that listener
to loopback. Limit network access to approved clients. The archive protocol
is separate from the authenticated browser interface. Verify the live
archive host's paths and service manager with its operator.

## Diagnose missing data

| Symptom | Check |
| --- | --- |
| `No such file` or connection refused | Check the effective endpoint, socket owner, directory permissions and listening process. A leftover socket file can exist after shutdown. |
| CLI works, web fails | Check `archive.enable_forge`, the web process's Dynaconf root and an explicit web endpoint. Check the client's station and mode grants. |
| Raw appears, Editing does not | Verify the edited updater, its control socket and `state` directory. Flush pending work and check its logs. |
| A saved edit has no effect in Clean | Verify Edited first. Review and pass again, then flush the clean updater and check the station's profile filter. |
| No realtime, acquisition or export helper | Those use separate services. Historical QC needs none of them. Leave `export.socket` unset for in-process exports. |

For station routing, variable identity and the edit archive, see
[the datastream guide](datastream.md).
