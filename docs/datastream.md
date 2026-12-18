# Add a datastream to BND

Add a second pyranometer to the **Radiation** profile at Bondville (`bnd`).
The example uses the invented instrument ID `R99` and ten synthetic
one-minute values of downwelling global irradiance. A maintenance pulse
affects two samples. The goal is to keep the original measurements,
record why those samples are invalid and approve the corrected series.

## Run the example without changing your checkout

After [installing Forge](install.md), start in the Git checkout with your
Conda environment or venv active.

```bash
python docs/examples/run_qc.py
```

The launcher extracts the committed `forge/` tree from `HEAD`, applies the
{download}`BND station patch <examples/bnd-r99.patch>` there, starts a private
archive and two updaters, imports the sample and runs the web server. It
doesn't use your uncommitted changes or your normal service settings.
Keep the terminal running. Use `--port 8002` if 8001 is busy. Use `--keep`
to retain the temporary directory, data and edits after **Ctrl+C**.

1. Open the URL printed after **Local QC directory**, or open
   [R99 comparison on port 8001](http://127.0.0.1:8001/station/bnd/radiation-editing?view=radiation-editing-r99&start=1748800800000&end=1748801400000).
   Wait for both Raw and Edited to show **1500 W/m²** at 18:04 and 18:05 UTC.
2. Click the time range at the top. Confirm **2025-06-01 18:00:00** to
   **2025-06-01 18:10:00** and click **Apply** even if it already looks
   right. This saves the window for the separate edit dialog. A URL query
   alone sets the plot's initial window.
3. In a second terminal, [activate the same environment](install.md#start-a-new-terminal)
   and use the printed `cd` command. Use this terminal for all commands in
   the walkthrough. Verify the local sockets and the instrument history.

```bash
# After changing to the printed directory
export ROOT_PATH_FOR_DYNACONF="$PWD"
unset FORGE_ARCHIVE
ls -l archive.sock edited.sock clean.sock
forge-archive-instrument-history --server-socket archive.sock bnd 2025-06-01 2025-06-02
```

Expect an entry for `R99` on June 1. The standard BND Shortwave view
deliberately excludes secondary instruments. Choose **R99 comparison**.

## Record questionable measurements

Choose the action based on what happened.

| Situation | Action | Result |
| --- | --- | --- |
| Instrument failure or test pulse | **Invalidate**, choose the affected variable | Replaces selected values with missing values in Edited. Raw retains the originals. |
| A real measurement during conditions unrepresentative of the profile | **Contaminate** | Retains measurements and sets a `data_contamination_mentor_edit` bit in `system_flags` on eligible data in the profile. This can affect other instruments too. |
| An exceptional event such as wildfire, dust or a volcanic plume | **Abnormal Data** | Records an episode flag. It does not invalidate the selected time range. |

For the two test pulses, use **Invalidate**.

1. In **Radiation → Editing**, use the upper-right menu to open
   **Edit directives**. Allow the popup. Select **Add**.
2. Enter Start `2025-06-01 18:04:00` and End `2025-06-01 18:06:00`.
   Check the parsed UTC times. The end is exclusive, so 18:06 stays valid.
3. Enter the reason, for example “R99 test pulse during maintenance”, and
   verify your initials. Choose **Action → Invalidate**. Click the
   **Rdg_R99** row so it is highlighted and appears in the selection summary.
   Leave **Condition** at **None** for this unconditional edit.
4. Click **Ok**. This saves the directive immediately. Select the saved row
   to highlight its range on the plots.

![The edit dialog with Invalidate, the two UTC bounds and only Rdg_R99 selected.](images/edit-r99.png)

In the second terminal, request the pending update and download a copy of
the saved directives. Use a new output filename if you want to keep an
earlier audit copy.

```bash
forge-archive-edited-flush --control-socket edited.sock --station bnd
forge-processing-edits-read --output audit.nc bnd 2025-06-01 2025-06-02
python - <<'PY'
from netCDF4 import Dataset
with Dataset("audit.nc") as root:
    edits = root.groups["edits"]
    for key in ("start_time", "end_time", "author", "comment", "action_parameters",
                "deleted", "history"):
        print(key, edits[key][:])
PY
```

Expect one edit with `instrument_id` **R99** and `variable_id` **Rdg**.
Refresh the plot after processing. Raw still shows the spike. Edited has
a gap for two minutes and resumes at **760 W/m²** at 18:06.

![Raw and Edited plots with the selected two-minute interval highlighted.](images/compare-r99.png)

To correct a directive, select it and choose **Modify**. **Remove** toggles
its deleted state. Enable **Show deleted edits** to find a removed row.
Inspect **History** to see changes. Recheck Edited after each change.

### Keep values and flag a period instead

For a separate test in this disposable archive, add **Contaminate** from
18:07 to 18:09 UTC with a reason. The Edited values 770 and 780 should remain.
The `radiation-editing-contamination` record reports that interval for the
plot overlay. Remove that directive before continuing if you want only the
pulse correction.

```{warning}
Contamination and invalidation have different effects on averages. Check
`forge/processing/station/default/contamination.py` and any station override.
The default radiation filter matches `optical_depth` or
units spelled `W/m2`. The irradiance helper emits `W m-2`. This example
does **not** rely on contamination to exclude irradiance from an average.
Test the intended policy on the actual output.
```

## Approve the reviewed data and verify Clean

**Saving an edit and passing data are separate operations.** Passing applies
to eligible files in the station profile. In
`forge/processing/clean/filter.py`, an overlapping pass can admit an entire
daily instrument file. Review the full affected UTC day and all included
instruments before passing real data. At BND this can include meteorology.

For this isolated example the ten values are all the data for the day.

1. In the plot window's **Editing** mode, open **Pass data**. Set Start to
   `2025-06-01 00:00:00` and End to `2025-06-02 00:00:00`. Add a review
   comment and click **Ok**. Check **Show Passed**.
2. In the second terminal, request clean processing.

   ```bash
   forge-archive-clean-flush --control-socket clean.sock --station bnd
   ```

3. Once the updater has finished, open
   [Clean → R99 comparison](http://127.0.0.1:8001/station/bnd/radiation-clean?view=radiation-clean-r99&start=1748800800000&end=1748801400000).
   Refresh if the very first read preceded index creation. The same two
   values should be missing. The remaining eight should match Raw.

You can also pass from the CLI in this private archive. Skip these commands
if you already passed in the browser. The CLI defaults to the aerosol
profile, so specify radiation explicitly.

```bash
test -S archive.sock && test -S clean.sock && \
  DYNACONF_ARCHIVE__URL="unix://$PWD/archive.sock" \
  forge-pass --profile radiation --comment "Reviewed R99 test" bnd 2025-06-01 2025-06-02
forge-archive-clean-flush --control-socket clean.sock --station bnd
```

For a numerical check, download the two ZIP files from the running example.
The CSV inside each has a column named `Rdg_R99`. The Radiation modes use
the Editing template, which lacks the usual **Export data** menu entry.
These links call the registered export directly.

- [Raw CSV in a ZIP file](http://127.0.0.1:8001/export/bnd/radiation-raw?key=r99&start=1748800800000&end=1748801400000) contains 1500 at 18:04 and 18:05.
- [Clean CSV in a ZIP file](http://127.0.0.1:8001/export/bnd/radiation-clean?key=r99&start=1748800800000&end=1748801400000) has empty fields at those times.

Exports may be cached. For a repeat check after changing an edit, use a
fresh time range or wait for cache expiry. If you later modify an edit,
recheck Edited and **pass again**. The clean updater listens for pass
notifications and compares pass times before replacing an existing file.

### Where the records live

These paths are relative to the archive's storage directory. Use the web
app or archive clients to change data. Direct filesystem writes bypass
the archive's transactions, indexes and notifications.

| Archive path for the example | Contents |
| --- | --- |
| `data/bnd/raw/2025/BND-R99_s20250601.nc` | Original instrument measurements for the UTC day |
| `edits/bnd/BND-EDITS_s20250101.nc` | Yearly `edits` group with bounds in epoch milliseconds, profile, action, condition, parameters, ID, author, comment, modified time, deletion state and history |
| `data/bnd/edited/2025/BND-R99_s20250601.nc` | Recomputed values after directives and station processing |
| `passed/bnd/BND-PASSED_s20250101.nc` | Pass ranges, profile, pass time, comment and provenance |
| `data/bnd/clean/2025/BND-R99_s20250601.nc` | Accepted file with `data_pass_time` |

An open-ended edit goes into `BND-EDITS_UNBOUNDED.nc`. A bounded edit
spanning years is written to each intersecting year. See
`forge/archive/client/__init__.py` for path construction and
`forge/vis/editing/archive.py` for the save transaction.

## Implement the stream at an existing station

The launcher already did the following in its copy. To inspect the actual
code changes from your repository root, use

```bash
git apply --stat docs/examples/bnd-r99.patch
git apply --check docs/examples/bnd-r99.patch
```

To work on the example manually in a separate development checkout, run
`git apply docs/examples/bnd-r99.patch` there and follow the
[manual archive setup](archive.md#run-a-private-archive-locally).
Do not deploy the synthetic data. Adapt the instrument identifier, input
reader, dates, tags and units to the real instrument first.

### 1. Turn source measurements into a Forge file

Check the station in `forge/const.py` and inspect its instrument history.
Reserve an unused, stable ID. `ArchivePut` requires an uppercase letter
followed by uppercase letters or digits and reserves `LOG`. The instrument
ID identifies the stream, while the instrument type and serial number
describe hardware. A station already in `STATIONS` needs no new station code.

The complete {download}`sample generator <examples/make_r99.py>` is below.
For a real converter, replace the synthetic time and value arrays with
ordered UTC measurement starts and calibrated observations. Preserve gaps
and source flags. Record instrument type and model/serial metadata when
available. Use seconds for the file bounds and interval, **milliseconds**
for the `time` coordinate. End coverage just after the last sample interval.

```{literalinclude} examples/make_r99.py
:language: python
```

`instrument_timeseries` sets station metadata, coverage, `instrument_id`
and `forge_tags`. The group holds data on a leading `time` dimension.
The NetCDF name `downwelling_global`, variable ID `Rdg`, display label
`Rdg_R99` and plotted field `flux` serve different purposes. A variable
with only a NetCDF name can be plotted by name yet fail to appear in the
editor, which looks for `variable_id`.

For multichannel data, give channels distinct IDs or supply a real
`wavelength` coordinate and select the intended channel. Check both the
plot selection and the choices offered by the editor. An array index on a
plot does not automatically constrain an edit.

### 2. Ingest through the archive

In a private working directory with the manual services running, set
`repo` to the absolute checkout path. Run these commands only for a fresh
example. The launcher has already imported its sample.

```bash
python "$repo/docs/examples/make_r99.py"
forge-archive-put --server-socket archive.sock --archive raw BND-R99_s20250601.nc
forge-archive-edited-flush --control-socket edited.sock --station bnd
```

`forge/archive/client/put.py` reads the file metadata, merges data into UTC
day files, maintains the yearly `_index.json` and raw `_history.json`, and
notifies subscribers. Reusing an ID and time range can overlay existing
samples. Check input units, timestamps, duplicate handling and missing
values before any backfill.

For an ongoing feed, schedule the converter and raw import for each new or
corrected source file. In the companion `forge-scripts` project, follow
`systemd/run-hourly@bnd.service.d/radiation_scaled.conf` →
`ingest/radiation_scaled` → `convert/radiation_scaled` for an existing
example. That importer expects its own input layout and instrument IDs.
A new format needs its own reader and file discovery rule. Track successes
only after import, report failures and test replay of a corrected file.

### 3. Register the data, plots and menus

`forge/vis/station/lookup.py` looks up each module and function at the site,
falling back to `default` when missing. Start with the station's existing
mappings. The patch changes only `forge/vis/station/bnd/`.

| File | What the example adds |
| --- | --- |
| `data.py` | In the native `else` branch after `data_records.update(radiation_data)`, add a field called `flux` selected by ID and tags. |
| `view.py` | Construct a `TimeSeries`, graphs, W/m² axes and traces. Editing shows Raw and Edited on separate graphs. Each graph uses that stage's contamination record. |
| `mode.py` | Insert a `ViewList.Entry` into each detached Radiation mode. Preserve the existing `Editing` modes so review controls remain available. |
| `export.py` | Preserve the other profiles and the CPD3 fallback. Register a station-specific `ExportCSV` for Raw and Clean. |

The names must agree across those files. Here is the native record mapping.

```python
for stage in ("raw", "editing", "clean"):
    data_records[f"radiation-{stage}-r99"] = DataRecord({
        "flux": [Selection(instrument_id="R99", variable_id="Rdg",
                           require_tags={"radiation", "secondary"})],
    })
```

Use `radiation-editing-r99` for the Editing menu and view. Its two traces
read `radiation-raw-r99` and `radiation-editing-r99`, both with
`data_field = "flux"`. The second name component determines the archive.
`Record.to_archive()` in `forge/vis/data/archive.py` maps **editing** to
**edited**. The first two components also determine mode permissions.
A viewer comparing both needs both grants.

The `secondary` tag keeps R99 out of the existing primary shortwave
selection. The new selector explicitly requires it. Here is the plotting
code added to `view.py` after importing
`TimeSeries` from `forge.vis.view.timeseries`.

```{literalinclude} examples/bnd-r99.patch
:language: diff
:start-at: +def comparison
:end-at: +station_views["radiation-clean-r99"]
```

Download the
{download}`complete, applicable diff <examples/bnd-r99.patch>` to see all
four files together.

### 4. Check editing, profile rules and downstream products

- **Edit discovery.** The default `editing.py` routes native selections to
  `forge/vis/editing/archive.py`. The editor scans the raw index and
  matching files, filters by profile, skips state groups and excludes
  reserved variables such as `time` and `system_flags`. No new edit
  endpoint is needed for R99. Use a write grant on `radiation-editing`.
- **Station processing.** `forge/processing/editing/run.py` applies the
  directives to working copies before invoking the station's
  `editing.run(data)`. BND's current processing needs no special correction
  for this example. Add instrument-specific corrections or derived quantities
  there only if needed. Verify they preserve invalidated values.
- **Pass eligibility.** `forge/processing/station/bnd/clean.py` accepts
  radiation-tagged R99 through the Radiation profile. BND also accepts
  `met` for Radiation and Aerosol. Inspect the site's own `clean.py`
  before changing the default. Check that another profile cannot
  accidentally pass the new stream.
- **Products.** If required, the `avgh`, `avgd` and `avgm` updaters
  produce successive averages. Verify their flags and statistics separately.
  BND's Radiation menu exposes Raw, Editing and Clean. Realtime displays,
  network submissions and publication formats have separate mappings.
  They are outside this historical QC example.

With an editable installation, you can change station code without
reinstalling Forge. Running services keep the code they already loaded.
For example, if you change a plot in `view.py` while `forge-vis` is running,
restart `forge-vis` and refresh the browser. If you change export definitions,
restart the separate export controller if you use one. For processing
changes, restart the affected updaters.

Test a fresh import, a targeted edit, a pass and a correction followed by a
new pass. Confirm that existing BND traces and other instruments stay
unchanged before rolling out the feed.
