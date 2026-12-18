# Forge Data System

Forge collects station measurements, displays them in a browser and records
quality control (QC) decisions. The archive keeps the observations, reviewers'
edits and approved data separately.

```{toctree}
:maxdepth: 2
:hidden:

install
archive
datastream
contributing
```

## Start here

| I want to… | Start with |
| --- | --- |
| See a plot without connecting to a data server | [Install Forge and run the demo](install.md) |
| Connect a client, operate the server or test with local data | [Configure the archive and services](archive.md) |
| Bring a new instrument through review and approval | [Add a datastream to BND](datastream.md) |
| Propose a change or preview the documentation locally | [Contribute to Forge](contributing.md) |

## What happens to a measurement?

**Raw** holds the measurements as ingested. When you save an edit, Forge records
a directive such as “invalidate these two minutes for this instrument”.
The edited updater applies the directives and station processing to produce
**Edited**. A reviewer then **passes** the data for a profile, such as Radiation.
The clean updater uses the pass record to populate **Clean**.

![The BND example shows a two-minute spike in Raw and a gap in Edited for the same interval.](images/compare-r99.png)

Try this with synthetic measurements after [installation](install.md).
From the checkout with the Forge environment active, run

```bash
python docs/examples/run_qc.py
```

Open the printed address and follow the [BND walkthrough](datastream.md).
The example uses a private copy of the code and a temporary archive.
It needs no access to NOAA data.
