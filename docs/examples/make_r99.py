"""Create ten synthetic one-minute measurements for a disposable BND archive."""
from datetime import datetime, timezone
from math import nan

import numpy as np
from netCDF4 import Dataset

from forge.data.structure import instrument_timeseries
from forge.data.structure.history import append_history
from forge.data.structure.timeseries import time_coordinate, variable_coordinates
from forge.data.structure.variable import variable_downwelling_global_radiation

start = datetime(2025, 6, 1, 18, tzinfo=timezone.utc).timestamp()
values = [700, 710, 720, 730, 1500, 1500, 760, 770, 780, 790]
interval = 60  # seconds

with Dataset("BND-R99_s20250601.nc", "w", clobber=False) as root:
    instrument_timeseries(root, "bnd", "R99", start, start + len(values) * interval,
                          interval, tags={"radiation", "secondary"})
    append_history(root, "Synthetic R99 exercise, never publish")
    group = root.createGroup("data")
    times = time_coordinate(group)
    times[:] = (int(start) + np.arange(len(values)) * interval) * 1000

    flux = group.createVariable("downwelling_global", "f8", ("time",), fill_value=nan)
    variable_coordinates(group, flux)
    variable_downwelling_global_radiation(flux)
    flux.variable_id = "Rdg"
    flux.cell_methods = "time: mean"
    flux.coverage_content_type = "physicalMeasurement"
    flux[:] = values
