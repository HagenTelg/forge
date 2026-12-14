#!/usr/bin/env python3
from math import nan
import numpy as np
from forge.processing.context import AvailableData
from forge.processing.corrections.filter_absorption import azumi_filter
from forge.processing.corrections.filter_absorption import spot_area_adjustment
from forge.processing.station.default.editing import standard_absorption_corrections, standard_scattering_corrections, \
    standard_intensives, standard_meteorological, standard_stp_corrections


def absorption_corrections(data: AvailableData) -> None:
    for absorption in data.select_instrument((
            {"instrument": "bmitap"},
            {"instrument": "clap"},
    ), start="2025-02-07"):
        azumi_filter(absorption)

    # Adjust CLAP spot areas for the actual instruments

    # CLAP 10.023, used spot areas for 10.005
    for absorption in data.select_instrument((
            {"instrument": "clap"},
    ), start="2025-07-30T15:30Z", end="2025-08-27T15:45Z"):
        spot_area_adjustment(
            absorption,
            [18.6, 18.39, 18.64, 18.32, 18.17, 19.02, 18.72, 18.52],  # 10.005
            [19.87, 20.07, 19.79, 19.91, 19.96, 19.84, 19.76, 19.7],  # 10.023
        )

    # CLAP 10.037, used spot areas for 10.005
    for absorption in data.select_instrument((
            {"instrument": "clap"},
    ), start="2025-08-27T15:45Z", end="2025-11-06T13:30Z"):  # 10.023->10.037,
        spot_area_adjustment(
            absorption,
            [18.6, 18.39, 18.64, 18.32, 18.17, 19.02, 18.72, 18.52],  # 10.005
            [18.73, 18.85, 19.06, 18.99, 19.16, 19.14, 19.46, 19.39],  # 10.037
        )

    # CLAP 10.005, used spot areas for 10.005
    #    ), start="2025-11-06T13:30Z", end="2026-11-10T16:12Z"): ,

    # CLAP 10.023, used spot areas for 10.005
    for absorption in data.select_instrument((
            {"instrument": "clap"},
    ), start="2026-11-10T16:12Z", end="2026-11-19T21:28Z"):  # 10.005->10.023,
        spot_area_adjustment(
            absorption,
            [18.6, 18.39, 18.64, 18.32, 18.17, 19.02, 18.72, 18.52],  # 10.005
            [27.15, 26.97, 26.88, 26.6, 26.15, 25.06, 25.88, 27.29],  # 10.023
        )

    # CLAP 10.023, used spot areas for 10.023
    #    ), start="2026-11-19T21:28Z", end="", 10.023, 10.023, flow and spot calibrations changed

    standard_absorption_corrections(data)


def run(data: AvailableData) -> None:
    # Various configuration errors and testing have resulted in non-size selected neph data.  Just remove it
    # all to make EBAS happy.
    for aerosol in data.select_instrument((
            {"instrument_id": "S11"},
            {"instrument_id": "A11"},
    ), start="2017-01-01", end="2021-01-01"):
        for var, cut_size in aerosol.select_variable((
                {"variable_name": "scattering_coefficient"},
                {"standard_name": "volume_scattering_coefficient_in_air_due_to_dried_aerosol_particles"},
                {"variable_name": "backscattering_coefficient"},
                {"standard_name": "volume_backwards_scattering_coefficient_in_air_due_to_dried_aerosol_particles"},
                {"variable_name": "light_absorption"},
                {"standard_name": "volume_absorption_coefficient_in_air_due_to_dried_aerosol_particles"},
                {"variable_name": "sample_temperature"},
                {"variable_name": "sample_pressure"},
                {"variable_name": "sample_humidity"},
                {"variable_name": "transmittance"},
        ), {"variable_name": "cut_size"}):
            to_remove = np.invert(np.isfinite(cut_size[...]))
            var[to_remove, ...] = nan

    standard_stp_corrections(data)
    absorption_corrections(data)
    standard_scattering_corrections(data)

    standard_intensives(data)
    standard_meteorological(data)


if __name__ == '__main__':
    from forge.processing.context import processing_main

    processing_main(run)
