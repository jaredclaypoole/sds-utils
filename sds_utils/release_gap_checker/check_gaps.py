"""Check for gaps in the SDC database prior to a release."""

import datetime
import fnmatch
from pathlib import Path

import pandas as pd

from sds_utils.scrubber import (
    first_day_by_inst,
    first_repoint,
    get_missing_ranges,
    last_day_by_release,
    last_repoint_by_release,
    scrubber,
)

from .gap_checking_utils import (
    parse_ranges,
    subtract_ranges,
)


def get_parsed_ranges(
    df: pd.DataFrame,
    ranges_col: str = "present_ranges",
) -> pd.Series:
    """Convert `ranges_col` entries of a dataframe from string to parsed ranges."""
    ranges_rows = []
    for _idx, row in df.iterrows():
        fpost = int if row.repoint else lambda s: pd.to_datetime(s, utc=True)
        present_ranges = parse_ranges(row[ranges_col], fpost=fpost)
        ranges_rows.append(present_ranges)
    return pd.Series(ranges_rows)


def get_endpoint_aware_missing_ranges(
    df: pd.DataFrame,
    release: int,
) -> pd.Series:
    """Compute the missing_ranges series for a given release."""
    last_day = last_day_by_release[release]
    last_repoint = last_repoint_by_release[release]

    missing_ranges_rows = []
    for _idx, row in df.iterrows():
        first_item = (
            pd.to_datetime(first_day_by_inst[row.instrument], utc=True)
            if not row.repoint
            else first_repoint
        )
        last_item = (
            pd.to_datetime(last_day, utc=True) if not row.repoint else last_repoint
        )
        missing_ranges = get_missing_ranges(
            present_ranges=row.present_ranges,
            first_item=first_item,
            last_item=last_item,
            unit=datetime.timedelta(days=1) if not row.repoint else 1,
        )
        missing_ranges_rows.append(missing_ranges)
    return pd.Series(missing_ranges_rows)


def load_data(exclude_ena: bool = True) -> tuple[pd.DataFrame, pd.DataFrame]:  # noqa: PLR0915
    """Load and initially process data."""
    fpath_ranges = Path("ranges.csv")
    fpath_released_files = Path("released_files.csv")
    fpath_skippable_assets = Path("skippable_assets.csv")

    df = scrubber(fpath_released_files, do_write=False)
    df = df.drop(columns="missing_ranges".split())
    df.present_ranges = df.present_ranges.map(str)
    df.present_ranges = get_parsed_ranges(df)

    release = list(last_day_by_release.keys())[-2]  # previous release
    df["missing_ranges"] = get_endpoint_aware_missing_ranges(df, release=release)
    if exclude_ena:
        df = df[df.instrument != "lo"]
        df = df[df.instrument != "hi"]
        df = df[df.instrument != "ultra"]
    released_ranges_df = df

    df = pd.read_csv(fpath_ranges)
    df = df.drop(columns="missing_ranges".split())
    df.present_ranges = get_parsed_ranges(df)

    release = list(last_day_by_release.keys())[-1]  # latest release
    df["missing_ranges"] = get_endpoint_aware_missing_ranges(df, release=release)
    if exclude_ena:
        df = df[df.instrument != "lo"]
        df = df[df.instrument != "hi"]
        df = df[df.instrument != "ultra"]

    index_cols = "instrument data_level descriptor".split()
    rdf = released_ranges_df.set_index(index_cols)
    released_index_set = set(rdf.index)
    is_new_list = []
    missing_released_ranges_list = []
    net_missing_ranges = []
    for _idx, row in df.iterrows():
        key = tuple(row[index_cols])
        is_new = key not in released_index_set
        is_new_list.append(is_new)
        missing_ranges = row.missing_ranges.copy()
        missing_released_ranges = pd.NA
        if not is_new:
            missing_released_ranges = rdf.loc[key, "missing_ranges"]
            missing_ranges = subtract_ranges(
                plus_ranges=missing_ranges,
                minus_ranges=missing_released_ranges,
                unit=datetime.timedelta(days=1) if not row.repoint else 1,
            )
        net_missing_ranges.append(missing_ranges)
        missing_released_ranges_list.append(missing_released_ranges)
    df["is_new"] = is_new_list
    df["missing_released_ranges"] = missing_released_ranges_list
    df["net_missing_ranges"] = net_missing_ranges

    sadf = pd.read_csv(fpath_skippable_assets)
    is_skippable_list = []
    for _idx, row in df.iterrows():
        is_skippable = False
        for _saidx, sarow in sadf.iterrows():
            if (
                fnmatch.fnmatch(row.instrument, sarow.instrument)
                and fnmatch.fnmatch(row.data_level, sarow.data_level)
                and fnmatch.fnmatch(row.descriptor, sarow.descriptor)
            ):
                is_skippable = True
                break
        is_skippable_list.append(is_skippable)
    df["is_skippable"] = is_skippable_list

    sdc_ranges_df = df

    return (
        sdc_ranges_df,
        released_ranges_df,
    )


def main() -> None:
    """Run the pipeline."""
    load_data()


if __name__ == "__main__":
    main()
