"""Utilities to check the SDC for gaps prior to a release."""

import datetime
import re
from collections import defaultdict
from collections.abc import Callable, Sequence
from typing import Literal, cast

import pandas as pd
from imap_data_access import ScienceFilePath

from sds_utils.scrubber import (
    SupportsArithmeticAndComparison,
    value_ranges,
)

type TimestampType = pd.Timestamp

first_day = pd.to_datetime(datetime.date(2025, 9, 24), utc=True)
first_repoint = 1
last_day_r1 = pd.to_datetime(datetime.date(2026, 4, 30), utc=True)
last_repoint_r1 = 234
last_day_r2 = pd.to_datetime(datetime.date(2026, 7, 31), utc=True)
last_repoint_r2 = 326

last_day = last_day_r2
last_repoint = last_repoint_r2


first_day_by_inst = dict(
    swe=first_day,
    swapi=first_day,
    # mag=first_day,
    mag=pd.to_datetime(datetime.date(2025, 11, 1), utc=True),
    codice=pd.to_datetime(datetime.date(2026, 2, 1), utc=True),
    hit=pd.to_datetime(datetime.date(2026, 2, 1), utc=True),
    idex=pd.to_datetime(datetime.date(2026, 2, 1), utc=True),
    glows=first_day,
)
# note: glows starts at repoint 1


def popdefault[T, DT](x: list[T], default: DT) -> T | DT:
    """Pop from a list, or return the default if the list is empty."""
    try:
        return x.pop()
    except IndexError:
        return default


def subtract_ranges[T: SupportsArithmeticAndComparison, UT](
    plus_ranges: Sequence[tuple[T, T]], minus_ranges: Sequence[tuple[T, T]], *, unit: UT
) -> list[tuple[T, T]]:
    """Subtract two squences of ranges."""
    ret = []
    to_process = list(reversed(plus_ranges))
    prng = popdefault(to_process, None)

    for mrng in minus_ranges:
        while prng is not None:
            if mrng[1] < prng[0]:
                break
            elif prng[1] < mrng[0]:
                ret.append(prng)
                prng = popdefault(to_process, None)
            else:
                # mrng overlaps with prng
                if prng[0] < mrng[0]:
                    ret.append((prng[0], mrng[0] - unit))
                if prng[1] > mrng[1]:
                    to_process.append((mrng[1] + unit, prng[1]))
                prng = popdefault(to_process, None)
        else:
            break
    while prng is not None:
        ret.append(prng)
        prng = popdefault(to_process, None)

    return ret


def parse_ranges[T](s: str, fpost: Callable[[str], T]) -> list[tuple[T, T]]:
    """Parse ranges from a string."""
    s = s.removeprefix("[")
    s = s.removesuffix("]")
    range_regex = re.compile(r"\(([^\)]+)\)")
    range_strs: list[str] = range_regex.findall(s)

    tups = [
        tuple(fpost(val.strip(" '")) for val in rstr.split(",")) for rstr in range_strs
    ]
    return [(t1, t2) for t1, t2 in tups]


def exclude_ranges_from_values[T: SupportsArithmeticAndComparison](
    ranges: list[tuple[T, T]], values: list[T]
) -> list[T]:
    """Remove values contained in `ranges` from `values`."""
    values = sorted(values)
    ranges = sorted(ranges)
    ret = []

    iter_ranges = iter(ranges)
    current_range = next(iter_ranges, None)
    for val in values:
        while current_range is not None:
            start, end = current_range
            if start <= val <= end:
                # throw away val
                break
            elif val < start:
                ret.append(val)
                break
            elif val > end:
                current_range = next(iter_ranges, None)
            else:
                raise ValueError("Shouldn't get here")
        else:
            ret.append(val)

    return ret


def transfrom_date_ranges(
    missing_ranges_df: pd.DataFrame,
    kind: Literal["str", "day_of_mission"],
    cols_to_map: list[str] | None = None,
) -> pd.DataFrame:
    """Convert date range columns to a different format."""
    row_dicts = []
    if cols_to_map is None:
        cols_to_map = [
            "expected_ranges",
            "present_ranges_sdc",
            "missing_ranges_sdc",
            # "min_timestamp",
        ]
    for _idx, row in missing_ranges_df.iterrows():
        row_dict = row.to_dict().copy()
        if row.instrument != "glows":
            for col in cols_to_map:
                if not row_dict[col]:
                    continue
                match kind:
                    case "str":
                        row_dict[col] = [
                            tuple(t.strftime("%Y-%m-%d") for t in tup)
                            for tup in row_dict[col]
                        ]
                    case "day_of_mission":
                        row_dict[col] = [
                            tuple((t - first_day).days + 1 for t in tup)
                            for tup in row_dict[col]
                        ]
                    case _:
                        raise NotImplementedError(kind)
        row_dicts.append(row_dict)
    return pd.DataFrame(row_dicts)


def load_job_asset_mappings() -> tuple[
    dict[tuple[str, str, str], list[tuple[str, str, str]]],
    dict[tuple[str, str, str], tuple[str, str, str]],
]:
    """Load job asset mappings."""
    jobs_assets_df = pd.read_csv("output/scrubber/jobs_assets.csv")

    job_tup_by_asset_tup = {
        (row.instrument, row.asset_data_level, row.asset_descriptor): (
            row.instrument,
            row.job_data_level,
            row.job_descriptor.replace("-", ""),
        )
        for _idx, row in jobs_assets_df.iterrows()
    }
    instrs = sorted(
        set(cast(str, instr) for instr, _, _ in job_tup_by_asset_tup.keys())
    )
    for instr in instrs:
        asset_tup = instr, "l0", "raw"
        job_tup = instr, "l0", "none"
        job_tup_by_asset_tup[asset_tup] = job_tup

    asset_tups_by_job_tup = defaultdict(list)
    for asset_tup, job_tup in job_tup_by_asset_tup.items():
        asset_tups_by_job_tup[job_tup].append(asset_tup)
    return dict(asset_tups_by_job_tup.items()), job_tup_by_asset_tup


def load_reproc_df() -> pd.DataFrame:
    """Load the reprocessing dataframe."""
    reproc_df = pd.read_csv(
        "output/scrubber/all_latest_runs_from_reproc.csv",
        parse_dates=["start_time", "end_time"],
    )
    return reproc_df


def load_ranges_df(
    job_tup_by_asset_tup: dict[tuple[str, str, str], tuple[str, str, str]],
) -> pd.DataFrame:
    """Load the SDC ranges dataframe."""
    df = pd.read_csv("output/scrubber/ranges.csv")  # r1 present/absent ranges
    df = df.drop(columns=["Unnamed: 0"])
    row_dicts = [
        dict(
            job_data_level=(
                job_tup := job_tup_by_asset_tup[
                    (row.instrument, row.data_level, row.descriptor)
                ]
            )[1],
            job_descriptor=job_tup[2],
        )
        for _idx, row in df.iterrows()
    ]
    df1 = pd.DataFrame(row_dicts)
    df = pd.concat([df, df1], axis=1)

    row_dicts2 = []
    for _idx, row in df.iterrows():
        present_ranges = parse_ranges(
            row.present_ranges,
            fpost=(int if row.repoint else lambda s: pd.to_datetime(s, utc=True)),
        )
        missing_ranges = parse_ranges(
            row.missing_ranges,
            fpost=(int if row.repoint else lambda s: pd.to_datetime(s, utc=True)),
        )
        row_dicts2.append(
            dict(
                present_ranges=present_ranges,
                missing_ranges=missing_ranges,
            )
        )
    df1 = pd.DataFrame(row_dicts2)
    df = df.drop(columns=["present_ranges", "missing_ranges"])
    df = pd.concat([df, df1], axis=1)

    ranges_df = df
    return ranges_df


def load_sdc_df() -> pd.DataFrame:
    """Load the dataframe of latest SDC files."""
    df = pd.read_csv("output/scrubber/latest_files_sdc.csv")
    df.ingestion_date = pd.to_datetime(df.ingestion_date, utc=True)
    df = df.drop(columns=["Unnamed: 0"])
    df["file_obj"] = df.fname.map(ScienceFilePath)
    df["major_version"] = df.file_obj.map(lambda obj: obj.major_version)
    df["minor_version"] = df.file_obj.map(lambda obj: obj.minor_version)
    df["repoint"] = df.file_obj.map(lambda obj: obj.repointing)
    df["start_date"] = pd.to_datetime(
        df.file_obj.map(lambda obj: obj.start_date), utc=True
    )
    df["start"] = df.repoint.fillna(df.start_date)
    df = df[df.instrument != "hi"]
    df = df[df.instrument != "lo"]
    df = df[df.instrument != "ultra"]
    sdc_df = df
    return sdc_df


def load_major_bumps_df() -> pd.DataFrame:
    """Load the dataframe of major version bumps."""
    major_bumps_df = pd.read_csv(
        "output/scrubber/major_version_bumps.csv",
        parse_dates=["bump_timestamp", "bump_deploy_timestamp"],
    )
    return major_bumps_df


def get_min_asset_timestamps_df(
    asset_tups_by_job_tup: dict[tuple[str, str, str], list[tuple[str, str, str]]],
    major_bumps_df: pd.DataFrame,
    reproc_df: pd.DataFrame,
) -> pd.DataFrame:
    """Create the dataframe that includes min timestamps for each asset."""
    reproc_job_keys = reproc_df.set_index(
        "instrument data_level descriptor".split()
    ).index.unique()
    bumped_job_keys = major_bumps_df.set_index(
        "instrument job_data_level job_descriptor".split()
    ).index.unique()
    bumped_job_keys = pd.Index(
        [(instr, dl, descr.replace("-", "")) for instr, dl, descr in bumped_job_keys]
    )
    non_bumped_job_keys = sorted(set(reproc_job_keys) - set(bumped_job_keys))
    df = pd.DataFrame(
        non_bumped_job_keys, columns="instrument job_data_level job_descriptor".split()
    )
    df["min_timestamp"] = pd.to_datetime("2026-10-08 20:51:23+00:00", utc=True)
    df = df[~((df.instrument == "swapi") & (df.job_data_level < "l3"))]
    df = df[
        ~(
            (df.instrument == "codice")
            & (df.job_descriptor.str.endswith("distribution"))
        )
    ]
    df = df[~((df.instrument == "codice") & (df.job_data_level < "l3"))]
    df = df.reset_index(drop=True)

    row_dicts = []
    for _idx, row in df.iterrows():
        job_tup = (row.instrument, row.job_data_level, row.job_descriptor)
        asset_tups = asset_tups_by_job_tup[job_tup]
        for asset_tup in asset_tups:
            _instr, asset_data_level, asset_descriptor = asset_tup
            row_dicts.append(
                dict(
                    **row.to_dict(),
                    asset_data_level=asset_data_level,
                    asset_descriptor=asset_descriptor,
                )
            )
    df = pd.DataFrame(row_dicts)

    bumps_df = major_bumps_df
    bumps_df = bumps_df.rename(columns=dict(bump_deploy_timestamp="min_timestamp"))
    bumps_df.job_descriptor = bumps_df.job_descriptor.str.replace("-", "")

    df = pd.concat([bumps_df, df], axis=0)
    df = df.reset_index(drop=True)
    df = df.dropna(axis=1)
    min_asset_timestamps_df = df
    return min_asset_timestamps_df


def get_expected_ranges_df(
    last_day: TimestampType,
    last_repoint: int,
    ranges_df: pd.DataFrame,
) -> pd.DataFrame:
    """Create the dataframe that includes each asset's expected ranges."""
    df = ranges_df
    df = df[
        "instrument data_level descriptor".split()
        + "job_data_level job_descriptor repoint present_ranges".split()
    ]
    row_dicts = []
    for _idx, row in df.iterrows():
        last = last_repoint if row.repoint else last_day
        rngs = row.present_ranges
        if not rngs:
            raise ValueError(row)
        if rngs[-1][1] > last:
            raise ValueError(row)
        rngs = rngs.copy()
        rngs[-1] = (rngs[-1][0], last)
        row_dicts.append(
            dict(
                expected_ranges=rngs,
            )
        )
    df1 = pd.DataFrame(row_dicts)
    df = pd.concat([df, df1], axis=1)
    df = df.drop(columns=["present_ranges"])
    df = df.rename(
        columns=dict(data_level="asset_data_level", descriptor="asset_descriptor")
    )
    expected_ranges_df = df
    return expected_ranges_df


def get_most_assets_df(
    first_day_by_inst: dict[str, TimestampType],
    first_repoint: int,
    job_tup_by_asset_tup: dict[tuple[str, str, str], tuple[str, str, str]],
    last_day: TimestampType,
    last_repoint: int,
) -> pd.DataFrame:
    """Create the dataframe for all but select excluded assets."""
    row_dicts = []
    for asset_tup, job_tup in job_tup_by_asset_tup.items():
        _instr, asset_dl, asset_descr = asset_tup
        instr, job_dl, job_descr = job_tup
        row_dicts.append(
            dict(
                instrument=instr,
                job_data_level=job_dl,
                job_descriptor=job_descr,
                asset_data_level=asset_dl,
                asset_descriptor=asset_descr,
                expected_start=first_day_by_inst.get(instr)
                if instr != "glows"
                else first_repoint,
                expected_end=last_day if instr != "glows" else last_repoint,
                repoint=(instr == "glows"),
            )
        )
    df = pd.DataFrame(row_dicts)
    df = df[~(df.instrument == "spacecraft")]
    df = df[~(df.instrument == "hi")]
    df = df[~(df.instrument == "lo")]
    df = df[~(df.instrument == "ultra")]
    df = df[~(df.instrument == "idex")]
    df = df[~((df.instrument == "glows") & (df.asset_data_level == "l3b"))]
    df = df[~((df.instrument == "glows") & (df.asset_data_level == "l3c"))]
    df = df[~((df.instrument == "glows") & (df.asset_data_level == "l3d"))]
    df = df[~((df.instrument == "glows") & (df.asset_data_level == "ancillary"))]
    df = df.reset_index(drop=True)

    most_assets_df = df
    return most_assets_df


def get_most_assets_aug_df(
    expected_ranges_df: pd.DataFrame,
    first_day: TimestampType,
    min_asset_timestamps_df: pd.DataFrame,
    most_assets_df: pd.DataFrame,
) -> pd.DataFrame:
    """Create the augmented version of most_assets_df."""
    adf = most_assets_df
    tdf = min_asset_timestamps_df

    index_cols = (
        "instrument asset_data_level asset_descriptor".split()
        + "job_data_level job_descriptor".split()
    )
    adf = adf.set_index(index_cols)
    tdf = tdf.set_index(index_cols)

    df = pd.concat([adf, tdf], axis=1)
    df = df[
        ~df.expected_start.isna()
    ]  # drop excluded columns, like spacecraft and glows l3b,c,d
    df["has_explicit_min_timestamp"] = ~df.min_timestamp.isnull()
    df.min_timestamp = df.min_timestamp.where(~df.min_timestamp.isnull(), first_day)
    df = df.reset_index()

    l0_mask = df.asset_data_level == "l0"
    df.loc[l0_mask, "min_timestamp"] = first_day
    df.loc[l0_mask, "has_explicit_min_timestamp"] = False

    rdf = expected_ranges_df
    rdf = rdf.set_index(index_cols)
    rdf = rdf.drop(columns="repoint".split())

    df = df.set_index(index_cols)
    df = pd.concat([df, rdf], axis=1)
    df = df.reset_index()

    row_dicts = []
    for _idx, row in df.iterrows():
        row_dict = row.to_dict().copy()
        if not isinstance(row.expected_ranges, list):
            rngs = [(row.expected_start, row.expected_end)]
            row_dict["expected_ranges"] = rngs
        row_dicts.append(row_dict)
    df = pd.DataFrame(row_dicts)

    most_assets_aug_df = df
    return most_assets_aug_df


def get_missing_ranges_df(
    most_assets_aug_df: pd.DataFrame,
    sdc_df: pd.DataFrame,
    first_day: TimestampType,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Create the dataframe of missing ranges."""
    adf = most_assets_aug_df
    index_cols = "instrument asset_data_level asset_descriptor".split()
    adf = adf.set_index(index_cols)

    missing_asset_row_dicts = []
    row_dicts = []
    for asset_tup, df in sdc_df.groupby("instrument data_level descriptor".split()):
        try:
            arow: pd.Series = adf.loc[asset_tup]
        except KeyError:
            missing_asset_row_dicts.append(
                dict(zip(index_cols, asset_tup, strict=True))
            )
            continue
        row_dict = dict(zip(index_cols, asset_tup, strict=True))
        row_dict.update(arow.to_dict())

        df2 = df[df.ingestion_date >= arow.min_timestamp]
        unit = datetime.timedelta(days=1) if not arow.repoint else 1
        present_rngs = value_ranges(df2.start, unit=unit)
        missing_rngs = subtract_ranges(arow.expected_ranges, present_rngs, unit=unit)
        row_dict["present_ranges_sdc"] = present_rngs
        row_dict["missing_ranges_sdc"] = missing_rngs
        row_dicts.append(row_dict)

    df = pd.DataFrame(row_dicts)
    missing_assets_df = pd.DataFrame(missing_asset_row_dicts)

    df.missing_ranges_sdc = df.missing_ranges_sdc.map(lambda ranges: ranges or pd.NA)
    # df = df.dropna(subset=["missing_ranges_sdc"])
    # df = transfrom_date_ranges(df, kind="day_of_mission")
    missing_ranges_df = df
    return missing_ranges_df, missing_assets_df


def main() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Perform the main gap checking."""
    asset_tups_by_job_tup, job_tup_by_asset_tup = load_job_asset_mappings()
    reproc_df = load_reproc_df()
    ranges_df = load_ranges_df(job_tup_by_asset_tup=job_tup_by_asset_tup)
    sdc_df = load_sdc_df()
    major_bumps_df = load_major_bumps_df()

    min_asset_timestamps_df = get_min_asset_timestamps_df(
        asset_tups_by_job_tup=asset_tups_by_job_tup,
        major_bumps_df=major_bumps_df,
        reproc_df=reproc_df,
    )
    expected_ranges_df = get_expected_ranges_df(
        last_day=last_day,
        last_repoint=last_repoint,
        ranges_df=ranges_df,
    )
    most_assets_df = get_most_assets_df(
        first_day_by_inst=first_day_by_inst,
        first_repoint=first_repoint,
        job_tup_by_asset_tup=job_tup_by_asset_tup,
        last_day=last_day,
        last_repoint=last_repoint,
    )
    most_assets_aug_df = get_most_assets_aug_df(
        expected_ranges_df=expected_ranges_df,
        first_day=first_day,
        min_asset_timestamps_df=min_asset_timestamps_df,
        most_assets_df=most_assets_df,
    )
    missing_ranges_df, missing_assets_df = get_missing_ranges_df(
        most_assets_aug_df=most_assets_aug_df,
        sdc_df=sdc_df,
        first_day=first_day,
    )
    missing_ranges_df.to_csv("output/reproc_gaps/missing_ranges.csv", index=False)
    missing_assets_df.to_csv("output/reproc_gaps/missing_assets.csv", index=False)

    return missing_ranges_df, missing_assets_df


if __name__ == "__main__":
    main()
