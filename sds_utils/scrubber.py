#!/usr/bin/env python

"""Basic scrubber for IMAP data archive."""

import collections
import csv
import datetime
import fnmatch
import itertools
import os.path
import subprocess
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, Literal, Protocol, TypedDict, cast, overload

import imap_data_access
import numpy
import pandas as pd
import tqdm
import yaml

first_day = datetime.date(2025, 9, 24)
first_repoint = 1
last_day_by_release = {
    1: datetime.date(2026, 4, 30),
    2: datetime.date(2026, 7, 31),
    3: datetime.date(2026, 10, 31),
}
last_repoint_by_release = {
    1: 234,
    2: 326,
    3: 418,
}

last_day = max(last_day_by_release.values())
last_repoint = max(last_repoint_by_release.values())

first_day_by_inst = dict(
    swe=first_day,
    swapi=first_day,
    # mag=first_day,
    mag=datetime.date(2025, 11, 1),
    codice=datetime.date(2026, 2, 1),
    hit=datetime.date(2026, 2, 1),
    idex=datetime.date(2026, 2, 1),
)
# note: glows starts at repoint 1


class FileInfo(TypedDict):
    """Typing description for fileinfo."""

    instrument: str
    data_level: str
    descriptor: str
    file_path: str
    start_date: str
    repointing: int | None
    ingestion_date: str
    major_version: int | None
    minor_version: int


class SupportsArithmeticAndComparison(Protocol):
    """Protocol for an object that can be compared and added/subtracted."""

    def __add__(self, other: Any) -> Any: ...  # noqa: D105
    def __sub__(self, other: Any) -> Any: ...  # noqa: D105
    def __hash__(self) -> int: ...  # noqa: D105
    def __eq__(self, other: Any) -> Any: ...  # noqa: D105
    def __ne__(self, other: Any) -> Any: ...  # noqa: D105
    def __lt__(self, other: Any) -> Any: ...  # noqa: D105
    def __le__(self, other: Any) -> Any: ...  # noqa: D105
    def __gt__(self, other: Any) -> Any: ...  # noqa: D105
    def __ge__(self, other: Any) -> Any: ...  # noqa: D105


@overload
def value_ranges[T: SupportsArithmeticAndComparison](
    values: Iterable[T], *, unit: T, collapse: Literal[False] = False
) -> Sequence[tuple[T, T]]: ...


@overload
def value_ranges[T: SupportsArithmeticAndComparison](
    values: Iterable[T], *, unit: T, collapse: Literal[True]
) -> Sequence[tuple[T, T] | T]: ...


def value_ranges[T: SupportsArithmeticAndComparison](
    values: Iterable[T], *, unit: T, collapse: bool = False
) -> Sequence[tuple[T, T] | T]:
    """Convert values into ranges of values."""
    prev = None
    start = None
    end = None
    runs: list[tuple[T, T]] = []
    for val in values:
        if prev is None:
            prev = val
            start = val
            end = val
        elif prev == val - unit:
            prev = val
            end = val
        else:
            if start is None:
                raise ValueError()
            if end is None:
                raise ValueError()
            runs.append((start, end))
            prev = val
            start = val
            end = val
    if start is not None and end is not None:
        runs.append((start, end))

    if not collapse:
        return runs
    return [(start, end) if start != end else start for start, end in runs]


def partition_ranges(
    values: Iterable[int], *, unit: int = 1, collapse: bool = False
) -> list[tuple[int, int] | int]:
    """Convert integer values into ranges of values."""
    return value_ranges(values, unit=unit, collapse=collapse)  # type: ignore


TimestampType = datetime.date


@overload
def date_ranges(
    dates: Iterable[TimestampType], collapse: Literal[False] = False
) -> Sequence[tuple[TimestampType, TimestampType]]: ...


@overload
def date_ranges(
    dates: Iterable[TimestampType], collapse: Literal[True]
) -> Sequence[tuple[TimestampType, TimestampType]]: ...


def date_ranges(
    dates: Iterable[TimestampType], collapse: bool = False
) -> Sequence[tuple[TimestampType, TimestampType] | TimestampType]:
    """Convert timestamp values into ranges of values."""
    return value_ranges(dates, collapse=collapse, unit=datetime.timedelta(days=1))  # type: ignore


def yearmonth_iterator() -> list[tuple[int, int]]:
    """Return (yyyy, mm) pairs for entire history of mission."""
    start = (2025, 9)
    now = datetime.datetime.now(datetime.UTC)
    end = (now.year, now.month)
    return [
        (year, month)
        for year in range(start[0], end[0] + 1)
        for month in range(
            start[1] if year == start[0] else 1, end[1] + 1 if year == end[0] else 13
        )
    ]


def all_latest_files_csv(
    csv_path: str | Path,
) -> dict[str, list[FileInfo]]:
    """Emulate `all_latest_files` but read from a csv."""
    df = pd.read_csv(csv_path)

    fileinfo_by_inst: dict[str, list[FileInfo]] = collections.defaultdict(list)
    fileinfo_by_dedup_key = collections.defaultdict(list)
    for _idx, row in df.iterrows():
        fname = row.fname
        ingestion_date = row.ingestion_date
        try:
            fpath = imap_data_access.ScienceFilePath(fname)
        except imap_data_access.ImapFilePath.InvalidImapFileError:
            continue
        fileinfo: FileInfo = dict(
            instrument=fpath.instrument,
            data_level=fpath.data_level,
            descriptor=fpath.descriptor,
            file_path=fname,
            start_date=fpath.start_date,
            repointing=fpath.repointing,
            ingestion_date=ingestion_date,
            major_version=fpath.major_version,
            minor_version=fpath.minor_version,
        )
        dedup_keys = [
            "instrument",
            "data_level",
            "descriptor",
            "start_date",
            "repointing",
        ]
        dedup_key = tuple(fileinfo[key] for key in dedup_keys)  # type: ignore[literal-required]
        fileinfo_by_dedup_key[dedup_key].append(fileinfo)

    for fileinfo_list in fileinfo_by_dedup_key.values():
        fileinfo = max(
            fileinfo_list,
            key=lambda info: (info["major_version"], info["minor_version"]),
        )
        fileinfo_by_inst[fileinfo["instrument"]].append(fileinfo)
    return fileinfo_by_inst


# What we probably really want here is a function that takes an
# imap_data_access query and automatically breaks the start/end range
# into chunks, then concatenates the output. Project for later.
def all_latest_files() -> dict[str, list[FileInfo]]:
    """Return latest version of all files, all instruments, all dates."""
    return {
        inst: [
            fileinfo
            for yyyy, mm in tqdm.tqdm(list(yearmonth_iterator()), desc=f"{inst}: ")
            for fileinfo in imap_data_access.query(
                instrument=inst,
                start_date=f"{yyyy}{mm:02}01",
                end_date=(
                    datetime.datetime(yyyy + int(mm == 12), mm % 12 + 1, 1)  # noqa: PLR2004
                    - datetime.timedelta(days=1)
                ).strftime("%Y%m%d"),
                version="latest",
            )
        ]
        for inst in imap_data_access.VALID_INSTRUMENTS
        if inst not in ("ialirt", "spacecraft", "l1const")
    }


def break_by_logical_source(
    fileinfo: list[FileInfo],
) -> dict[tuple[str, str, str], list[FileInfo]]:
    """Break results of imap_data_access_query into dict by logical source."""
    fileinfo.sort(key=lambda x: os.path.basename(x["file_path"]))

    def source(x: FileInfo) -> tuple[str, str, str]:
        return (x["instrument"], x["data_level"], x["descriptor"])

    by_source = collections.defaultdict(list)
    for this_file in fileinfo:
        by_source[source(this_file)].append(this_file)
    return by_source


def missing_repoints(repoints: list[int]) -> list[int]:
    """Find missing repointings in a set of files."""
    repoints = sorted(repoints)
    start_idx = numpy.nonzero(numpy.diff(repoints) > 1)[0]
    return [
        repoint
        for i in start_idx
        for repoint in range(repoints[i] + 1, repoints[i + 1])
    ]


def missing_days(dates: list[datetime.date]) -> list[str]:
    """Find missing dates in a set of files."""
    dates = sorted(dates)
    start_idx = numpy.nonzero(numpy.diff(dates) > datetime.timedelta(days=1))[0]  # type: ignore[arg-type]
    missing = [
        dates[i] + datetime.timedelta(days=days_off)
        for i in start_idx
        for days_off in range(1, (dates[i + 1] - dates[i]).days)
    ]
    return [d.strftime("%Y%m%d") for d in missing]


def combine_missing[T: SupportsArithmeticAndComparison](
    missing: dict[tuple[str, str, str], list[T]],
) -> dict[tuple[str, str, str], list[T]]:
    """Combine missing elements that are common in more than one list."""
    # keyed by instrument, level, descriptor
    result = {}
    inst_levels = set(k[:2] for k in missing.keys())
    for inst_level in inst_levels:  # descriptor roll-up
        in_all = set.intersection(
            *[set(v) for k, v in missing.items() if k[:2] == inst_level]
        )
        result.update(
            {
                k: [i for i in v if i not in in_all]
                for k, v in missing.items()
                if k[:2] == inst_level
            }
        )
        result[(*inst_level, "all")] = sorted(in_all)
    insts = set(k[0] for k in result.keys())
    for inst in insts:  # level roll-up
        in_all = set.intersection(
            *[set(v) for k, v in result.items() if k[0] == inst and k[2] == "all"]
        )
        result.update(
            {
                k: [i for i in v if i not in in_all]
                for k, v in result.items()
                if k[0] == inst and k[2] == "all"
            }
        )
        result[(inst, "all", "all")] = sorted(in_all)
    # instrument roll-up
    all_sets = [set(v) for k, v in result.items() if k[1:] == ("all", "all")]
    in_all = set.intersection(*all_sets) if all_sets else set()
    result.update(
        {
            k: [i for i in v if i not in in_all]
            for k, v in result.items()
            if k[1:] == ("all", "all")
        }
    )
    result[("all", "all", "all")] = sorted(in_all)
    result = {k: v for k, v in result.items() if v}
    return result


def truncate_ranges[T: SupportsArithmeticAndComparison](
    ranges: Sequence[tuple[T, T]],
    *,
    first_item: T | None = None,
    last_item: T | None = None,
) -> list[tuple[T, T]]:
    """Truncate ranges to the given start and end points."""
    ranges_deque = collections.deque(ranges)
    if first_item is not None:
        while ranges_deque and (range := ranges_deque[0])[0] < first_item:
            if range[1] < first_item:
                ranges_deque.popleft()
            else:
                ranges_deque[0] = (first_item, range[1])
    if last_item is not None:
        while ranges_deque and (range := ranges_deque[-1])[1] > last_item:
            if range[0] > last_item:
                ranges_deque.pop()
            else:
                ranges_deque[-1] = (range[0], last_item)
    return list(ranges_deque)


def get_major_versions_per_asset(
    dependency_yaml_dir: Path,
) -> dict[tuple[str, str, str], int]:
    """Determine latest major version for each output.

    Downloads the dependency yaml files from the
    sds-data-manager repo to determine the major
    versions.
    """
    dependency_yaml_dir = Path(dependency_yaml_dir)
    dependency_yaml_dir.mkdir(exist_ok=True, parents=True)
    backup_dir = dependency_yaml_dir / "old"
    backup_dir.mkdir(exist_ok=True, parents=True)

    major_version_by_asset_key: dict[tuple[str, str, str], int] = {}
    for instrument in imap_data_access.VALID_INSTRUMENTS:
        if instrument in {"l1const", "ialirt"}:
            continue
        fname = f"imap_{instrument}_dependencies.yaml"
        url = (
            "https://raw.githubusercontent.com/IMAP-Science-Operations-Center/"
            "sds-data-manager/refs/heads/dev/sds_data_manager/orchestration/"
            f"dependencies/{fname}"
        )
        fpath = dependency_yaml_dir / fname
        if fpath.exists():
            fpath.move_into(backup_dir)
        subprocess.run(  # noqa: S603
            ["wget", "-O", str(fpath), url],  # noqa: S607
            capture_output=True,
            check=True,
        )

        with open(fpath) as fyaml:
            deps_config: dict[str, Any] = yaml.safe_load(fyaml)
        deps_config = {k: v for k, v in deps_config.items() if k.startswith("(")}

        for job_config in deps_config.values():
            for output_spec in job_config["outputs"]:
                data_level: str = output_spec["data_type"]
                descriptor: str = output_spec["descriptor"]
                major_version: int = output_spec["major_version"]
                asset_key = (instrument, data_level, descriptor)
                major_version_by_asset_key[asset_key] = major_version

    return major_version_by_asset_key


def filter_latest_from_constraints(
    latest: dict[tuple[str, str, str], list[FileInfo]],
    min_timestamps_df: pd.DataFrame | None,
    major_version_by_asset_key: dict[tuple[str, str, str], int] | None,
) -> dict[tuple[str, str, str], list[FileInfo]]:
    """Filter latest fileinfo dict according to per-asset min timestamp constraints."""
    if min_timestamps_df is not None:
        mdf = min_timestamps_df
        latest_filtered: dict[tuple[str, str, str], list[FileInfo]] = {}
        for key, fileinfo_list in latest.items():
            instrument, data_level, descriptor = key

            min_timestamp = first_day
            fileinfo_filtered = fileinfo_list
            for _idx, mrow in mdf.iterrows():
                if (
                    fnmatch.fnmatch(instrument, mrow.instrument)
                    and fnmatch.fnmatch(data_level, mrow.data_level)
                    and fnmatch.fnmatch(descriptor, mrow.descriptor)
                ):
                    min_timestamp = datetime.datetime.fromisoformat(
                        str(mrow.min_timestamp)
                    )

                    fileinfo_filtered = [
                        f
                        for f in fileinfo_list
                        if datetime.datetime.fromisoformat(f["ingestion_date"])
                        >= min_timestamp
                    ]
                    break
            latest_filtered[key] = fileinfo_filtered
        latest = latest_filtered

    if major_version_by_asset_key is not None:
        latest_filtered = {}
        for asset_key, fileinfo_list in latest.items():
            major_version = major_version_by_asset_key.get(asset_key)
            fileinfo_filtered = (
                [
                    f
                    for f in fileinfo_list
                    if (maj := f["major_version"]) is not None and maj >= major_version
                ]
                if major_version is not None
                else fileinfo_list
            )
            latest_filtered[asset_key] = fileinfo_filtered

        latest = latest_filtered

    return latest


def get_missing_ranges[T: SupportsArithmeticAndComparison, UT](
    present_ranges: Sequence[tuple[T, T]],
    *,
    first_item: T,
    last_item: T,
    unit: UT,
) -> list[tuple[T, T]]:
    """Convert present_ranges to missing_ranges."""
    present_ranges = truncate_ranges(
        present_ranges,
        first_item=first_item,
        last_item=last_item,
    )

    missing_ranges: list[tuple[T, T]] = []
    if not present_ranges:
        missing_ranges.append((first_item, last_item))
        return missing_ranges
    elif present_ranges == [(first_item, last_item)]:
        return []
    elif (first_found := present_ranges[0][0]) > first_item:
        missing_ranges.append((first_item, first_found - unit))
    for r1, r2 in itertools.pairwise(present_ranges):
        if not (r1[1] + unit <= r2[0] - unit):
            raise ValueError(f"Insufficiently separate ranges found:  {r1} and {r2}")
        missing_ranges.append((r1[1] + unit, r2[0] - unit))
    if (last_found := present_ranges[-1][1]) < last_item:
        missing_ranges.append((last_found + unit, last_item))
    return missing_ranges


def scrubber(
    csv_path_in: str | Path | None = None,
    asset_min_timestamps_csv_path_in: str | Path | None = None,
    dependency_yaml_dir: Path | str | None = None,
    do_write: bool = True,
) -> pd.DataFrame:
    """Scrub the archive (main function); check missing days/repoints."""
    if not csv_path_in:
        latest = {
            logical_source: files
            for inst, inst_files in all_latest_files().items()
            for logical_source, files in break_by_logical_source(inst_files).items()
            # if logical_source[1][:2] != "l0"
        }

        row_dicts = [
            dict(
                instrument=k[0],
                data_level=k[1],
                descriptor=k[2],
                fname=Path(d["file_path"]).name,
                ingestion_date=d["ingestion_date"],
                # released=d["released"],
            )
            for k, v in latest.items()
            for d in v
        ]
        latest_df = pd.DataFrame(row_dicts)
        fpath_csv = "latest_files.csv"
        if do_write:
            latest_df.to_csv(fpath_csv, index=False)
            print(f"Wrote {fpath_csv}")
    else:
        latest = {
            logical_source: files
            for inst, inst_files in all_latest_files_csv(csv_path_in).items()
            for logical_source, files in break_by_logical_source(inst_files).items()
            # if logical_source[1][:2] != "l0"
        }

    min_timestamps_df = (
        pd.read_csv(asset_min_timestamps_csv_path_in)
        if asset_min_timestamps_csv_path_in is not None
        else None
    )
    major_version_by_asset_key = (
        get_major_versions_per_asset(Path(dependency_yaml_dir))
        if dependency_yaml_dir is not None
        else None
    )
    latest = filter_latest_from_constraints(
        latest,
        min_timestamps_df=min_timestamps_df,
        major_version_by_asset_key=major_version_by_asset_key,
    )

    repoint_row_dicts = process_repoints(latest)
    dates_row_dicts = process_daily(latest)

    df = pd.DataFrame(repoint_row_dicts + dates_row_dicts)
    if major_version_by_asset_key is not None:
        major_versions = []
        for _idx, row in df.iterrows():
            asset_key = (row.instrument, row.data_level, row.descriptor)
            major_versions.append(
                major_version_by_asset_key.get(asset_key, pd.NA),
            )
        df["major_version"] = major_versions
    ranges_df = df

    if do_write:
        print(ranges_df)
        ranges_df.to_csv("ranges.csv", index=False)
        print("done")
    return ranges_df


def process_repoints(
    latest: dict[tuple[str, str, str], list[FileInfo]], do_write: bool = False
) -> list[dict[str, Any]]:
    """Process repoint instruments."""
    latest_repoint_files = {
        k: v for k, v in latest.items() if v and v[0].get("repointing") is not None
    }
    present = {
        k: [cast(int, x["repointing"]) for x in v]
        for k, v in latest_repoint_files.items()
    }
    present_ranges = {k: value_ranges(v, unit=1) for k, v in present.items()}
    present_repoint_ranges = present_ranges
    missing = {k: missing_repoints(v) for k, v in present.items()}
    missing_repoint_ranges = {
        k: get_missing_ranges(
            v, first_item=first_repoint, last_item=last_repoint, unit=1
        )
        for k, v in present_ranges.items()
    }

    repoint_row_dicts = []
    for k in present_repoint_ranges:
        k_present = present_repoint_ranges[k]
        k_missing = missing_repoint_ranges[k]
        inst, data_level, desc = k
        row_dict = dict(
            instrument=inst,
            data_level=data_level,
            descriptor=desc,
            present_ranges=k_present,
            missing_ranges=k_missing,
            repoint=True,
        )
        repoint_row_dicts.append(row_dict)

    # missing = combine_missing(missing)
    if do_write:
        with open("missing_repoints.csv", "w") as csvfile:
            writer = csv.writer(csvfile)
            writer.writerow(["Instrument", "Level", "Descriptor", "Repoint"])
            for k in sorted(missing):
                for repoint in missing[k]:
                    writer.writerow([*list(k), repoint])

    return repoint_row_dicts


def process_daily(
    latest: dict[tuple[str, str, str], list[FileInfo]], do_write: bool = False
) -> list[dict[str, Any]]:
    """Process daily instruments."""
    daily_instruments = ("codice", "hit", "mag", "swapi", "swe")
    latest_daily_files = {k: v for k, v in latest.items() if k[0] in daily_instruments}
    present = {
        k: [datetime.date.strptime(x["start_date"], "%Y%m%d") for x in v]
        for k, v in latest_daily_files.items()
    }
    present_ranges = {k: date_ranges(v) for k, v in present.items()}
    missing = {k: missing_days(v) for k, v in present.items()}
    missing_ranges = {
        k: get_missing_ranges(
            v,
            first_item=first_day_by_inst[k[0]],
            last_item=last_day,
            unit=datetime.timedelta(days=1),
        )
        for k, v in present_ranges.items()
    }
    missing_date_ranges = {
        k: [tuple(d.strftime("%Y-%m-%d") for d in x) for x in v]
        for k, v in missing_ranges.items()
    }
    present_date_ranges = {
        k: [tuple(d.strftime("%Y-%m-%d") for d in x) for x in v]
        for k, v in present_ranges.items()
    }
    if do_write:
        with open("missing_days.csv", "w") as csvfile:
            writer = csv.writer(csvfile)
            writer.writerow(["Instrument", "Level", "Descriptor", "Date"])
            for k in sorted(missing):
                for dt in missing[k]:
                    writer.writerow([*list(k), dt])

    dates_row_dicts = []
    for k, k_present in present_date_ranges.items():
        k_missing = missing_date_ranges[k]
        inst, data_level, desc = k
        row_dict = dict(
            instrument=inst,
            data_level=data_level,
            descriptor=desc,
            present_ranges=k_present,
            missing_ranges=k_missing,
            repoint=False,
        )
        dates_row_dicts.append(row_dict)

    return dates_row_dicts


if __name__ == "__main__":
    # csv_path_in = None
    csv_path_in = "latest_files.csv"
    asset_min_timestamps_csv_path_in = Path("asset_min_timestamps.csv")
    dependency_yaml_dir = Path("deps_yaml")
    do_write = True

    scrubber(
        csv_path_in=csv_path_in,
        asset_min_timestamps_csv_path_in=asset_min_timestamps_csv_path_in,
        dependency_yaml_dir=dependency_yaml_dir,
        do_write=do_write,
    )
