"""Utility functions for gap checking."""

import re
from collections.abc import Callable, Sequence
from typing import Literal

import pandas as pd

from sds_utils.scrubber import (
    SupportsArithmeticAndComparison,
    first_day,
)

first_day_pd_timestamp = pd.to_datetime(first_day, utc=True)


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
    first_day: pd.Timestamp | None = None,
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
    missing_cols = set(cols_to_map) - set(missing_ranges_df.columns)
    if missing_cols:
        raise ValueError(
            f"Input dataframe is missing some requested columns: {missing_cols}"
        )

    if first_day is None:
        first_day = first_day_pd_timestamp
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
