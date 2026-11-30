"""Paths, filters and calendar shared by main.py and the analysis modules."""

from datetime import date, time, timedelta
from pathlib import Path

import polars as pl

DATA_FOLDER = Path("data")
IATA_MATCH = {"FRPAZ": "FRESB", "FRPNO": "FRCCP"}
HAS_SEAT = pl.col("od_happy_card") == "OUI"
# Day (Europe/Paris) a snapshot describes. Snapshots are taken at night
# (around 23h-3h Paris time) and shifted by 2h so that a 23h snapshot counts
# for the next day: ``date - BOOKING_DAY`` is the number of days before
# departure at the start of that day.
BOOKING_DAY = (
    pl.col("request_date").dt.replace_time_zone("UTC").dt.convert_time_zone("Europe/Paris")
    + pl.duration(hours=2)
).dt.date()
MAXJEUNE_FOLDER = DATA_FOLDER / "maxjeune"


def trip_filters(name="name", axe="axe"):
    """Filters to remove trips that have an inconsistent name or are oustide of
    MAXJEUNE scope

    - Some origins/destinations are described as TBD, then with a name in the
      files. I remove pairs with TBD as name.
    - Some origin/destinations are empty strings.I remove them.
    - Some origins/destinations correspond to buses. I remove them.
    - Some origins/destinations correspond to international train stations. I
      remove them.
    """
    return (
        ~pl.col(name).is_in(["TBD", ""]),
        ~pl.col(axe).is_in(["AUTOCAR SNCF", "INTERNATIONAL"]),
    )


# MAXJEUNE "périodes de forte affluence", when fewer seats are opened to the
# subscription (CGV): Friday and Sunday afternoons and evenings, the eves of
# big holiday departures and long weekends ("ponts"). SNCF gives no hour:
# afternoon is taken as departures from PEAK_FROM.
PEAK_FROM = time(12, 0)


def easter(year: int) -> date:
    """Easter Sunday (anonymous Gregorian algorithm)."""
    a, b, c = year % 19, year // 100, year % 100
    d, e = b // 4, b % 4
    g = (8 * b + 13) // 25
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 19 * l) // 433
    month = (h + l - 7 * m + 90) // 25
    return date(year, month, (h + l - 7 * m + 33 * month + 19) % 32)


def public_holidays(year: int) -> list[date]:
    """French public holidays (metropolitan France)."""
    sunday = easter(year)
    return [
        date(year, 1, 1),
        sunday + timedelta(days=1),  # lundi de Pâques
        date(year, 5, 1),
        date(year, 5, 8),
        sunday + timedelta(days=39),  # Ascension
        sunday + timedelta(days=50),  # lundi de Pentecôte
        date(year, 7, 14),
        date(year, 8, 15),
        date(year, 11, 1),
        date(year, 11, 11),
        date(year, 12, 25),
    ]


def holiday_peak_days(years: range = range(2024, 2028)) -> list[date]:
    """Days, other than Fridays and Sundays, whose afternoon is a peak
    period: the eve and the last day of each public holiday, extended to the
    adjacent weekend and to the bridge day ("pont": the Friday after a
    Thursday holiday, the Monday before a Tuesday holiday)."""
    days = set()
    for holiday in (h for year in years for h in public_holidays(year)):
        first = last = holiday
        if holiday.isoweekday() == 4:  # Thursday: pont on Friday
            last = holiday + timedelta(days=1)
        if holiday.isoweekday() == 2:  # Tuesday: pont on Monday
            first = holiday - timedelta(days=1)
        while (first - timedelta(days=1)).isoweekday() >= 6:  # weekend before
            first -= timedelta(days=1)
        while (last + timedelta(days=1)).isoweekday() >= 6:  # weekend after
            last += timedelta(days=1)
        days |= {first - timedelta(days=1), last}
    return sorted(d for d in days if d.isoweekday() not in (5, 7))


def station_coordinates() -> pl.DataFrame:
    """Latitude and longitude of each MAXJEUNE iata code (from download-aux)."""
    return (
        pl.scan_parquet(DATA_FOLDER / "stations.parquet")
        .drop_nulls(["iata", "latitude", "longitude"])
        .group_by("iata")
        .agg(
            # Prefer the main station when several stations share a code
            pl.col("latitude", "longitude")
            .sort_by("is_main_station", descending=True, nulls_last=True)
            .first()
        )
        .collect()
    )
