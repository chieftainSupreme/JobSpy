"""Re-search Indeed terms that already filled the country window, once per city.

A country search that returned 800 or more jobs is one ranked list, not the
full market. Each city is passed as the location parameter with the same
search term. Results upsert into jobspy.jobs. Progress is stored in
jobspy.city_search_runs so the country-level search_runs rows stay finished.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from collect_data_jobs import (
    COUNTRIES,
    backup,
    connect,
    normalize,
    refresh_view,
    setup,
    upsert,
)
from jobspy import scrape_jobs

CAP = 800
DEFAULT_RADIUS = 50

# City-states are smaller than a 50-mile radius, so a wide radius repeats
# the country search. A short radius is what makes a second window.
SHORT_RADIUS = {
    "Singapore": 8,
    "Hong Kong": 8,
}

CITIES: dict[str, list[str]] = {
    "USA": [
        "New York, NY",
        "Los Angeles, CA",
        "Chicago, IL",
        "Dallas, TX",
        "Houston, TX",
        "Washington, DC",
        "Philadelphia, PA",
        "Miami, FL",
        "Atlanta, GA",
        "Boston, MA",
        "Phoenix, AZ",
        "San Francisco, CA",
        "Riverside, CA",
        "Detroit, MI",
        "Seattle, WA",
        "Minneapolis, MN",
        "San Diego, CA",
        "Tampa, FL",
        "Denver, CO",
        "St. Louis, MO",
        "Baltimore, MD",
        "Charlotte, NC",
        "Orlando, FL",
        "San Antonio, TX",
        "Portland, OR",
        "Sacramento, CA",
        "Pittsburgh, PA",
        "Austin, TX",
        "Las Vegas, NV",
        "Cincinnati, OH",
        "Kansas City, MO",
        "Columbus, OH",
        "Indianapolis, IN",
        "Cleveland, OH",
        "San Jose, CA",
        "Nashville, TN",
        "Virginia Beach, VA",
        "Providence, RI",
        "Milwaukee, WI",
        "Jacksonville, FL",
        "Oklahoma City, OK",
        "Raleigh, NC",
        "Memphis, TN",
        "Richmond, VA",
        "Louisville, KY",
        "New Orleans, LA",
        "Salt Lake City, UT",
        "Hartford, CT",
        "Buffalo, NY",
        "Birmingham, AL",
    ],
    "India": [
        "Mumbai",
        "Delhi",
        "Bengaluru",
        "Hyderabad",
        "Chennai",
        "Kolkata",
        "Pune",
        "Ahmedabad",
        "Jaipur",
        "Surat",
        "Lucknow",
        "Nagpur",
        "Indore",
        "Chandigarh",
        "Gurgaon",
        "Noida",
        "Kochi",
        "Coimbatore",
    ],
    "UK": [
        "London",
        "Manchester",
        "Birmingham",
        "Leeds",
        "Glasgow",
        "Liverpool",
        "Newcastle",
        "Sheffield",
        "Bristol",
        "Edinburgh",
        "Cardiff",
        "Belfast",
        "Nottingham",
        "Cambridge",
        "Oxford",
    ],
    "Canada": [
        "Toronto, ON",
        "Vancouver, BC",
        "Montreal, QC",
        "Calgary, AB",
        "Ottawa, ON",
        "Edmonton, AB",
        "Winnipeg, MB",
        "Quebec City, QC",
        "Hamilton, ON",
        "Kitchener, ON",
        "Halifax, NS",
        "Victoria, BC",
    ],
    "Singapore": [
        "Central Singapore",
        "Jurong East",
        "Tampines",
        "Woodlands",
        "Bedok",
        "Clementi",
    ],
    "Australia": [
        "Sydney",
        "Melbourne",
        "Brisbane",
        "Perth",
        "Adelaide",
        "Canberra",
        "Gold Coast",
        "Newcastle",
        "Hobart",
    ],
    "Philippines": [
        "Manila",
        "Quezon City",
        "Cebu City",
        "Davao City",
        "Makati",
        "Taguig",
        "Pasig",
        "Iloilo City",
    ],
    "France": [
        "Paris",
        "Lyon",
        "Marseille",
        "Toulouse",
        "Lille",
        "Bordeaux",
        "Nantes",
        "Strasbourg",
    ],
    "Germany": [
        "Berlin",
        "Munich",
        "Hamburg",
        "Frankfurt",
        "Cologne",
        "Stuttgart",
        "Dusseldorf",
        "Leipzig",
    ],
    "Netherlands": ["Amsterdam", "Rotterdam", "The Hague", "Utrecht", "Eindhoven"],
    "UAE": ["Dubai", "Abu Dhabi", "Sharjah"],
    "Malaysia": ["Kuala Lumpur", "Petaling Jaya", "Johor Bahru", "George Town"],
    "Spain": ["Madrid", "Barcelona", "Valencia", "Seville", "Bilbao"],
    "Mexico": ["Mexico City", "Guadalajara", "Monterrey", "Puebla"],
    "Poland": ["Warsaw", "Krakow", "Wroclaw", "Gdansk", "Poznan"],
    "Brazil": ["Sao Paulo", "Rio de Janeiro", "Brasilia", "Belo Horizonte"],
    "China": ["Beijing", "Shanghai", "Shenzhen", "Guangzhou", "Hangzhou"],
    "Ireland": ["Dublin", "Cork", "Galway", "Limerick"],
    "Hong Kong": ["Central", "Kowloon", "Sha Tin"],
    "South Africa": ["Johannesburg", "Cape Town", "Durban", "Pretoria"],
    "Italy": ["Milan", "Rome", "Turin", "Bologna", "Naples"],
    "Sweden": ["Stockholm", "Gothenburg", "Malmo"],
    "Portugal": ["Lisbon", "Porto"],
}


def country_code(label: str) -> str:
    for item in COUNTRIES:
        if item["label"] == label:
            return item["country_indeed"]
    raise KeyError(label)


def ensure_table(con) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.city_search_runs (
            search_term VARCHAR,
            search_country VARCHAR,
            city VARCHAR,
            site VARCHAR,
            started_at TIMESTAMP WITH TIME ZONE,
            finished_at TIMESTAMP WITH TIME ZONE,
            rows_found INTEGER,
            rows_upserted INTEGER,
            error VARCHAR,
            PRIMARY KEY (search_term, search_country, city, site)
        )
        """
    )


def capped_pairs(con, cap: int) -> list[tuple[str, str]]:
    rows = con.execute(
        """
        SELECT search_term, search_country
        FROM jobspy.search_runs
        WHERE site = 'indeed'
          AND finished_at IS NOT NULL
          AND error IS NULL
          AND rows_found >= ?
          AND position('|' IN search_country) = 0
        ORDER BY rows_found DESC, search_country, search_term
        """,
        [cap],
    ).fetchall()
    return [(term, country) for term, country in rows if country in CITIES]


def unfinished_cities(con) -> list[tuple[str, str, str]]:
    """City searches that were started and never finished."""
    rows = con.execute(
        """
        SELECT search_term, search_country, city
        FROM jobspy.city_search_runs
        WHERE site = 'indeed'
          AND finished_at IS NULL
        ORDER BY
            CASE search_country
                WHEN 'USA' THEN 0
                WHEN 'UK' THEN 1
                WHEN 'Canada' THEN 2
                ELSE 3
            END,
            search_term,
            city
        """
    ).fetchall()
    return [(term, country, city) for term, country, city in rows]


def done_keys(con) -> set[tuple[str, str, str]]:
    rows = con.execute(
        """
        SELECT search_term, search_country, city
        FROM jobspy.city_search_runs
        WHERE site = 'indeed'
          AND finished_at IS NOT NULL
          AND error IS NULL
        """
    ).fetchall()
    return {(term, country, city) for term, country, city in rows}


def record_start(con, term: str, country: str, city: str) -> None:
    con.execute(
        """
        INSERT OR REPLACE INTO jobspy.city_search_runs
            (search_term, search_country, city, site, started_at, finished_at,
             rows_found, rows_upserted, error)
        VALUES (?, ?, ?, 'indeed', ?, NULL, NULL, NULL, NULL)
        """,
        [term, country, city, datetime.now(timezone.utc)],
    )


def record_finish(
    con,
    term: str,
    country: str,
    city: str,
    found: int,
    upserted: int,
    error: str | None,
) -> None:
    con.execute(
        """
        UPDATE jobspy.city_search_runs
        SET finished_at = ?,
            rows_found = ?,
            rows_upserted = ?,
            error = ?
        WHERE search_term = ?
          AND search_country = ?
          AND city = ?
          AND site = 'indeed'
        """,
        [datetime.now(timezone.utc), found, upserted, error, term, country, city],
    )


def scrape_city(
    term: str,
    country_indeed: str,
    label: str,
    city: str,
    max_results: int,
    hours_old: int | None,
) -> pd.DataFrame:
    radius = SHORT_RADIUS.get(label, DEFAULT_RADIUS)
    jobs = scrape_jobs(
        site_name=["indeed"],
        search_term=term,
        location=city,
        distance=radius,
        country_indeed=country_indeed,
        results_wanted=max_results,
        hours_old=hours_old,
        enforce_annual_salary=True,
        verbose=0,
    )
    errors = jobs.attrs.get("errors") or {}
    if errors:
        raise RuntimeError(str(errors))
    return normalize(jobs, term, label)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="lighthouse")
    parser.add_argument("--max-results", type=int, default=1000)
    parser.add_argument(
        "--hours-old",
        type=int,
        default=0,
        help="0 keeps every age. City splits of a capped country search stay unfiltered.",
    )
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--cap", type=int, default=CAP)
    parser.add_argument("--backup", default="data/jobs_backup.jsonl")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.workers < 1:
        print("--workers must be at least 1", flush=True)
        return 2

    con = connect(args.database)
    setup(con)
    ensure_table(con)
    pairs = capped_pairs(con, args.cap)
    finished = done_keys(con)
    cells: list[tuple[str, str, str]] = []
    missing_countries: set[str] = set()
    for term, country in pairs:
        cities = CITIES.get(country)
        if not cities:
            missing_countries.add(country)
            continue
        for city in cities:
            if (term, country, city) not in finished:
                cells.append((term, country, city))
    queued = set(cells)
    resumed = 0
    already_open: set[tuple[str, str, str]] = set()
    skipped_country: set[str] = set()
    for term, country, city in unfinished_cities(con):
        already_open.add((term, country, city))
        if (term, country, city) in queued:
            continue
        try:
            country_code(country)
        except KeyError:
            skipped_country.add(country)
            continue
        cells.append((term, country, city))
        queued.add((term, country, city))
        resumed += 1
    print(
        f"{len(pairs)} capped searches, {len(cells)} city searches to run "
        f"({resumed} resumed unfinished), workers={args.workers}",
        flush=True,
    )
    if skipped_country:
        print(
            f"No Indeed country code for: {', '.join(sorted(skipped_country))}",
            flush=True,
        )
    if missing_countries:
        print(f"No city list for: {', '.join(sorted(missing_countries))}", flush=True)
    if not cells:
        print("Nothing to do.", flush=True)
        return 0

    for term, country, city in cells:
        if (term, country, city) in already_open:
            continue
        record_start(con, term, country, city)

    def run(item: tuple[int, str, str, str]):
        index, term, country, city = item
        try:
            batch = scrape_city(
                term,
                country_code(country),
                country,
                city,
                args.max_results,
                args.hours_old if args.hours_old > 0 else None,
            )
            return index, term, country, city, batch, None
        except Exception as exc:  # noqa: BLE001 - keep the grid moving
            return index, term, country, city, None, str(exc)

    pending = [
        (index, term, country, city)
        for index, (term, country, city) in enumerate(cells, 1)
    ]
    backup_path = Path(args.backup)
    total = len(cells)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(run, item) for item in pending]
        for future in as_completed(futures):
            index, term, country, city, batch, error = future.result()
            prefix = f"[{index}/{total}] {term!r} / {country} / {city}"
            if error or batch is None:
                record_finish(con, term, country, city, 0, 0, error or "empty result")
                print(f"{prefix}: ERROR {error}", flush=True)
                continue
            upserted = upsert(con, batch)
            backup(backup_path, batch)
            record_finish(con, term, country, city, len(batch), upserted, None)
            print(f"{prefix}: found {len(batch)}, upserted {upserted}", flush=True)

    refresh_view(con)
    totals = con.execute(
        """
        SELECT COUNT(*) AS jobs, COUNT(description) AS with_description
        FROM jobspy.jobs
        """
    ).fetchone()
    print(
        f"Done. jobspy.jobs={totals[0]} descriptions={totals[1]}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
