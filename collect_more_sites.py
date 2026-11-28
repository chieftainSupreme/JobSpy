"""Scrape Glassdoor and ZipRecruiter for data titles.

LinkedIn is left out until job-page requests stop returning 429.

Indeed runs the same terms separately. Other JobSpy sites add postings
Indeed never returned. Resume is stored in jobspy.search_runs by site.

A search that returns the result cap is stored and marked blocked. It is
not split and it is not run again until that mark is cleared.
"""

from __future__ import annotations

import argparse
import time
from datetime import datetime, timezone

from jobspy.ziprecruiter import ZipRecruiter

from collect_data_jobs import (
    SEARCH_TERMS,
    connect,
    normalize,
    setup,
    upsert,
)
from jobspy import scrape_jobs

# LinkedIn's guest search stops at 1,000. A full page of results is the cap,
# not proof that the site has nothing else.
RESULT_CAP = 1000
BLOCKED = "blocked: result cap"

HIGH_YIELD = list(SEARCH_TERMS)

LOCATIONS = [
    {
        "label": "USA",
        "location": "United States",
        "country_indeed": "USA",
        "sites": ["zip_recruiter", "glassdoor"],
    },
    {
        "label": "Canada",
        "location": "Canada",
        "country_indeed": "Canada",
        "sites": ["glassdoor"],
    },
    {
        "label": "UK",
        "location": "United Kingdom",
        "country_indeed": "UK",
        "sites": ["glassdoor"],
    },
]


def already_done(con, term: str, country: str, site: str) -> bool:
    row = con.execute(
        """
        SELECT 1 FROM jobspy.search_runs
        WHERE search_term = ?
          AND search_country = ?
          AND site = ?
          AND finished_at IS NOT NULL
          AND (error IS NULL OR error = ?)
        """,
        [term, country, site, BLOCKED],
    ).fetchone()
    return bool(row)


def record_start(con, term: str, country: str, site: str) -> None:
    con.execute(
        """
        INSERT OR REPLACE INTO jobspy.search_runs
            (search_term, search_country, site, started_at, finished_at,
             rows_found, rows_upserted, error)
        VALUES (?, ?, ?, ?, NULL, NULL, NULL, NULL)
        """,
        [term, country, site, datetime.now(timezone.utc)],
    )


def record_finish(
    con, term: str, country: str, site: str, found: int, upserted: int, error: str | None
) -> None:
    con.execute(
        """
        UPDATE jobspy.search_runs
        SET finished_at = ?,
            rows_found = ?,
            rows_upserted = ?,
            error = ?
        WHERE search_term = ?
          AND search_country = ?
          AND site = ?
        """,
        [datetime.now(timezone.utc), found, upserted, error, term, country, site],
    )


def mark_existing_caps(con) -> int:
    con.execute(
        """
        UPDATE jobspy.search_runs
        SET error = ?
        WHERE site IN ('glassdoor', 'zip_recruiter', 'linkedin')
          AND finished_at IS NOT NULL
          AND error IS NULL
          AND rows_found >= ?
        """,
        [BLOCKED, RESULT_CAP],
    )
    row = con.execute(
        "SELECT count(*) FROM jobspy.search_runs WHERE error = ?",
        [BLOCKED],
    ).fetchone()
    return int(row[0] if row else 0)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sites",
        nargs="*",
        default=None,
        help="Limit to these sites. Default is every site in LOCATIONS.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Run searches that already finished. Use this to refill descriptions.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    wanted = set(args.sites) if args.sites else None
    con = connect("lighthouse")
    setup(con)
    marked = mark_existing_caps(con)
    print(f"Marked {marked} capped searches as blocked", flush=True)
    cells = [
        (term, loc, site)
        for term in HIGH_YIELD
        for loc in LOCATIONS
        for site in loc["sites"]
        if wanted is None or site in wanted
    ]
    print(f"{len(cells)} searches across Glassdoor/ZipRecruiter", flush=True)
    for i, (term, loc, site) in enumerate(cells, 1):
        label = loc["label"]
        prefix = f"[{i}/{len(cells)}] {site} {term!r} / {label}"
        if not args.force and already_done(con, term, label, site):
            print(f"{prefix}: skip", flush=True)
            continue
        saved = False
        for attempt in range(4):
            print(f"{prefix}: scraping...", flush=True)
            record_start(con, term, label, site)
            try:
                jobs = scrape_jobs(
                    site_name=[site],
                    search_term=term,
                    location=loc["location"],
                    country_indeed=loc["country_indeed"],
                    results_wanted=RESULT_CAP,
                    hours_old=720,
                    enforce_annual_salary=True,
                    fetch_description=True,
                    verbose=1,
                )
                errors = jobs.attrs.get("errors") or {}
                if errors:
                    raise RuntimeError(str(errors))
                described = (
                    int(jobs["description"].notna().sum())
                    if not jobs.empty and "description" in jobs.columns
                    else 0
                )
                if len(jobs) and described == 0:
                    raise RuntimeError("search returned jobs but no descriptions")
                batch = normalize(jobs, term, label)
                status = BLOCKED if len(batch) >= RESULT_CAP else None
                upserted = upsert(con, batch)
                record_finish(con, term, label, site, len(batch), upserted, status)
                outcome = "blocked at cap" if status else "saved"
                print(
                    f"{prefix}: found {len(batch)}, upserted {upserted}, {outcome}",
                    flush=True,
                )
                saved = True
                break
            except Exception as exc:  # noqa: BLE001
                message = str(exc)
                refused = (
                    "403" in message
                    or "429" in message
                    or "no jobKeysMap" in message
                    or "no descriptions" in message
                )
                if refused and attempt < 3:
                    low, high = ZipRecruiter().slow_down()
                    print(
                        f"{prefix}: refused ({exc}). "
                        f"Job wait is now {low}-{high}s, retrying.",
                        flush=True,
                    )
                    time.sleep(30)
                    continue
                record_finish(con, term, label, site, 0, 0, message)
                print(f"{prefix}: ERROR {exc}", flush=True)
                break
        if not saved and site == "zip_recruiter":
            print(f"{prefix}: left unfinished after retries", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
