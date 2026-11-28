"""ZipRecruiter city searches for the same titles as the USA keyword grid.

A USA search is one ranked list of about 70 jobs. Each city is a second list.
Every job page is fetched so the row has a description. Progress is stored in
jobspy.zip_city_search_runs, so a rerun skips cities that already finished.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

from collect_city_splits import CITIES
from collect_data_jobs import SEARCH_TERMS, connect, normalize, setup, upsert
from collect_more_sites import BLOCKED, RESULT_CAP
from jobspy import scrape_jobs
from jobspy.ziprecruiter import ZipRecruiter

RADIUS = 50
# A fresh process starts fast and gets refused. Begin where the last run settled.
ZipRecruiter.detail_delay = (3, 5)


def ensure_table(con) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.zip_city_search_runs (
            search_term VARCHAR,
            city VARCHAR,
            started_at TIMESTAMP WITH TIME ZONE,
            finished_at TIMESTAMP WITH TIME ZONE,
            rows_found INTEGER,
            rows_upserted INTEGER,
            error VARCHAR,
            PRIMARY KEY (search_term, city)
        )
        """
    )


def already_done(con, term: str, city: str) -> bool:
    row = con.execute(
        """
        SELECT 1 FROM jobspy.zip_city_search_runs
        WHERE search_term = ?
          AND city = ?
          AND finished_at IS NOT NULL
          AND (error IS NULL OR error = ?)
        """,
        [term, city, BLOCKED],
    ).fetchone()
    return bool(row)


def record_start(con, term: str, city: str) -> None:
    con.execute(
        """
        INSERT OR REPLACE INTO jobspy.zip_city_search_runs
            (search_term, city, started_at, finished_at, rows_found, rows_upserted, error)
        VALUES (?, ?, ?, NULL, NULL, NULL, NULL)
        """,
        [term, city, datetime.now(timezone.utc)],
    )


def record_finish(
    con, term: str, city: str, found: int, upserted: int, error: str | None
) -> None:
    con.execute(
        """
        UPDATE jobspy.zip_city_search_runs
        SET finished_at = ?, rows_found = ?, rows_upserted = ?, error = ?
        WHERE search_term = ? AND city = ?
        """,
        [datetime.now(timezone.utc), found, upserted, error, term, city],
    )


def main() -> int:
    cities = CITIES["USA"]
    cells = [(term, city) for term in SEARCH_TERMS for city in cities]
    con = connect("lighthouse")
    setup(con)
    ensure_table(con)
    print(f"{len(cells)} ZipRecruiter city searches", flush=True)
    for i, (term, city) in enumerate(cells, 1):
        prefix = f"[{i}/{len(cells)}] zip_recruiter {term!r} / {city}"
        if already_done(con, term, city):
            print(f"{prefix}: skip", flush=True)
            continue
        saved = False
        for attempt in range(4):
            print(f"{prefix}: scraping...", flush=True)
            record_start(con, term, city)
            try:
                jobs = scrape_jobs(
                    site_name=["zip_recruiter"],
                    search_term=term,
                    location=city,
                    distance=RADIUS,
                    country_indeed="USA",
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
                batch = normalize(jobs, term, "USA")
                status = BLOCKED if len(batch) >= RESULT_CAP else None
                upserted = upsert(con, batch)
                record_finish(con, term, city, len(batch), upserted, status)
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
                record_finish(con, term, city, 0, 0, message)
                print(f"{prefix}: ERROR {exc}", flush=True)
                break
        if not saved:
            print(f"{prefix}: left unfinished after retries", flush=True)
    print("Done.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
