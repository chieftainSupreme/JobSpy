"""Remote Indeed searches for title/country pairs that already filled the window.

A country search is one ranked list of about 1,000 jobs. Turning on remote
is a second list. Progress is stored in jobspy.remote_search_runs so the
country rows in search_runs stay finished. Results upsert into jobspy.jobs.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from collect_city_splits import country_code
from collect_data_jobs import backup, connect, normalize, refresh_view, setup, upsert
from jobspy import scrape_jobs


def ensure_table(con) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.remote_search_runs (
            search_term VARCHAR,
            search_country VARCHAR,
            site VARCHAR,
            started_at TIMESTAMP WITH TIME ZONE,
            finished_at TIMESTAMP WITH TIME ZONE,
            rows_found INTEGER,
            rows_upserted INTEGER,
            error VARCHAR,
            PRIMARY KEY (search_term, search_country, site)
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
    return [(term, country) for term, country in rows]


def done_keys(con) -> set[tuple[str, str]]:
    rows = con.execute(
        """
        SELECT search_term, search_country
        FROM jobspy.remote_search_runs
        WHERE site = 'indeed'
          AND finished_at IS NOT NULL
          AND error IS NULL
        """
    ).fetchall()
    return {(term, country) for term, country in rows}


def record_start(con, term: str, country: str) -> None:
    con.execute(
        """
        INSERT OR REPLACE INTO jobspy.remote_search_runs
            (search_term, search_country, site, started_at, finished_at,
             rows_found, rows_upserted, error)
        VALUES (?, ?, 'indeed', ?, NULL, NULL, NULL, NULL)
        """,
        [term, country, datetime.now(timezone.utc)],
    )


def record_finish(
    con,
    term: str,
    country: str,
    found: int,
    upserted: int,
    error: str | None,
) -> None:
    con.execute(
        """
        UPDATE jobspy.remote_search_runs
        SET finished_at = ?, rows_found = ?, rows_upserted = ?, error = ?
        WHERE search_term = ? AND search_country = ? AND site = 'indeed'
        """,
        [datetime.now(timezone.utc), found, upserted, error, term, country],
    )


def scrape_remote(
    term: str,
    country_indeed: str,
    label: str,
    max_results: int,
    hours_old: int,
) -> pd.DataFrame:
    jobs = scrape_jobs(
        site_name=["indeed"],
        search_term=term,
        country_indeed=country_indeed,
        is_remote=True,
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
    parser.add_argument("--hours-old", type=int, default=720)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--cap", type=int, default=800)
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
    finished = done_keys(con)
    cells: list[tuple[str, str]] = []
    missing: list[str] = []
    for term, country in capped_pairs(con, args.cap):
        if (term, country) in finished:
            continue
        try:
            country_code(country)
        except KeyError:
            missing.append(country)
            continue
        cells.append((term, country))
    print(
        f"{len(cells)} remote searches still open, cap={args.cap}, workers={args.workers}",
        flush=True,
    )
    if missing:
        print(f"No country code for: {', '.join(sorted(set(missing)))}", flush=True)
    if not cells:
        print("Nothing to do.", flush=True)
        return 0

    for term, country in cells:
        record_start(con, term, country)

    def run(item: tuple[int, str, str]):
        index, term, country = item
        try:
            batch = scrape_remote(
                term,
                country_code(country),
                country,
                args.max_results,
                args.hours_old,
            )
            return index, term, country, batch, None
        except Exception as exc:  # noqa: BLE001 - keep the grid moving
            return index, term, country, None, str(exc)

    pending = [(index, term, country) for index, (term, country) in enumerate(cells, 1)]
    backup_path = Path(args.backup)
    total = len(cells)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(run, item) for item in pending]
        for future in as_completed(futures):
            index, term, country, batch, error = future.result()
            prefix = f"[{index}/{total}] {term!r} / {country} / remote"
            if error or batch is None:
                record_finish(con, term, country, 0, 0, error or "empty result")
                print(f"{prefix}: ERROR {error}", flush=True)
                continue
            upserted = upsert(con, batch)
            backup(backup_path, batch)
            record_finish(con, term, country, len(batch), upserted, None)
            print(f"{prefix}: found {len(batch)}, upserted {upserted}", flush=True)

    refresh_view(con)
    totals = con.execute(
        "SELECT COUNT(*) AS jobs, COUNT(description) AS with_description FROM jobspy.jobs"
    ).fetchone()
    print(f"Done. jobspy.jobs={totals[0]} descriptions={totals[1]}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
