"""City searches for companies whose country search already filled the window.

Each company is searched by name, with the city passed as the location.
Jobs are kept only when the employer matches that company, then upserted
into jobspy.org_jobs. Progress is stored in jobspy.org_city_search_runs
so the country rows in org_search_runs stay finished.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from collect_city_splits import CITIES, DEFAULT_RADIUS, SHORT_RADIUS
from collect_data_jobs import COUNTRIES, backup, connect, normalize
from collect_org_jobs import (
    domain_root,
    job_matches_org,
    load_orgs,
    search_name,
    setup,
    upsert_org_jobs,
)
from jobspy import scrape_jobs


def label_for(stored: str) -> str | None:
    key = stored.strip().lower()
    for row in COUNTRIES:
        if row["country_indeed"].lower() == key or row["label"].lower() == key:
            return row["label"]
    return None


def ensure_table(con) -> None:
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.org_city_search_runs (
            organization_id INTEGER,
            city VARCHAR,
            started_at TIMESTAMP WITH TIME ZONE,
            finished_at TIMESTAMP WITH TIME ZONE,
            rows_found INTEGER,
            rows_matched INTEGER,
            error VARCHAR,
            PRIMARY KEY (organization_id, city)
        )
        """
    )


def capped_orgs(con, cap: int) -> list[tuple[int, str, str]]:
    rows = con.execute(
        """
        SELECT organization_id, organization_name, country
        FROM jobspy.org_search_runs
        WHERE finished_at IS NOT NULL
          AND error IS NULL
          AND rows_found >= ?
        ORDER BY rows_found DESC, organization_name
        """,
        [cap],
    ).fetchall()
    return [(int(org_id), name, country) for org_id, name, country in rows]


def done_keys(con) -> set[tuple[int, str]]:
    rows = con.execute(
        """
        SELECT organization_id, city
        FROM jobspy.org_city_search_runs
        WHERE finished_at IS NOT NULL
          AND error IS NULL
        """
    ).fetchall()
    return {(int(org_id), city) for org_id, city in rows}


def record_start(con, org_id: int, city: str) -> None:
    con.execute(
        """
        INSERT OR REPLACE INTO jobspy.org_city_search_runs
            (organization_id, city, started_at, finished_at,
             rows_found, rows_matched, error)
        VALUES (?, ?, ?, NULL, NULL, NULL, NULL)
        """,
        [org_id, city, datetime.now(timezone.utc)],
    )


def record_finish(
    con,
    org_id: int,
    city: str,
    found: int,
    matched: int,
    error: str | None,
) -> None:
    con.execute(
        """
        UPDATE jobspy.org_city_search_runs
        SET finished_at = ?, rows_found = ?, rows_matched = ?, error = ?
        WHERE organization_id = ? AND city = ?
        """,
        [datetime.now(timezone.utc), found, matched, error, org_id, city],
    )


def scrape_org_city(
    query: str,
    country_indeed: str,
    label: str,
    city: str,
    max_results: int,
) -> pd.DataFrame:
    radius = SHORT_RADIUS.get(label, DEFAULT_RADIUS)
    jobs = scrape_jobs(
        site_name=["indeed"],
        search_term=query,
        location=city,
        distance=radius,
        country_indeed=country_indeed,
        results_wanted=max_results,
        verbose=0,
    )
    errors = jobs.attrs.get("errors") or {}
    if errors:
        raise RuntimeError(str(errors))
    return normalize(jobs, query, label)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="lighthouse")
    parser.add_argument("--max-results", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--cap", type=int, default=800)
    parser.add_argument("--backup", default="data/org_jobs_backup.jsonl")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.workers < 1:
        print("--workers must be at least 1", flush=True)
        return 2

    con = connect(args.database)
    setup(con)
    ensure_table(con)
    directory = load_orgs(con).set_index("organization_id")
    alias_rows = con.execute(
        "SELECT organization_id, alias FROM jobspy.org_aliases"
    ).fetchall()
    aliases: dict[int, list[str]] = {}
    for org_id, alias in alias_rows:
        aliases.setdefault(int(org_id), []).append(alias)

    finished = done_keys(con)
    cells: list[tuple[int, str, str, str, str, str, list[str]]] = []
    missing: set[str] = set()
    for org_id, name, country in capped_orgs(con, args.cap):
        label = label_for(str(country))
        cities = CITIES.get(label or "")
        if not label or not cities:
            missing.add(str(country))
            continue
        domain = ""
        if org_id in directory.index:
            raw = directory.loc[org_id, "domain"]
            if pd.notna(raw):
                domain = domain_root(str(raw))
        for city in cities:
            if (org_id, city) in finished:
                continue
            cells.append(
                (org_id, name, domain, str(country), label, city, aliases.get(org_id, []))
            )

    print(
        f"{len(cells)} company city searches still open, cap={args.cap}, "
        f"workers={args.workers}",
        flush=True,
    )
    if missing:
        print(f"No city list for: {', '.join(sorted(missing))}", flush=True)
    if not cells:
        print("Nothing to do.", flush=True)
        return 0

    for org_id, _name, _domain, _country, _label, city, _aliases in cells:
        record_start(con, org_id, city)

    def run(item: tuple[int, tuple]):
        index, cell = item
        org_id, name, domain, country, label, city, org_aliases = cell
        try:
            batch = scrape_org_city(
                search_name(name),
                country,
                label,
                city,
                args.max_results,
            )
            return index, cell, batch, None
        except Exception as exc:  # noqa: BLE001 - keep the grid moving
            return index, cell, None, str(exc)

    pending = list(enumerate(cells, 1))
    backup_path = Path(args.backup)
    total = len(cells)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(run, item) for item in pending]
        for future in as_completed(futures):
            index, cell, batch, error = future.result()
            org_id, name, domain, _country, _label, city, org_aliases = cell
            prefix = f"[{index}/{total}] {name} / {city}"
            if error or batch is None:
                record_finish(con, org_id, city, 0, 0, error or "empty result")
                print(f"{prefix}: ERROR {error}", flush=True)
                continue
            found = len(batch)
            matched = batch[
                batch.apply(
                    lambda row: job_matches_org(row, name, domain, org_aliases),
                    axis=1,
                )
            ].copy()
            matched["organization_id"] = org_id
            matched["organization_name"] = name
            matched["organization_domain"] = domain or None
            upserted = upsert_org_jobs(con, matched)
            backup(backup_path, matched)
            record_finish(con, org_id, city, found, upserted, None)
            print(f"{prefix}: found {found}, matched {upserted}", flush=True)

    totals = con.execute(
        "SELECT COUNT(*) AS jobs, COUNT(description) AS with_description FROM jobspy.org_jobs"
    ).fetchone()
    print(f"Done. jobspy.org_jobs={totals[0]} descriptions={totals[1]}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
