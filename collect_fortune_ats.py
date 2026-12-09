"""Greenhouse, Lever, and Ashby jobs for the Fortune 1000.

ats_raw is not collecting this list, so these boards are fetched here.
Boards that collector_targets.ats_boards_to_skip already covers are left
alone. Office titles only, same rule as the Indeed pull. Nothing is written
outside the jobspy schema.
"""

from __future__ import annotations

import json
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pandas as pd

from collect_ats_boards import normalize_lever, setup as setup_ats
from collect_data_jobs import connect, upsert_by_id
from collect_fortune_jobs import white_collar
from collect_frontier_labs import ashby_jobs, greenhouse_jobs, normalize_ashby, normalize_greenhouse
from collect_org_jobs import domain_root

GENERIC = {
    "inc",
    "llc",
    "corp",
    "co",
    "com",
    "www",
    "group",
    "holdings",
    "company",
    "the",
}


def get_json(url: str):
    request = Request(url, headers={"User-Agent": "Mozilla/5.0 JobSpy fortune-ats"})
    with urlopen(request, timeout=45) as response:
        return json.loads(response.read().decode("utf-8"))


def slug_candidates(company: str, website: str | None) -> list[str]:
    host = domain_root(website or "")
    brand = host.split(".")[0].lower() if host else ""
    compact = re.sub(r"[^a-z0-9]", "", company.lower())
    found: list[str] = []
    for slug in (brand, brand.replace("-", ""), compact):
        slug = re.sub(r"[^a-z0-9-]", "", slug)
        if len(slug) < 3 or slug in GENERIC or slug in found:
            continue
        found.append(slug)
    return found[:3]


def name_overlap(company: str, board_name: str | None) -> bool:
    if not board_name:
        return False
    words = set(re.findall(r"[a-z0-9]+", company.lower()))
    board = set(re.findall(r"[a-z0-9]+", board_name.lower()))
    return bool(words & board)


def probe(company: str, slug: str) -> tuple[str, str] | None:
    checks = (
        ("greenhouse", f"https://boards-api.greenhouse.io/v1/boards/{slug}"),
        ("lever", f"https://api.lever.co/v0/postings/{slug}?mode=json"),
        ("ashby", f"https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true"),
    )
    for ats, url in checks:
        try:
            payload = get_json(url)
        except (HTTPError, URLError, TimeoutError, json.JSONDecodeError, ValueError):
            continue
        if ats == "greenhouse" and isinstance(payload, dict) and name_overlap(company, payload.get("name")):
            return ats, slug
        if ats == "lever" and isinstance(payload, list) and payload:
            return ats, slug
        if ats == "ashby" and isinstance(payload, dict) and (payload.get("jobs") or payload.get("jobPostings")):
            return ats, slug
    return None


def fetch_rows(company: str, domain: str, rank: int, ats: str, slug: str) -> tuple[int, list[dict]]:
    lab = {"company": company, "domain": domain, "slug": slug, "ats": ats}
    if ats == "greenhouse":
        raw = greenhouse_jobs(slug)
        rows = [normalize_greenhouse(lab, job) for job in raw]
    elif ats == "ashby":
        raw = ashby_jobs(slug)
        rows = [normalize_ashby(lab, job) for job in raw]
    else:
        payload = get_json(f"https://api.lever.co/v0/postings/{slug}?mode=json")
        rows = [normalize_lever(lab, job) for job in payload]
    kept = []
    for row in rows:
        if not white_collar(row.get("title")):
            continue
        row["organization_id"] = rank
        row["board_slug"] = slug
        kept.append(row)
    return len(rows), kept


def setup(con) -> None:
    setup_ats(con)
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.fortune_ats_runs (
            company VARCHAR PRIMARY KEY,
            fortune_rank INTEGER,
            ats VARCHAR,
            slug VARCHAR,
            rows_found INTEGER,
            rows_kept INTEGER,
            error VARCHAR,
            finished_at TIMESTAMP WITH TIME ZONE
        )
        """
    )


def skip_keys(con) -> set[tuple[str, str]]:
    rows = con.execute(
        """
        SELECT lower(ats), lower(slug_key)
        FROM collector_targets.ats_boards_to_skip
        WHERE ats IN ('greenhouse', 'lever', 'ashby')
        """
    ).fetchall()
    return {(ats, slug) for ats, slug in rows}


def load_companies(con, limit: int) -> pd.DataFrame:
    frame = con.execute(
        """
        SELECT
            cast("Rank" AS INTEGER) AS fortune_rank,
            "Company" AS company,
            "Website" AS website
        FROM jobspy.fortune1000_2024 f
        WHERE NOT EXISTS (
            SELECT 1 FROM jobspy.fortune_ats_runs r
            WHERE r.company = f."Company"
              AND r.finished_at IS NOT NULL
              AND r.error IS NULL
        )
        ORDER BY cast("Rank" AS INTEGER), "Company"
        """
    ).df()
    if limit:
        return frame.head(limit)
    return frame


def record(con, company: str, rank: int, ats: str | None, slug: str | None, found: int, kept: int, error: str | None) -> None:
    con.execute(
        """
        INSERT OR REPLACE INTO jobspy.fortune_ats_runs
            (company, fortune_rank, ats, slug, rows_found, rows_kept, error, finished_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [company, rank, ats, slug, found, kept, error, datetime.now(timezone.utc)],
    )


def one_company(database: str, row: pd.Series, skip: set[tuple[str, str]]) -> str:
    company = str(row["company"])
    rank = int(row["fortune_rank"])
    website = row["website"] if pd.notna(row["website"]) else None
    domain = domain_root(website or "")
    con = connect(database)
    try:
        slugs = slug_candidates(company, website)
        found_board = None
        for slug in slugs:
            if all((ats, slug) in skip for ats in ("greenhouse", "lever", "ashby")):
                continue
            hit = probe(company, slug)
            if hit and hit not in skip and (hit[0], hit[1].lower()) not in skip:
                found_board = hit
                break
        if not found_board:
            record(con, company, rank, None, None, 0, 0, None)
            return f"{company}: no Greenhouse, Lever, or Ashby board"
        ats, slug = found_board
        if (ats, slug.lower()) in skip:
            record(con, company, rank, ats, slug, 0, 0, "skipped, already covered")
            return f"{company}: {ats}/{slug} already covered"
        rows_found, rows = fetch_rows(company, domain, rank, ats, slug)
        kept = 0
        if rows:
            frame = pd.DataFrame(rows)
            kept = upsert_by_id(con, "ats_jobs", frame)
        record(con, company, rank, ats, slug, rows_found, kept, None)
        return f"{company}: {ats}/{slug} found {rows_found}, kept {kept}"
    except Exception as exc:  # noqa: BLE001
        record(con, company, rank, None, None, 0, 0, str(exc))
        return f"{company}: ERROR {exc}"
    finally:
        con.close()


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="lighthouse")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()
    con = connect(args.database)
    setup(con)
    skip = skip_keys(con)
    companies = load_companies(con, args.limit)
    con.close()
    print(
        f"Fortune career sites: {len(companies)} companies, "
        f"{len(skip)} boards already covered, workers={args.workers}",
        flush=True,
    )
    if companies.empty:
        return 0
    done = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [
            pool.submit(one_company, args.database, row, skip)
            for _, row in companies.iterrows()
        ]
        for future in as_completed(futures):
            done += 1
            print(f"[{done}/{len(companies)}] {future.result()}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
