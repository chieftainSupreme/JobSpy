"""Find Greenhouse, Lever, and Ashby boards for organizations that have none.

Reads sumble_raw.organizations, skips domains already in ats_raw.boards,
and probes the public board APIs with slugs derived from the domain and name.
Hits are inserted into ats_raw.boards so collect_ats_boards.py will fetch them.
"""

from __future__ import annotations

import argparse
import json
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from collect_data_jobs import connect
from collect_org_jobs import domain_root, search_name

WORKERS = 10
COMMON_SECOND = {
    "com", "org", "net", "edu", "gov", "co", "io", "ai", "app", "dev",
    "us", "uk", "de", "fr", "ca", "au", "in", "jp", "nl", "se",
}
STOP = {"www", "jobs", "careers", "career", "job", "mail", "app", "inc", "llc", "ltd"}

TECH_INDUSTRIES = (
    "computer software",
    "information technology and services",
    "internet",
    "telecommunications",
    "computer & network security",
    "consumer electronics",
    "semiconductors",
    "computer games",
    "computer hardware",
    "computer networking",
)


def slugs_for(name: str, url: str, org_slug: str | None) -> list[str]:
    found: list[str] = []
    host = domain_root(url)
    parts = [part for part in host.split(".") if part]
    if parts:
        found.append(parts[0])
        if len(parts) >= 2 and parts[1] not in COMMON_SECOND:
            found.append(parts[0] + parts[1])
        if len(parts) >= 2 and parts[1] in {"io", "ai", "co"}:
            found.append(parts[0] + parts[1])
    if org_slug:
        found.append(re.sub(r"[^a-z0-9]", "", org_slug.lower()))
    found.append(re.sub(r"[^a-z0-9]", "", search_name(name).lower()))
    out: list[str] = []
    for slug in found:
        if len(slug) < 3 or slug in STOP or slug in out:
            continue
        out.append(slug)
    return out[:4]


def probe(ats: str, slug: str) -> bool:
    if ats == "greenhouse":
        url = f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"
    elif ats == "lever":
        url = f"https://api.lever.co/v0/postings/{slug}?mode=json"
    else:
        url = f"https://api.ashbyhq.com/posting-api/job-board/{slug}"
    request = Request(url, headers={"User-Agent": "Mozilla/5.0 JobSpy board-probe"})
    try:
        with urlopen(request, timeout=20) as response:
            if response.status != 200:
                return False
            payload = json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError, ValueError):
        return False
    if ats == "greenhouse":
        return isinstance(payload, dict) and "jobs" in payload
    if ats == "lever":
        return isinstance(payload, list)
    return isinstance(payload, dict) and ("jobs" in payload or "jobPostings" in payload)


def first_hit(name: str, url: str, org_slug: str | None) -> tuple[str, str] | None:
    for slug in slugs_for(name, url, org_slug):
        for ats in ("greenhouse", "lever", "ashby"):
            if probe(ats, slug):
                return ats, slug
    return None


def load_orgs(con, tech_only: bool) -> list[tuple]:
    industry_sql = ""
    params: list = []
    if tech_only:
        industry_sql = """
        JOIN organization_firmographics f
          ON o.organization_id = f.organization_id
        WHERE o.url IS NOT NULL AND trim(o.url) <> ''
          AND lower(f.industry) IN (SELECT unnest(?))
        """
        params.append(list(TECH_INDUSTRIES))
    else:
        industry_sql = "WHERE o.url IS NOT NULL AND trim(o.url) <> ''"
    return con.execute(
        f"""
        SELECT o.name, o.url, coalesce(o.slug, '')
        FROM sumble_raw.organizations o
        {industry_sql}
        QUALIFY row_number() OVER (
            PARTITION BY o.organization_id
            ORDER BY o.pulled_at DESC NULLS LAST
        ) = 1
        """,
        params,
    ).fetchall()


def main() -> int:
    # Stopped 2026-11-28: this script wrote ats_raw.boards, which Claude Code owns (Lighthouse AGENTS.md, one writer
    # per schema). Lighthouse finds boards itself (scripts/cc_boards.py, cc_index_scan.py). To bring it back, write
    # hits to a jobspy table and read domains from collector_targets (cursor_tasks/jobspy_contract_and_targets.md).
    print("Stopped: board discovery now runs in Lighthouse; this script no longer writes ats_raw.boards.")
    return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--tech",
        action="store_true",
        help="only software, internet, IT, hardware, and telecom organizations",
    )
    args = parser.parse_args()
    con = connect("lighthouse")
    rows = load_orgs(con, args.tech)
    known = {
        row[0]
        for row in con.execute(
            """
            SELECT DISTINCT lower(domain)
            FROM ats_raw.boards
            WHERE domain IS NOT NULL AND domain <> ''
            """
        ).fetchall()
        if row[0]
    }
    orgs = []
    for name, url, org_slug in rows:
        domain = domain_root(url)
        if not domain or domain in known:
            continue
        orgs.append((name, url, org_slug, domain))
    print(f"Probing {len(orgs)} organizations with no career board", flush=True)

    hits: list[tuple[str, str, str, str, str]] = []
    done = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = {
            pool.submit(first_hit, name, url, org_slug): (name, domain)
            for name, url, org_slug, domain in orgs
        }
        for future in as_completed(futures):
            done += 1
            name, domain = futures[future]
            found = future.result()
            if found:
                ats, slug = found
                hits.append((ats, slug, name, domain, url))
                print(f"[{done}/{len(orgs)}] {ats}:{slug} {name}", flush=True)
            elif done % 100 == 0:
                print(f"[{done}/{len(orgs)}] {len(hits)} boards", flush=True)

    inserted = 0
    now = datetime.now(timezone.utc)
    for ats, slug, name, domain, url in hits:
        exists = con.execute(
            "SELECT 1 FROM ats_raw.boards WHERE ats = ? AND slug = ?",
            [ats, slug],
        ).fetchone()
        if exists:
            continue
        con.execute(
            """
            INSERT INTO ats_raw.boards (
                ats, slug, company, source, discovered_query, discovered_at,
                is_active, domain
            ) VALUES (?, ?, ?, 'probe', ?, ?, true, ?)
            """,
            [ats, slug, name, url, now, domain],
        )
        inserted += 1
    print(f"Done. hits={len(hits)} inserted={inserted}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
