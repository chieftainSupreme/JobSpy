"""Search Glassdoor and ZipRecruiter by company, with no title keyword.

The companies are the ones that already returned a posting in the data-title
searches. Each company is searched only on the site and country where that
posting was found. LinkedIn stays off. A search that hits the result cap is
stored and marked blocked.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

from collect_data_jobs import SEARCH_TERMS, connect, normalize, setup, upsert
from collect_more_sites import BLOCKED, RESULT_CAP, already_done, record_finish, record_start
from jobspy import scrape_jobs

DONE = Path(__file__).resolve().parent / "logs" / "open_companies.done"

PLACES = {
    "USA": ("United States", "USA"),
    "Canada": ("Canada", "Canada"),
    "UK": ("United Kingdom", "UK"),
}


def run_site(site: str) -> str:
    return f"{site}-open"


def same_company(value: object, company: str) -> bool:
    if value is None:
        return False
    return " ".join(str(value).casefold().split()) == company


def company_cells(con) -> list[tuple[str, str, str]]:
    rows = con.execute(
        """
        SELECT DISTINCT company, site, search_country
        FROM jobspy.jobs
        WHERE site IN ('glassdoor', 'zip_recruiter')
          AND search_term IN (SELECT unnest(?))
          AND company IS NOT NULL
          AND length(trim(company)) > 1
          AND lower(trim(company)) NOT IN ('nan', 'none')
        ORDER BY company, site, search_country
        """,
        [SEARCH_TERMS],
    ).fetchall()
    return [(str(company), str(site), str(country)) for company, site, country in rows]


def main() -> int:
    print(
        "Paused: Glassdoor and ZipRecruiter company searches stay off "
        "until descriptions can be fetched.",
        flush=True,
    )
    return 0
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    DONE.unlink(missing_ok=True)
    con = connect("lighthouse")
    setup(con)
    cells = company_cells(con)
    print(f"{len(cells)} company searches on Glassdoor/ZipRecruiter", flush=True)
    for i, (company, site, country) in enumerate(cells, 1):
        place = PLACES.get(country)
        tracked = run_site(site)
        prefix = f"[{i}/{len(cells)}] {site} {company!r} / {country}"
        if place is None:
            print(f"{prefix}: skip, no location", flush=True)
            continue
        if already_done(con, company, country, tracked):
            print(f"{prefix}: skip", flush=True)
            continue
        location, country_indeed = place
        print(f"{prefix}: scraping...", flush=True)
        record_start(con, company, country, tracked)
        try:
            jobs = scrape_jobs(
                site_name=[site],
                search_term=company,
                location=location,
                country_indeed=country_indeed,
                distance=None,
                results_wanted=RESULT_CAP,
                hours_old=720,
                enforce_annual_salary=True,
                fetch_description=True,
                verbose=1,
            )
            errors = jobs.attrs.get("errors") or {}
            if errors:
                raise RuntimeError(str(errors))
            returned = len(jobs)
            target = " ".join(company.casefold().split())
            if jobs.empty or "company" not in jobs.columns:
                matched = jobs.iloc[0:0]
            else:
                matched = jobs[jobs["company"].map(lambda value: same_company(value, target))]
            batch = normalize(matched, company, country)
            status = BLOCKED if returned >= RESULT_CAP else None
            upserted = upsert(con, batch)
            record_finish(con, company, country, tracked, len(batch), upserted, status)
            outcome = "blocked at cap" if status else "saved"
            print(
                f"{prefix}: returned {returned}, kept {len(batch)}, "
                f"upserted {upserted}, {outcome}",
                flush=True,
            )
        except Exception as exc:  # noqa: BLE001
            record_finish(con, company, country, tracked, 0, 0, str(exc))
            print(f"{prefix}: ERROR {exc}", flush=True)
    DONE.write_text("finished\n", encoding="utf-8")
    print("Done.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
