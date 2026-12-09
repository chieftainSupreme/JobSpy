"""Indeed searches for C-suite postings into jobspy.jobs.

One title phrase at a time, across the same countries as the keyword
collector. Finished cells in jobspy.search_runs are skipped. A country
search that returns 800 or more jobs is then repeated per city, because
Indeed stops at 1,000 results.
"""

from __future__ import annotations

import sys
from pathlib import Path

from collect_city_splits import (
    CITIES,
    country_code,
    done_keys,
    ensure_table,
    record_finish as record_city_finish,
    record_start as record_city_start,
    scrape_city,
)
from collect_data_jobs import (
    COUNTRIES,
    already_done,
    backup,
    connect,
    record_finish,
    record_start,
    scrape_cell,
    setup,
    upsert,
)

MAX_RESULTS = 1000
CITY_SPLIT_AT = 800
BACKUP = Path("data/jobs_backup.jsonl")

# Spelled-out titles first. Short acronyms are a second pass: many
# postings say "CFO" and never spell the title out. CISO is included
# so a rerun skips the cells already stored.
TITLES = [
    "Chief Executive Officer",
    "Chief Financial Officer",
    "Chief Operating Officer",
    "Chief Technology Officer",
    "Chief Information Officer",
    "Chief Marketing Officer",
    "Chief Revenue Officer",
    "Chief Product Officer",
    "Chief People Officer",
    "Chief Human Resources Officer",
    "Chief Data Officer",
    "Chief Digital Officer",
    "Chief Information Security Officer",
    "Chief Security Officer",
    "Chief Legal Officer",
    "Chief Compliance Officer",
    "Chief Risk Officer",
    "Chief Strategy Officer",
    "Chief Growth Officer",
    "Chief Commercial Officer",
    "Chief Customer Officer",
    "Chief Experience Officer",
    "Chief Administrative Officer",
    "Chief Accounting Officer",
    "Chief Analytics Officer",
    "Chief Artificial Intelligence Officer",
    "Chief AI Officer",
    "Chief Innovation Officer",
    "Chief Investment Officer",
    "Chief Medical Officer",
    "Chief Scientific Officer",
    "Chief Sustainability Officer",
    "Chief Communications Officer",
    "Chief Diversity Officer",
    "Chief Procurement Officer",
    "Chief Supply Chain Officer",
    "Chief Privacy Officer",
    "Chief Credit Officer",
    "Chief Nursing Officer",
    "Chief Business Officer",
    "Chief Creative Officer",
    "Chief Design Officer",
    "Chief Brand Officer",
    "Chief Talent Officer",
    "Chief Transformation Officer",
    "Chief Development Officer",
    "Chief Learning Officer",
    "Chief Quality Officer",
    "Chief Clinical Officer",
    "Chief Research Officer",
    "Chief Trust Officer",
    "General Counsel",
]

ACRONYMS = [
    "CEO",
    "CFO",
    "COO",
    "CTO",
    "CIO",
    "CMO",
    "CRO",
    "CPO",
    "CDO",
    "CSO",
    "CHRO",
    "CISO",
    "CCO",
    "CAO",
    "CLO",
    "CGO",
    "CAIO",
    "CNO",
    "CQO",
    "CSCO",
]


def terms() -> list[str]:
    return [f'title:"{title}"' for title in TITLES + ACRONYMS]


def run_countries(con) -> int:
    work = [
        (term, country["country_indeed"], country["label"])
        for term in terms()
        for country in COUNTRIES
    ]
    print(f"{len(work)} country searches, n={MAX_RESULTS}", flush=True)
    for index, (term, country_indeed, label) in enumerate(work, 1):
        prefix = f"[{index}/{len(work)}] {term} / {label}"
        if already_done(con, term, label):
            print(f"{prefix}: skip (already done)", flush=True)
            continue
        record_start(con, term, label)
        try:
            batch = scrape_cell(term, country_indeed, label, MAX_RESULTS, None)
        except Exception as exc:
            record_finish(con, term, label, 0, 0, str(exc))
            print(f"{prefix}: ERROR {exc}", flush=True)
            continue
        try:
            upserted = upsert(con, batch)
        except Exception as exc:
            record_finish(con, term, label, len(batch), 0, str(exc))
            print(f"{prefix}: UPSERT ERROR {exc}", flush=True)
            continue
        backup(BACKUP, batch)
        record_finish(con, term, label, len(batch), upserted, None)
        print(f"{prefix}: found {len(batch)}, upserted {upserted}", flush=True)
    return 0


def run_city_splits(con) -> int:
    ensure_table(con)
    wanted = set(terms())
    pairs = [
        (term, country)
        for term, country in con.execute(
            """
            SELECT search_term, search_country
            FROM jobspy.search_runs
            WHERE site = 'indeed'
              AND finished_at IS NOT NULL
              AND error IS NULL
              AND rows_found >= ?
            ORDER BY rows_found DESC, search_term, search_country
            """,
            [CITY_SPLIT_AT],
        ).fetchall()
        if term in wanted and country in CITIES
    ]
    finished = done_keys(con)
    cells = [
        (term, country, city)
        for term, country in pairs
        for city in CITIES[country]
        if (term, country, city) not in finished
    ]
    print(
        f"{len(pairs)} capped C-suite searches, {len(cells)} city searches",
        flush=True,
    )
    for index, (term, country, city) in enumerate(cells, 1):
        prefix = f"[city {index}/{len(cells)}] {term} / {country} / {city}"
        record_city_start(con, term, country, city)
        try:
            batch = scrape_city(
                term, country_code(country), country, city, MAX_RESULTS, None
            )
        except Exception as exc:
            record_city_finish(con, term, country, city, 0, 0, str(exc))
            print(f"{prefix}: ERROR {exc}", flush=True)
            continue
        try:
            upserted = upsert(con, batch)
        except Exception as exc:
            record_city_finish(con, term, country, city, len(batch), 0, str(exc))
            print(f"{prefix}: UPSERT ERROR {exc}", flush=True)
            continue
        backup(BACKUP, batch)
        record_city_finish(con, term, country, city, len(batch), upserted, None)
        print(f"{prefix}: found {len(batch)}, upserted {upserted}", flush=True)
    return 0


def main() -> int:
    con = connect("lighthouse")
    setup(con)
    run_countries(con)
    return run_city_splits(con)


if __name__ == "__main__":
    sys.exit(main())
