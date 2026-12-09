"""Indeed searches for CISO postings into jobspy.jobs.

Title phrases only, one search at a time. A description search would also
keep jobs that merely report to a CISO. Finished cells in jobspy.search_runs
are skipped on rerun.
"""

from __future__ import annotations

import sys
from pathlib import Path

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
BACKUP = Path("data/jobs_backup.jsonl")

TERMS = [
    'title:"CISO"',
    'title:"Chief Information Security Officer"',
]


def main() -> int:
    con = connect("lighthouse")
    setup(con)
    work = [
        (term, country["country_indeed"], country["label"])
        for term in TERMS
        for country in COUNTRIES
    ]
    print(f"{len(work)} searches, n={MAX_RESULTS}", flush=True)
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


if __name__ == "__main__":
    sys.exit(main())
