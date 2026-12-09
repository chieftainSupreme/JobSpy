"""Indeed description-phrase slices into jobspy.jobs.

One USA search at a time. Each query is a discipline phrase that, in a live
probe, returned its own set and finished before Indeed's 1,000-row cap.
Finished searches are recorded in jobspy.search_runs and skipped on rerun.
"""

from __future__ import annotations

import sys
from pathlib import Path

from collect_data_jobs import (
    already_done,
    backup,
    connect,
    record_finish,
    record_start,
    scrape_cell,
    setup,
    upsert,
)

COUNTRY = "USA"
MAX_RESULTS = 1000
BACKUP = Path("data/jobs_backup.jsonl")

# Probe order first, then the same kind of phrase for the other disciplines.
TERMS = [
    'engineer description:"chemical engineer"',
    'engineer description:"civil engineer"',
    'engineer description:"mechanical engineer" -electrical',
    'engineer description:"electrical engineer" -mechanical',
    'engineer description:"mechanical engineer" description:"electrical engineer"',
    'engineer description:"software engineer"',
    "engineer description:aws",
    'engineer description:"industrial engineer"',
    'engineer description:"manufacturing engineer"',
    'engineer description:"quality engineer"',
    'engineer description:"sales engineer"',
    'engineer description:"field engineer"',
    'engineer description:"network engineer"',
    'engineer description:"firmware"',
    'engineer description:"site reliability"',
    'engineer description:"machine learning"',
    'engineer description:"biomedical engineer"',
    'engineer description:"environmental engineer"',
    'engineer description:"petroleum engineer"',
    'engineer description:"aerospace engineer"',
    'engineer description:"structural engineer"',
    'engineer description:"materials engineer"',
    'engineer description:"nuclear engineer"',
    'engineer description:"controls engineer"',
    'engineer description:"hardware engineer"',
    'engineer description:"systems engineer"',
    'engineer description:"security engineer"',
    'engineer description:"validation engineer"',
    'engineer description:"process engineer"',
    'engineer description:"reliability engineer"',
    'engineer description:"test engineer"',
    'engineer description:"data engineer"',
    'engineer description:"design engineer"',
    'engineer description:"automation engineer"',
    'engineer description:"robotics engineer"',
    'engineer description:"packaging engineer"',
    'engineer description:"mining engineer"',
    'engineer description:"geotechnical engineer"',
    'engineer description:"traffic engineer"',
    'engineer description:"instrumentation engineer"',
    'engineer description:"power engineer"',
    'engineer description:"rf engineer"',
    'engineer description:"optical engineer"',
    'engineer description:"metallurgical engineer"',
    'engineer description:"drilling engineer"',
    'engineer description:"reservoir engineer"',
    'engineer description:"corrosion engineer"',
    'engineer description:"safety engineer"',
    'engineer description:"fpga engineer"',
    'engineer description:"asic engineer"',
    'engineer description:"avionics engineer"',
    'engineer description:"propulsion engineer"',
    'engineer description:"thermal engineer"',
    'engineer description:"hvac engineer"',
    'engineer description:"commissioning engineer"',
    'engineer description:"facilities engineer"',
    'engineer description:"pipeline engineer"',
    'engineer description:"welding engineer"',
    'engineer description:"marine engineer"',
    'engineer description:"construction engineer"',
    'engineer description:"battery engineer"',
    'engineer description:"antenna engineer"',
    'engineer description:"devops engineer"',
    'engineer description:"embedded engineer"',
]

# Methods that added new jobs: the same description phrases in Canada and the
# UK, more office-role phrases, title: only for software and DevOps, and one
# extra description word on searches that already returned about 950.
CELLS: list[tuple[str, str, str]] = []
for _country_indeed, _label in (("Canada", "Canada"), ("UK", "UK")):
    for _phrase in (
        'description:"financial analyst"',
        'description:"accountant"',
        'description:"recruiter"',
        'description:"product manager"',
        'title:"software engineer"',
        'title:"devops engineer"',
        'engineer description:"devops engineer"',
        'engineer description:"facilities engineer"',
        'engineer description:"safety engineer"',
        'engineer description:"reliability engineer"',
        'engineer description:"process engineer"',
        'engineer description:"hardware engineer"',
        'engineer description:"network engineer"',
        'engineer description:"manufacturing engineer"',
    ):
        CELLS.append((_phrase, _country_indeed, _label))
for _phrase in (
    'description:"project manager"',
    'description:"business analyst"',
    'description:"management consultant"',
    'description:"account executive"',
    'description:"marketing manager"',
    'description:"internal auditor"',
):
    CELLS.append((_phrase, "USA", "USA"))
for _term, _country_indeed, _label in (
    ("knowledge engineer description:python", "Singapore", "Singapore"),
    ("digital marketing description:seo", "Nigeria", "Nigeria"),
    ("insights manager description:sql", "Singapore", "Singapore"),
    ("content marketing description:seo", "Pakistan", "Pakistan"),
    ("data platform engineer description:spark", "Singapore", "Singapore"),
    ("sales operations description:salesforce", "United Arab Emirates", "UAE"),
    ("content marketing description:seo", "Singapore", "Singapore"),
    ("deep learning description:pytorch", "Singapore", "Singapore"),
    ("channel manager description:partner", "UK", "UK"),
    ("customer success description:salesforce", "Singapore", "Singapore"),
    ("performance marketing description:seo", "Nigeria", "Nigeria"),
    ("analytics lead description:sql", "Singapore", "Singapore"),
):
    CELLS.append((_term, _country_indeed, _label))

# Same office phrases and the two title searches that added jobs, across the
# countries whose keyword searches already returned the most rows.
for _country_indeed, _label in (
    ("India", "India"),
    ("Singapore", "Singapore"),
    ("Australia", "Australia"),
    ("Germany", "Germany"),
    ("France", "France"),
    ("Ireland", "Ireland"),
    ("Netherlands", "Netherlands"),
    ("Philippines", "Philippines"),
    ("Malaysia", "Malaysia"),
    ("United Arab Emirates", "UAE"),
    ("Spain", "Spain"),
    ("Mexico", "Mexico"),
    ("Brazil", "Brazil"),
    ("South Africa", "South Africa"),
    ("Israel", "Israel"),
):
    for _phrase in (
        'description:"financial analyst"',
        'description:"accountant"',
        'description:"recruiter"',
        'description:"product manager"',
        'description:"project manager"',
        'description:"business analyst"',
        'description:"marketing manager"',
        'description:"internal auditor"',
        'description:"account executive"',
        'title:"software engineer"',
        'title:"devops engineer"',
        'engineer description:"software engineer"',
        'engineer description:"data engineer"',
        'engineer description:"process engineer"',
        'engineer description:"manufacturing engineer"',
    ):
        CELLS.append((_phrase, _country_indeed, _label))
for _term, _country_indeed, _label in (
    ("customer experience description:crm", "Singapore", "Singapore"),
    ("marketing manager description:seo", "Nigeria", "Nigeria"),
    ("field marketing description:seo", "Singapore", "Singapore"),
    ("customer data platform description:sql", "Singapore", "Singapore"),
    ("support engineer description:linux", "United Arab Emirates", "UAE"),
    ("customer success manager description:salesforce", "Singapore", "Singapore"),
    ("growth marketing description:seo", "Pakistan", "Pakistan"),
    ("partnerships manager description:partner", "Singapore", "Singapore"),
    ("model risk description:python", "India", "India"),
    ("sales operations description:salesforce", "Singapore", "Singapore"),
    ("market risk description:python", "Singapore", "Singapore"),
    ("brand manager description:marketing", "Singapore", "Singapore"),
    ("data quality description:sql", "Hong Kong", "Hong Kong"),
    ("cloud data engineer description:aws", "Singapore", "Singapore"),
    ("people analytics description:sql", "Singapore", "Singapore"),
    ("lead data engineer description:spark", "Singapore", "Singapore"),
    ("marketing manager description:seo", "India", "India"),
    ("data manager description:sql", "Hong Kong", "Hong Kong"),
    ("AI platform engineer description:python", "Singapore", "Singapore"),
    ("product marketing description:b2b", "Singapore", "Singapore"),
    ("knowledge engineer description:python", "United Arab Emirates", "UAE"),
    ("data consultant description:sql", "Singapore", "Singapore"),
    ("solutions engineer description:software", "Malaysia", "Malaysia"),
    ("data reliability engineer description:sql", "Singapore", "Singapore"),
):
    CELLS.append((_term, _country_indeed, _label))


def main() -> int:
    con = connect("lighthouse")
    setup(con)
    work = [(term, "USA", COUNTRY) for term in TERMS] + CELLS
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
