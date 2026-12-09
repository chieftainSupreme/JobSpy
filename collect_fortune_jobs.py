"""Indeed white-collar jobs for the Fortune 1000 list in jobspy.fortune1000_2024.

One company search is not enough: Indeed stops near 1,000 results. Each company
is searched by office title (engineer, analyst, manager, and so on). A title
that still comes back full is split into narrower titles, then by recency.

A company that matches no Indeed employer is renamed and probed again. The
Fortune legal name is often not the name on the posting.
"""

from __future__ import annotations

import argparse
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import duckdb
import pandas as pd

from collect_data_jobs import connect, normalize, upsert_by_id
from collect_org_jobs import compact_name, domain_root, job_matches_org
from jobspy import scrape_jobs

CAP = 950
PROBE_RESULTS = 40
PAGE_RESULTS = 1000
COUNTRY = "USA"

# Office titles. Each one is its own Indeed search so a huge employer does not
# fill the 1,000-result cap with a single title family.
TERMS = (
    "engineer",
    "analyst",
    "manager",
    "accountant",
    "consultant",
    "designer",
    "recruiter",
    "attorney",
    "counsel",
    "marketing",
    "sales",
    "scientist",
    "developer",
    "administrator",
    "underwriter",
    "actuary",
    "architect",
    "auditor",
    "director",
)

# Only used after that title itself hits the cap.
SPLITS = {
    "engineer": (
        "software",
        "data",
        "mechanical",
        "electrical",
        "systems",
        "sales",
        "project",
        "civil",
        "chemical",
        "manufacturing",
    ),
    "analyst": (
        "data",
        "business",
        "financial",
        "systems",
        "research",
        "marketing",
        "credit",
    ),
    "manager": (
        "product",
        "project",
        "program",
        "engineering",
        "sales",
        "marketing",
        "finance",
        "account",
        "office",
    ),
    "sales": (
        "account executive",
        "account manager",
        "director",
        "engineer",
        "representative",
    ),
    "consultant": ("management", "technology", "senior", "strategy"),
    "developer": ("software", "web", "java", "salesforce"),
    "director": ("engineering", "finance", "marketing", "sales", "product"),
    "marketing": ("manager", "director", "specialist", "coordinator"),
    "accountant": ("senior", "staff", "tax", "cost"),
    "designer": ("product", "graphic", "ux", "interior"),
}

TRAILING = {
    "holdings",
    "hldgs",
    "holding",
    "group",
    "companies",
    "company",
    "enterprises",
    "industries",
    "international",
    "incorporated",
    "corporation",
    "corp",
    "inc",
    "llc",
    "ltd",
    "limited",
    "co",
    "plc",
    "lp",
    "llp",
    "sa",
    "ag",
    "nv",
    "gmbh",
    "the",
}

# A longer name is never shortened to one of these. "General Motors" stays
# intact; the probe does not fall through to a search for "general".
GENERIC = {
    "general",
    "national",
    "american",
    "united",
    "first",
    "new",
    "public",
    "energy",
    "health",
    "technology",
    "services",
    "financial",
    "capital",
    "global",
    "partners",
    "group",
    "company",
    "international",
    "holdings",
}

WHITE = re.compile(
    r"\b(engineer|engineering|analyst|manager|accountant|accounting|consultant|"
    r"consulting|designer|recruiter|recruiting|attorney|counsel|lawyer|legal|"
    r"marketing|sales|scientist|developer|administrator|underwriter|actuary|"
    r"architect|director|finance|financial|auditor|audit|programmer|product|"
    r"executive|controller|treasurer|paralegal|editor|writer|strategist|"
    r"planner|economist|statistician|advisor|adviser|officer)\b",
    re.I,
)
BLUE = re.compile(
    r"\b(driver|cashier|warehouse|forklift|picker|packer|stocker|janitor|"
    r"custodian|housekeeper|cook|dishwasher|barista|bartender|welder|"
    r"mechanic|plumber|electrician|carpenter|nurse|nursing|caregiver|cna|"
    r"assembler|handler|laborer|technician|operator|attendant|crew member|"
    r"package handler)\b",
    re.I,
)

write_lock = threading.Lock()


def tokens(name: str) -> list[str]:
    text = name.lower().replace("&", " and ")
    text = text.replace(".", " ")
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return [part for part in text.split() if part and part not in {"the"}]


def _phrase(words: list[str]) -> str:
    cleaned = list(words)
    while len(cleaned) > 1 and cleaned[-1] in TRAILING:
        cleaned.pop()
    return " ".join(cleaned)


def name_variants(company: str, website: str | None) -> list[str]:
    """Legal name, then shorter guesses. The first probe that matches wins."""
    found: list[str] = []

    def add(phrase: str, *, allow_short: bool) -> None:
        phrase = _phrase(phrase.split())
        if not phrase or phrase in found:
            return
        parts = phrase.split()
        if len(parts) == 1 and parts[0] in GENERIC:
            return
        if not allow_short and len(parts) == 1 and len(parts[0]) < 4:
            return
        if len(phrase) < 2:
            return
        found.append(phrase)

    words = tokens(company)
    cleaned = _phrase(words).split() if words else []
    if cleaned:
        add(" ".join(cleaned), allow_short=True)
        if len(cleaned) >= 3:
            initials = "".join(word[0] for word in cleaned)
            if len(initials) >= 3:
                add(initials, allow_short=True)
        if len(cleaned) > 1:
            add(" ".join(cleaned[:-1]), allow_short=False)

    host = domain_root(website)
    brand = host.split(".")[0].replace("-", " ") if host else ""
    if brand:
        compact_brand = brand.replace(" ", "")
        compact_company = "".join(words)
        if compact_brand and (
            compact_brand in compact_company or compact_company in compact_brand
        ):
            add(brand, allow_short=True)
    return found[:5]


def white_collar(title: object) -> bool:
    text = str(title or "")
    if not text or text.lower() in {"nan", "none"}:
        return False
    if BLUE.search(text):
        return False
    return WHITE.search(text) is not None


def employer_match(row: pd.Series, fortune_name: str, search_name: str, domain: str) -> bool:
    if job_matches_org(row, fortune_name, domain, [search_name]):
        return True
    employer = compact_name(str(row.get("company") or ""))
    key = compact_name(search_name)
    return bool(key) and len(key) >= 6 and employer.startswith(key)


def setup(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS jobspy")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.fortune_jobs (
            id VARCHAR,
            site VARCHAR,
            job_url VARCHAR,
            job_url_direct VARCHAR,
            title VARCHAR,
            company VARCHAR,
            location VARCHAR,
            date_posted DATE,
            job_type VARCHAR,
            salary_source VARCHAR,
            interval VARCHAR,
            min_amount DOUBLE,
            max_amount DOUBLE,
            currency VARCHAR,
            is_remote BOOLEAN,
            job_level VARCHAR,
            job_function VARCHAR,
            listing_type VARCHAR,
            emails VARCHAR,
            description VARCHAR,
            company_industry VARCHAR,
            company_url VARCHAR,
            company_logo VARCHAR,
            company_url_direct VARCHAR,
            company_addresses VARCHAR,
            company_num_employees VARCHAR,
            company_revenue VARCHAR,
            company_description VARCHAR,
            skills VARCHAR,
            experience_range VARCHAR,
            company_rating DOUBLE,
            company_reviews_count BIGINT,
            vacancy_count BIGINT,
            work_from_home_type VARCHAR,
            search_term VARCHAR,
            search_country VARCHAR,
            scraped_at TIMESTAMP WITH TIME ZONE,
            organization_id INTEGER,
            organization_name VARCHAR,
            organization_domain VARCHAR,
            fortune_rank INTEGER,
            fortune_company VARCHAR,
            search_name VARCHAR,
            run_id VARCHAR,
            first_seen_at TIMESTAMP WITH TIME ZONE,
            last_seen_at TIMESTAMP WITH TIME ZONE
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.fortune_names (
            company VARCHAR PRIMARY KEY,
            fortune_rank INTEGER,
            search_name VARCHAR,
            attempts VARCHAR,
            resolved_at TIMESTAMP WITH TIME ZONE
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.fortune_search_runs (
            company VARCHAR,
            search_term VARCHAR,
            hours_old INTEGER,
            fortune_rank INTEGER,
            search_name VARCHAR,
            started_at TIMESTAMP WITH TIME ZONE,
            finished_at TIMESTAMP WITH TIME ZONE,
            rows_found INTEGER,
            rows_kept INTEGER,
            error VARCHAR,
            PRIMARY KEY (company, search_term, hours_old)
        )
        """
    )


def load_companies(con: duckdb.DuckDBPyConnection, company: str | None, limit: int) -> pd.DataFrame:
    where = ""
    params: list[object] = []
    if company:
        where = 'WHERE "Company" = ?'
        params.append(company)
    frame = con.execute(
        f"""
        SELECT
            cast("Rank" AS INTEGER) AS fortune_rank,
            "Company" AS company,
            "Website" AS website
        FROM jobspy.fortune1000_2024
        {where}
        ORDER BY cast("Rank" AS INTEGER), "Company"
        """,
        params,
    ).df()
    if limit:
        return frame.head(limit)
    return frame


def previous_found(
    con: duckdb.DuckDBPyConnection, company: str, term: str, hours_old: int
) -> int | None:
    row = con.execute(
        """
        SELECT rows_found FROM jobspy.fortune_search_runs
        WHERE company = ? AND search_term = ? AND hours_old = ?
          AND finished_at IS NOT NULL AND error IS NULL
        """,
        [company, term, hours_old],
    ).fetchone()
    if row is None:
        return None
    return int(row[0] or 0)


def saved_name(con: duckdb.DuckDBPyConnection, company: str) -> str | None:
    row = con.execute(
        """
        SELECT search_name FROM jobspy.fortune_names
        WHERE company = ? AND search_name IS NOT NULL
        """,
        [company],
    ).fetchone()
    return row[0] if row else None


def record_name(
    con: duckdb.DuckDBPyConnection,
    company: str,
    rank: int,
    search_name: str | None,
    attempts: list[str],
) -> None:
    with write_lock:
        con.execute(
            """
            INSERT OR REPLACE INTO jobspy.fortune_names
                (company, fortune_rank, search_name, attempts, resolved_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            [company, rank, search_name, " | ".join(attempts), datetime.now(timezone.utc)],
        )


def mark_started(
    con: duckdb.DuckDBPyConnection,
    company: str,
    rank: int,
    search_name: str,
    term: str,
    hours_old: int,
    started: datetime,
) -> None:
    with write_lock:
        con.execute(
            """
            INSERT OR REPLACE INTO jobspy.fortune_search_runs
                (company, search_term, hours_old, fortune_rank, search_name,
                 started_at, finished_at, rows_found, rows_kept, error)
            VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL)
            """,
            [company, term, hours_old, rank, search_name, started],
        )


def record_run(
    con: duckdb.DuckDBPyConnection,
    company: str,
    rank: int,
    search_name: str,
    term: str,
    hours_old: int,
    found: int | None,
    kept: int | None,
    error: str | None,
    *,
    started: datetime,
) -> None:
    with write_lock:
        con.execute(
            """
            INSERT OR REPLACE INTO jobspy.fortune_search_runs
                (company, search_term, hours_old, fortune_rank, search_name,
                 started_at, finished_at, rows_found, rows_kept, error)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                company,
                term,
                hours_old,
                rank,
                search_name,
                started,
                datetime.now(timezone.utc),
                found,
                kept,
                error,
            ],
        )


def fetch(term: str, hours_old: int | None, results_wanted: int) -> pd.DataFrame:
    last_error = None
    jobs = None
    for attempt in range(1, 4):
        jobs = scrape_jobs(
            site_name=["indeed"],
            search_term=term,
            country_indeed=COUNTRY,
            results_wanted=results_wanted,
            hours_old=hours_old,
            verbose=0,
        )
        errors = (jobs.attrs or {}).get("errors") or {}
        if not errors:
            return jobs
        last_error = str(errors)
        time.sleep(2 * attempt)
    if jobs is None:
        raise RuntimeError(last_error or "indeed search failed")
    jobs.attrs["fortune_error"] = last_error
    return jobs


def keep_rows(
    jobs: pd.DataFrame,
    fortune_name: str,
    search_name: str,
    domain: str,
    query: str,
) -> pd.DataFrame:
    if jobs is None or jobs.empty:
        return jobs
    batch = normalize(jobs, query, COUNTRY)
    matched = batch[
        batch.apply(
            lambda row: employer_match(row, fortune_name, search_name, domain)
            and white_collar(row.get("title")),
            axis=1,
        )
    ].copy()
    return matched


def store(
    con: duckdb.DuckDBPyConnection,
    matched: pd.DataFrame,
    rank: int,
    fortune_name: str,
    search_name: str,
    domain: str,
) -> int:
    if matched is None or matched.empty:
        return 0
    matched = matched.copy()
    matched["organization_id"] = rank
    matched["organization_name"] = fortune_name
    matched["organization_domain"] = domain or None
    matched["fortune_rank"] = rank
    matched["fortune_company"] = fortune_name
    matched["search_name"] = search_name
    with write_lock:
        return upsert_by_id(con, "fortune_jobs", matched)


def probe_name(
    con: duckdb.DuckDBPyConnection,
    fortune_name: str,
    search_name: str,
    domain: str,
    rank: int,
) -> int:
    jobs = fetch(search_name, None, PROBE_RESULTS)
    error = (jobs.attrs or {}).get("fortune_error")
    if error and (jobs is None or jobs.empty):
        raise RuntimeError(error)
    if jobs is None or jobs.empty:
        return 0
    batch = normalize(jobs, search_name, COUNTRY)
    hits = batch[
        batch.apply(
            lambda row: employer_match(row, fortune_name, search_name, domain),
            axis=1,
        )
    ]
    kept = keep_rows(jobs, fortune_name, search_name, domain, search_name)
    store(con, kept, rank, fortune_name, search_name, domain)
    return len(hits)


def resolve_name(con: duckdb.DuckDBPyConnection, row: pd.Series) -> str | None:
    company = str(row["company"])
    existing = saved_name(con, company)
    if existing:
        return existing
    domain = domain_root(row["website"] if pd.notna(row["website"]) else "")
    rank = int(row["fortune_rank"])
    started = datetime.now(timezone.utc)
    mark_started(con, company, rank, "", "(name)", -1, started)
    attempts: list[str] = []
    for variant in name_variants(company, row["website"] if pd.notna(row["website"]) else None):
        attempts.append(variant)
        try:
            matched = probe_name(con, company, variant, domain, rank)
        except Exception as exc:  # noqa: BLE001
            attempts[-1] = f"{variant} (error: {exc})"
            continue
        if matched:
            record_name(con, company, rank, variant, attempts)
            record_run(
                con, company, rank, variant, "(name)", -1, matched, None, None, started=started
            )
            return variant
    record_name(con, company, rank, None, attempts)
    record_run(
        con,
        company,
        rank,
        "",
        "(name)",
        -1,
        0,
        None,
        "no Indeed name matched",
        started=started,
    )
    return None


def search_one(
    con: duckdb.DuckDBPyConnection,
    row: pd.Series,
    search_name: str,
    query: str,
    hours_old: int,
) -> tuple[int, int, str | None]:
    company = str(row["company"])
    prior = previous_found(con, company, query, hours_old)
    if prior is not None:
        return prior, 0, None
    domain = domain_root(row["website"] if pd.notna(row["website"]) else "")
    rank = int(row["fortune_rank"])
    started = datetime.now(timezone.utc)
    mark_started(con, company, rank, search_name, query, hours_old, started)
    try:
        jobs = fetch(query, hours_old or None, PAGE_RESULTS)
        error = (jobs.attrs or {}).get("fortune_error")
        found = 0 if jobs is None or jobs.empty else len(jobs)
        kept_frame = keep_rows(jobs, company, search_name, domain, query)
        kept = store(con, kept_frame, rank, company, search_name, domain)
        record_run(
            con,
            company,
            rank,
            search_name,
            query,
            hours_old,
            found,
            kept,
            error,
            started=started,
        )
        return found, kept, error
    except Exception as exc:  # noqa: BLE001
        record_run(
            con,
            company,
            rank,
            search_name,
            query,
            hours_old,
            None,
            None,
            str(exc),
            started=started,
        )
        return 0, 0, str(exc)


def run_company(con: duckdb.DuckDBPyConnection, row: pd.Series, max_terms: int) -> str:
    company = str(row["company"])
    search_name = resolve_name(con, row)
    if not search_name:
        return f"{company}: no Indeed name matched"
    queries: list[tuple[str, int]] = [
        (f"{search_name} {term}", 0) for term in TERMS[: max_terms or None]
    ]
    found_total = 0
    kept_total = 0
    index = 0
    while index < len(queries):
        query, hours_old = queries[index]
        index += 1
        found, kept, error = search_one(con, row, search_name, query, hours_old)
        found_total += found
        kept_total += kept
        if error or found < CAP:
            continue
        stem = query[len(search_name) :].strip()
        if hours_old == 0:
            children = SPLITS.get(stem, ())
            if children:
                for prefix in children:
                    child = f"{search_name} {prefix} {stem}"
                    if (child, 0) not in queries:
                        queries.append((child, 0))
            elif (query, 24) not in queries:
                queries.append((query, 24))
        elif hours_old == 24 and (query, 72) not in queries:
            queries.append((query, 72))
    return (
        f"{company}: as '{search_name}', "
        f"searches {index}, found {found_total}, kept {kept_total}"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="lighthouse")
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--company", default="", help="one Fortune company name")
    parser.add_argument(
        "--max-terms",
        type=int,
        default=0,
        help="0 runs every white-collar title. A small number is for a short test.",
    )
    parser.add_argument(
        "--show-names",
        action="store_true",
        help="print name variants and exit",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    con = connect(args.database)
    setup(con)
    companies = load_companies(con, args.company or None, args.limit)
    if args.show_names:
        for _, row in companies.iterrows():
            website = row["website"] if pd.notna(row["website"]) else None
            print(f"{row['fortune_rank']} {row['company']}: {name_variants(str(row['company']), website)}")
        return 0
    if companies.empty:
        print("No Fortune companies to search", flush=True)
        return 0
    print(
        f"White-collar Indeed search for {len(companies)} Fortune companies, "
        f"workers={args.workers}",
        flush=True,
    )
    completed = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [
            pool.submit(_thread_company, args.database, row, args.max_terms)
            for _, row in companies.iterrows()
        ]
        for future in as_completed(futures):
            completed += 1
            print(f"[{completed}/{len(companies)}] {future.result()}", flush=True)
    return 0


def _thread_company(database: str, row: pd.Series, max_terms: int) -> str:
    con = connect(database)
    try:
        return run_company(con, row, max_terms)
    finally:
        con.close()


if __name__ == "__main__":
    raise SystemExit(main())
