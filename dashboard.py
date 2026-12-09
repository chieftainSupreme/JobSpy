"""Live view of the job collection in MotherDuck.

Run: .venv\\Scripts\\python.exe -m streamlit run dashboard.py
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

from collect_more_sites import BLOCKED
from keep_collecting import GTM_TERM_BATCHES

PACIFIC = ZoneInfo("America/Los_Angeles")
SOURCES = {
    "jobs": "Indeed keywords",
    "org_jobs": "Indeed companies",
    "ats_jobs": "Career boards",
    "frontier_jobs": "Frontier labs",
    "fortune_jobs": "Fortune 1000",
}


def connect() -> duckdb.DuckDBPyConnection:
    return duckdb.connect("md:lighthouse")


def pacific(value) -> datetime | None:
    if value is None or pd.isna(value):
        return None
    stamp = pd.Timestamp(value)
    if stamp.tzinfo is None:
        stamp = stamp.tz_localize("UTC")
    return stamp.tz_convert(PACIFIC).to_pydatetime()


def clock(value) -> str:
    moment = pacific(value)
    if moment is None:
        return "—"
    text = moment.strftime("%a %I:%M %p")
    return text.replace(" 0", " ")


def as_int(value) -> int:
    if value is None or pd.isna(value):
        return 0
    return int(value)


GTM_TERMS = [term for batch in GTM_TERM_BATCHES for term in batch]
GTM_BATCH = {
    term: index + 1
    for index, batch in enumerate(GTM_TERM_BATCHES)
    for term in batch
}


def age_phrase(value) -> str:
    moment = pacific(value)
    if moment is None:
        return "no writes yet"
    minutes = int((datetime.now(PACIFIC) - moment).total_seconds() // 60)
    if minutes < 1:
        return "just now"
    if minutes < 60:
        return f"{minutes} min ago"
    hours = minutes // 60
    return f"{hours} hr ago"


@st.cache_data(ttl=45, show_spinner=False)
def load_activity() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    con = connect()
    try:
        summary = con.execute(
            """
            SELECT
              count(*) AS cells,
              count(*) FILTER (WHERE finished_at IS NOT NULL AND error IS NULL) AS done,
              count(*) FILTER (WHERE error IS NOT NULL) AS errored,
              count(*) FILTER (WHERE finished_at IS NULL) AS open_cells,
              max(finished_at) AS last_finish,
              coalesce(sum(rows_found) FILTER (
                WHERE finished_at >= now() - INTERVAL 6 HOUR AND error IS NULL
              ), 0) AS found_6h
            FROM jobspy.search_runs
            WHERE site = 'indeed'
              AND search_term IN (SELECT unnest(?::VARCHAR[]))
            """,
            [GTM_TERMS],
        ).fetchdf()
        terms = con.execute(
            """
            SELECT search_term,
                   count(*) AS cells,
                   count(*) FILTER (WHERE finished_at IS NOT NULL AND error IS NULL) AS done,
                   count(*) FILTER (WHERE error IS NOT NULL) AS errored,
                   coalesce(sum(rows_found) FILTER (WHERE error IS NULL), 0) AS found,
                   max(finished_at) AS last_finish
            FROM jobspy.search_runs
            WHERE site = 'indeed'
              AND search_term IN (SELECT unnest(?::VARCHAR[]))
            GROUP BY 1
            """,
            [GTM_TERMS],
        ).fetchdf()
        pace = con.execute(
            """
            SELECT strftime(
                     time_bucket(
                       INTERVAL '15 minutes',
                       finished_at AT TIME ZONE 'America/Los_Angeles'
                     ),
                     '%m-%d %H:%M'
                   ) AS bucket,
                   count(*) AS searches,
                   coalesce(sum(rows_found), 0) AS found
            FROM jobspy.search_runs
            WHERE site = 'indeed'
              AND search_term IN (SELECT unnest(?::VARCHAR[]))
              AND finished_at >= now() - INTERVAL 24 HOUR
              AND error IS NULL
            GROUP BY 1
            ORDER BY 1
            """,
            [GTM_TERMS],
        ).fetchdf()
        return summary, terms, pace
    finally:
        con.close()


@st.cache_data(ttl=90, show_spinner=False)
def load_holdings() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    con = connect()
    try:
        totals = con.execute(
            """
            SELECT 'jobs' AS source, count(*) AS jobs,
                   count(*) FILTER (
                     WHERE description IS NOT NULL AND length(description) > 40
                   ) AS with_description,
                   max(scraped_at) AS last_write
            FROM jobspy.jobs
            UNION ALL
            SELECT 'org_jobs', count(*),
                   count(*) FILTER (
                     WHERE description IS NOT NULL AND length(description) > 40
                   ),
                   max(scraped_at)
            FROM jobspy.org_jobs
            UNION ALL
            SELECT 'ats_jobs', count(*),
                   count(*) FILTER (
                     WHERE description IS NOT NULL AND length(description) > 40
                   ),
                   max(scraped_at)
            FROM jobspy.ats_jobs
            UNION ALL
            SELECT 'frontier_jobs', count(*),
                   count(*) FILTER (
                     WHERE description IS NOT NULL AND length(description) > 40
                   ),
                   max(scraped_at)
            FROM jobspy.frontier_jobs
            UNION ALL
            SELECT 'fortune_jobs', count(*),
                   count(*) FILTER (
                     WHERE description IS NOT NULL AND length(description) > 40
                   ),
                   max(scraped_at)
            FROM jobspy.fortune_jobs
            """
        ).fetchdf()
        boards = con.execute(
            """
            SELECT site, count(*) AS jobs, count(DISTINCT company) AS companies
            FROM jobspy.ats_jobs
            GROUP BY 1
            ORDER BY jobs DESC
            """
        ).fetchdf()
        writes = con.execute(
            """
            WITH parts AS (
              SELECT CASE site
                     WHEN 'linkedin' THEN 'LinkedIn'
                     WHEN 'glassdoor' THEN 'Glassdoor'
                     WHEN 'zip_recruiter' THEN 'ZipRecruiter'
                     WHEN 'indeed' THEN 'Indeed keywords'
                     ELSE coalesce(site, 'Indeed keywords')
                   END AS source,
                   scraped_at
            FROM jobspy.jobs
              UNION ALL SELECT 'Indeed companies', scraped_at FROM jobspy.org_jobs
              UNION ALL SELECT 'Career boards', scraped_at FROM jobspy.ats_jobs
              UNION ALL SELECT 'Frontier labs', scraped_at FROM jobspy.frontier_jobs
              UNION ALL SELECT 'Fortune 1000', scraped_at FROM jobspy.fortune_jobs
            )
            SELECT strftime(
                     time_bucket(
                       INTERVAL '15 minutes',
                       scraped_at AT TIME ZONE 'America/Los_Angeles'
                     ),
                     '%m-%d %H:%M'
                   ) AS bucket,
                   source,
                   count(*) AS jobs
            FROM parts
            WHERE scraped_at >= now() - INTERVAL 24 HOUR
            GROUP BY 1, 2
            ORDER BY 1, 2
            """
        ).fetchdf()
        return totals, boards, writes
    finally:
        con.close()


ATS_RAW_VENDORS = [
    "greenhouse", "lever", "ashby", "recruitee", "workable", "workday",
    "smartrecruiters", "teamtailor", "breezy", "personio", "rippling",
]


@st.cache_data(ttl=240, show_spinner=False)
def load_pipeline() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Counts from the Claude Code side of the pipeline: ats_raw, freehire_raw and the deduped jobs_core table."""
    con = connect()
    try:
        raw_parts = " UNION ALL ".join(
            # timezone('UTC', ...) returns a plain UTC timestamp; tz-aware values would need pytz to fetch.
            f"SELECT '{v}' AS name, count(*) AS jobs, timezone('UTC', max(last_seen_at)) AS last_write "
            f"FROM ats_raw.{v}_postings"
            for v in ATS_RAW_VENDORS
        )
        raw = con.execute(
            f"""
            SELECT 'ATS boards (ats_raw)' AS source, sum(jobs) AS jobs, max(last_write) AS last_write
            FROM ({raw_parts})
            UNION ALL
            SELECT 'freehire', count(*), timezone('UTC', max(scraped_at)) FROM freehire_raw.postings
            UNION ALL
            SELECT 'Common Crawl job pages', count(*), CAST(NULL AS TIMESTAMP) FROM ats_raw.cc_job_pages
            """
        ).fetchdf()
        core = con.execute(
            """
            SELECT canonical_source AS source, count(*) AS jobs
            FROM jobs_core.postings
            GROUP BY 1
            ORDER BY jobs DESC
            """
        ).fetchdf()
        return raw, core
    finally:
        con.close()


BOARD_SITES = {
    "glassdoor": "Glassdoor",
    "zip_recruiter": "ZipRecruiter",
    "linkedin": "LinkedIn",
}


@st.cache_data(ttl=45, show_spinner=False)
def load_board_sites() -> tuple[pd.DataFrame, pd.DataFrame]:
    con = connect()
    try:
        jobs = con.execute(
            """
            SELECT site,
                   count(*) AS jobs,
                   count(*) FILTER (
                     WHERE description IS NOT NULL AND length(description) > 40
                   ) AS with_description,
                   timezone('UTC', max(scraped_at)) AS last_write
            FROM jobspy.jobs
            WHERE site IN ('glassdoor', 'zip_recruiter', 'linkedin')
            GROUP BY 1
            """
        ).fetchdf()
        runs = con.execute(
            """
            SELECT site,
                   count(*) AS cells,
                   count(*) FILTER (WHERE finished_at IS NOT NULL AND error IS NULL) AS done,
                   count(*) FILTER (WHERE error IS NOT NULL) AS errored,
                   count(*) FILTER (WHERE finished_at IS NULL) AS open_cells,
                   coalesce(sum(rows_found) FILTER (WHERE error IS NULL), 0) AS found,
                   timezone('UTC', max(finished_at)) AS last_finish
            FROM jobspy.search_runs
            WHERE site IN ('glassdoor', 'zip_recruiter', 'linkedin')
            GROUP BY 1
            """
        ).fetchdf()
        return jobs, runs
    finally:
        con.close()


def status_line(last_finish, open_cells: int) -> str:
    moment = pacific(last_finish)
    if moment is None:
        return "No finished go-to-market search yet."
    minutes = (datetime.now(PACIFIC) - moment).total_seconds() / 60
    when = clock(last_finish)
    if open_cells == 0:
        return f"Go-to-market searches are finished. Last one at {when}."
    if minutes < 5:
        return f"Go-to-market searches are finishing. Last one at {when}."
    if minutes < 20:
        return f"Last go-to-market search finished at {when}."
    return f"Go-to-market searches look stopped. Last finish was {when}."


def tail_text(path: Path, max_bytes: int = 24000) -> list[str]:
    try:
        with path.open("rb") as handle:
            handle.seek(0, 2)
            handle.seek(max(0, handle.tell() - max_bytes))
            raw = handle.read().decode("utf-8", "replace")
    except FileNotFoundError:
        return []
    interesting = [
        line
        for line in raw.splitlines()
        if line.startswith("[") or line.startswith("Done.") or "searches across" in line
    ]
    return interesting[-12:]


def load_live_runs() -> pd.DataFrame:
    con = connect()
    try:
        return con.execute(
            """
            SELECT search_term, search_country, site,
                   timezone('UTC', started_at) AS started_at,
                   timezone('UTC', finished_at) AS finished_at,
                   rows_found, error
            FROM jobspy.search_runs
            WHERE site IN ('glassdoor-open', 'zip_recruiter-open')
            """
        ).fetchdf()
    finally:
        con.close()


def open_search_total() -> int:
    log_path = Path(__file__).resolve().parent / "logs" / "open_companies.log"
    try:
        text = log_path.read_text(encoding="utf-8", errors="replace")
    except FileNotFoundError:
        return 0
    for line in reversed(text.splitlines()):
        if line.endswith("company searches on Glassdoor/ZipRecruiter"):
            count = line.split(" ", 1)[0]
            return int(count) if count.isdigit() else 0
    return 0


def live_result(error: object) -> str:
    if error is None or pd.isna(error) or not str(error).strip():
        return "saved"
    if str(error) == BLOCKED:
        return "blocked at cap"
    return "error"


def live_monitor() -> None:
    runs = load_live_runs()
    planned = open_search_total()
    done = blocked = errors = running = 0
    found = 0
    current = None
    recent = []
    for row in runs.itertuples(index=False):
        if pd.isna(row.finished_at):
            running += 1
            if current is None or (
                pacific(row.started_at) or datetime.min.replace(tzinfo=PACIFIC)
            ) > (pacific(current.started_at) or datetime.min.replace(tzinfo=PACIFIC)):
                current = row
            continue
        result = live_result(row.error)
        if result == "blocked at cap":
            blocked += 1
            found += as_int(row.rows_found)
        elif result == "error":
            errors += 1
        else:
            done += 1
            found += as_int(row.rows_found)
        recent.append(row)
    recent.sort(key=lambda row: pacific(row.finished_at) or datetime.min.replace(tzinfo=PACIFIC), reverse=True)
    finished = done + blocked
    total = planned or finished

    refreshed = datetime.now(PACIFIC).strftime("%I:%M:%S %p").lstrip("0")
    st.subheader("Live scrape")
    st.caption(
        f"Company searches from the data-title results. Updates every 10 seconds. "
        f"Last check {refreshed} Pacific."
    )
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Searches finished", f"{finished:,} of {total:,}")
    m2.metric("Blocked at cap", f"{blocked:,}")
    m3.metric("Running now", f"{running:,}")
    m4.metric("Postings kept", f"{found:,}")
    st.progress(min(finished / total, 1.0) if total else 0.0)
    if errors:
        st.caption(f"{errors:,} searches failed and will be retried on the next run.")
    if current is None:
        st.write("Nothing is mid-search. The latest finished searches are below.")
    else:
        site = str(current.site).removesuffix("-open")
        st.write(
            f"Scraping **{BOARD_SITES.get(site, site)}** "
            f"for **{current.search_term}** in **{current.search_country}**, "
            f"started {age_phrase(current.started_at)}."
        )
    if recent:
        show = pd.DataFrame(
            [
                {
                    "When": clock(row.finished_at),
                    "Site": BOARD_SITES.get(str(row.site).removesuffix("-open"), row.site),
                    "Company": row.search_term,
                    "Place": row.search_country,
                    "Kept": as_int(row.rows_found),
                    "Result": live_result(row.error),
                }
                for row in recent[:12]
            ]
        )
        st.dataframe(show, hide_index=True, width="stretch")
    fortune_recent()
    log_lines = tail_text(Path(__file__).resolve().parent / "logs" / "open_companies.log")
    if log_lines:
        st.code("\n".join(log_lines), language="text")


@st.cache_data(ttl=10, show_spinner=False)
def load_fortune_recent() -> tuple[int, pd.DataFrame]:
    con = connect()
    try:
        saved = con.execute("SELECT count(*) FROM jobspy.fortune_jobs").fetchone()
        recent = con.execute(
            """
            SELECT
                strftime(
                    (coalesce(finished_at, started_at) AT TIME ZONE 'America/Los_Angeles'),
                    '%a %I:%M %p'
                ) AS finished,
                company,
                search_term,
                coalesce(rows_found, 0) AS found,
                coalesce(rows_kept, 0) AS kept
            FROM jobspy.fortune_search_runs
            WHERE search_term <> '(name)'
            ORDER BY coalesce(finished_at, started_at) DESC
            LIMIT 12
            """
        ).fetchdf()
        return as_int(saved[0] if saved else 0), recent
    finally:
        con.close()


def fortune_recent() -> None:
    saved, recent = load_fortune_recent()
    st.subheader("Fortune 1000")
    st.caption(f"{saved:,} postings saved in jobspy.fortune_jobs.")
    if recent.empty:
        st.write("No Fortune searches yet.")
        return
    show = pd.DataFrame(
        {
            "When": recent["finished"].map(lambda value: "" if pd.isna(value) else str(value)),
            "Company": recent["company"].map(lambda value: "" if pd.isna(value) else str(value)),
            "Search": recent["search_term"].map(lambda value: "" if pd.isna(value) else str(value)),
            "Found": recent["found"].map(lambda value: str(as_int(value))),
            "Kept": recent["kept"].map(lambda value: str(as_int(value))),
        }
    )
    st.dataframe(show, hide_index=True, width="stretch")


def main() -> None:
    refreshed = datetime.now(PACIFIC).strftime("%I:%M %p").lstrip("0")
    st.caption(
        f"MotherDuck lighthouse.jobspy, refreshed {refreshed} Pacific. "
        "A bar counts the latest save of each job, so the same posting moves into a newer slot when a search finds it again."
    )

    st.subheader("Glassdoor, ZipRecruiter, and LinkedIn")
    site_jobs, site_runs = load_board_sites()
    site_jobs = site_jobs.set_index("site")
    site_runs = site_runs.set_index("site")
    s1, s2, s3 = st.columns(3)
    for column, site in zip((s1, s2, s3), ("glassdoor", "zip_recruiter", "linkedin")):
        stored = as_int(site_jobs.loc[site, "jobs"]) if site in site_jobs.index else 0
        described = (
            as_int(site_jobs.loc[site, "with_description"]) if site in site_jobs.index else 0
        )
        done = as_int(site_runs.loc[site, "done"]) if site in site_runs.index else 0
        cells = as_int(site_runs.loc[site, "cells"]) if site in site_runs.index else 0
        open_cells = as_int(site_runs.loc[site, "open_cells"]) if site in site_runs.index else 0
        column.metric(
            BOARD_SITES[site],
            f"{stored:,}",
            f"{described:,} with a description",
            delta_color="off",
        )
        if cells:
            column.progress(
                min(done / cells, 1.0),
                text=f"{done:,} of {cells:,} searches done, {open_cells:,} running",
            )
    site_table = []
    for site, label in BOARD_SITES.items():
        site_table.append(
            {
                "Site": label,
                "Jobs stored": as_int(site_jobs.loc[site, "jobs"]) if site in site_jobs.index else 0,
                "With a description": as_int(site_jobs.loc[site, "with_description"]) if site in site_jobs.index else 0,
                "Searches done": as_int(site_runs.loc[site, "done"]) if site in site_runs.index else 0,
                "Searches": as_int(site_runs.loc[site, "cells"]) if site in site_runs.index else 0,
                "Errors": as_int(site_runs.loc[site, "errored"]) if site in site_runs.index else 0,
                "Postings found": as_int(site_runs.loc[site, "found"]) if site in site_runs.index else 0,
                "Last write": clock(site_jobs.loc[site, "last_write"]) if site in site_jobs.index else "—",
            }
        )
    st.dataframe(pd.DataFrame(site_table), hide_index=True, width="stretch")

    activity = st.container()
    with activity:
        summary, terms, pace = load_activity()
        row = summary.iloc[0]
        done = as_int(row["done"])
        cells = as_int(row["cells"])
        errored = as_int(row["errored"])
        open_cells = as_int(row["open_cells"])
        st.subheader(status_line(row["last_finish"], open_cells))
        c1, c2, c3, c4 = st.columns(4)
        c1.metric(
            "GTM searches done",
            f"{done:,}",
            f"{open_cells:,} still open",
            delta_color="off",
        )
        c2.metric("GTM search errors", f"{errored:,}")
        c3.metric("Postings fetched, last 6 hours", f"{as_int(row['found_6h']):,}")
        c4.metric("Last GTM finish", age_phrase(row["last_finish"]))
        if cells:
            st.progress(
                min(done / cells, 1.0),
                text=f"{done:,} of {cells:,} go-to-market country searches finished",
            )

        left, right = st.columns(2)
        with left:
            st.markdown("**GTM searches finished**")
            if pace.empty:
                st.write("None in the last 24 hours.")
            else:
                chart = (
                    alt.Chart(pace)
                    .mark_bar()
                    .encode(
                        x=alt.X("bucket:N", title="Pacific time", sort=None),
                        y=alt.Y("searches:Q", title="Searches"),
                        tooltip=["bucket", "searches", "found"],
                    )
                    .properties(height=220)
                )
                st.altair_chart(chart, width="stretch")
        with right:
            st.markdown("**By title**")
            show = terms.copy()
            show["batch"] = show["search_term"].map(GTM_BATCH)
            show["last_finish"] = show["last_finish"].map(clock)
            show = show.sort_values(["batch", "search_term"])
            show = show[["batch", "search_term", "done", "cells", "errored", "found", "last_finish"]]
            show.columns = ["Batch", "Title", "Done", "Countries", "Errors", "Postings found", "Last finish"]
            st.dataframe(show, hide_index=True, width="stretch", height=280)

    st.subheader("Jobs on hand")
    with st.spinner("Counting jobs in MotherDuck"):
        totals, boards, writes = load_holdings()
    totals = totals.set_index("source")
    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("Indeed keywords", f"{int(totals.loc['jobs', 'jobs']):,}")
    m2.metric(
        "With a description",
        f"{int(totals.loc['jobs', 'with_description']):,}",
    )
    m3.metric("Indeed companies", f"{int(totals.loc['org_jobs', 'jobs']):,}")
    m4.metric("Career boards", f"{int(totals.loc['ats_jobs', 'jobs']):,}")
    m5.metric("Fortune 1000", f"{int(totals.loc['fortune_jobs', 'jobs']):,}")

    st.markdown("**Writes in the last 24 hours**")
    if writes.empty:
        st.write("No writes in the last 24 hours.")
    else:
        stacked = (
            alt.Chart(writes)
            .mark_bar()
            .encode(
                x=alt.X("bucket:N", title="Pacific time", sort=None),
                y=alt.Y("jobs:Q", title="Jobs", stack="zero"),
                color=alt.Color(
                    "source:N",
                    title=None,
                    scale=alt.Scale(scheme="tableau10"),
                ),
                tooltip=["bucket", "source", "jobs"],
            )
            .properties(height=280)
        )
        st.altair_chart(stacked, width="stretch")

    holding = pd.DataFrame(
        {
            "Source": [SOURCES[name] for name in totals.index],
            "Jobs": [int(value) for value in totals["jobs"]],
            "With a description": [int(value) for value in totals["with_description"]],
            "Last write": [clock(value) for value in totals["last_write"]],
        }
    )
    b1, b2 = st.columns([3, 2])
    with b1:
        st.markdown("**By source**")
        st.dataframe(holding, hide_index=True, width="stretch")
    with b2:
        st.markdown("**Career boards**")
        board_view = boards.copy()
        board_view.columns = ["Site", "Jobs", "Companies"]
        st.dataframe(board_view, hide_index=True, width="stretch")

    st.subheader("Lighthouse pipeline")
    with st.spinner("Counting pipeline tables in MotherDuck"):
        raw, core = load_pipeline()
    raw_by = raw.set_index("source")
    p1, p2, p3, p4 = st.columns(4)
    p1.metric("ATS boards (ats_raw)", f"{as_int(raw_by.loc['ATS boards (ats_raw)', 'jobs']):,}")
    p2.metric("freehire", f"{as_int(raw_by.loc['freehire', 'jobs']):,}",
              f"last write {age_phrase(raw_by.loc['freehire', 'last_write'])}", delta_color="off")
    p3.metric("Common Crawl job pages", f"{as_int(raw_by.loc['Common Crawl job pages', 'jobs']):,}")
    p4.metric("Deduped postings (jobs_core)", f"{as_int(core['jobs'].sum()):,}")
    c_left, c_right = st.columns([3, 2])
    with c_left:
        st.markdown("**Raw tables**")
        raw_view = raw.copy()
        raw_view["jobs"] = raw_view["jobs"].map(as_int)
        raw_view["last_write"] = raw_view["last_write"].map(clock)
        raw_view.columns = ["Source", "Jobs", "Last write"]
        st.dataframe(raw_view, hide_index=True, width="stretch")
    with c_right:
        st.markdown("**jobs_core by source**")
        core_view = core.copy()
        core_view.columns = ["Source", "Postings"]
        st.dataframe(core_view, hide_index=True, width="stretch")
    st.caption("jobs_core changes only when dbt rebuilds it; raw tables update as collectors write.")

    st.caption("The totals below reload every 5 minutes. The live scrape above reloads every 10 seconds.")


st.set_page_config(page_title="Job collection", layout="wide")
st.title("Job collection")


@st.fragment(run_every=timedelta(seconds=10))
def live_page() -> None:
    live_monitor()


@st.fragment(run_every=timedelta(seconds=300))
def page() -> None:
    main()


live_page()
page()
