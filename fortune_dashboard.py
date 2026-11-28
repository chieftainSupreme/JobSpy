"""Live view of the Fortune 1000 white-collar Indeed pull.

Run: .venv\\Scripts\\python.exe -m streamlit run fortune_dashboard.py --server.port 8502
"""

from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd
import streamlit as st

PACIFIC = ZoneInfo("America/Los_Angeles")
CAP = 950


def connect() -> duckdb.DuckDBPyConnection:
    return duckdb.connect("md:lighthouse")


def as_int(value) -> int:
    if value is None or pd.isna(value):
        return 0
    return int(value)


def clock(value) -> str:
    if value is None or pd.isna(value):
        return "—"
    text = str(value)
    return text.replace(" 0", " ").replace(":00 ", " ")


@st.cache_data(ttl=50, show_spinner=False)
def load() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    con = connect()
    try:
        summary = con.execute(
            """
            WITH companies AS (
                SELECT count(*) AS listed FROM jobspy.fortune1000_2024
            ),
            names AS (
                SELECT
                    count(*) FILTER (WHERE search_name IS NOT NULL) AS named,
                    count(*) FILTER (WHERE search_name IS NULL) AS unnamed
                FROM jobspy.fortune_names
            ),
            runs AS (
                SELECT
                    count(*) FILTER (
                        WHERE finished_at IS NOT NULL AND error IS NULL AND hours_old >= 0
                    ) AS done,
                    count(*) FILTER (WHERE finished_at IS NULL) AS running,
                    count(*) FILTER (WHERE error IS NOT NULL AND hours_old >= 0) AS errored,
                    count(*) FILTER (
                        WHERE finished_at IS NOT NULL AND error IS NULL
                          AND hours_old >= 0 AND rows_found >= 950
                    ) AS capped,
                    count(DISTINCT company) FILTER (
                        WHERE finished_at IS NOT NULL AND hours_old >= 0
                    ) AS companies_searched
                FROM jobspy.fortune_search_runs
            ),
            jobs AS (
                SELECT count(*) AS postings,
                       count(DISTINCT fortune_company) AS companies
                FROM jobspy.fortune_jobs
            )
            SELECT listed, named, unnamed, done, running, errored, capped,
                   companies_searched, postings, jobs.companies AS companies_with_jobs
            FROM companies, names, runs, jobs
            """
        ).fetchdf()
        recent = con.execute(
            """
            SELECT
                strftime(
                    (coalesce(finished_at, started_at) AT TIME ZONE 'America/Los_Angeles'),
                    '%a %I:%M %p'
                ) AS finished,
                fortune_rank AS rank,
                company,
                CASE WHEN hours_old < 0 THEN 'name' ELSE search_term END AS search,
                CASE WHEN hours_old > 0 THEN hours_old ELSE NULL END AS hours,
                rows_found AS found,
                rows_kept AS kept,
                CASE
                    WHEN finished_at IS NULL THEN 'running'
                    WHEN error IS NOT NULL THEN 'error'
                    WHEN hours_old >= 0 AND rows_found >= 950 THEN 'at cap'
                    ELSE 'saved'
                END AS result
            FROM jobspy.fortune_search_runs
            WHERE finished_at IS NOT NULL OR started_at >= now() - INTERVAL 6 HOUR
            ORDER BY coalesce(finished_at, started_at) DESC
            LIMIT 40
            """
        ).fetchdf()
        by_company = con.execute(
            """
            SELECT
                coalesce(n.fortune_rank, r.fortune_rank) AS rank,
                coalesce(n.company, r.company) AS company,
                n.search_name AS indeed_name,
                count(*) FILTER (
                    WHERE r.finished_at IS NOT NULL AND r.error IS NULL AND r.hours_old >= 0
                ) AS searches,
                coalesce(sum(r.rows_kept) FILTER (
                    WHERE r.error IS NULL AND r.hours_old >= 0
                ), 0) AS kept,
                strftime(
                    (max(r.finished_at) AT TIME ZONE 'America/Los_Angeles'),
                    '%a %I:%M %p'
                ) AS last_finish,
                CASE
                    WHEN count(*) FILTER (WHERE r.finished_at IS NULL) > 0 THEN 'running'
                    WHEN n.search_name IS NULL THEN 'no name'
                    ELSE 'saved'
                END AS result
            FROM jobspy.fortune_names n
            FULL OUTER JOIN jobspy.fortune_search_runs r USING (company)
            GROUP BY 1, 2, 3
            ORDER BY max(coalesce(r.finished_at, r.started_at)) DESC NULLS LAST
            """
        ).fetchdf()
        return summary, recent, by_company
    finally:
        con.close()


def page() -> None:
    summary, recent, by_company = load()
    row = summary.iloc[0]
    listed = as_int(row["listed"])
    named = as_int(row["named"])
    done = as_int(row["done"])
    running = as_int(row["running"])
    checked = datetime.now(PACIFIC).strftime("%I:%M:%S %p").lstrip("0")
    st.caption(
        f"White-collar Indeed search of the Fortune 1000. "
        f"Updates every minute. Last check {checked} Pacific."
    )
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Companies named", f"{named:,} of {listed:,}")
    m2.metric("Searches finished", f"{done:,}")
    m3.metric("Running now", f"{running:,}")
    m4.metric("Postings saved", f"{as_int(row['postings']):,}")
    st.progress(min(named / listed, 1.0) if listed else 0.0)
    notes = []
    if as_int(row["unnamed"]):
        notes.append(f"{as_int(row['unnamed']):,} companies had no Indeed name after retries.")
    if as_int(row["capped"]):
        notes.append(
            f"{as_int(row['capped']):,} searches hit the 1,000-result cap and were split."
        )
    if as_int(row["errored"]):
        notes.append(f"{as_int(row['errored']):,} searches failed and will be retried.")
    if notes:
        st.caption(" ".join(notes))
    if running == 0:
        st.write("Nothing is mid-search. The latest finished searches are below.")

    st.subheader("Latest searches")
    if recent.empty:
        st.write("No searches yet.")
    else:
        show = recent.copy()
        show["found"] = show["found"].map(lambda value: "—" if pd.isna(value) else str(as_int(value)))
        show["kept"] = show["kept"].map(lambda value: "—" if pd.isna(value) else str(as_int(value)))
        show["hours"] = show["hours"].map(lambda value: "" if pd.isna(value) else str(as_int(value)))
        show.columns = ["When", "Rank", "Company", "Search", "Hours", "Found", "Kept", "Result"]
        st.dataframe(show, hide_index=True, width="stretch")

    st.subheader("By company")
    if by_company.empty:
        st.write("No companies yet.")
    else:
        companies = by_company.copy()
        companies["kept"] = companies["kept"].map(lambda value: str(as_int(value)))
        companies["searches"] = companies["searches"].map(lambda value: str(as_int(value)))
        companies["rank"] = companies["rank"].map(
            lambda value: "" if pd.isna(value) else str(as_int(value))
        )
        companies.columns = [
            "Rank",
            "Company",
            "Indeed name",
            "Searches",
            "Kept",
            "Last finish",
            "Result",
        ]
        st.dataframe(companies, hide_index=True, width="stretch")

    st.subheader("Career sites")
    st.caption("Greenhouse, Lever, and Ashby for the same Fortune list. Office titles only.")
    try:
        boards, hits = load_ats()
    except Exception as exc:  # noqa: BLE001
        st.write(f"Career-site counts are not ready yet ({exc}).")
        return
    b1, b2, b3 = st.columns(3)
    b1.metric("Companies checked", f"{as_int(boards)}")
    b2.metric("Boards found", f"{as_int(hits)}")
    b3.metric("Office postings kept", f"{as_int(load_ats_kept())}")


@st.cache_data(ttl=50, show_spinner=False)
def load_ats() -> tuple[int, int]:
    con = connect()
    try:
        row = con.execute(
            """
            SELECT count(*) AS checked,
                   count(*) FILTER (WHERE ats IS NOT NULL AND error IS NULL) AS boards
            FROM jobspy.fortune_ats_runs
            """
        ).fetchone()
        return int(row[0] or 0), int(row[1] or 0)
    finally:
        con.close()


@st.cache_data(ttl=50, show_spinner=False)
def load_ats_kept() -> int:
    con = connect()
    try:
        row = con.execute(
            """
            SELECT coalesce(sum(rows_kept), 0)
            FROM jobspy.fortune_ats_runs
            WHERE error IS NULL
            """
        ).fetchone()
        return int(row[0] or 0)
    finally:
        con.close()


st.set_page_config(page_title="Fortune 1000", layout="wide")
st.title("Fortune 1000")


@st.fragment(run_every=timedelta(seconds=60))
def live_page() -> None:
    page()


live_page()
