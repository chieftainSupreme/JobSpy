"""Greenhouse and Ashby board helpers shared by the other collectors.

The frontier-lab collector itself was removed 2026-12-09: its jobs were already
in ats_raw (2,994 of 3,004 URLs). jobspy.frontier_jobs is kept as a static table.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from html import unescape
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import duckdb
import pandas as pd

from collect_data_jobs import connect, ensure_contract_columns, upsert_by_id

TAG = re.compile(r"<[^>]+>")


def fetch_json(url: str) -> dict | list:
    request = Request(url, headers={"User-Agent": "Mozilla/5.0 JobSpy frontier-labs"})
    with urlopen(request, timeout=60) as response:
        return json.loads(response.read().decode("utf-8"))


def strip_html(text: str | None) -> str | None:
    if not text:
        return None
    return unescape(TAG.sub(" ", text)).replace("\xa0", " ").strip() or None


def greenhouse_jobs(slug: str) -> list[dict]:
    url = f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true"
    payload = fetch_json(url)
    return list(payload.get("jobs") or [])


def ashby_jobs(slug: str) -> list[dict]:
    url = f"https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true"
    payload = fetch_json(url)
    return list(payload.get("jobs") or [])


def pay(comp: dict | None) -> tuple[float | None, float | None, str | None]:
    if not comp:
        return None, None, None
    for component in comp.get("summaryComponents") or []:
        if component.get("compensationType") == "Salary":
            return (
                component.get("minValue"),
                component.get("maxValue"),
                component.get("currencyCode"),
            )
    return None, None, None


def normalize_greenhouse(lab: dict, job: dict) -> dict:
    location = (job.get("location") or {}).get("name")
    departments = job.get("departments") or []
    return {
        "id": f"gh-{lab['slug']}-{job.get('id')}",
        "site": "greenhouse",
        "company": lab["company"],
        "domain": lab["domain"],
        "title": job.get("title"),
        "location": location,
        "department": departments[0]["name"] if departments else None,
        "job_url": job.get("absolute_url"),
        "description": strip_html(job.get("content")),
        "is_remote": bool(location and "remote" in location.lower()),
        "min_amount": None,
        "max_amount": None,
        "currency": None,
        "published_at": job.get("first_published") or job.get("updated_at"),
        "scraped_at": datetime.now(timezone.utc),
    }


def normalize_ashby(lab: dict, job: dict) -> dict:
    min_amount, max_amount, currency = pay(job.get("compensation"))
    return {
        "id": f"ashby-{lab['slug']}-{job.get('id')}",
        "site": "ashby",
        "company": lab["company"],
        "domain": lab["domain"],
        "title": job.get("title"),
        "location": job.get("location"),
        "department": job.get("department") or job.get("team"),
        "job_url": job.get("jobUrl") or job.get("applyUrl"),
        "description": job.get("descriptionPlain") or strip_html(job.get("descriptionHtml")),
        "is_remote": bool(job.get("isRemote")),
        "min_amount": min_amount,
        "max_amount": max_amount,
        "currency": currency,
        "published_at": job.get("publishedAt"),
        "scraped_at": datetime.now(timezone.utc),
    }


def org_ids(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    rows = con.execute(
        """
        SELECT lower(url) AS domain, organization_id
        FROM sumble_raw.organizations
        QUALIFY ROW_NUMBER() OVER (PARTITION BY lower(url) ORDER BY pulled_at DESC NULLS LAST) = 1
        """
    ).fetchall()
    return {domain: org_id for domain, org_id in rows if domain}
