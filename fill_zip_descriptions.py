"""Fetch descriptions for ZipRecruiter rows that were saved without text.

The keyword searches are finished. Rows still missing description are job
pages that returned 429 or no job details. Each page is fetched again, and a
refusal lengthens the wait.
"""

from __future__ import annotations

from datetime import datetime, timezone

from jobspy.model import Country, DescriptionFormat, ScraperInput, Site
from jobspy.util import TLSRotating, create_session
from jobspy.ziprecruiter import ZipRecruiter

from collect_data_jobs import connect


def main() -> int:
    con = connect("lighthouse")
    rows = con.execute(
        """
        SELECT id, job_url
        FROM jobspy.jobs
        WHERE site = 'zip_recruiter'
          AND description IS NULL
          AND job_url IS NOT NULL
        ORDER BY scraped_at
        """
    ).fetchall()
    print(f"{len(rows)} ZipRecruiter jobs missing a description", flush=True)
    if not rows:
        return 0

    scraper = ZipRecruiter()
    scraper.scraper_input = ScraperInput(
        site_name=[Site.ZIP_RECRUITER],
        country_indeed=Country.USA,
        fetch_description=True,
        description_format=DescriptionFormat.MARKDOWN,
        results_wanted=1,
    )
    scraper.session = create_session(TLSRotating(None), scraper.scraper_input)
    scraper.session.impersonate = "safari"
    # The last search pace ended in HTTP 429, so start a step slower.
    ZipRecruiter.detail_delay = (2, 4)

    filled = 0
    for index, (job_id, job_url) in enumerate(rows, 1):
        details = scraper._fetch_details(str(job_id), str(job_url))
        text = details.get("description") if isinstance(details, dict) else None
        if not isinstance(text, str) or not text:
            if index % 25 == 0:
                low, high = ZipRecruiter.detail_delay
                print(
                    f"[{index}/{len(rows)}] filled {filled}, wait {low}-{high}s",
                    flush=True,
                )
            continue
        now = datetime.now(timezone.utc)
        con.execute(
            """
            UPDATE jobspy.jobs
            SET description = ?,
                scraped_at = ?,
                last_seen_at = ?
            WHERE id = ?
            """,
            [text, now, now, job_id],
        )
        filled += 1
        if index % 25 == 0 or index == len(rows):
            low, high = ZipRecruiter.detail_delay
            print(
                f"[{index}/{len(rows)}] filled {filled}, wait {low}-{high}s",
                flush=True,
            )
    print(f"Done. filled {filled} of {len(rows)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
