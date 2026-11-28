"""Find and fetch jobs for a named company list, not only ats_raw.boards.

Probes Greenhouse, Lever, and Ashby. Saves new boards, then writes jobs
with descriptions into jobspy.ats_jobs.
"""

from __future__ import annotations

import json
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pandas as pd

from collect_ats_boards import normalize_lever, setup
from collect_data_jobs import connect, upsert_by_id
from collect_frontier_labs import (
    ashby_jobs,
    greenhouse_jobs,
    normalize_ashby,
    normalize_greenhouse,
)

# name, domain, extra slugs that are not the obvious domain label
COMPANIES: list[tuple[str, str, list[str]]] = [
    ("OpenAI", "openai.com", ["openai"]),
    ("Anthropic", "anthropic.com", ["anthropic"]),
    ("Google DeepMind", "deepmind.com", ["deepmind", "googledeepmind", "deepmindgoogle"]),
    ("xAI", "x.ai", ["xai", "x"]),
    ("Meta AI", "meta.com", ["meta", "facebook", "metai"]),
    ("Mistral AI", "mistral.ai", ["mistral", "mistralai"]),
    ("DeepSeek", "deepseek.com", ["deepseek"]),
    ("Moonshot AI", "moonshot.cn", ["moonshot", "kimi", "moonshotai"]),
    ("Alibaba", "alibaba.com", ["alibaba", "qwen", "alibabacloud"]),
    ("Zhipu AI", "zhipuai.cn", ["zhipu", "zhipuai", "chatglm"]),
    ("MiniMax", "minimaxi.com", ["minimax", "minimaxi"]),
    ("Cohere", "cohere.com", ["cohere"]),
    ("Thinking Machines Lab", "thinkingmachines.ai", ["thinkingmachines", "thinkingmachineslab"]),
    ("Safe Superintelligence", "ssi.inc", ["ssi", "safesuperintelligence"]),
    ("Reflection AI", "reflection.ai", ["reflection", "reflectionai"]),
    ("Microsoft", "microsoft.com", ["microsoft"]),
    ("Amazon", "amazon.com", ["amazon"]),
    ("Apple", "apple.com", ["apple"]),
    ("NVIDIA", "nvidia.com", ["nvidia"]),
    ("AMD", "amd.com", ["amd"]),
    ("Broadcom", "broadcom.com", ["broadcom"]),
    ("TSMC", "tsmc.com", ["tsmc"]),
    ("Oracle", "oracle.com", ["oracle"]),
    ("Huawei", "huawei.com", ["huawei"]),
    ("Baidu", "baidu.com", ["baidu"]),
    ("ByteDance", "bytedance.com", ["bytedance", "tiktok"]),
    ("Tencent", "tencent.com", ["tencent"]),
    ("Samsung", "samsung.com", ["samsung"]),
    ("SK Hynix", "skhynix.com", ["skhynix", "hynix"]),
    ("Micron", "micron.com", ["micron"]),
    ("CoreWeave", "coreweave.com", ["coreweave"]),
    ("Nebius", "nebius.com", ["nebius"]),
    ("Lambda", "lambda.ai", ["lambda", "lambdalabs", "lambdaai"]),
    ("Crusoe", "crusoe.ai", ["crusoe", "crusoeenergy"]),
    ("Nscale", "nscale.com", ["nscale"]),
    ("Together AI", "together.ai", ["together", "togetherai"]),
    ("Groq", "groq.com", ["groq"]),
    ("Cerebras", "cerebras.ai", ["cerebras"]),
    ("SambaNova", "sambanova.ai", ["sambanova"]),
    ("Baseten", "baseten.co", ["baseten"]),
    ("Fireworks AI", "fireworks.ai", ["fireworks", "fireworksai"]),
    ("Modal", "modal.com", ["modal", "modal-labs", "modallabs"]),
    ("Databricks", "databricks.com", ["databricks"]),
    ("Snowflake", "snowflake.com", ["snowflake"]),
    ("Scale AI", "scale.com", ["scale", "scaleai"]),
    ("Hugging Face", "huggingface.co", ["huggingface"]),
    ("Arista Networks", "arista.com", ["arista", "aristanetworks"]),
    ("ASML", "asml.com", ["asml"]),
    ("Qualcomm", "qualcomm.com", ["qualcomm"]),
    ("Intel", "intel.com", ["intel"]),
    ("Palantir", "palantir.com", ["palantir"]),
    ("Salesforce", "salesforce.com", ["salesforce"]),
    ("ServiceNow", "servicenow.com", ["servicenow"]),
    ("IBM", "ibm.com", ["ibm"]),
    ("SAP", "sap.com", ["sap"]),
    ("Adobe", "adobe.com", ["adobe"]),
    ("UiPath", "uipath.com", ["uipath"]),
    ("C3.ai", "c3.ai", ["c3", "c3ai"]),
    ("Glean", "glean.com", ["glean"]),
    ("Sierra", "sierra.ai", ["sierra"]),
    ("Decagon", "decagon.ai", ["decagon"]),
    ("Harvey", "harvey.ai", ["harvey"]),
    ("Writer", "writer.com", ["writer"]),
    ("Hebbia", "hebbia.ai", ["hebbia"]),
    ("Wonderful", "wonderful.ai", ["wonderful"]),
    ("Anysphere", "anysphere.inc", ["anysphere", "cursor"]),
    ("Cognition", "cognition.ai", ["cognition"]),
    ("Replit", "replit.com", ["replit"]),
    ("Lovable", "lovable.dev", ["lovable"]),
    ("Poolside", "poolside.ai", ["poolside"]),
    ("Vercel", "vercel.com", ["vercel"]),
    ("Supabase", "supabase.com", ["supabase"]),
    ("LangChain", "langchain.com", ["langchain"]),
    ("Perplexity", "perplexity.ai", ["perplexity"]),
    ("ElevenLabs", "elevenlabs.io", ["elevenlabs", "eleven"]),
    ("Runway", "runwayml.com", ["runway", "runwayml"]),
    ("Suno", "suno.com", ["suno", "sunomusic"]),
    ("Midjourney", "midjourney.com", ["midjourney"]),
    ("Black Forest Labs", "blackforestlabs.ai", ["blackforestlabs", "bfl"]),
    ("Character.AI", "character.ai", ["character", "characterai"]),
    ("Synthesia", "synthesia.io", ["synthesia"]),
    ("Luma AI", "lumalabs.ai", ["luma", "lumalabs"]),
    ("Stability AI", "stability.ai", ["stability", "stabilityai"]),
    ("Pika", "pika.art", ["pika", "pikalabs"]),
    ("Sakana AI", "sakana.ai", ["sakana", "sakanaai"]),
    ("Udio", "udio.com", ["udio"]),
    ("Anduril", "anduril.com", ["anduril", "andurilindustries"]),
    ("Figure", "figure.ai", ["figure", "figureai"]),
    ("Physical Intelligence", "physicalintelligence.company", ["physicalintelligence"]),
    ("Skild AI", "skild.ai", ["skild", "skildai"]),
    ("1X", "1x.tech", ["1x", "1xtechnologies"]),
    ("Waymo", "waymo.com", ["waymo"]),
    ("Tesla", "tesla.com", ["tesla"]),
    ("Prometheus", "prometheus.com", ["prometheus"]),
    ("Shield AI", "shield.ai", ["shield", "shieldai"]),
    ("Applied Intuition", "appliedintuition.com", ["appliedintuition", "applied"]),
    ("Isomorphic Labs", "isomorphiclabs.com", ["isomorphiclabs", "isomorphic"]),
    ("Abridge", "abridge.com", ["abridge"]),
    ("OpenEvidence", "openevidence.com", ["openevidence"]),
    ("Tempus AI", "tempus.com", ["tempus", "tempusai"]),
]


def get_json(url: str):
    request = Request(url, headers={"User-Agent": "Mozilla/5.0 JobSpy named-companies"})
    with urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def name_matches(company: str, board_name: str | None) -> bool:
    if not board_name:
        return True
    words = set(re.findall(r"[a-z0-9]+", company.lower()))
    board = set(re.findall(r"[a-z0-9]+", board_name.lower()))
    return bool(words & board)


def find_board(company: str, slugs: list[str]) -> tuple[str, str] | None:
    ordered = sorted({slug for slug in slugs if slug and len(slug) >= 2}, key=len, reverse=True)
    for slug in ordered:
        for ats, url in (
            ("greenhouse", f"https://boards-api.greenhouse.io/v1/boards/{slug}"),
            ("lever", f"https://api.lever.co/v0/postings/{slug}?mode=json"),
            ("ashby", f"https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true"),
        ):
            try:
                payload = get_json(url)
            except (HTTPError, URLError, TimeoutError, json.JSONDecodeError, ValueError):
                continue
            if ats == "greenhouse" and isinstance(payload, dict) and name_matches(
                company, payload.get("name")
            ):
                return ats, slug
            if ats == "lever" and isinstance(payload, list):
                return ats, slug
            if ats == "ashby" and isinstance(payload, dict) and (
                "jobs" in payload or "jobPostings" in payload
            ):
                return ats, slug
    return None


def greenhouse_with_description(slug: str) -> list[dict]:
    url = f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true"
    try:
        payload = get_json(url)
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError, ValueError):
        payload = get_json(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs")
    return list(payload.get("jobs") or [])


def fetch_jobs(company: str, domain: str, ats: str, slug: str) -> list[dict]:
    lab = {"company": company, "domain": domain, "slug": slug, "ats": ats}
    if ats == "greenhouse":
        raw = greenhouse_with_description(slug)
        rows = [normalize_greenhouse(lab, job) for job in raw]
    elif ats == "ashby":
        raw = ashby_jobs(slug)
        rows = [normalize_ashby(lab, job) for job in raw]
    else:
        payload = get_json(f"https://api.lever.co/v0/postings/{slug}?mode=json")
        rows = [normalize_lever(lab, job) for job in payload]
    for row in rows:
        row["organization_id"] = None
        row["board_slug"] = slug
    return rows


def remember_board(con, company: str, domain: str, ats: str, slug: str, jobs: int) -> None:
    exists = con.execute(
        "SELECT 1 FROM ats_raw.boards WHERE ats = ? AND slug = ?",
        [ats, slug],
    ).fetchone()
    now = datetime.now(timezone.utc)
    if exists:
        con.execute(
            """
            UPDATE ats_raw.boards
            SET last_fetched_at = ?, last_job_count = ?, is_active = true
            WHERE ats = ? AND slug = ?
            """,
            [now, jobs, ats, slug],
        )
        return
    con.execute(
        """
        INSERT INTO ats_raw.boards (
            ats, slug, company, source, discovered_query, discovered_at,
            last_fetched_at, last_job_count, is_active, domain
        ) VALUES (?, ?, ?, 'named-list', ?, ?, ?, ?, true, ?)
        """,
        [ats, slug, company, company, now, now, jobs, domain],
    )


def save_jobs(con, rows: list[dict]) -> int:
    if not rows:
        return 0
    frame = pd.DataFrame(rows)
    return upsert_by_id(con, "ats_jobs", frame)


def one(
    company: str, domain: str, extra: list[str]
) -> tuple[str, str, str, list[dict], str | None]:
    found = find_board(company, extra)
    if not found:
        return company, "", "", [], "no public Greenhouse, Lever, or Ashby board"
    ats, slug = found
    try:
        rows = fetch_jobs(company, domain, ats, slug)
    except Exception as exc:  # noqa: BLE001
        return company, ats, slug, [], str(exc)
    return company, ats, slug, rows, None


def main() -> int:
    # Stopped 2026-11-28: this script wrote ats_raw.boards, which Claude Code owns (Lighthouse AGENTS.md, one writer
    # per schema). To bring it back, write found boards to a jobspy table instead
    # (cursor_tasks/jobspy_contract_and_targets.md, section 2).
    print("Stopped: this script no longer writes ats_raw.boards.")
    return 0
    con = connect("lighthouse")
    setup(con)
    print(f"Looking up {len(COMPANIES)} companies", flush=True)
    results = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [
            pool.submit(one, name, domain, slugs)
            for name, domain, slugs in COMPANIES
        ]
        for future in as_completed(futures):
            company, ats, slug, rows, error = future.result()
            results.append((company, ats, slug, rows, error))
            if error:
                print(f"{company}: {error}", flush=True)
            else:
                print(f"{company}: {ats}:{slug} {len(rows)} jobs", flush=True)

    by_name = {name: domain for name, domain, _slugs in COMPANIES}
    written = 0
    found = 0
    for company, ats, slug, rows, error in results:
        if error or not ats:
            continue
        found += 1
        n = save_jobs(con, rows)
        remember_board(con, company, by_name[company], ats, slug, n)
        written += n
        print(f"saved {company}: {n}", flush=True)
    missing = [company for company, _ats, _slug, _rows, error in results if error]
    print(
        f"Done. companies_with_boards={found} jobs_written={written} missing={len(missing)}",
        flush=True,
    )
    for company in sorted(missing):
        print(f"  missing {company}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
