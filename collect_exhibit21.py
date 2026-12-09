"""Download Exhibit 21 subsidiary lists from the latest 10-K on EDGAR.

Public Fortune companies only. Results land in jobspy.fortune_exhibit21.
SEC asks for a descriptive User-Agent and at most 10 requests a second.
"""

from __future__ import annotations

import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from html.parser import HTMLParser
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from collect_data_jobs import connect

UA = {"User-Agent": "JobSpy research collector research@example.com", "Accept": "application/json"}
EXHIBIT = re.compile(
    r"EX-21(?:\.\d+)?</td>\s*<td[^>]*>\s*<a href=\"([^\"]+)\"",
    re.I,
)
BRACKET = re.compile(r"^(.{3,160}?)\s*[\[(]([^)\]]{2,80})[\])]\s*$")
ENTITY = re.compile(
    r"(?i)\b(inc|l\.?l\.?c|ltd|l\.?p|plc|corp|corporation|gmbh|s\.a|n\.a|ag|b\.v|company|co)\b"
)
LEVEL = re.compile(r"^\d+$")
PERCENT = re.compile(r"^\d+(\.\d+)?\s*%?$")
SKIP_NAME = {
    "name",
    "subsidiary",
    "legal name",
    "name of subsidiary",
    "jurisdiction",
    "jurisdiction name",
    "location",
    "also doing business as",
    "also doing business as:",
}
DBA_LINE = re.compile(r"(?i)^also doing business as:?$")

_rate_lock = threading.Lock()
_next_at = 0.0


def limited_get(url: str) -> bytes:
    global _next_at
    with _rate_lock:
        wait = _next_at - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        _next_at = time.monotonic() + 0.2
    request = Request(url, headers=UA)
    with urlopen(request, timeout=45) as response:
        return response.read()


def get_json(url: str):
    return json.loads(limited_get(url).decode("utf-8"))


def get_text(url: str) -> str:
    return limited_get(url).decode("utf-8", "replace")


def ticker_ciks() -> dict[str, str]:
    payload = get_json("https://www.sec.gov/files/company_tickers.json")
    return {
        str(row["ticker"]).upper(): str(int(row["cik_str"]))
        for row in payload.values()
        if row.get("ticker") and row.get("cik_str")
    }


def latest_10k(cik: str) -> list[tuple[str, str]]:
    padded = cik.zfill(10)
    payload = get_json(f"https://data.sec.gov/submissions/CIK{padded}.json")
    recent = payload["filings"]["recent"]
    found = []
    for form, date, accession in zip(
        recent["form"], recent["filingDate"], recent["accessionNumber"]
    ):
        if form == "10-K":
            found.append((date, accession))
        if len(found) == 2:
            break
    return found


def exhibit_url(cik: str, accession: str) -> str | None:
    acc = accession.replace("-", "")
    page = get_text(
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc}/{accession}-index.html"
    )
    match = EXHIBIT.search(page)
    if not match:
        return None
    href = match.group(1)
    if href.startswith("http"):
        return href
    return "https://www.sec.gov" + href


class _Doc(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.rows: list[list[str]] = []
        self.lines: list[str] = []
        self._cells: list[str] | None = None
        self._cell: list[str] | None = None
        self._line: list[str] | None = None
        self._skip = 0

    def handle_starttag(self, tag, attrs):
        if tag in {"script", "style"}:
            self._skip += 1
        if self._skip:
            return
        if tag == "tr":
            self._cells = []
        elif tag in {"td", "th"} and self._cells is not None:
            self._cell = []
        elif tag == "br" and self._cell is not None:
            self._cell.append(" ")
        elif tag in {"p", "div", "li", "br"} and self._cells is None:
            self._flush_line()
            if tag != "br":
                self._line = []

    def handle_endtag(self, tag):
        if tag in {"script", "style"} and self._skip:
            self._skip -= 1
            return
        if self._skip:
            return
        if tag in {"td", "th"} and self._cell is not None:
            text = " ".join("".join(self._cell).split())
            self._cells.append(text)
            self._cell = None
        elif tag == "tr" and self._cells is not None:
            kept = [cell for cell in self._cells if cell]
            if kept:
                self.rows.append(kept)
            self._cells = None
        elif tag in {"p", "div", "li"} and self._cells is None:
            self._flush_line()

    def handle_data(self, data):
        if self._skip:
            return
        if self._cell is not None:
            self._cell.append(data)
        elif self._line is not None:
            self._line.append(data)

    def close(self):
        super().close()
        self._flush_line()

    def _flush_line(self) -> None:
        if self._line is None:
            return
        text = " ".join("".join(self._line).split())
        self._line = None
        if text:
            self.lines.append(text)


def _clean(value: str | None) -> str:
    text = re.sub(r"\s+", " ", value or "").strip(" .;-")
    return re.sub(r"\s*[\[(]\d+[\])]$", "", text).strip()


def _place(value: str | None) -> str | None:
    text = _clean(value)
    if not text or PERCENT.match(text) or text.lower() in {"na", "n/a", "none", "same"}:
        return None
    if len(text) > 80 or "subsidiary" in text.lower():
        return None
    return text


def _usable_name(name: str) -> bool:
    key = name.lower().rstrip(":")
    if len(name) < 3 or len(name) > 160 or len(name.split()) > 18:
        return False
    if key in SKIP_NAME or key.startswith("exhibit 21"):
        return False
    if key.startswith(("in accordance", "the following", "this list", "subsidiaries of")):
        return False
    if "subsidiar" in key and not ENTITY.search(name):
        return False
    return True


def _columns(cells: list[str]) -> tuple[int | None, int | None, int | None]:
    name = jur = dba = None
    for index, cell in enumerate(cells):
        low = cell.lower()
        if "jurisdiction" in low or "organiz" in low or "incorporat" in low:
            jur = index
        elif "doing business" in low or "d/b/a" in low or re.search(r"\bdba\b", low):
            dba = index
        elif low in {"name", "subsidiary", "legal name", "name of subsidiary"} or (
            "name" in low and "jurisdiction" not in low and "percent" not in low
        ):
            name = index
    return name, jur, dba


def _is_header(cells: list[str]) -> bool:
    blob = " ".join(cells).lower()
    if not any(word in blob for word in ("jurisdiction", "organiz", "incorporat", "subsidiary", "legal name")):
        return False
    return not any(ENTITY.search(cell) for cell in cells)


def subsidiaries(html: str) -> list[tuple[str, str | None]]:
    doc = _Doc()
    doc.feed(html)
    doc.close()
    found: list[tuple[str, str | None]] = []
    seen: set[str] = set()

    def add(name: str, jurisdiction: str | None) -> None:
        name = _clean(name)
        jurisdiction = _place(jurisdiction)
        if not _usable_name(name):
            return
        key = name.lower()
        if key in seen:
            return
        seen.add(key)
        found.append((name, jurisdiction))

    name_i = jur_i = dba_i = None
    for cells in doc.rows:
        if _is_header(cells):
            name_i, jur_i, dba_i = _columns(cells)
            continue
        body = cells[1:] if cells and LEVEL.match(cells[0]) else cells
        if name_i is not None and name_i < len(cells) and not LEVEL.match(cells[0]):
            name = cells[name_i]
            place = cells[jur_i] if jur_i is not None and jur_i < len(cells) else None
            trade = cells[dba_i] if dba_i is not None and dba_i < len(cells) else None
        elif name_i is not None and LEVEL.match(cells[0]) and name_i < len(cells):
            name = cells[name_i]
            place = cells[jur_i] if jur_i is not None and jur_i < len(cells) else None
            trade = cells[dba_i] if dba_i is not None and dba_i < len(cells) else None
        else:
            name = body[0] if body else ""
            place = next((cell for cell in body[1:] if _place(cell)), None)
            trade = None
        add(name, place)
        if trade and trade.lower() not in {name.lower(), "na", "n/a", "none"}:
            add(trade, place)

    dba = False
    for line in doc.lines:
        if DBA_LINE.match(line):
            dba = True
            continue
        match = BRACKET.match(line)
        if match:
            dba = False
            add(match.group(1), match.group(2))
            continue
        if dba:
            add(line, None)
    return found


def setup(con) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS jobspy")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.fortune_exhibit21 (
            fortune_company VARCHAR,
            ticker VARCHAR,
            cik VARCHAR,
            filing_date DATE,
            accession VARCHAR,
            exhibit_url VARCHAR,
            subsidiary_name VARCHAR,
            jurisdiction VARCHAR,
            loaded_at TIMESTAMP WITH TIME ZONE
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS jobspy.fortune_exhibit21_runs (
            ticker VARCHAR PRIMARY KEY,
            fortune_company VARCHAR,
            status VARCHAR,
            subsidiaries INTEGER,
            error VARCHAR,
            finished_at TIMESTAMP WITH TIME ZONE
        )
        """
    )


def already(con, ticker: str) -> bool:
    row = con.execute(
        """
        SELECT 1 FROM jobspy.fortune_exhibit21_runs
        WHERE ticker = ? AND status IN ('ok', 'no-10k', 'no-exhibit')
        """,
        [ticker],
    ).fetchone()
    return bool(row)


def save(con, company, ticker, cik, date, accession, url, rows, status, error) -> None:
    now = datetime.now(timezone.utc)
    if rows:
        con.executemany(
            """
            INSERT INTO jobspy.fortune_exhibit21
                (fortune_company, ticker, cik, filing_date, accession, exhibit_url,
                 subsidiary_name, jurisdiction, loaded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (company, ticker, cik, date, accession, url, name, place, now)
                for name, place in rows
            ],
        )
    con.execute(
        """
        INSERT OR REPLACE INTO jobspy.fortune_exhibit21_runs
            (ticker, fortune_company, status, subsidiaries, error, finished_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        [ticker, company, status, len(rows), error, now],
    )


def one(database: str, company: str, ticker: str, cik: str) -> str:
    con = connect(database)
    try:
        if already(con, ticker):
            return f"{ticker}: already loaded"
        filings = latest_10k(cik)
        if not filings:
            save(con, company, ticker, cik, None, None, None, [], "no-10k", None)
            return f"{company}: no 10-K"
        exhibit = None
        used = None
        for date, accession in filings:
            url = exhibit_url(cik, accession)
            if url:
                exhibit = url
                used = (date, accession)
                break
        if not exhibit or not used:
            date, accession = filings[0]
            save(con, company, ticker, cik, date, accession, None, [], "no-exhibit", None)
            return f"{company}: 10-K has no Exhibit 21"
        rows = subsidiaries(get_text(exhibit))
        status = "ok" if rows else "unparsed"
        save(con, company, ticker, cik, used[0], used[1], exhibit, rows, status, None)
        label = "subsidiaries" if rows else "subsidiaries, unparsed"
        return f"{company}: {len(rows)} {label}"
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError, ValueError) as exc:
        save(con, company, ticker, cik, None, None, None, [], "error", str(exc))
        return f"{company}: ERROR {exc}"
    finally:
        con.close()


def main() -> int:
    con = connect("lighthouse")
    setup(con)
    ciks = ticker_ciks()
    companies = con.execute(
        """
        SELECT "Company", upper("Ticker")
        FROM jobspy.fortune1000_2024
        WHERE "Ticker" IS NOT NULL
        ORDER BY cast("Rank" AS INTEGER)
        """
    ).fetchall()
    con.close()
    work = [(company, ticker, ciks[ticker]) for company, ticker in companies if ticker in ciks]
    missing = len(companies) - len(work)
    print(f"Exhibit 21 for {len(work)} tickers, {missing} tickers not on EDGAR", flush=True)
    done = 0
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(one, "lighthouse", *item) for item in work]
        for future in as_completed(futures):
            done += 1
            print(f"[{done}/{len(work)}] {future.result()}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
