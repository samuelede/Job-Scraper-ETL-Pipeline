"""
etl.py — ETL pipeline for scraping job listings from findajob.dwp.gov.uk

Flow:
  1. Extract  — paginate through search results, scrape raw HTML
  2. Transform — clean / normalise each listing
  3. Load      — upsert records into the jobs table via SQLAlchemy

Confirmed URL behaviour (from live site inspection, April 2026):
  - A keyword (q=) is REQUIRED — bare /search returns 400
  - Location uses w= (plain text, e.g. w=london) OR loc= (numeric ID)
  - Pagination uses p=2, p=3, … (first page omits p= entirely)
  - Per-page count and sort are set in the UI, not via URL params
  - DO NOT send pp=, sf=, sd= — these cause 400 errors
"""

import logging
import re
import time
import random
from datetime import datetime, timezone
from typing import Generator
from urllib.parse import urlencode, urljoin

import requests
from bs4 import BeautifulSoup

from db import get_session, Job

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
BASE_URL   = "https://findajob.dwp.gov.uk"
SEARCH_URL = f"{BASE_URL}/search"

# Realistic browser headers — reduces likelihood of bot-detection blocks
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-GB,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": BASE_URL,
}

CRAWL_DELAY_MIN = 2.0   # seconds — polite lower bound between page requests
CRAWL_DELAY_MAX = 5.0   # seconds — polite upper bound (random jitter)
MAX_RETRIES     = 3
RETRY_BACKOFF   = 5     # seconds — doubles on each retry

# ---------------------------------------------------------------------------
# Default search parameters
#
# Rules confirmed from the live site (April 2026):
#   q   REQUIRED keyword — the server 400s without it
#   w   optional plain-text location, e.g. "london", "manchester"
#   p   page number for pages 2+ (omit on page 1)
#
# DO NOT add pp=, sf=, sd= — they are NOT accepted as URL params and
# cause 400 errors.  Per-page count / sort order are UI-only controls.
#
# The DEFAULT_KEYWORD below scrapes "all" jobs as broadly as possible.
# Pass a narrower keyword via --keyword on the CLI when needed.
# ---------------------------------------------------------------------------
DEFAULT_KEYWORD  = "a"   # single common letter → broad match, always valid
DEFAULT_LOCATION = ""    # empty = nationwide; fill in e.g. "london" to filter


# ---------------------------------------------------------------------------
# EXTRACT
# ---------------------------------------------------------------------------

def _get_with_retry(session: requests.Session, url: str, params: dict) -> requests.Response:
    """
    GET with exponential-backoff retry on connection errors and 429/5xx.
    400 errors are never retried — they indicate bad parameters.
    """
    delay = RETRY_BACKOFF
    for attempt in range(1, MAX_RETRIES + 1):
        response = session.get(url, params=params, timeout=20)

        if response.status_code == 400:
            log.error(
                "400 Bad Request — final URL: %s\n"
                "  Tip: ensure q= has a non-empty value and no unsupported "
                "params (pp, sf, sd) are present.",
                response.url,
            )
            response.raise_for_status()   # raises immediately, no retry

        if response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", delay))
            log.warning("Rate limited. Waiting %ds (attempt %d/%d)…", retry_after, attempt, MAX_RETRIES)
            time.sleep(retry_after)
            delay *= 2
            continue

        if response.status_code >= 500:
            log.warning("Server error %d on attempt %d/%d — retrying…", response.status_code, attempt, MAX_RETRIES)
            if attempt == MAX_RETRIES:
                response.raise_for_status()
            time.sleep(delay)
            delay *= 2
            continue

        response.raise_for_status()
        return response

    raise RuntimeError("Exhausted retries without a successful response")


def _build_params(keyword: str, location: str, page: int, days: int | None = None) -> dict:
    """
    Build the minimal valid query-string dict the DWP site accepts.
    Only include keys that are non-empty and supported.
    """
    params: dict = {"q": keyword}          # q= is mandatory
    if location:
        params["w"] = location             # w= is optional
    if days:
        params["f"] = days                 # f= = "since N days ago" filter
    if page > 1:
        params["p"] = page                 # p= only needed for pages 2+
    return params


def fetch_page(
    session: requests.Session,
    keyword: str,
    location: str,
    page: int,
    days: int | None = None,
) -> BeautifulSoup:
    """Fetch one search-results page and return its BeautifulSoup parse tree."""
    params = _build_params(keyword, location, page, days=days)
    log.info("Fetching page %d  [params: %s]", page, params)
    response = _get_with_retry(session, SEARCH_URL, params)
    return BeautifulSoup(response.text, "html.parser")


def get_total_pages(soup: BeautifulSoup) -> int:
    """
    Derive the total page count from the pagination links in the parsed page.

    The live site renders numbered links like:
      <a href="/search?loc=86384&p=42&q=software">42</a>
    We grab the highest p= value from those links.
    """
    max_page = 1

    # Strategy 1: pagination anchor tags that contain p= in their href
    for a in soup.select("a[href*='p=']"):
        href = a.get("href", "")
        m = re.search(r"[?&]p=(\d+)", href)
        if m:
            max_page = max(max_page, int(m.group(1)))

    if max_page > 1:
        return max_page

    # Strategy 2: parse "Results X-Y of Z" header and divide by page size
    heading = soup.find(string=re.compile(r"Results\s+\d+[-–]\d+\s+of\s+[\d,]+", re.I))
    if heading:
        nums = [int(n.replace(",", "")) for n in re.findall(r"[\d,]+", heading)]
        if len(nums) == 3:
            per_page = nums[1] - nums[0] + 1   # e.g. 1-10 → 10 per page
            total_jobs = nums[2]
            if per_page > 0:
                import math
                return math.ceil(total_jobs / per_page)

    log.warning("Could not determine total pages; assuming 1.")
    return 1


def parse_listings_from_page(soup: BeautifulSoup) -> list[dict]:
    """
    Extract raw job dicts from one search-results page.

    Actual HTML structure observed on the live site (April 2026):
      <h3><a href="/details/18178129">Software Engineer</a></h3>
      <ul>
        <li>14 April 2026</li>          ← posting/closing date
        <li><strong>NatWest Group</strong> - London, EC2M 4AA</li>
        <li>Permanent</li>
        <li>Full time</li>
      </ul>
      (salary is a <strong> sibling or inside the <ul> when present)

    No CSS class names containing "search-result" exist on the live page.
    """
    raw_jobs: list[dict] = []

    # Every job card is anchored by an <h3> whose only child is an <a> to /details/
    for h3 in soup.find_all("h3"):
        link = h3.find("a", href=re.compile(r"/details/\d+"))
        if not link:
            continue

        job: dict = {}

        # --- Title & URL ---
        job["title"] = link.get_text(strip=True)
        href = link["href"]
        job["url"] = href if href.startswith("http") else f"{BASE_URL}{href}"

        # The metadata <ul> is the next sibling element after the <h3>
        ul = h3.find_next_sibling("ul")
        if not ul:
            raw_jobs.append(job)
            continue

        li_texts = [li.get_text(" ", strip=True) for li in ul.find_all("li")]

        # --- Date: first <li> that looks like a date ---
        job["closing_date_raw"] = None
        for text in li_texts:
            if re.search(r"\d{1,2}\s+\w+\s+\d{4}", text):
                job["closing_date_raw"] = text
                break

        # --- Employer / location: <li> containing a <strong> tag ---
        job["organisation"] = None
        job["company"]      = None
        job["location"]     = None
        for li in ul.find_all("li"):
            strong = li.find("strong")
            if strong:
                # Typical format: "<strong>Company Name</strong> - Location, Postcode"
                company_name = strong.get_text(strip=True)
                job["organisation"] = company_name
                job["company"]      = company_name
                full_text = li.get_text(" ", strip=True)
                # Strip the company name + separator to isolate the location
                sep_match = re.search(r"[-–]\s*(.+)$", full_text[len(company_name):])
                if sep_match:
                    job["location"] = sep_match.group(1).strip()
                break

        # --- Salary: <li> containing a £ sign ---
        job["salary"] = None
        for text in li_texts:
            if "£" in text or re.search(r"\bper\s+(year|hour|day|annum)\b", text, re.I):
                job["salary"] = text
                break

        # --- Job type: collect remaining <li> items that look like type labels ---
        type_keywords = {
            "permanent", "contract", "temporary", "apprenticeship",
            "full time", "part time", "full-time", "part-time",
            "hybrid", "remote", "on-site",
        }
        job_types: list[str] = []
        for text in li_texts:
            if text.lower() in type_keywords or any(kw in text.lower() for kw in type_keywords):
                # Exclude the date and company lines already captured
                if not re.search(r"\d{4}", text) and "£" not in text and not (
                    job["organisation"] and job["organisation"] in text
                ):
                    job_types.append(text)
        job["job_type"] = ", ".join(job_types) if job_types else None

        raw_jobs.append(job)

    return raw_jobs


def extract(
    keyword: str = DEFAULT_KEYWORD,
    location: str = DEFAULT_LOCATION,
    max_pages: int | None = None,
    days: int | None = None,
) -> Generator[dict, None, None]:
    """
    Main extract generator.
    Yields raw job dicts scraped from all (or up to max_pages) result pages.

    Args:
        keyword:   Search keyword — MUST be non-empty (site requires q=).
        location:  Optional location string, e.g. "london".
        max_pages: Hard cap on pages fetched regardless of result count.
        days:      Only return jobs posted within the last N days.
                   Accepted values: 1, 3, 14, 30  (maps to site's f= param).
                   This is the recommended way to keep daily runs fast —
                   e.g. --days 1 fetches only yesterday's new listings.
    """
    if not keyword:
        raise ValueError(
            "keyword must not be empty — the DWP site requires q= to be set. "
            "Use DEFAULT_KEYWORD='a' to get a broad nationwide scrape."
        )

    session = requests.Session()
    session.headers.update(HEADERS)

    # --- Page 1: also used to determine total page count ---
    first_soup = fetch_page(session, keyword, location, page=1, days=days)
    total_pages = get_total_pages(first_soup)
    log.info("Total pages detected: %d", total_pages)

    if max_pages:
        total_pages = min(total_pages, max_pages)
        log.info("Capped at %d page(s) by --max-pages.", total_pages)

    yield from parse_listings_from_page(first_soup)

    for page_num in range(2, total_pages + 1):
        delay = random.uniform(CRAWL_DELAY_MIN, CRAWL_DELAY_MAX)
        log.debug("Sleeping %.1fs before next request…", delay)
        time.sleep(delay)

        soup = fetch_page(session, keyword, location, page=page_num, days=days)
        listings = parse_listings_from_page(soup)

        if not listings:
            log.warning("No listings found on page %d — stopping early.", page_num)
            break

        yield from listings


# ---------------------------------------------------------------------------
# TRANSFORM
# ---------------------------------------------------------------------------

_DATE_FORMATS = [
    "%d %B %Y",    # 14 April 2026
    "%d %b %Y",    # 14 Apr 2026
    "%Y-%m-%d",    # 2026-04-14  (ISO)
    "%d/%m/%Y",    # 14/04/2026
    "%B %d, %Y",   # April 14, 2026
]


def _parse_date(raw: str | None) -> datetime | None:
    """Try each known date format; return datetime or None."""
    if not raw:
        return None
    raw = raw.strip()
    for prefix in ("closing date:", "closing:", "apply by:", "apply before:", "posted:"):
        if raw.lower().startswith(prefix):
            raw = raw[len(prefix):].strip()
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(raw, fmt)
        except ValueError:
            continue
    log.debug("Could not parse date string: %r", raw)
    return None


def _clean_text(value: str | None) -> str | None:
    """Collapse whitespace; return None for empty results."""
    if value is None:
        return None
    cleaned = " ".join(value.split())
    return cleaned if cleaned else None


def transform(raw: dict) -> dict | None:
    """
    Clean and normalise one raw job dict.
    Returns None if title or URL is missing (record is dropped by the caller).
    """
    title = _clean_text(raw.get("title"))
    url   = _clean_text(raw.get("url"))

    if not title or not url:
        log.debug("Dropping record missing title/URL: %r", raw)
        return None

    return {
        "title":        title,
        "url":          url,
        "organisation": _clean_text(raw.get("organisation")),
        "company":      _clean_text(raw.get("company")),
        "location":     _clean_text(raw.get("location")),
        "salary":       _clean_text(raw.get("salary")),
        "job_type":     _clean_text(raw.get("job_type")),
        "closing_date": _parse_date(raw.get("closing_date_raw")),
        "scraped_at":   datetime.now(timezone.utc),
    }


# ---------------------------------------------------------------------------
# LOAD
# ---------------------------------------------------------------------------

def load(records: list[dict]) -> tuple[int, int]:
    """
    Upsert a batch of transformed job dicts.
    Uses `url` as the natural dedup key:
      existing row → update mutable fields
      new URL      → insert

    Returns (inserted_count, updated_count).
    """
    inserted = updated = 0
    with get_session() as session:
        for rec in records:
            existing = session.query(Job).filter_by(url=rec["url"]).first()
            if existing:
                for field, value in rec.items():
                    if field != "url":
                        setattr(existing, field, value)
                updated += 1
            else:
                session.add(Job(**rec))
                inserted += 1
        session.commit()
    return inserted, updated


# ---------------------------------------------------------------------------
# PIPELINE ORCHESTRATOR
# ---------------------------------------------------------------------------

def run_pipeline(
    keyword: str = DEFAULT_KEYWORD,
    location: str = DEFAULT_LOCATION,
    max_pages: int | None = None,
    days: int | None = None,
    batch_size: int = 100,
) -> None:
    """
    Run the full Extract → Transform → Load cycle.

    Args:
        keyword:    Search keyword passed to the DWP search API (required, non-empty).
        location:   Optional location string, e.g. "london".
        max_pages:  Hard page cap (None = no cap — use --days instead for production).
        days:       Only fetch jobs posted in the last N days (1 / 3 / 14 / 30).
        batch_size: Records accumulated before each DB flush.
    """
    log.info(
        "=== ETL pipeline started  [keyword=%r  location=%r  days=%r  max_pages=%r] ===",
        keyword, location, days, max_pages,
    )
    start = time.perf_counter()

    total_extracted = total_transformed = total_inserted = total_updated = 0
    batch: list[dict] = []

    for raw in extract(keyword=keyword, location=location, max_pages=max_pages, days=days):
        total_extracted += 1
        transformed = transform(raw)
        if transformed is None:
            continue
        total_transformed += 1
        batch.append(transformed)

        if len(batch) >= batch_size:
            ins, upd = load(batch)
            total_inserted += ins
            total_updated  += upd
            log.info("Batch flushed: +%d inserted / +%d updated", ins, upd)
            batch.clear()

    if batch:
        ins, upd = load(batch)
        total_inserted += ins
        total_updated  += upd

    elapsed = time.perf_counter() - start
    log.info(
        "=== Pipeline complete in %.1fs | "
        "extracted=%d  transformed=%d  inserted=%d  updated=%d ===",
        elapsed, total_extracted, total_transformed, total_inserted, total_updated,
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="DWP Find-a-Job ETL pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python etl.py                            # broad nationwide scrape (keyword="a")
  python etl.py --keyword "data engineer"  # keyword filter
  python etl.py --keyword nurse --location manchester --max-pages 5
        """,
    )
    parser.add_argument(
        "--keyword", type=str, default=DEFAULT_KEYWORD,
        help=f'Search keyword (default: "{DEFAULT_KEYWORD}" — broad nationwide scrape)',
    )
    parser.add_argument(
        "--location", type=str, default=DEFAULT_LOCATION,
        help="Location filter, e.g. 'london', 'manchester' (default: nationwide)",
    )
    parser.add_argument("--max-pages",  type=int, default=None, help="Hard cap on pages fetched")
    parser.add_argument(
        "--days", type=int, default=None, choices=[1, 3, 14, 30],
        help="Only fetch jobs posted in the last N days (1/3/14/30). "
             "Recommended for scheduled daily runs — dramatically reduces page count.",
    )
    parser.add_argument("--batch-size", type=int, default=100,  help="DB flush batch size")
    args = parser.parse_args()

    run_pipeline(
        keyword=args.keyword,
        location=args.location,
        max_pages=args.max_pages,
        days=args.days,
        batch_size=args.batch_size,
    )