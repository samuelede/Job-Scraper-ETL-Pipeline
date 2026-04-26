# DWP Find-a-Job ETL Pipeline

A production-ready Python ETL pipeline that scrapes job listings from
[findajob.dwp.gov.uk](https://findajob.dwp.gov.uk), cleans the data, and
loads it into a relational database (SQLite by default; PostgreSQL in
production).

---

## Project Rationale

The DWP "Find a Job" service is the UK government's national job board.
This pipeline makes its listings queryable and storable for downstream
analysis — job-market research, alerting systems, or aggregation into a
wider data product — without relying on an official API (none is publicly
available).

---

## Directory Structure

```
job_scraper/
├── etl.py              # Main pipeline: Extract → Transform → Load
├── db.py               # SQLAlchemy engine, Job model, session context manager
├── requirements.txt    # Python dependencies
├── .env.example        # Template for environment variables (copy → .env)
├── .gitignore          # Excludes .env, *.db, __pycache__, venvs
└── README.md           # This file
```

---

## Prerequisites

| Requirement | Version |
|---|---|
| Python | 3.10 or higher (tested on 3.14) |
| pip | Latest recommended |
| PostgreSQL *(optional)* | 14+ if not using SQLite |

---

## Setup

### 1 — Clone the repository

```bash
git clone https://github.com/your-org/job-scraper.git
cd job-scraper
```

### 2 — Create and activate a virtual environment

```bash
python -m venv .venv
source .venv/bin/activate        # macOS / Linux
.venv\Scripts\activate           # Windows
```

### 3 — Install dependencies

```bash
pip install -r requirements.txt
```

### 4 — Configure environment variables

```bash
cp .env.example .env
```

Open `.env` in your editor and set the appropriate values.

**SQLite (simplest — no server required):**
```dotenv
DB_TYPE=sqlite
DB_SQLITE_PATH=jobs.db
```

**PostgreSQL:**
```dotenv
DB_TYPE=postgresql
DB_HOST=localhost
DB_PORT=5432
DB_NAME=jobs_db
DB_USER=jobs_user
DB_PASSWORD=your_secure_password
```

> ⚠️ Never commit `.env` to version control. It is listed in `.gitignore`.

---

## Running the Pipeline

### Broad nationwide scrape (default)

```bash
python etl.py
```

The default keyword is `"a"` — a single letter that matches the vast majority
of listings without triggering the server's empty-query validation. The site
currently holds ~118,000 live jobs across ~11,800 pages, so an uncapped run
will take several hours. Use one of the scoping options below in practice.

### Recommended: filter by recency (best for scheduled runs)

```bash
python etl.py --days 1     # jobs posted since yesterday  (~50–200 pages)
python etl.py --days 3     # jobs posted in the last 3 days
python etl.py --days 14    # jobs posted in the last 14 days
python etl.py --days 30    # jobs posted in the last 30 days
```

`--days` maps to the site's server-side `f=` filter, so the page count is
reduced before pagination even begins. This is the recommended approach for
daily cron jobs — a `--days 1` run typically completes in under 5 minutes.

### Filter by keyword and/or location

```bash
python etl.py --keyword "data engineer"
python etl.py --keyword "data engineer" --location london
python etl.py --keyword nurse --location manchester --days 14
```

### Hard page cap (useful for testing / development)

```bash
python etl.py --max-pages 3    # ~30 jobs, completes in ~10 seconds
python etl.py --max-pages 20   # ~200 jobs, completes in ~1–2 minutes
```

### All CLI options

```
usage: etl.py [-h] [--keyword KEYWORD] [--location LOCATION]
              [--max-pages MAX_PAGES] [--days {1,3,14,30}]
              [--batch-size BATCH_SIZE]

options:
  --keyword      Search keyword (default: "a" — broad nationwide scrape)
  --location     Location filter, e.g. "london", "manchester" (default: nationwide)
  --max-pages    Hard cap on pages fetched regardless of result count
  --days         Only fetch jobs posted in the last N days: 1 / 3 / 14 / 30
                 Recommended over --max-pages for production scheduled runs
  --batch-size   Records accumulated before each DB flush (default: 100)
```

On completion the pipeline prints a summary line:

```
2026-04-26 21:11:10  INFO  === Pipeline complete in 10.0s | extracted=30  transformed=30  inserted=30  updated=0 ===
```

### Understanding inserted vs updated

| Scenario | What you'll see |
|---|---|
| Fresh database, first run | `inserted=N  updated=0` |
| Re-running against same data | `inserted=0  updated=N` |
| Mix of new and existing URLs | `inserted=X  updated=Y` |

`updated` on a re-run is correct behaviour — the upsert logic uses the job URL
as a natural deduplication key and refreshes existing rows rather than creating
duplicates.

---

## Scale Reference

The site currently has ~118,000 live jobs displayed 10 per page:

| Scope | ~Pages | ~Time |
|---|---|---|
| `--max-pages 3` (dev/test) | 3 | ~10 s |
| `--days 1` (yesterday only) | 50–200 | 3–10 min |
| `--days 3` | 150–500 | 10–30 min |
| `--keyword "data engineer"` | 20–50 | 2–5 min |
| No cap, `q=a` nationwide | ~11,800 | 8–16 hours |

---

## URL Parameter Reference

Confirmed working parameters (from live site inspection):

| Parameter | Purpose | Example |
|---|---|---|
| `q` | Keyword — **required**, must be non-empty | `q=engineer` |
| `w` | Plain-text location filter | `w=london` |
| `p` | Page number (omit on page 1, add from page 2+) | `p=2` |
| `f` | Recency filter in days | `f=1`, `f=3`, `f=14`, `f=30` |

> The following parameters cause a **400 Bad Request** and must never be sent:
> `pp=`, `sf=`, `sd=`, `where=`, or any parameter with an empty-string value.

---

## Database Schema

The pipeline auto-creates the `jobs` table on first run:

| Column | Type | Notes |
|---|---|---|
| `id` | INTEGER | Auto-increment primary key |
| `title` | VARCHAR(500) | Job title |
| `url` | TEXT | Listing URL — unique dedup key |
| `organisation` | VARCHAR(500) | Hiring institution |
| `company` | VARCHAR(500) | Company name |
| `location` | VARCHAR(300) | Job location |
| `salary` | VARCHAR(300) | Salary range / description |
| `job_type` | VARCHAR(200) | Role / contract type |
| `closing_date` | DATETIME | Application deadline (timezone-aware UTC) |
| `scraped_at` | DATETIME | UTC timestamp of last scrape (timezone-aware) |

---

## Environment Variables Reference

| Variable | Required | Default | Description |
|---|---|---|---|
| `DB_TYPE` | No | `sqlite` | `sqlite` or `postgresql` |
| `DB_SQLITE_PATH` | No | `jobs.db` | SQLite file path |
| `DB_HOST` | If PG | — | PostgreSQL host |
| `DB_PORT` | No | `5432` | PostgreSQL port |
| `DB_NAME` | If PG | — | PostgreSQL database name |
| `DB_USER` | If PG | — | PostgreSQL username |
| `DB_PASSWORD` | If PG | — | PostgreSQL password |
| `DB_URL` | No | — | Full SQLAlchemy URL (overrides all above) |
| `DB_ECHO` | No | `false` | Log SQL to stdout (`true`/`false`) |

---

## Scheduling

The pipeline has no built-in scheduler. Use `--days 1` with your scheduler of
choice so each run only fetches the previous day's new listings.

### cron (Linux / macOS)

```cron
# Run every day at 06:00, fetching only yesterday's new jobs
0 6 * * * /path/to/.venv/bin/python /path/to/etl.py --days 1 >> /var/log/job_scraper.log 2>&1
```

### GitHub Actions

```yaml
on:
  schedule:
    - cron: "0 6 * * *"
jobs:
  scrape:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.12" }
      - run: pip install -r requirements.txt
      - run: python etl.py --days 1
        env:
          DB_TYPE: ${{ secrets.DB_TYPE }}
          DB_URL:  ${{ secrets.DB_URL }}
```

### Windows Task Scheduler

```
Program: C:\path\to\.venv\Scripts\python.exe
Arguments: C:\path\to\etl.py --days 1
Trigger: Daily at 06:00
```

### systemd timer (Linux)

Create `/etc/systemd/system/job-scraper.timer` pointing at a corresponding
`.service` unit. Provides reliable logging and dependency management.

---

## Retry & Rate-Limit Handling

- HTTP requests use exponential backoff: up to **3 retries**, starting at
  5 s, doubling each attempt.
- `429 Too Many Requests` responses honour the `Retry-After` response header
  when present.
- `400 Bad Request` responses are **never retried** — they indicate a
  parameter error and would fail identically on retry.
- `5xx` server errors are retried with backoff.
- A random crawl delay of **2–5 seconds** between page requests politely
  limits request rate.
- All retry parameters (`MAX_RETRIES`, `RETRY_BACKOFF`, `CRAWL_DELAY_MIN/MAX`)
  are module-level constants in `etl.py` and easy to adjust.

---

## Known Behaviours & Notes

**`bash: sed: command not found` on Windows**
This warning comes from the Windows shell environment and is unrelated to the
Python pipeline. It does not affect execution and can be safely ignored.

**`inserted=0 updated=N` on re-runs**
This is correct. The upsert uses the job URL as a deduplication key — existing
rows are refreshed rather than duplicated. On a genuinely fresh database you
will see `inserted=N updated=0`.

**Datetime handling**
All timestamps are stored as timezone-aware UTC datetimes using
`datetime.now(timezone.utc)`. The deprecated `datetime.utcnow()` is not used
anywhere in this codebase, ensuring compatibility with Python 3.14+.

---

## Extending the Scraper

### Add more fields

1. Update `parse_listings_from_page()` in `etl.py` with additional HTML selectors.
2. Add the field to `transform()` (cleaning logic).
3. Add a new `Column` to the `Job` model in `db.py`.
4. The table will **not** auto-migrate — run a migration or drop and recreate the DB.

### Use Playwright for JavaScript-rendered pages

If the site starts requiring JS execution:

```bash
pip install playwright
playwright install chromium
```

Replace the `requests.Session` calls in `extract()` with Playwright's
`sync_playwright()` context. The `parse_listings_from_page()` function
accepts any `BeautifulSoup` object regardless of how the HTML was fetched.

### Database migrations

For production schema changes, adopt [Alembic](https://alembic.sqlalchemy.org/):

```bash
pip install alembic
alembic init migrations
```

Point `alembic.ini` at the same `DB_URL` and generate revisions as the
model evolves.

---

## Legal & Ethical Notes

- This scraper targets publicly accessible pages and does not bypass any
  authentication.
- Review [findajob.dwp.gov.uk/terms](https://findajob.dwp.gov.uk/terms)
  before deploying.
- Use reasonable crawl delays (already configured) and avoid hammering the
  server during peak hours.
- The pipeline does not store or transmit any personal data — all scraped
  fields are public job-listing metadata.
