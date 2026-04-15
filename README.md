# IDN Financials Data Platform

[![Daily Pipeline](https://github.com/YOUR_USERNAME/idn-data-platform-github/actions/workflows/daily_pipeline.yml/badge.svg)](https://github.com/YOUR_USERNAME/idn-data-platform-github/actions/workflows/daily_pipeline.yml)
[![Weekly Report](https://github.com/YOUR_USERNAME/idn-data-platform-github/actions/workflows/weekly_report.yml/badge.svg)](https://github.com/YOUR_USERNAME/idn-data-platform-github/actions/workflows/weekly_report.yml)

> **Production-grade data engineering platform** for [idnfinancials.com](https://idnfinancials.com) — Indonesia's premier financial news portal serving **~414K active users/week**.

An end-to-end data pipeline that ingests GA4 and Google Search Console data, transforms it through a dbt modeling layer, detects anomalies via z-score analysis, and delivers automated reports to Telegram. **Zero-infrastructure** — runs entirely on GitHub Actions.

---

## 🏗️ Architecture

```
[GA4 API] + [GSC API]
      │
      ▼
GitHub Actions Runner (ubuntu-latest)
Python scripts run inside runner environment
      │
      ▼
BigQuery — asia-southeast2
  raw_ga4.events_daily
  raw_gsc.search_performance
      │
      ▼
dbt Models (separate GH Actions job)
  staging → intermediate → marts
      │
  ┌───┴──────────────┬──────────────────┐
  ▼                  ▼                  ▼
Looker Studio    Anomaly Bot        Weekly Report
(Dashboard)      (Telegram)         (Telegram Mon)
```

### Tech Stack

| Component       | Technology                  | Why                                         |
|:----------------|:----------------------------|:---------------------------------------------|
| **Orchestration** | GitHub Actions            | Zero-cost, built-in CI/CD, no infra to manage |
| **Warehouse**    | BigQuery (asia-southeast2)  | Serverless, scales to petabytes, $0 for storage tier |
| **Transform**    | dbt-bigquery                | Industry-standard SQL modeling, built-in testing |
| **Ingestion**    | Python 3.11                 | GA4 Data API + GSC API native clients        |
| **Alerting**     | Telegram Bot API            | Instant mobile notifications, free tier       |
| **Logging**      | loguru → stdout             | Structured logs auto-captured by GH Actions   |

---

## 📊 Data Models

### dbt Lineage: staging → intermediate → marts

```
raw_ga4.events_daily ──► stg_ga4__events ──┐
                                            ├──► int_articles__performance ──► fct_article_performance
raw_gsc.search_performance ──► stg_gsc__search ──┘                          │
                                                                             ├──► agg_category_traffic
stg_ga4__events ──► int_articles__categories ────────────────────────────────┘
                                                                             
stg_ga4__events ────────────────────────────────────────────────────────────► agg_hourly_traffic
```

| Layer | Model | Grain | Materialization |
|:------|:------|:------|:----------------|
| **Staging** | `stg_ga4__events` | event × page × hour | View |
| **Staging** | `stg_gsc__search` | query × page × day | View |
| **Intermediate** | `int_articles__performance` | article × day | View |
| **Intermediate** | `int_articles__categories` | article | View |
| **Marts** | `fct_article_performance` | article × day | Table |
| **Marts** | `agg_hourly_traffic` | hour × channel × day | Table |
| **Marts** | `agg_category_traffic` | category × day | Table |

### Key Derived Metrics

- **`engagement_rate`** — engaged sessions / total sessions (more reliable than bounce rate)
- **`search_to_view_ratio`** — GSC clicks / GA4 page views (content discovery efficiency)
- **`views_per_article`** — page views / article count per category (content ROI)
- **`pct_of_daily_traffic`** — hourly/category share of total daily views

---

## ⚡ Pipeline Schedule

| Time (WIB) | Cron (UTC) | Workflow | Job |
|:-----------|:-----------|:---------|:----|
| 07:00 daily | `0 0 * * *` | `daily_pipeline.yml` | ingestion → transform → report |
| 08:00 Monday | `0 1 * * 1` | `weekly_report.yml` | weekly summary + timing report |

### Daily Pipeline Flow

```
ingestion (15min timeout)
  ├── GA4 Ingestion (2-day lookback)
  └── GSC Ingestion (3-day lookback)
       │
       ▼ needs: ingestion
transform (15min timeout)
  ├── dbt deps
  ├── dbt run
  └── dbt test
       │
       ▼ needs: transform
report (10min timeout)
  ├── Anomaly Detection (z-score > 2.0)
  └── Pipeline Status → Telegram
```

---

## 🚨 Alerting

### Three notification types:

1. **Pipeline Status** (daily, after report job)
   ```
   ✅ Daily Pipeline Complete
   📥 Ingestion: ✅
   🔄 Transform: ✅
   📊 Report: ✅
   ```

2. **Anomaly Alert** (triggered when z-score > 2.0)
   ```
   🚨 Anomaly Alert — 2026-04-07
   📈 Page Views (spike)
      Current: 125,432
      14d avg: 89,200
      Change: +40.6%
      Z-score: +2.85
   ```

3. **Weekly Report** (Monday 08:00 WIB)
   ```
   📊 Weekly Report — IDN Financials
   📈 Key Metrics (WoW)
   🏆 Top 10 Articles
   📂 Category Breakdown
   ⏰ Peak Hours (WIB)
   ```

---

## 🚀 Quick Start

### Prerequisites

- Python 3.11+
- GCP project with billing enabled
- GA4 property with data
- Google Search Console verified site
- Telegram bot (from @BotFather)

### 1. Clone and setup

```bash
git clone https://github.com/YOUR_USERNAME/idn-data-platform-github.git
cd idn-data-platform-github
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env with your real values
```

### 3. GCP setup (one-time)

```bash
# Authenticate to GCP
gcloud auth login
gcloud config set project YOUR_PROJECT_ID

# Run the setup script
chmod +x deploy/setup_github_actions.sh
./deploy/setup_github_actions.sh
```

### 4. Test locally

```bash
# Test config loading
python -c "from ingestion.utils.config import load_config; print(load_config())"

# Run GA4 ingestion
python -m ingestion.ga4_ingestion

# Run GSC ingestion
python -m ingestion.gsc_ingestion

# Run dbt
dbt debug --project-dir dbt --profiles-dir ~/.dbt
dbt run --project-dir dbt --profiles-dir ~/.dbt

# Run anomaly checker
python -m reporting.anomaly_checker
```

### 5. Deploy to GitHub Actions

```bash
git add .
git commit -m "Initial pipeline setup"
git push origin main
```

Then set the remaining secrets in GitHub:
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`

---

## 📁 Project Structure

```
idn-data-platform-github/
├── .github/workflows/
│   ├── daily_pipeline.yml      ← ingestion → transform → report (07:00 WIB)
│   └── weekly_report.yml       ← weekly report every Monday (08:00 WIB)
├── ingestion/
│   ├── ga4_ingestion.py        ← GA4 Data API → BigQuery raw
│   ├── gsc_ingestion.py        ← GSC API → BigQuery raw
│   └── utils/
│       ├── bigquery_client.py  ← BQ load + MERGE dedup helper
│       ├── config.py           ← Centralized env var loader
│       └── logger.py           ← loguru-based structured logging
├── transformation/
│   └── run_dbt.py              ← Dynamic profiles.yml + dbt runner
├── reporting/
│   ├── anomaly_checker.py      ← Z-score anomaly detection
│   ├── weekly_report.py        ← Monday weekly summary
│   └── timing_report.py        ← Pipeline performance tracker
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml.example
│   └── models/
│       ├── staging/             ← Views: clean + rename raw data
│       ├── intermediate/        ← Views: business logic joins
│       └── marts/               ← Tables: dashboard-ready aggregations
├── deploy/
│   └── setup_github_actions.sh ← One-time GCP + secrets setup
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 🔐 Security

- **Service Account**: Least-privilege IAM roles (`bigquery.dataEditor`, `bigquery.jobUser`, `bigquery.dataViewer`)
- **Secrets**: SA JSON key stored as GitHub encrypted secret — never committed to repo
- **Key Rotation**: 90-day rotation policy (tracked in setup script output)
- **No hardcoded values**: All configuration via environment variables
- **Traceback safety**: `diagnose=False` in loguru prevents SA key leakage in error logs

---

## 📈 Design Decisions

| Decision | Why |
|:---------|:----|
| **WRITE_APPEND + MERGE dedup** | Safer than WRITE_TRUNCATE — failed partial writes don't destroy data |
| **2-day GA4 lookback** | GA4 data takes up to 48h to fully process |
| **3-day GSC lookback** | GSC has longer processing delay than GA4 |
| **Staging as Views** | Always fresh, zero storage cost |
| **Marts as Tables** | Looker Studio queries hit pre-computed tables for speed |
| **Z-score = 2.0 threshold** | Catches ~2.5% tail events — balanced sensitivity |
| **Sequential GH Actions jobs** | `needs:` ensures data is ready before transformation runs |

---

## 📄 License

This project is part of a Data Engineering portfolio. Built with real production data from [idnfinancials.com](https://idnfinancials.com).

---

*Built by [Your Name] — Data Engineer Portfolio Project*
