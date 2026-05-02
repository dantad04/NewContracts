# asx-contracts

A federal-government-contract tracker for ASX small/mid caps. Standalone repo
for now — designed to merge cleanly into the ASX Insider Tracker once the
pipeline and backtest results are validated.

## Phase 1 goals

1. Pull 5 years of AusTender contract notices into Postgres.
2. Map ~150 ASX gov-exposed names ABN → ticker (manual seed).
3. Generate historical alerts: rolling z-score, single-large, multi-signal.
4. Backtest 30/90/180d returns vs Small Ords (XSOA) and ASX 200 Industrials.
5. Live dashboard matching the Insider Tracker aesthetic.
6. Cross-signal layer joining contract surges to Smart Money Score (post-merge).

Universe focus: ASX names with market cap below ~$3B and material federal
contract exposure. Mega-caps (banks, miners, staples) excluded — a $50M
contract doesn't move CBA. The thesis only fires for small/mid caps where
one award is a meaningful share of forward revenue.

## What's here right now

```
asx-contracts/
├── README.md                                       (this file)
├── alembic/versions/
│   └── 001_create_contract_tables.py               three core tables
├── app/
│   ├── models.py                                   SQLAlchemy ORM models
│   └── scripts/
│       └── ingest_austender.py                     bootstrap + daily ingestion
└── data/
    └── suppliers_seed.csv                          27 high-conviction names
```

Not yet built (next sessions):

- Alembic env.py / alembic.ini scaffolding (copy pattern from Insider Tracker)
- Alert engine (`app/scripts/generate_alerts.py`)
- Backtest harness (`app/scripts/backtest_alerts.py`)
- FastAPI router + dashboard pages
- Scheduler hook for daily ingestion

## Quickstart

```bash
# 1. Set up Python env (3.11+)
python -m venv .venv && source .venv/bin/activate
pip install sqlalchemy[asyncio] asyncpg httpx alembic pydantic-settings

# 2. Postgres
createdb asx_contracts
export DATABASE_URL="postgresql+asyncpg://localhost/asx_contracts"

# 3. Run migration
#    (you'll need alembic.ini + alembic/env.py — copy from Insider Tracker)
alembic upgrade head

# 4. Smoke test ingestion (one CSV file from data.gov.au)
python -m app.scripts.ingest_austender --bootstrap --limit 1 --dry-run

# 5. If smoke test parses cleanly, full bootstrap
python -m app.scripts.ingest_austender --bootstrap

# 6. Daily delta
python -m app.scripts.ingest_austender --daily
```

## Endpoints to verify on first run

The ingestion script has two endpoint constants near the top that may need
adjusting — AusTender and data.gov.au shift their URLs occasionally:

- `AUSTENDER_EXPORT_URL` — verify by doing one manual export from
  https://www.tenders.gov.au/Search/CnAdvancedSearch with browser dev tools
  open and copying the actual export URL.

- `DATA_GOV_AU_DATASET_ID` — confirm at https://data.gov.au/data by
  searching "contract notices".

If the script errors on the first request, those are the two places to look.

## Suppliers seed

`data/suppliers_seed.csv` is a starting list of 27 ASX names with material
federal exposure across defence, federal IT, services, and construction.
The `abn` column is intentionally blank — populate via ABN Lookup
(https://abr.business.gov.au) for each entity name. Many of these have
multiple bidder ABNs (Austal Ships Pty Ltd, Austal Logistics, etc.) — capture
all of them, all mapping to the same `parent_ticker`.

Workflow:

1. Run bootstrap ingestion (auto-creates `unmapped` supplier rows for every
   ABN encountered in contracts).
2. Query `SELECT abn, name, COUNT(*) FROM contracts JOIN suppliers USING
   (abn) WHERE confidence='unmapped' GROUP BY abn, name ORDER BY 3 DESC` to
   find the highest-volume unmapped suppliers.
3. Cross-reference against the seed file and `UPDATE suppliers SET
   parent_ticker, confidence='verified' WHERE abn=...`.
4. Anything not in the seed and high-volume is a name we missed — extend
   the seed file.

## Merge plan (post-validation)

When backtest results clear the bar:

1. Drop these three tables into the Insider Tracker's Alembic chain
   (renumber the migration to fit the existing sequence).
2. Move `app/models.py` content into `backend/app/models/contract.py`,
   `supplier.py`, `contract_alert.py` matching the existing per-entity-file
   convention.
3. Move `ingest_austender.py` to `backend/app/scripts/`.
4. Add to `backend/app/scheduler.py` as a daily job (mirror the existing
   `daily_cluster_update` pattern — daily at 18:30 Melbourne after markets
   close).
5. Add a new router `backend/app/routers/contracts.py` exposing
   `/api/contracts/...` and `/api/alerts/...`.
6. Add static pages `backend/app/static/contract_alerts.html` and
   `contract_backtest.html`.
7. Wire the multi-signal alert query: join `contract_alerts` to the
   existing `clusters` table on ticker + date proximity.

The schema is already shaped for this. `contract_alerts.insider_signal_id`
is a string column reserved for the post-merge FK to your cluster IDs.

## Why standalone for now

Three reasons:

1. **Clean blast radius** — the bootstrap pull is going to drop
   ~400k rows into Postgres. Doing that against the production tracker DB
   adds risk that doesn't need to be there yet.
2. **Backtest-first discipline** — the goal is to validate the alpha
   thesis before integrating. If the backtest shows alerts don't
   outperform, this gets shelved without touching anything live.
3. **Independent iteration** — we can rev the schema and ingestion logic
   freely without coordinating with Insider Tracker migrations in flight.
