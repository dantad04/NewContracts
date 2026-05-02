"""AusTender Contract Notice ingestion.

Two modes:

  --bootstrap   Pull historical CN data from data.gov.au CKAN dataset (one-shot).
                Use this to backfill the last 5+ years.

  --daily       Pull recent CNs (default: last 7 days) for incremental updates.
                Wire this into your scheduler / Railway cron.

Both modes are idempotent — re-running won't duplicate. Upsert keyed on cn_id;
amendments update the existing row in place. Unknown ABNs are auto-created in
the suppliers table with confidence='unmapped' so nothing falls through the
cracks while the seed mapping is still being filled in.

Usage:
    python -m app.scripts.ingest_austender --bootstrap
    python -m app.scripts.ingest_austender --daily
    python -m app.scripts.ingest_austender --daily --since 2026-04-01
    python -m app.scripts.ingest_austender --daily --dry-run
    python -m app.scripts.ingest_austender --bootstrap --limit 1   # single-file smoke test

NOTE ON ENDPOINTS:
The exact AusTender CSV export URL pattern shifts occasionally. On first run,
do one manual export from https://www.tenders.gov.au/Search/CnAdvancedSearch
with browser dev tools open, copy the actual export URL, and update
AUSTENDER_EXPORT_URL below. The CKAN dataset ID for historical bulk should
also be confirmed via https://data.gov.au/data — search "contract notices".
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import io
import logging
import os
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Iterator, Optional

import httpx
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

# Adjust to your env loader at merge time. For now, plain env var.
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+asyncpg://localhost/asx_contracts",
)

# Models. At merge time, change to the existing tracker's import path.
from app.models import Contract, Supplier  # noqa: E402

# ---------------------------------------------------------------------------
# Endpoints — VERIFY ON FIRST RUN
# ---------------------------------------------------------------------------
AUSTENDER_BASE = "https://www.tenders.gov.au"
# Approximate export endpoint. The actual URL revealed by a manual export may
# differ. Common variants observed: /Search/CnExport, /Search/Export, or a
# POST to /Search/Search with ExportFormat in the form body.
AUSTENDER_EXPORT_URL = f"{AUSTENDER_BASE}/Search/CnExport"

# CKAN package_show endpoint for data.gov.au. The dataset ID for federal
# contract data has historically been some variant of "contract-notices" or
# "australian-government-contract-data". Confirm at:
#   https://data.gov.au/data/dataset?q=contract+notices
DATA_GOV_AU_PACKAGE_SHOW = "https://data.gov.au/data/api/3/action/package_show"
DATA_GOV_AU_DATASET_ID = "australian-government-contract-data"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
log = logging.getLogger("austender")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)


# ===========================================================================
# Field parsing helpers
# ===========================================================================

def parse_date(s: Optional[str]) -> Optional[date]:
    if not s or not s.strip():
        return None
    s = s.strip()
    for fmt in (
        "%Y-%m-%d",
        "%d/%m/%Y",
        "%d-%b-%Y",
        "%d-%m-%Y",
        "%Y-%m-%dT%H:%M:%S",
    ):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    log.warning("unparseable date: %r", s)
    return None


def parse_value(s: Optional[str]) -> Optional[Decimal]:
    if not s:
        return None
    cleaned = s.replace("$", "").replace(",", "").replace("AUD", "").strip()
    if not cleaned:
        return None
    try:
        return Decimal(cleaned)
    except InvalidOperation:
        log.warning("unparseable value: %r", s)
        return None


def normalise_abn(s: Optional[str]) -> Optional[str]:
    """ABNs are 11 digits. Strip whitespace and non-digits."""
    if not s:
        return None
    digits = "".join(c for c in s if c.isdigit())
    return digits if len(digits) == 11 else None


# ===========================================================================
# CSV row → contract dict
# ===========================================================================

# AusTender CSV column names vary by export type / vintage. Try each tuple in
# order and take the first present, non-empty value.
COL_CN_ID = ("CN ID", "CNID", "Contract Notice ID")
COL_PUBLISH_DATE = ("Publish Date", "Published Date", "PublishDate")
COL_START_DATE = ("Contract Start Date", "Start Date", "ContractStart")
COL_END_DATE = ("Contract End Date", "End Date", "ContractEnd")
COL_VALUE = ("Value", "Contract Value", "TotalValue", "Amount")
COL_AGENCY = ("Agency Name", "Agency", "AgencyName")
COL_DESCRIPTION = ("Description", "Contract Description")
COL_UNSPSC = ("UNSPSC Code", "UNSPSC", "Category Code", "CategoryCode")
COL_PROCUREMENT_METHOD = ("Procurement Method", "ProcurementMethod")
COL_SUPPLIER_ABN = ("Supplier ABN", "ABN", "SupplierABN")
COL_SUPPLIER_NAME = ("Supplier Name", "SupplierName", "Vendor")
COL_AMENDMENT = ("Amendment", "Is Amendment", "IsAmendment")
COL_PARENT_CN = ("Parent CN ID", "Original CN ID", "ParentCNID")


def first_present(row: dict, keys: tuple[str, ...]) -> Optional[str]:
    for k in keys:
        v = row.get(k)
        if v and str(v).strip():
            return str(v)
    return None


def row_to_contract(row: dict) -> Optional[dict]:
    cn_id = first_present(row, COL_CN_ID)
    if not cn_id:
        return None
    publish_date = parse_date(first_present(row, COL_PUBLISH_DATE))
    if not publish_date:
        return None
    return {
        "cn_id": cn_id.strip(),
        "publish_date": publish_date,
        "start_date": parse_date(first_present(row, COL_START_DATE)),
        "end_date": parse_date(first_present(row, COL_END_DATE)),
        "value_aud": parse_value(first_present(row, COL_VALUE)),
        "agency": (first_present(row, COL_AGENCY) or "").strip(),
        "description": (first_present(row, COL_DESCRIPTION) or "").strip() or None,
        "category_unspsc": (first_present(row, COL_UNSPSC) or "").strip() or None,
        "procurement_method": (first_present(row, COL_PROCUREMENT_METHOD) or "").strip() or None,
        "supplier_abn": normalise_abn(first_present(row, COL_SUPPLIER_ABN)),
        "supplier_name_raw": (first_present(row, COL_SUPPLIER_NAME) or "").strip() or "(unknown)",
        "is_amendment": (first_present(row, COL_AMENDMENT) or "").strip().lower()
        in ("yes", "true", "1", "y"),
        "parent_cn_id": (first_present(row, COL_PARENT_CN) or "").strip() or None,
        "raw_payload": row,
    }


def parse_csv(content: bytes) -> Iterator[dict]:
    text = content.decode("utf-8-sig", errors="replace")
    reader = csv.DictReader(io.StringIO(text))
    for row in reader:
        rec = row_to_contract(row)
        if rec:
            yield rec


# ===========================================================================
# Fetch
# ===========================================================================

async def fetch_daily(
    client: httpx.AsyncClient, since: date, until: date
) -> bytes:
    """Pull CN notices via AusTender CSV export."""
    params = {
        "Type": "Cn",
        "DateType": "Published",
        "PublishedFrom": since.isoformat(),
        "PublishedTo": until.isoformat(),
        "ExportFormat": "CSV",
    }
    log.info("fetching daily CN export: %s → %s", since, until)
    r = await client.get(AUSTENDER_EXPORT_URL, params=params, timeout=120)
    r.raise_for_status()
    return r.content


async def fetch_bootstrap_resources(
    client: httpx.AsyncClient,
) -> list[tuple[str, str]]:
    """Discover historical CSV resource URLs from data.gov.au CKAN.

    Returns list of (filename, url) tuples.
    """
    log.info("fetching dataset metadata: %s", DATA_GOV_AU_DATASET_ID)
    r = await client.get(
        DATA_GOV_AU_PACKAGE_SHOW,
        params={"id": DATA_GOV_AU_DATASET_ID},
        timeout=60,
    )
    r.raise_for_status()
    payload = r.json()
    if not payload.get("success"):
        raise RuntimeError(
            f"CKAN package_show failed for dataset id {DATA_GOV_AU_DATASET_ID!r} — "
            "verify the ID at https://data.gov.au/data"
        )
    pkg = payload.get("result", {})
    resources = pkg.get("resources", [])
    csv_resources = [
        (res.get("name") or res["url"].rsplit("/", 1)[-1], res["url"])
        for res in resources
        if (res.get("format") or "").upper() == "CSV"
    ]
    log.info("found %d CSV resources", len(csv_resources))
    return csv_resources


async def fetch_resource(client: httpx.AsyncClient, url: str) -> bytes:
    log.info("  fetching %s", url)
    r = await client.get(url, timeout=300, follow_redirects=True)
    r.raise_for_status()
    return r.content


# ===========================================================================
# Upsert
# ===========================================================================

async def upsert_suppliers(
    session: AsyncSession, contracts: list[dict]
) -> int:
    """Auto-create unmapped supplier rows for any new ABNs."""
    seen: dict[str, str] = {}
    for c in contracts:
        abn = c.get("supplier_abn")
        if abn and abn not in seen:
            seen[abn] = c.get("supplier_name_raw") or "(unknown)"
    if not seen:
        return 0
    rows = [
        {"abn": abn, "name": name, "confidence": "unmapped"}
        for abn, name in seen.items()
    ]
    stmt = pg_insert(Supplier).values(rows)
    stmt = stmt.on_conflict_do_nothing(index_elements=["abn"])
    result = await session.execute(stmt)
    return result.rowcount or 0


async def upsert_contracts(
    session: AsyncSession, contracts: list[dict], dry_run: bool = False
) -> tuple[int, int]:
    """Upsert contracts. Returns (rows_affected, total_input)."""
    if not contracts:
        return 0, 0
    if dry_run:
        log.info("[dry-run] would upsert %d contracts", len(contracts))
        return 0, len(contracts)

    # Chunk to avoid massive single statements on bootstrap.
    CHUNK = 1000
    affected = 0
    for i in range(0, len(contracts), CHUNK):
        chunk = contracts[i : i + CHUNK]
        stmt = pg_insert(Contract).values(chunk)
        # Amendments and corrections refresh selected fields in place.
        update_cols = {
            "value_aud": stmt.excluded.value_aud,
            "end_date": stmt.excluded.end_date,
            "description": stmt.excluded.description,
            "is_amendment": stmt.excluded.is_amendment,
            "raw_payload": stmt.excluded.raw_payload,
        }
        stmt = stmt.on_conflict_do_update(
            index_elements=["cn_id"], set_=update_cols
        )
        result = await session.execute(stmt)
        affected += result.rowcount or 0
    return affected, len(contracts)


# ===========================================================================
# Orchestration
# ===========================================================================

async def run_daily(since: date, until: date, dry_run: bool) -> None:
    engine = create_async_engine(DATABASE_URL)
    SessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    async with httpx.AsyncClient() as client:
        content = await fetch_daily(client, since, until)
        contracts = list(parse_csv(content))
        log.info("parsed %d contract rows", len(contracts))
        if not contracts:
            await engine.dispose()
            return
        async with SessionLocal() as session:
            n_suppliers = await upsert_suppliers(session, contracts)
            log.info("created %d new unmapped suppliers", n_suppliers)
            n_affected, n_total = await upsert_contracts(
                session, contracts, dry_run=dry_run
            )
            await session.commit()
            log.info("upserted %d/%d contracts", n_affected, n_total)
    await engine.dispose()


async def run_bootstrap(dry_run: bool, limit: Optional[int]) -> None:
    engine = create_async_engine(DATABASE_URL)
    SessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    async with httpx.AsyncClient() as client:
        resources = await fetch_bootstrap_resources(client)
        if limit:
            resources = resources[:limit]
        for name, url in resources:
            content = await fetch_resource(client, url)
            contracts = list(parse_csv(content))
            log.info("  parsed %d rows from %s", len(contracts), name)
            if not contracts:
                continue
            async with SessionLocal() as session:
                n_suppliers = await upsert_suppliers(session, contracts)
                n_affected, n_total = await upsert_contracts(
                    session, contracts, dry_run=dry_run
                )
                await session.commit()
                log.info(
                    "  upserted %d/%d (%d new suppliers)",
                    n_affected,
                    n_total,
                    n_suppliers,
                )
    await engine.dispose()


def main() -> int:
    p = argparse.ArgumentParser(
        description="Ingest AusTender Contract Notices."
    )
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--bootstrap",
        action="store_true",
        help="Historical bulk via data.gov.au CKAN",
    )
    mode.add_argument(
        "--daily",
        action="store_true",
        help="Recent CN delta via AusTender CSV export",
    )
    p.add_argument(
        "--since",
        type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(),
        default=None,
        help="Daily mode start date (default: 7 days ago)",
    )
    p.add_argument(
        "--until",
        type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(),
        default=None,
        help="Daily mode end date (default: today)",
    )
    p.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Bootstrap mode: cap on resource files (smoke test)",
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="Parse and report; no writes",
    )
    p.add_argument("--verbose", "-v", action="store_true")
    args = p.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    try:
        if args.daily:
            until = args.until or date.today()
            since = args.since or (until - timedelta(days=7))
            asyncio.run(run_daily(since, until, args.dry_run))
        elif args.bootstrap:
            asyncio.run(run_bootstrap(args.dry_run, args.limit))
    except KeyboardInterrupt:
        log.warning("interrupted")
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
