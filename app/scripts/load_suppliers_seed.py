"""Load the high-conviction supplier seed CSV into the suppliers table."""
from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import os
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models import Supplier


DEFAULT_CSV = Path("data/suppliers_seed.csv")
DEFAULT_DATABASE_URL = "postgresql+asyncpg://localhost/asx_contracts"
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(message)s"

log = logging.getLogger("load_suppliers_seed")
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)


def database_url() -> str:
    url = os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


def parse_decimal(value: str | None) -> Decimal | None:
    if value is None or not value.strip():
        return None
    try:
        return Decimal(value.strip())
    except InvalidOperation as exc:
        raise ValueError(f"invalid federal exposure percentage: {value!r}") from exc


def normalise_abn(value: str | None, ticker: str) -> tuple[str, str | None]:
    abn = (value or "").strip()
    if abn:
        return "".join(char for char in abn if char.isdigit()), None
    return f"PENDING_{ticker}", "pending_abn"


def read_seed_csv(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        for line_number, raw in enumerate(reader, start=2):
            ticker = (raw.get("parent_ticker") or "").strip().upper()
            company_name = (raw.get("company_name") or "").strip()
            if not ticker or not company_name:
                raise ValueError(f"missing ticker or company_name at CSV line {line_number}")

            abn, confidence_override = normalise_abn(raw.get("abn"), ticker)
            confidence = confidence_override or (raw.get("confidence") or "").strip()
            if not confidence:
                confidence = "unverified"

            rows.append(
                {
                    "abn": abn,
                    "name": company_name,
                    "parent_ticker": ticker,
                    "parent_entity": company_name,
                    "confidence": confidence,
                    "sector_hint": (raw.get("sector") or "").strip() or None,
                    "federal_exposure_estimate_pct": parse_decimal(
                        raw.get("federal_exposure_estimate_pct")
                    ),
                    "notes": (raw.get("notes") or "").strip() or None,
                }
            )
    return rows


async def existing_rows(session, abns: list[str]) -> dict[str, dict[str, Any]]:
    if not abns:
        return {}
    result = await session.execute(
        select(
            Supplier.abn,
            Supplier.name,
            Supplier.parent_ticker,
            Supplier.parent_entity,
            Supplier.confidence,
            Supplier.sector_hint,
            Supplier.federal_exposure_estimate_pct,
            Supplier.notes,
        ).where(Supplier.abn.in_(abns))
    )
    return {row.abn: dict(row._mapping) for row in result}


async def upsert_suppliers(rows: list[dict[str, Any]], dry_run: bool) -> tuple[int, int]:
    engine = create_async_engine(database_url())
    SessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with SessionLocal() as session:
            before = await existing_rows(session, [row["abn"] for row in rows])
            new_count = sum(1 for row in rows if row["abn"] not in before)

            if dry_run or not rows:
                return new_count, 0

            stmt = pg_insert(Supplier).values(rows)
            update_cols = {
                "name": stmt.excluded.name,
                "parent_ticker": stmt.excluded.parent_ticker,
                "parent_entity": stmt.excluded.parent_entity,
                "confidence": stmt.excluded.confidence,
                "sector_hint": stmt.excluded.sector_hint,
                "federal_exposure_estimate_pct": stmt.excluded.federal_exposure_estimate_pct,
                "notes": stmt.excluded.notes,
            }
            distinct_checks = [
                getattr(Supplier, col).is_distinct_from(getattr(stmt.excluded, col))
                for col in update_cols
            ]
            stmt = stmt.on_conflict_do_update(
                index_elements=["abn"],
                set_=update_cols,
                where=or_(*distinct_checks),
            )
            result = await session.execute(stmt)
            await session.commit()
            affected = result.rowcount or 0
            return new_count, max(affected - new_count, 0)
    finally:
        await engine.dispose()


async def run(csv_path: Path, dry_run: bool) -> None:
    rows = read_seed_csv(csv_path)
    new_count, updated_count = await upsert_suppliers(rows, dry_run=dry_run)
    prefix = "[dry-run] " if dry_run else ""
    log.info(
        "%sloaded %d rows from CSV, %d new suppliers, %d updated",
        prefix,
        len(rows),
        new_count,
        updated_count,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Load supplier seed CSV.")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    try:
        asyncio.run(run(args.csv, args.dry_run))
    except KeyboardInterrupt:
        log.warning("interrupted")
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
