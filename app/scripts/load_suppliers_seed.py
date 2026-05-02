"""Load supplier seed rows into the suppliers table."""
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
EXPECTED_COLUMNS = {
    "parent_ticker",
    "company_name",
    "abn",
    "confidence",
    "sector",
    "federal_exposure_estimate_pct",
    "notes",
}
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


def normalise_abn(value: str | None, ticker: str) -> tuple[str, bool]:
    abn = (value or "").strip()
    if abn:
        digits = "".join(char for char in abn if char.isdigit())
        if not digits:
            raise ValueError(f"ABN for {ticker} contains no digits")
        return digits, False
    return f"PENDING_{ticker}", True


def read_seed_csv(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        missing = EXPECTED_COLUMNS.difference(reader.fieldnames or [])
        if missing:
            raise ValueError(f"missing CSV columns: {', '.join(sorted(missing))}")

        for line_number, raw in enumerate(reader, start=2):
            ticker = (raw.get("parent_ticker") or "").strip().upper()
            company_name = (raw.get("company_name") or "").strip()
            if not ticker or not company_name:
                raise ValueError(f"missing ticker or company_name at CSV line {line_number}")

            abn, pending_abn = normalise_abn(raw.get("abn"), ticker)
            confidence = "pending_abn" if pending_abn else (raw.get("confidence") or "").strip()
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


def row_has_changes(existing: dict[str, Any], incoming: dict[str, Any]) -> bool:
    for column in (
        "name",
        "parent_ticker",
        "parent_entity",
        "confidence",
        "sector_hint",
        "federal_exposure_estimate_pct",
        "notes",
    ):
        if existing[column] != incoming[column]:
            return True
    return False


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
            changed_count = sum(
                1
                for row in rows
                if row["abn"] in before and row_has_changes(before[row["abn"]], row)
            )

            if dry_run or not rows:
                return new_count, changed_count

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
                getattr(Supplier, column).is_distinct_from(getattr(stmt.excluded, column))
                for column in update_cols
            ]
            stmt = stmt.on_conflict_do_update(
                index_elements=["abn"],
                set_=update_cols,
                where=or_(*distinct_checks),
            )
            await session.execute(stmt)
            await session.commit()
            return new_count, changed_count
    finally:
        await engine.dispose()


async def run(csv_path: Path, dry_run: bool) -> None:
    rows = read_seed_csv(csv_path)
    new_count, updated_count = await upsert_suppliers(rows, dry_run=dry_run)
    pending_count = sum(1 for row in rows if row["confidence"] == "pending_abn")
    prefix = "[dry-run] " if dry_run else ""
    log.info(
        "%sloaded %d rows, %d new, %d updated, %d pending_abn",
        prefix,
        len(rows),
        new_count,
        updated_count,
        pending_count,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Load supplier seed CSV.")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    try:
        asyncio.run(run(args.csv, args.dry_run))
    except KeyboardInterrupt:
        log.warning("interrupted")
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
