"""Generate and persist contract alerts."""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from datetime import date, datetime

from sqlalchemy import Date, cast, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app import alert_engine
from app.models import ContractAlert


DEFAULT_DATABASE_URL = "postgresql+asyncpg://localhost/asx_contracts"
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(message)s"

log = logging.getLogger("generate_alerts")
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)


def database_url() -> str:
    url = os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


def parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def parse_tickers(value: str | None) -> list[str] | None:
    if value is None:
        return None
    return [ticker.strip().upper() for ticker in value.split(",") if ticker.strip()]


async def duplicate_exists(session, candidate: dict) -> bool:
    result = await session.execute(
        select(ContractAlert.id)
        .where(
            ContractAlert.ticker == candidate["ticker"],
            ContractAlert.alert_type == candidate["alert_type"],
            cast(ContractAlert.triggered_at, Date) == candidate["triggered_at"].date(),
        )
        .limit(1)
    )
    return result.scalar_one_or_none() is not None


async def run(as_of: date, tickers: list[str] | None, dry_run: bool) -> None:
    engine = create_async_engine(database_url())
    SessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with SessionLocal() as session:
            evaluated_tickers = tickers or await alert_engine._mapped_tickers(session)
            candidates = await alert_engine.evaluate(session, as_of=as_of, tickers=tickers)

            new_count = 0
            duplicate_count = 0
            for candidate in candidates:
                if await duplicate_exists(session, candidate):
                    duplicate_count += 1
                    continue
                new_count += 1
                if dry_run:
                    continue
                session.add(ContractAlert(**candidate))

            if not dry_run:
                await session.commit()

            log.info(
                "evaluated %d tickers, generated %d new alerts (%d duplicates skipped)",
                len(evaluated_tickers),
                new_count,
                duplicate_count,
            )
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate contract alerts.")
    parser.add_argument("--as-of", type=parse_date, default=date.today())
    parser.add_argument("--tickers", type=parse_tickers, default=None)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)
        alert_engine.log.setLevel(logging.DEBUG)

    try:
        asyncio.run(run(args.as_of, args.tickers, args.dry_run))
    except KeyboardInterrupt:
        log.warning("interrupted")
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
