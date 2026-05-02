"""Print a human-readable alert calibration report."""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal

from sqlalchemy import desc, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models import Contract, ContractAlert, Supplier


DEFAULT_DATABASE_URL = "postgresql+asyncpg://localhost/asx_contracts"
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(message)s"

log = logging.getLogger("audit_alerts")
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)


def database_url() -> str:
    url = os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


def parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def money(value: Decimal | None) -> str:
    if value is None:
        return "$0"
    return f"${value.quantize(Decimal('1')):,.0f}"


def number(value: float | Decimal | int) -> str:
    return f"{Decimal(str(value)).quantize(Decimal('0.1'))}"


def calibration_text(alerts_per_active_ticker: Decimal) -> str:
    if alerts_per_active_ticker < Decimal("1"):
        return "alerts seem TIGHT — fewer than 1 per active ticker per quarter"
    if Decimal("2") <= alerts_per_active_ticker <= Decimal("5"):
        return "alerts seem RIGHT — 2-5 alerts per active ticker per quarter"
    if alerts_per_active_ticker > Decimal("10"):
        return "alerts seem LOOSE — more than 10 per active ticker per quarter"
    return "alerts seem BETWEEN BANDS — monitor after more contracts load"


async def scalar_count(session, stmt) -> int:
    result = await session.execute(stmt)
    return int(result.scalar_one() or 0)


async def run(as_of: date) -> None:
    engine = create_async_engine(database_url())
    SessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with SessionLocal() as session:
            mapped_tickers = await scalar_count(
                session,
                select(func.count(func.distinct(Supplier.parent_ticker))).where(
                    Supplier.parent_ticker.is_not(None)
                ),
            )
            contract_count = await scalar_count(session, select(func.count()).select_from(Contract))

            active_start = as_of - timedelta(days=30)
            active_counts_result = await session.execute(
                select(ContractAlert.alert_type, ContractAlert.priority, func.count())
                .where(
                    ContractAlert.status == "active",
                    func.date(ContractAlert.triggered_at) >= active_start,
                    func.date(ContractAlert.triggered_at) <= as_of,
                )
                .group_by(ContractAlert.alert_type, ContractAlert.priority)
            )
            active_counts = {
                (row.alert_type, row.priority): int(row.count)
                for row in active_counts_result
            }
            active_total = sum(active_counts.values())

            top_result = await session.execute(
                select(
                    ContractAlert.ticker,
                    ContractAlert.z_score,
                    ContractAlert.window_value_aud,
                    ContractAlert.alert_type,
                )
                .where(ContractAlert.z_score.is_not(None))
                .order_by(desc(ContractAlert.z_score))
                .limit(10)
            )
            top_alerts = top_result.all()

            alert_tickers = await scalar_count(
                session,
                select(func.count(func.distinct(ContractAlert.ticker))),
            )
            no_alerts_ever = max(mapped_tickers - alert_tickers, 0)

            high_frequency_result = await session.execute(
                select(ContractAlert.ticker, func.count().label("n"))
                .group_by(ContractAlert.ticker)
                .having(func.count() > 5)
            )
            high_frequency = len(high_frequency_result.all())

            total_alerts = await scalar_count(
                session,
                select(func.count()).select_from(ContractAlert),
            )
            avg_per_active = (
                Decimal(total_alerts) / Decimal(alert_tickers)
                if alert_tickers
                else Decimal("0")
            )

            quarter_start = as_of - timedelta(days=90)
            quarter_alerts = await scalar_count(
                session,
                select(func.count()).where(
                    func.date(ContractAlert.triggered_at) >= quarter_start,
                    func.date(ContractAlert.triggered_at) <= as_of,
                ),
            )
            quarter_active_tickers = await scalar_count(
                session,
                select(func.count(func.distinct(ContractAlert.ticker))).where(
                    func.date(ContractAlert.triggered_at) >= quarter_start,
                    func.date(ContractAlert.triggered_at) <= as_of,
                ),
            )
            quarter_rate = (
                Decimal(quarter_alerts) / Decimal(quarter_active_tickers)
                if quarter_active_tickers
                else Decimal("0")
            )

        print(f"ALERT CALIBRATION — as of {as_of}")
        print("================================")
        print(f"Universe size:           {mapped_tickers} mapped tickers, {contract_count} contracts")
        print(f"Active alerts (30d):     {active_total}")
        print(f"  multi_signal:          {active_counts.get(('multi_signal', 'high'), 0)} (high priority)")
        print(
            "  single_large:          "
            f"{sum(count for (alert_type, _), count in active_counts.items() if alert_type == 'single_large')}"
        )
        print(
            "  rolling_zscore:        "
            f"{sum(count for (alert_type, _), count in active_counts.items() if alert_type == 'rolling_zscore')}"
        )
        print("Top 10 alerts by z-score:")
        if top_alerts:
            for index, row in enumerate(top_alerts, start=1):
                z_score = Decimal(row.z_score).quantize(Decimal("0.01"))
                print(
                    f"  {index}. {row.ticker}  z={z_score}  "
                    f"{money(row.window_value_aud)}  ({row.alert_type})"
                )
        else:
            print("  none")
        print()
        print("Distribution check:")
        print(f"  Tickers with no alerts ever:   {no_alerts_ever}")
        print(f"  Tickers with >5 alerts:        {high_frequency}")
        print(f"  Avg alerts per active ticker:  {number(avg_per_active)}")
        print()
        print("Suggested calibration:")
        print(f"  \"{calibration_text(quarter_rate)}\"")
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="Audit alert calibration.")
    parser.add_argument("--as-of", type=parse_date, default=date.today())
    parser.add_argument("--dry-run", action="store_true", help="Accepted for script parity; no writes are performed")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)
    if args.dry_run:
        log.info("[dry-run] audit is read-only")

    try:
        asyncio.run(run(args.as_of))
    except KeyboardInterrupt:
        log.warning("interrupted")
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
