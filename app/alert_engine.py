"""Contract alert evaluation logic."""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import pprint
import sys
from calendar import monthrange
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import Date, and_, cast, desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.models import Contract, ContractAlert, Supplier


DEFAULT_DATABASE_URL = "postgresql+asyncpg://localhost/asx_contracts"
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(message)s"
ZERO = Decimal("0")
MONEY_QUANT = Decimal("0.01")
ZSCORE_QUANT = Decimal("0.01")

log = logging.getLogger("alert_engine")
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)


def database_url() -> str:
    url = os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


def _triggered_at(as_of: date) -> datetime:
    return datetime.combine(as_of, time.min, tzinfo=timezone.utc)


def _quant_money(value: Decimal | None) -> Decimal | None:
    if value is None:
        return None
    return value.quantize(MONEY_QUANT)


def _quant_zscore(value: Decimal | None) -> Decimal | None:
    if value is None:
        return None
    return value.quantize(ZSCORE_QUANT)


def _normalise_tickers(tickers: list[str] | None) -> list[str] | None:
    if tickers is None:
        return None
    return [ticker.strip().upper().removesuffix(".AX") for ticker in tickers if ticker.strip()]


def _quarter_end_on_or_before(day: date) -> date:
    quarter_end_month = ((day.month - 1) // 3 + 1) * 3
    quarter_end = date(
        day.year,
        quarter_end_month,
        monthrange(day.year, quarter_end_month)[1],
    )
    if quarter_end <= day:
        return quarter_end
    return _previous_quarter_end(quarter_end)


def _previous_quarter_end(quarter_end: date) -> date:
    if quarter_end.month == 3:
        return date(quarter_end.year - 1, 12, 31)
    previous_month = quarter_end.month - 3
    return date(
        quarter_end.year,
        previous_month,
        monthrange(quarter_end.year, previous_month)[1],
    )


def _baseline_observation_dates(end_date: date) -> list[date]:
    current_window_start = end_date - timedelta(days=90)
    observation = _quarter_end_on_or_before(current_window_start - timedelta(days=1))
    observations: list[date] = []
    for _ in range(8):
        observations.append(observation)
        observation = _previous_quarter_end(observation)
    return observations


def _base_contract_filters(ticker: str, start_date: date, end_date: date) -> tuple:
    return (
        Supplier.parent_ticker == ticker,
        Contract.publish_date >= start_date,
        Contract.publish_date <= end_date,
        Contract.is_amendment.is_(False),
    )


async def _mapped_tickers(session: AsyncSession) -> list[str]:
    result = await session.execute(
        select(Supplier.parent_ticker)
        .where(Supplier.parent_ticker.is_not(None))
        .distinct()
        .order_by(Supplier.parent_ticker)
    )
    return [ticker for ticker in result.scalars() if ticker]


async def _rolling_value(
    session: AsyncSession,
    ticker: str,
    end_date: date,
    window_days: int = 90,
) -> tuple[Decimal, list[str]]:
    start_date = end_date - timedelta(days=window_days)
    result = await session.execute(
        select(Contract.cn_id, Contract.value_aud)
        .join(Supplier, Contract.supplier_abn == Supplier.abn)
        .where(*_base_contract_filters(ticker, start_date, end_date))
    )
    rows = result.all()
    total = sum((row.value_aud or ZERO for row in rows), ZERO)
    return total, [row.cn_id for row in rows]


async def _baseline(
    session: AsyncSession,
    ticker: str,
    end_date: date,
) -> tuple[Decimal | None, Decimal | None, int]:
    values: list[Decimal] = []
    for observation_date in _baseline_observation_dates(end_date):
        value, _ = await _rolling_value(session, ticker, observation_date)
        values.append(value)

    if len(values) < 4:
        return None, None, len(values)

    mean = sum(values, ZERO) / Decimal(len(values))
    variance = sum((value - mean) ** 2 for value in values) / Decimal(len(values))
    stddev = variance.sqrt()
    return mean, stddev, len(values)


async def _ttm_value(session: AsyncSession, ticker: str, end_date: date) -> Decimal:
    value, _ = await _rolling_value(session, ticker, end_date, window_days=365)
    return value


async def _top_agency(
    session: AsyncSession,
    ticker: str,
    start_date: date,
    end_date: date,
) -> str | None:
    result = await session.execute(
        select(Contract.agency, func.coalesce(func.sum(Contract.value_aud), 0).label("value"))
        .join(Supplier, Contract.supplier_abn == Supplier.abn)
        .where(*_base_contract_filters(ticker, start_date, end_date))
        .group_by(Contract.agency)
        .order_by(desc("value"))
        .limit(1)
    )
    row = result.first()
    return row.agency if row else None


def _candidate(
    *,
    ticker: str,
    alert_type: str,
    priority: str,
    as_of: date,
    window_days: int | None,
    window_value_aud: Decimal | None,
    baseline_aud: Decimal | None,
    z_score: Decimal | None,
    contract_ids: list[str],
    agency_concentration_top: str | None,
    notes: str | None,
) -> dict[str, Any]:
    return {
        "ticker": ticker,
        "alert_type": alert_type,
        "priority": priority,
        "triggered_at": _triggered_at(as_of),
        "window_days": window_days,
        "window_value_aud": _quant_money(window_value_aud),
        "baseline_aud": _quant_money(baseline_aud),
        "z_score": _quant_zscore(z_score),
        "contract_ids": contract_ids,
        "agency_concentration_top": agency_concentration_top,
        "notes": notes,
    }


async def _rolling_zscore_candidates(
    session: AsyncSession,
    as_of: date,
    tickers: list[str],
) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    for ticker in tickers:
        current, contract_ids = await _rolling_value(session, ticker, as_of)
        mean, stddev, n_observations = await _baseline(session, ticker, as_of)
        if mean is None or stddev is None or stddev == 0 or n_observations < 4:
            continue

        z_score = (current - mean) / stddev
        if z_score < Decimal("2.0"):
            continue

        priority = "high" if z_score >= Decimal("3.0") else "medium"
        candidates.append(
            _candidate(
                ticker=ticker,
                alert_type="rolling_zscore",
                priority=priority,
                as_of=as_of,
                window_days=90,
                window_value_aud=current,
                baseline_aud=mean,
                z_score=z_score,
                contract_ids=contract_ids,
                agency_concentration_top=await _top_agency(
                    session,
                    ticker,
                    as_of - timedelta(days=90),
                    as_of,
                ),
                notes=f"90-day contract value z-score {z_score.quantize(ZSCORE_QUANT)}",
            )
        )
    return candidates


async def _single_large_candidates(
    session: AsyncSession,
    as_of: date,
    tickers: list[str],
) -> list[dict[str, Any]]:
    start_date = as_of - timedelta(days=30)
    filters = [
        Contract.publish_date >= start_date,
        Contract.publish_date <= as_of,
        Contract.is_amendment.is_(False),
        Contract.value_aud.is_not(None),
        Supplier.parent_ticker.is_not(None),
    ]
    if tickers:
        filters.append(Supplier.parent_ticker.in_(tickers))

    result = await session.execute(
        select(
            Contract.cn_id,
            Contract.publish_date,
            Contract.value_aud,
            Contract.agency,
            Supplier.parent_ticker,
        )
        .join(Supplier, Contract.supplier_abn == Supplier.abn)
        .where(*filters)
        .order_by(Contract.publish_date, Contract.cn_id)
    )

    ttm_cache: dict[str, Decimal] = {}
    candidates: list[dict[str, Any]] = []
    for row in result:
        ticker = row.parent_ticker
        contract_value = row.value_aud or ZERO
        if ticker not in ttm_cache:
            ttm_cache[ticker] = await _ttm_value(session, ticker, as_of)
        ttm = ttm_cache[ticker]
        if ttm < Decimal("5000000"):
            continue
        if contract_value < (ttm * Decimal("0.15")):
            continue

        share = (contract_value / ttm * Decimal("100")).quantize(ZSCORE_QUANT)
        candidates.append(
            _candidate(
                ticker=ticker,
                alert_type="single_large",
                priority="high",
                as_of=as_of,
                window_days=365,
                window_value_aud=contract_value,
                baseline_aud=ttm,
                z_score=None,
                contract_ids=[row.cn_id],
                agency_concentration_top=row.agency,
                notes=f"single contract is {share}% of trailing 12-month contract value",
            )
        )
    return candidates


async def _recent_alert_signals(
    session: AsyncSession,
    as_of: date,
    tickers: list[str],
) -> dict[str, dict[str, set[str]]]:
    start_date = as_of - timedelta(days=60)
    result = await session.execute(
        select(ContractAlert.ticker, ContractAlert.alert_type, ContractAlert.contract_ids)
        .where(
            ContractAlert.alert_type.in_(["rolling_zscore", "single_large"]),
            cast(ContractAlert.triggered_at, Date) >= start_date,
            cast(ContractAlert.triggered_at, Date) <= as_of,
            ContractAlert.ticker.in_(tickers),
        )
    )
    signals: dict[str, dict[str, set[str]]] = {
        "rolling_zscore": {},
        "single_large": {},
    }
    for row in result:
        signals[row.alert_type].setdefault(row.ticker, set()).update(row.contract_ids or [])
    return signals


async def _multi_signal_candidates(
    session: AsyncSession,
    as_of: date,
    tickers: list[str],
    rolling_candidates: list[dict[str, Any]],
    single_large_candidates: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    current_rolling = {candidate["ticker"] for candidate in rolling_candidates}
    current_single = {candidate["ticker"] for candidate in single_large_candidates}
    recent = await _recent_alert_signals(session, as_of, tickers)
    recent_rolling = set(recent["rolling_zscore"])
    recent_single = set(recent["single_large"])

    multi_tickers = (
        current_rolling & (current_single | recent_single)
    ) | (
        current_single & (current_rolling | recent_rolling)
    )
    if not multi_tickers:
        return []

    contract_ids_by_ticker: dict[str, set[str]] = {ticker: set() for ticker in multi_tickers}
    for candidate in [*rolling_candidates, *single_large_candidates]:
        if candidate["ticker"] in contract_ids_by_ticker:
            contract_ids_by_ticker[candidate["ticker"]].update(candidate["contract_ids"])
    for ticker in multi_tickers:
        contract_ids_by_ticker[ticker].update(recent["rolling_zscore"].get(ticker, set()))
        contract_ids_by_ticker[ticker].update(recent["single_large"].get(ticker, set()))

    candidates: list[dict[str, Any]] = []
    for ticker in sorted(multi_tickers):
        candidates.append(
            _candidate(
                ticker=ticker,
                alert_type="multi_signal",
                priority="high",
                as_of=as_of,
                window_days=60,
                window_value_aud=None,
                baseline_aud=None,
                z_score=None,
                contract_ids=sorted(contract_ids_by_ticker[ticker]),
                agency_concentration_top=await _top_agency(
                    session,
                    ticker,
                    as_of - timedelta(days=60),
                    as_of,
                ),
                notes="rolling_zscore and single_large contract signals within 60 days",
            )
        )
    return candidates


async def evaluate(
    session: AsyncSession,
    as_of: date | None = None,
    tickers: list[str] | None = None,
) -> list[dict]:
    """Run all three alert tiers and return insertion-ready candidates."""
    effective_as_of = as_of or date.today()
    effective_tickers = _normalise_tickers(tickers)
    if effective_tickers is None:
        effective_tickers = await _mapped_tickers(session)

    rolling = await _rolling_zscore_candidates(session, effective_as_of, effective_tickers)
    single_large = await _single_large_candidates(session, effective_as_of, effective_tickers)
    multi_signal = await _multi_signal_candidates(
        session,
        effective_as_of,
        effective_tickers,
        rolling,
        single_large,
    )
    return [*rolling, *single_large, *multi_signal]


def parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def parse_tickers(value: str | None) -> list[str] | None:
    if value is None:
        return None
    return [ticker.strip().upper() for ticker in value.split(",") if ticker.strip()]


async def _main_async(args) -> int:
    engine = create_async_engine(database_url())
    SessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with SessionLocal() as session:
            candidates = await evaluate(session, as_of=args.as_of, tickers=args.tickers)
        if not candidates:
            print("0 candidates")
            return 0
        pprint.pp(candidates)
        return 0
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="Evaluate contract alert candidates.")
    parser.add_argument("--as-of", type=parse_date, default=date.today())
    parser.add_argument("--tickers", type=parse_tickers, default=None)
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    try:
        return asyncio.run(_main_async(args))
    except KeyboardInterrupt:
        log.warning("interrupted")
        return 130


if __name__ == "__main__":
    sys.exit(main())
