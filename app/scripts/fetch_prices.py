"""Fetch daily yfinance closes into price_data."""
from __future__ import annotations

import argparse
import asyncio
import logging
import math
import os
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Iterable

import httpx
import yfinance as yf
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models import Supplier
from app.models_extra import PriceData


DEFAULT_DATABASE_URL = "postgresql+asyncpg://localhost/asx_contracts"
BENCHMARKS = ("^AXSO", "^AXMD", "^AXJO")
BENCHMARK_STORAGE = {
    "^AXSO": "XSOA",
    "^AXMD": "XMD",
    "^AXJO": "XJO",
}
YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
CHUNK_SIZE = 1000
PRICE_QUANT = Decimal("0.0001")
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(message)s"

log = logging.getLogger("fetch_prices")
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logging.getLogger("yfinance").setLevel(logging.CRITICAL)
logging.getLogger("httpx").setLevel(logging.WARNING)


def database_url() -> str:
    url = os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


def default_since(today: date) -> date:
    try:
        return today.replace(year=today.year - 5)
    except ValueError:
        return today.replace(month=2, day=28, year=today.year - 5)


def parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def parse_tickers(value: str | None) -> list[str]:
    if not value:
        return []
    return [part.strip().upper() for part in value.split(",") if part.strip()]


def dedupe(items: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out


def storage_ticker(ticker: str) -> str:
    if ticker in BENCHMARK_STORAGE:
        return BENCHMARK_STORAGE[ticker]
    if ticker.startswith("^"):
        return ticker.removeprefix("^")
    return ticker.removesuffix(".AX").upper()


def yfinance_symbol(ticker: str) -> str:
    if ticker.startswith("^"):
        return ticker
    return f"{ticker.removesuffix('.AX').upper()}.AX"


async def supplier_tickers(session) -> list[str]:
    result = await session.execute(
        select(Supplier.parent_ticker)
        .where(Supplier.parent_ticker.is_not(None))
        .distinct()
        .order_by(Supplier.parent_ticker)
    )
    return [ticker for ticker in result.scalars() if ticker]


def close_to_decimal(value) -> Decimal | None:
    try:
        as_float = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(as_float):
        return None
    try:
        return Decimal(str(as_float)).quantize(PRICE_QUANT)
    except InvalidOperation:
        return None


def rows_from_chart_payload(ticker: str, payload: dict, since: date, until: date) -> list[dict]:
    chart = payload.get("chart", {})
    error = chart.get("error")
    if error:
        raise RuntimeError(error.get("description") or error)

    results = chart.get("result") or []
    if not results:
        return []

    result = results[0]
    timestamps = result.get("timestamp") or []
    indicators = result.get("indicators") or {}
    quote = (indicators.get("quote") or [{}])[0]
    adjclose = (indicators.get("adjclose") or [{}])[0]
    closes = adjclose.get("adjclose") or quote.get("close") or []

    rows: list[dict] = []
    for timestamp, close in zip(timestamps, closes):
        parsed_close = close_to_decimal(close)
        if parsed_close is None:
            continue
        price_date = datetime.fromtimestamp(timestamp).date()
        if since <= price_date <= until:
            rows.append(
                {
                    "ticker": storage_ticker(ticker),
                    "date": price_date,
                    "close": parsed_close,
                }
            )
    return rows


def fetch_chart_fallback(ticker: str, since: date, until: date) -> list[dict]:
    period1 = int(datetime.combine(since, datetime.min.time()).timestamp())
    period2 = int(datetime.combine(until + timedelta(days=1), datetime.min.time()).timestamp())
    symbol = yfinance_symbol(ticker)
    with httpx.Client(timeout=30, follow_redirects=True) as client:
        response = client.get(
            YAHOO_CHART_URL.format(symbol=symbol),
            params={
                "period1": period1,
                "period2": period2,
                "interval": "1d",
                "events": "history",
                "includeAdjustedClose": "true",
            },
            headers={"User-Agent": "Mozilla/5.0"},
        )
        response.raise_for_status()
        return rows_from_chart_payload(ticker, response.json(), since, until)


def fetch_ticker_prices(ticker: str, since: date, until: date) -> list[dict]:
    symbol = yfinance_symbol(ticker)
    stored_ticker = storage_ticker(ticker)
    history = yf.download(
        symbol,
        start=since.isoformat(),
        end=(until + timedelta(days=1)).isoformat(),
        auto_adjust=True,
        progress=False,
        threads=False,
    )
    if history.empty or "Close" not in history:
        return fetch_chart_fallback(ticker, since, until)

    rows: list[dict] = []
    closes = history["Close"].dropna()
    for index, close in closes.items():
        parsed_close = close_to_decimal(close)
        if parsed_close is None:
            continue
        price_date = index.date() if hasattr(index, "date") else parse_date(str(index)[:10])
        if since <= price_date <= until:
            rows.append(
                {
                    "ticker": stored_ticker,
                    "date": price_date,
                    "close": parsed_close,
                }
            )
    return rows


async def upsert_prices(session, rows: list[dict], dry_run: bool) -> int:
    if not rows:
        return 0
    if dry_run:
        return 0

    written = 0
    for start in range(0, len(rows), CHUNK_SIZE):
        chunk = rows[start : start + CHUNK_SIZE]
        stmt = pg_insert(PriceData).values(chunk)
        stmt = stmt.on_conflict_do_update(
            index_elements=["ticker", "date"],
            set_={"close": stmt.excluded.close},
        )
        result = await session.execute(stmt)
        written += result.rowcount or 0
    return written


async def run(
    tickers: list[str],
    since: date,
    until: date,
    include_benchmarks: bool,
    dry_run: bool,
) -> None:
    engine = create_async_engine(database_url())
    SessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with SessionLocal() as session:
            requested = tickers or await supplier_tickers(session)
            if include_benchmarks:
                requested = [*requested, *BENCHMARKS]
            requested = dedupe(requested)

            log.info("fetching %d tickers from %s to %s", len(requested), since, until)
            total_written = 0
            fetched_count = 0
            for ticker in requested:
                try:
                    rows = fetch_ticker_prices(ticker, since, until)
                    log.info("  %s: %d bars", storage_ticker(ticker), len(rows))
                    fetched_count += 1
                    total_written += await upsert_prices(session, rows, dry_run=dry_run)
                    if not dry_run:
                        await session.commit()
                except Exception as exc:  # noqa: BLE001 - per-ticker isolation.
                    await session.rollback()
                    log.warning("  %s: FAILED — %s", storage_ticker(ticker), exc)
            log.info(
                "fetched %d/%d tickers, wrote %d rows",
                fetched_count,
                len(requested),
                total_written,
            )
    finally:
        await engine.dispose()


def main() -> int:
    today = date.today()
    parser = argparse.ArgumentParser(description="Fetch daily yfinance prices.")
    parser.add_argument(
        "--tickers",
        default=None,
        help="Comma-separated ticker list; overrides supplier DB query",
    )
    parser.add_argument("--since", type=parse_date, default=default_since(today))
    parser.add_argument("--until", type=parse_date, default=today)
    parser.add_argument(
        "--include-benchmarks",
        default=True,
        action=argparse.BooleanOptionalAction,
        help="Fetch ^AXSO, ^AXMD, and ^AXJO",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    try:
        asyncio.run(
            run(
                parse_tickers(args.tickers),
                args.since,
                args.until,
                args.include_benchmarks,
                args.dry_run,
            )
        )
    except KeyboardInterrupt:
        log.warning("interrupted")
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
