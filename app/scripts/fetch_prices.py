"""Fetch daily adjusted closes from yfinance into price_data."""
from __future__ import annotations

import argparse
import asyncio
import logging
import math
import os
import sys
from dataclasses import dataclass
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
BENCHMARK_STORAGE = {
    "^AXSO": "XSOA",
    "^AXMD": "XMD",
    "^AXJO": "XJO",
}
STORAGE_BENCHMARK = {storage: symbol for symbol, storage in BENCHMARK_STORAGE.items()}
BENCHMARKS = tuple(BENCHMARK_STORAGE)
YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
CHUNK_SIZE = 1000
PRICE_QUANT = Decimal("0.0001")
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(message)s"

log = logging.getLogger("fetch_prices")
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logging.getLogger("yfinance").setLevel(logging.CRITICAL)
logging.getLogger("httpx").setLevel(logging.WARNING)


@dataclass(frozen=True)
class PriceRequest:
    input_ticker: str
    symbol: str
    storage_ticker: str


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


def dedupe_requests(requests: Iterable[PriceRequest]) -> list[PriceRequest]:
    seen: set[str] = set()
    deduped: list[PriceRequest] = []
    for request in requests:
        if request.storage_ticker in seen:
            continue
        seen.add(request.storage_ticker)
        deduped.append(request)
    return deduped


def build_request(ticker: str) -> PriceRequest:
    normalized = ticker.strip().upper()
    if not normalized:
        raise ValueError("empty ticker")

    if normalized in BENCHMARK_STORAGE:
        return PriceRequest(normalized, normalized, BENCHMARK_STORAGE[normalized])

    if normalized in STORAGE_BENCHMARK:
        return PriceRequest(normalized, STORAGE_BENCHMARK[normalized], normalized)

    if normalized.startswith("^"):
        return PriceRequest(normalized, normalized, normalized.removeprefix("^"))

    bare = normalized.removesuffix(".AX")
    return PriceRequest(normalized, f"{bare}.AX", bare)


async def supplier_tickers(session) -> list[str]:
    result = await session.execute(
        select(Supplier.parent_ticker)
        .where(Supplier.parent_ticker.is_not(None))
        .distinct()
        .order_by(Supplier.parent_ticker)
    )
    return [ticker.upper() for ticker in result.scalars() if ticker]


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


def rows_from_history(
    request: PriceRequest,
    history,
    since: date,
    until: date,
) -> list[dict]:
    if history is None or history.empty or "Close" not in history:
        return []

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
                    "ticker": request.storage_ticker,
                    "date": price_date,
                    "close": parsed_close,
                }
            )
    return rows


def rows_from_chart_payload(
    request: PriceRequest,
    payload: dict,
    since: date,
    until: date,
) -> list[dict]:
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
                    "ticker": request.storage_ticker,
                    "date": price_date,
                    "close": parsed_close,
                }
            )
    return rows


def history_for_symbol(downloaded, symbol: str, symbol_count: int):
    if downloaded is None or downloaded.empty:
        return None

    columns = downloaded.columns
    if getattr(columns, "nlevels", 1) > 1:
        level_zero = set(columns.get_level_values(0))
        if symbol in level_zero:
            return downloaded[symbol]
        return None

    if symbol_count == 1:
        return downloaded
    return None


def batch_download(requests: list[PriceRequest], since: date, until: date):
    symbols = [request.symbol for request in requests]
    return yf.download(
        tickers=symbols,
        start=since.isoformat(),
        end=(until + timedelta(days=1)).isoformat(),
        group_by="ticker",
        auto_adjust=True,
        progress=False,
        threads=True,
    )


def fallback_download(request: PriceRequest, since: date, until: date):
    return yf.Ticker(request.symbol).history(
        start=since.isoformat(),
        end=(until + timedelta(days=1)).isoformat(),
        auto_adjust=True,
    )


def chart_download(request: PriceRequest, since: date, until: date) -> list[dict]:
    period1 = int(datetime.combine(since, datetime.min.time()).timestamp())
    period2 = int(
        datetime.combine(until + timedelta(days=1), datetime.min.time()).timestamp()
    )
    with httpx.Client(timeout=30, follow_redirects=True) as client:
        response = client.get(
            YAHOO_CHART_URL.format(symbol=request.symbol),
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
        return rows_from_chart_payload(request, response.json(), since, until)


def fetch_price_rows(
    requests: list[PriceRequest],
    since: date,
    until: date,
) -> tuple[dict[str, list[dict]], dict[str, str]]:
    rows_by_ticker: dict[str, list[dict]] = {}
    failures: dict[str, str] = {}

    try:
        downloaded = batch_download(requests, since, until)
    except Exception as exc:  # noqa: BLE001 - per-ticker fallback handles detail.
        downloaded = None
        failures["_batch"] = str(exc)

    for request in requests:
        rows: list[dict] = []
        try:
            history = history_for_symbol(downloaded, request.symbol, len(requests))
            rows = rows_from_history(request, history, since, until)
            if not rows:
                fallback_history = fallback_download(request, since, until)
                rows = rows_from_history(request, fallback_history, since, until)
            if not rows:
                rows = chart_download(request, since, until)
            if not rows:
                raise RuntimeError("no price bars returned")
            rows_by_ticker[request.storage_ticker] = rows
        except Exception as exc:  # noqa: BLE001 - continue after individual failures.
            failures[request.storage_ticker] = str(exc)
            rows_by_ticker[request.storage_ticker] = []

    return rows_by_ticker, failures


async def upsert_prices(session, rows: list[dict], dry_run: bool) -> int:
    if dry_run or not rows:
        return 0

    written = 0
    for start in range(0, len(rows), CHUNK_SIZE):
        chunk = rows[start : start + CHUNK_SIZE]
        stmt = pg_insert(PriceData).values(chunk)
        stmt = stmt.on_conflict_do_update(
            index_elements=["ticker", "date"],
            set_={"close": stmt.excluded.close},
            where=PriceData.close.is_distinct_from(stmt.excluded.close),
        )
        result = await session.execute(stmt)
        written += result.rowcount or 0
    return written


async def run(
    explicit_tickers: list[str],
    since: date,
    until: date,
    include_benchmarks: bool,
    dry_run: bool,
) -> None:
    engine = create_async_engine(database_url())
    SessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with SessionLocal() as session:
            tickers = explicit_tickers or await supplier_tickers(session)
            if include_benchmarks:
                tickers = [*tickers, *BENCHMARKS]

            requests = dedupe_requests(build_request(ticker) for ticker in tickers)
            log.info("fetching %d tickers from %s to %s", len(requests), since, until)
            if not requests:
                log.info("fetched 0/0 tickers, wrote 0 rows")
                return

            rows_by_ticker, failures = fetch_price_rows(requests, since, until)
            fetched_count = 0
            total_written = 0

            for request in requests:
                rows = rows_by_ticker.get(request.storage_ticker, [])
                if request.storage_ticker in failures:
                    log.warning(
                        "  %s: FAILED - %s",
                        request.storage_ticker,
                        failures[request.storage_ticker],
                    )
                    continue

                log.info("  %s: %d bars", request.storage_ticker, len(rows))
                fetched_count += 1
                total_written += await upsert_prices(session, rows, dry_run=dry_run)

            if not dry_run:
                await session.commit()

            log.info(
                "fetched %d/%d tickers, wrote %d rows",
                fetched_count,
                len(requests),
                total_written,
            )
    finally:
        await engine.dispose()


def main() -> int:
    today = date.today()
    parser = argparse.ArgumentParser(description="Fetch daily yfinance closes.")
    parser.add_argument(
        "--tickers",
        default=None,
        help="Comma-separated ticker list; overrides supplier DB query",
    )
    parser.add_argument("--since", type=parse_date, default=default_since(today))
    parser.add_argument("--until", type=parse_date, default=today)
    parser.add_argument(
        "--include-benchmarks",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Fetch ^AXSO, ^AXMD, and ^AXJO",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)
        logging.getLogger("yfinance").setLevel(logging.WARNING)

    if args.since > args.until:
        parser.error("--since must be on or before --until")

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
