"""Additional ORM models for price and backtest data."""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Optional
from uuid import uuid4

from sqlalchemy import Date, DateTime, Index, Numeric, String
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.sql import func

from app.models import Base


class PriceData(Base):
    """Daily close prices keyed by bare ticker and date."""

    __tablename__ = "price_data"

    ticker: Mapped[str] = mapped_column(String(10), primary_key=True)
    date: Mapped[date] = mapped_column(Date, primary_key=True)
    close: Mapped[Decimal] = mapped_column(Numeric(12, 4), nullable=False)

    __table_args__ = (
        Index("idx_price_data_ticker", "ticker"),
        Index("idx_price_data_date", "date"),
    )


class BacktestResult(Base):
    """Computed forward returns for a contract alert."""

    __tablename__ = "backtest_results"

    id: Mapped[str] = mapped_column(
        UUID(as_uuid=False),
        primary_key=True,
        default=lambda: str(uuid4()),
    )
    run_id: Mapped[str] = mapped_column(String(50), nullable=False)
    alert_id: Mapped[str] = mapped_column(UUID(as_uuid=False), nullable=False)
    ticker: Mapped[str] = mapped_column(String(10), nullable=False)
    alert_triggered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    alert_type: Mapped[str] = mapped_column(String(40), nullable=False)
    alert_priority: Mapped[str] = mapped_column(String(10), nullable=False)
    entry_price: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(12, 4), nullable=True
    )
    return_30d: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(8, 4), nullable=True
    )
    return_90d: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(8, 4), nullable=True
    )
    return_180d: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(8, 4), nullable=True
    )
    benchmark_ticker: Mapped[str] = mapped_column(
        String(10), nullable=False, server_default="XSOA"
    )
    benchmark_return_30d: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(8, 4), nullable=True
    )
    benchmark_return_90d: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(8, 4), nullable=True
    )
    benchmark_return_180d: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(8, 4), nullable=True
    )
    excess_return_30d: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(8, 4), nullable=True
    )
    excess_return_90d: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(8, 4), nullable=True
    )
    excess_return_180d: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(8, 4), nullable=True
    )
    computed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    __table_args__ = (
        Index("idx_backtest_run", "run_id"),
        Index("idx_backtest_alert", "alert_id"),
        Index("idx_backtest_triggered", "alert_triggered_at"),
    )
