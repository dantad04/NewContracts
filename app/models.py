"""SQLAlchemy ORM models for the ASX contract tracker.

Mirrors the Alembic migration in alembic/versions/001_create_contract_tables.py.
Designed to merge cleanly into the existing ASX Insider Tracker:
  - UUID(as_uuid=False): UUIDs stored as plain strings, matching the tracker convention
  - default=lambda: str(uuid4()): string UUID generation, not Python uuid objects
  - Same async SQLAlchemy 2.x mapped_column style
  - Ticker stored as bare uppercase ("BHP" not "BHP.AX")
  - At merge: swap `from app.database import Base` for the DeclarativeBase below
"""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Optional
from uuid import uuid4

from sqlalchemy import (
    Boolean,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from sqlalchemy.sql import func


class Base(DeclarativeBase):
    """Standalone base. At merge time replace with: from app.database import Base"""

    pass


class Supplier(Base):
    """ABN-keyed supplier registry, mapped to ASX tickers where listed."""

    __tablename__ = "suppliers"

    abn: Mapped[str] = mapped_column(String(11), primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    parent_ticker: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    parent_entity: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    confidence: Mapped[str] = mapped_column(
        String(20), nullable=False, default="unmapped"
    )
    sector_hint: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    market_cap_estimate_aud: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(15, 2), nullable=True
    )
    federal_exposure_estimate_pct: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(5, 2), nullable=True
    )
    notes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )

    contracts: Mapped[list["Contract"]] = relationship(back_populates="supplier")

    __table_args__ = (
        Index(
            "idx_suppliers_ticker",
            "parent_ticker",
            postgresql_where="parent_ticker IS NOT NULL",
        ),
        Index("idx_suppliers_confidence", "confidence"),
    )


class Contract(Base):
    """AusTender Contract Notice. Idempotent on cn_id."""

    __tablename__ = "contracts"

    cn_id: Mapped[str] = mapped_column(String(20), primary_key=True)
    publish_date: Mapped[date] = mapped_column(Date, nullable=False)
    start_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    end_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    value_aud: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(15, 2), nullable=True
    )
    agency: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    category_unspsc: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)
    procurement_method: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    supplier_abn: Mapped[Optional[str]] = mapped_column(
        String(11), ForeignKey("suppliers.abn"), nullable=True
    )
    supplier_name_raw: Mapped[str] = mapped_column(Text, nullable=False)
    is_amendment: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False
    )
    parent_cn_id: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)
    raw_payload: Mapped[Optional[dict]] = mapped_column(JSONB, nullable=True)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    supplier: Mapped[Optional["Supplier"]] = relationship(back_populates="contracts")

    __table_args__ = (
        Index("idx_contracts_supplier_publish", "supplier_abn", "publish_date"),
        Index("idx_contracts_publish", "publish_date"),
        Index("idx_contracts_value", "value_aud"),
        Index("idx_contracts_agency", "agency"),
    )


class ContractAlert(Base):
    """Output of the alert engine. Joins to insider tracker post-merge."""

    __tablename__ = "contract_alerts"

    id: Mapped[str] = mapped_column(
        UUID(as_uuid=False), primary_key=True, default=lambda: str(uuid4())
    )
    ticker: Mapped[str] = mapped_column(String(10), nullable=False)
    alert_type: Mapped[str] = mapped_column(String(40), nullable=False)
    priority: Mapped[str] = mapped_column(
        String(10), nullable=False, default="medium"
    )
    triggered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    window_days: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    window_value_aud: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(15, 2), nullable=True
    )
    baseline_aud: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(15, 2), nullable=True
    )
    z_score: Mapped[Optional[Decimal]] = mapped_column(Numeric(6, 2), nullable=True)
    contract_ids: Mapped[list[str]] = mapped_column(
        ARRAY(String(20)), nullable=False
    )
    agency_concentration_top: Mapped[Optional[str]] = mapped_column(
        Text, nullable=True
    )
    insider_signal_id: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="active"
    )
    notes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    notified: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False
    )

    __table_args__ = (
        Index("idx_alerts_ticker_triggered", "ticker", "triggered_at"),
        Index("idx_alerts_status", "status"),
        Index("idx_alerts_type_priority", "alert_type", "priority"),
    )
