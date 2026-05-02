"""create contract tracker tables

Revision ID: 001_contracts_init
Revises:
Create Date: 2026-05-02
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


# revision identifiers, used by Alembic
revision = "001_contracts_init"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Postgres 13+ provides gen_random_uuid() natively (no extension needed).
    # If running on <13, uncomment the next line.
    # op.execute('CREATE EXTENSION IF NOT EXISTS "pgcrypto"')

    # ------------------------------------------------------------------
    # suppliers — ABN-keyed registry, mapped to ASX tickers where listed
    # ------------------------------------------------------------------
    op.create_table(
        "suppliers",
        sa.Column("abn", sa.String(11), primary_key=True),
        sa.Column("name", sa.Text, nullable=False),
        sa.Column("parent_ticker", sa.String(10), nullable=True),
        sa.Column("parent_entity", sa.Text, nullable=True),
        sa.Column(
            "confidence",
            sa.String(20),
            nullable=False,
            server_default="unmapped",
            comment="unmapped | unverified | inferred | verified | rejected",
        ),
        sa.Column("sector_hint", sa.String(50), nullable=True),
        sa.Column("market_cap_estimate_aud", sa.Numeric(15, 2), nullable=True),
        sa.Column("federal_exposure_estimate_pct", sa.Numeric(5, 2), nullable=True),
        sa.Column("notes", sa.Text, nullable=True),
        sa.Column(
            "created_at",
            sa.TIMESTAMP(timezone=True),
            server_default=sa.text("NOW()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.TIMESTAMP(timezone=True),
            server_default=sa.text("NOW()"),
            nullable=False,
        ),
    )
    op.create_index(
        "idx_suppliers_ticker",
        "suppliers",
        ["parent_ticker"],
        postgresql_where=sa.text("parent_ticker IS NOT NULL"),
    )
    op.create_index("idx_suppliers_confidence", "suppliers", ["confidence"])

    # ------------------------------------------------------------------
    # contracts — AusTender CN notices, idempotent on cn_id
    # ------------------------------------------------------------------
    op.create_table(
        "contracts",
        sa.Column("cn_id", sa.String(20), primary_key=True),
        sa.Column("publish_date", sa.Date, nullable=False),
        sa.Column("start_date", sa.Date, nullable=True),
        sa.Column("end_date", sa.Date, nullable=True),
        sa.Column("value_aud", sa.Numeric(15, 2), nullable=True),
        sa.Column("agency", sa.Text, nullable=False),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column("category_unspsc", sa.String(20), nullable=True),
        sa.Column("procurement_method", sa.Text, nullable=True),
        sa.Column(
            "supplier_abn",
            sa.String(11),
            sa.ForeignKey("suppliers.abn"),
            nullable=True,
        ),
        sa.Column("supplier_name_raw", sa.Text, nullable=False),
        sa.Column(
            "is_amendment",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("FALSE"),
        ),
        sa.Column("parent_cn_id", sa.String(20), nullable=True),
        sa.Column(
            "raw_payload",
            postgresql.JSONB,
            nullable=True,
            comment="full source row preserved for replay/debugging",
        ),
        sa.Column(
            "ingested_at",
            sa.TIMESTAMP(timezone=True),
            server_default=sa.text("NOW()"),
            nullable=False,
        ),
    )
    op.create_index(
        "idx_contracts_supplier_publish",
        "contracts",
        ["supplier_abn", "publish_date"],
    )
    op.create_index("idx_contracts_publish", "contracts", ["publish_date"])
    op.create_index("idx_contracts_value", "contracts", ["value_aud"])
    op.create_index("idx_contracts_agency", "contracts", ["agency"])

    # ------------------------------------------------------------------
    # contract_alerts — output of the alert engine
    # ------------------------------------------------------------------
    op.create_table(
        "contract_alerts",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("ticker", sa.String(10), nullable=False),
        sa.Column(
            "alert_type",
            sa.String(40),
            nullable=False,
            comment="rolling_zscore | single_large | multi_signal",
        ),
        sa.Column(
            "priority",
            sa.String(10),
            nullable=False,
            server_default="medium",
            comment="high | medium | low",
        ),
        sa.Column(
            "triggered_at",
            sa.TIMESTAMP(timezone=True),
            server_default=sa.text("NOW()"),
            nullable=False,
        ),
        sa.Column("window_days", sa.Integer, nullable=True),
        sa.Column("window_value_aud", sa.Numeric(15, 2), nullable=True),
        sa.Column("baseline_aud", sa.Numeric(15, 2), nullable=True),
        sa.Column("z_score", sa.Numeric(6, 2), nullable=True),
        sa.Column(
            "contract_ids",
            postgresql.ARRAY(sa.String(20)),
            nullable=False,
        ),
        sa.Column("agency_concentration_top", sa.Text, nullable=True),
        sa.Column(
            "insider_signal_id",
            sa.String(50),
            nullable=True,
            comment="post-merge: FK to insider tracker cluster id",
        ),
        sa.Column(
            "status",
            sa.String(20),
            nullable=False,
            server_default="active",
            comment="active | dismissed | expired",
        ),
        sa.Column("notes", sa.Text, nullable=True),
        sa.Column(
            "notified",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("FALSE"),
        ),
    )
    op.create_index(
        "idx_alerts_ticker_triggered", "contract_alerts", ["ticker", "triggered_at"]
    )
    op.create_index("idx_alerts_status", "contract_alerts", ["status"])
    op.create_index(
        "idx_alerts_type_priority", "contract_alerts", ["alert_type", "priority"]
    )


def downgrade() -> None:
    op.drop_table("contract_alerts")
    op.drop_table("contracts")
    op.drop_table("suppliers")
