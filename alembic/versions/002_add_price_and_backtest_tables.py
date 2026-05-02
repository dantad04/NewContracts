"""add price and backtest tables

Revision ID: 002
Revises: 001_contracts_init
Create Date: 2026-05-02
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


# revision identifiers, used by Alembic
revision = "002"
down_revision = "001_contracts_init"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "price_data",
        sa.Column("ticker", sa.String(10), nullable=False),
        sa.Column("date", sa.Date, nullable=False),
        sa.Column("close", sa.Numeric(12, 4), nullable=False),
        sa.PrimaryKeyConstraint("ticker", "date"),
    )
    op.create_index("idx_price_data_ticker", "price_data", ["ticker"])
    op.create_index("idx_price_data_date", "price_data", ["date"])

    op.create_table(
        "backtest_results",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=False),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("run_id", sa.String(50), nullable=False),
        sa.Column("alert_id", postgresql.UUID(as_uuid=False), nullable=False),
        sa.Column("ticker", sa.String(10), nullable=False),
        sa.Column("alert_triggered_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("alert_type", sa.String(40), nullable=False),
        sa.Column("alert_priority", sa.String(10), nullable=False),
        sa.Column("entry_price", sa.Numeric(12, 4), nullable=True),
        sa.Column("return_30d", sa.Numeric(8, 4), nullable=True),
        sa.Column("return_90d", sa.Numeric(8, 4), nullable=True),
        sa.Column("return_180d", sa.Numeric(8, 4), nullable=True),
        sa.Column(
            "benchmark_ticker",
            sa.String(10),
            nullable=False,
            server_default="XSOA",
        ),
        sa.Column("benchmark_return_30d", sa.Numeric(8, 4), nullable=True),
        sa.Column("benchmark_return_90d", sa.Numeric(8, 4), nullable=True),
        sa.Column("benchmark_return_180d", sa.Numeric(8, 4), nullable=True),
        sa.Column("excess_return_30d", sa.Numeric(8, 4), nullable=True),
        sa.Column("excess_return_90d", sa.Numeric(8, 4), nullable=True),
        sa.Column("excess_return_180d", sa.Numeric(8, 4), nullable=True),
        sa.Column(
            "computed_at",
            sa.TIMESTAMP(timezone=True),
            server_default=sa.text("NOW()"),
            nullable=False,
        ),
    )
    op.create_index("idx_backtest_run", "backtest_results", ["run_id"])
    op.create_index("idx_backtest_alert", "backtest_results", ["alert_id"])
    op.create_index(
        "idx_backtest_triggered", "backtest_results", ["alert_triggered_at"]
    )


def downgrade() -> None:
    op.drop_index("idx_backtest_triggered", table_name="backtest_results")
    op.drop_index("idx_backtest_alert", table_name="backtest_results")
    op.drop_index("idx_backtest_run", table_name="backtest_results")
    op.drop_table("backtest_results")
    op.drop_index("idx_price_data_date", table_name="price_data")
    op.drop_index("idx_price_data_ticker", table_name="price_data")
    op.drop_table("price_data")
