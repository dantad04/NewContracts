"""widen supplier abn for pending placeholders

Revision ID: 002
Revises: 001_contracts_init
Create Date: 2026-05-03
"""
from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic
revision = "002"
down_revision = "001_contracts_init"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint("contracts_supplier_abn_fkey", "contracts", type_="foreignkey")
    op.alter_column(
        "suppliers",
        "abn",
        existing_type=sa.String(length=11),
        type_=sa.String(length=32),
        existing_nullable=False,
    )
    op.alter_column(
        "contracts",
        "supplier_abn",
        existing_type=sa.String(length=11),
        type_=sa.String(length=32),
        existing_nullable=True,
    )
    op.create_foreign_key(
        "contracts_supplier_abn_fkey",
        "contracts",
        "suppliers",
        ["supplier_abn"],
        ["abn"],
    )


def downgrade() -> None:
    op.drop_constraint("contracts_supplier_abn_fkey", "contracts", type_="foreignkey")
    op.alter_column(
        "contracts",
        "supplier_abn",
        existing_type=sa.String(length=32),
        type_=sa.String(length=11),
        existing_nullable=True,
    )
    op.alter_column(
        "suppliers",
        "abn",
        existing_type=sa.String(length=32),
        type_=sa.String(length=11),
        existing_nullable=False,
    )
    op.create_foreign_key(
        "contracts_supplier_abn_fkey",
        "contracts",
        "suppliers",
        ["supplier_abn"],
        ["abn"],
    )
