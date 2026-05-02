"""widen supplier abn for pending placeholders

Revision ID: 003
Revises: 002
Create Date: 2026-05-03
"""
from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic
revision = "003"
down_revision = "002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column(
        "suppliers",
        "abn",
        existing_type=sa.String(length=11),
        type_=sa.String(length=32),
        existing_nullable=False,
    )


def downgrade() -> None:
    op.alter_column(
        "suppliers",
        "abn",
        existing_type=sa.String(length=32),
        type_=sa.String(length=11),
        existing_nullable=False,
    )
