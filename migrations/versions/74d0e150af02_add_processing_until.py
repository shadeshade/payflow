"""Срок резервирования платежа на время обработки.

Revision ID: 74d0e150af02
Revises: 95fe76f1dfaf
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "74d0e150af02"
down_revision: str | None = "95fe76f1dfaf"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("payments", sa.Column("processing_until", sa.DateTime(timezone=True)))


def downgrade() -> None:
    op.drop_column("payments", "processing_until")
