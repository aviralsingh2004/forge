"""Add worker address.

Revision ID: 0002_worker_address
Revises: 0001_initial_schema
"""

import sqlalchemy as sa
from alembic import op

revision = "0002_worker_address"
down_revision = "0001_initial_schema"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("workers", sa.Column("address", sa.String(length=255), nullable=True))


def downgrade() -> None:
    op.drop_column("workers", "address")

