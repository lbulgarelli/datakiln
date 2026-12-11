"""Record the repository owning each built object.

Revision ID: 0003
Revises: 0002
"""
import sqlalchemy as sa
from alembic import op

# Alembic requires these lowercase revision identifiers.
revision = "0003"  # pylint: disable=invalid-name
down_revision = "0002"  # pylint: disable=invalid-name

SCHEMA = "__metadata"


def upgrade():
    """Add ownership without guessing which repo created existing objects."""
    # Alembic exposes migration operations dynamically.
    op.add_column(  # pylint: disable=no-member
        "object_", sa.Column("repository_", sa.String(), nullable=True),
        schema=SCHEMA
    )


def downgrade():
    """Remove repository ownership from the object records."""
    # Alembic exposes migration operations dynamically.
    op.drop_column(  # pylint: disable=no-member
        "object_", "repository_", schema=SCHEMA
    )
