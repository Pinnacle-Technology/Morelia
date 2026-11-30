"""Save the user's PVFS segment preference for each recording."""

import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "sessions",
        sa.Column(
            "pvfs_finalization_mode", sa.String(16), nullable=False, server_default="separate"
        ),
    )


def downgrade():
    op.drop_column("sessions", "pvfs_finalization_mode")
