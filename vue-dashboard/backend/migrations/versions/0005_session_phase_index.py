"""Speed up reads of the last phase reported for a session."""

import sqlalchemy as sa
from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade():
    op.create_index(
        "ix_backend_events_session_phase", "backend_events", ["session_id", "event_type", "id", "phase"],
        sqlite_where=sa.text("phase IS NOT NULL"),
    )


def downgrade():
    op.drop_index("ix_backend_events_session_phase", table_name="backend_events")
