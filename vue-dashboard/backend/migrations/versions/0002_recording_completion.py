"""Persist recording completion independently of acquisition shutdown."""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table("recording_admission", sa.Column("id", sa.Integer(), primary_key=True))
    op.execute("INSERT INTO recording_admission (id) VALUES (1)")
    op.create_table(
        "session_finalizations",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column(
            "session_id",
            sa.Integer(),
            sa.ForeignKey("sessions.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("dataflow_id", sa.String(255)),
        sa.Column("stop_operation_id", sa.String(64), nullable=False),
        sa.Column("release_confirmed", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("inventory_frozen", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("non_launch_confirmed", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("expected_sinks", sa.JSON(), nullable=False),
        sa.Column("inventory", sa.JSON(), nullable=False),
        sa.Column("warnings", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("released_at", sa.DateTime(timezone=True)),
    )
    op.create_index(
        "ix_session_finalizations_session_id", "session_finalizations", ["session_id"], unique=True
    )
    op.add_column(
        "output_files",
        sa.Column("finalization_required", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column("output_files", sa.Column("finalization_phase", sa.String(24)))
    op.add_column("output_files", sa.Column("finalization_details", sa.JSON()))
    op.add_column("output_files", sa.Column("canonical_path", sa.String(1024)))
    op.add_column("output_files", sa.Column("verification_sha256", sa.String(64)))


def downgrade():
    for name in (
        "verification_sha256",
        "canonical_path",
        "finalization_details",
        "finalization_phase",
        "finalization_required",
    ):
        op.drop_column("output_files", name)
    op.drop_table("session_finalizations")
    op.drop_table("recording_admission")
