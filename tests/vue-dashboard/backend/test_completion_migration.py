"""Upgrade a disposable existing database without changing recording evidence."""

from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, inspect, text


def test_recording_completion_migration_preserves_existing_rows(tmp_path):
    backend = Path(__file__).resolve().parents[3] / "vue-dashboard" / "backend"
    config = Config(str(backend / "migrations" / "alembic.ini"))
    config.set_main_option("script_location", str(backend / "migrations"))
    url = "sqlite:///" + str(tmp_path / "upgrade.sqlite3")
    config.set_main_option("sqlalchemy.url", url)
    command.upgrade(config, "0001")
    engine = create_engine(url)
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO sessions (id,name,device_flows,created_at) VALUES (1,'retained','[]','2026-11-13')"
            )
        )
        connection.execute(
            text("""INSERT INTO output_files
            (output_id,logical_sink_id,segment_index,session_id,dataflow_id,sink_type,path,
             status,acquisition_state,artifact_state,termination_reason,byte_offset,row_offset,
             byte_loss,sample_loss,created_at)
            VALUES ('original','logical',0,1,'run','pvfs','original.pvfs','open',
                    'interrupted','not_required','forced',10,5,0,2,'2026-11-13')""")
        )
    command.upgrade(config, "0002")
    inspector = inspect(engine)
    assert "session_finalizations" in inspector.get_table_names()
    assert {column["name"] for column in inspector.get_columns("output_files")} >= {
        "finalization_required",
        "canonical_path",
        "verification_sha256",
        "finalization_details",
    }
    with engine.connect() as connection:
        row = connection.execute(
            text(
                "SELECT path,acquisition_state,sample_loss,finalization_required FROM output_files"
            )
        ).one()
        assert tuple(row) == ("original.pvfs", "interrupted", 2, 0)
        assert (
            connection.execute(text("SELECT version_num FROM alembic_version")).scalar()
            == "0002"
        )
    command.downgrade(config, "0001")
    with engine.connect() as connection:
        assert (
            connection.execute(text("SELECT path FROM output_files")).scalar()
            == "original.pvfs"
        )
    engine.dispose()
