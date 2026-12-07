import pytest

from app.database import db
from app.models.backend_event import BackendEvent
from app.models.session import Session
from app.repositories.backend_events import BackendEventRepository


@pytest.fixture
def event_history(app):
    with app.app_context():
        selected = Session(name="Selected", device_flows=[])
        other = Session(name="Other", device_flows=[])
        db.session.add_all([selected, other])
        db.session.flush()
        events = []
        for sequence in range(6):
            for session in (selected, other):
                event = BackendEvent(event_type="runtime.report", session_id=session.id,
                                     dataflow_id=session.name, sequence=sequence, payload={})
                db.session.add(event)
                if session is selected:
                    events.append(event)
        db.session.commit()
        return f"/api/v1/sessions/{selected.id}/events", [event.id for event in events]


def test_recent_replay_and_reconnect_cursors(client, event_history):
    url, ids = event_history
    for query, headers, expected in (
        ("?recent=3", {}, ids[-3:]),
        ("?recent=3", {"Last-Event-ID": str(ids[1])}, ids[2:]),
        ("?recent=3&after=0", {"Last-Event-ID": str(ids[1])}, ids),
        ("", {}, ids),
    ):
        with client.get(url + query, headers=headers, buffered=False) as response:
            frames = iter(response.response)
            assert [int(next(frames).splitlines()[0][4:]) for _ in expected] == expected
    assert client.get(url + "?recent=501").status_code == 400


def test_phase_lookup_skips_reports_without_a_phase(app):
    with app.app_context():
        query = BackendEventRepository().latest_phase_report_query(1)
        for projection in (query, query.with_only_columns(BackendEvent.phase)):
            sql = projection.compile(db.engine)
            plan = db.session.connection().exec_driver_sql(
                "EXPLAIN QUERY PLAN " + str(sql),
                tuple(sql.params[key] for key in sql.positiontup),
            ).all()
            assert any("ix_backend_events_session_phase" in step[-1] for step in plan)
