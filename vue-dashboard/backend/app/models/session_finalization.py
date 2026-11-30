"""Database reservation shared by recording completion and Start admission."""

from app.database import db


class RecordingAdmission(db.Model):
    __tablename__ = "recording_admission"
    id = db.Column(db.Integer, primary_key=True)
