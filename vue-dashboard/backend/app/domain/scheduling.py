from datetime import datetime

from app.domain.duration import max_duration_seconds


DEFAULT_DEVICE_GRACE_SECONDS = 120


def validate_device_grace_seconds(value: object, *, start_at: datetime) -> None:
    if type(value) is not int or value < 0:
        raise ValueError("Device grace period must be a nonnegative whole number of seconds.")
    if value > max_duration_seconds(start_at):
        raise ValueError("Device grace deadline exceeds the supported date range.")
