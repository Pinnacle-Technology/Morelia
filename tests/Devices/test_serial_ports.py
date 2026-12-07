import os
import select
from types import SimpleNamespace

import pytest

from Morelia.Devices.SerialPorts import PortIO, d2xx_helpers


@pytest.mark.skipif(os.name != "posix", reason="Requires a POSIX pseudo-terminal")
def test_serial_io_through_enumerated_device_path():
    master, slave = os.openpty()
    try:
        device = os.ttyname(slave)
        port = PortIO(f"{device} - virtual POD")
        try:
            os.write(master, b"sample")
            assert port.read(6, timeout_sec=1) == b"sample"
            port.write(b"stop")
            assert select.select([master], [], [], 1)[0]
            assert os.read(master, 4) == b"stop"
        finally:
            port.close_serial_port()
    finally:
        os.close(slave)
        os.close(master)


@pytest.mark.parametrize("serial", ["FT123", b"FT123"])
def test_libftdi_inventory_accepts_text_and_byte_descriptors(monkeypatch, serial):
    monkeypatch.setattr(d2xx_helpers, "D2XX_AVAILABLE", True)
    monkeypatch.setattr(d2xx_helpers, "FTD2XX_AVAILABLE", False)
    monkeypatch.setattr(d2xx_helpers, "PYLIBFTDI_AVAILABLE", True)
    driver = SimpleNamespace(list_devices=lambda: [(b"FTDI", "POD", serial)])
    monkeypatch.setattr(d2xx_helpers, "Driver", lambda: driver)
    assert d2xx_helpers.find_d2xx_device_by_serial("FT123") == {
        "index": 0, "serial": "FT123", "description": "POD", "manufacturer": "FTDI",
    }
