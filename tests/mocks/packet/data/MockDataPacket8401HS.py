"""Generate HS packets using the Binary2/Binary3 payload layout in Sirenia."""
import random
import Morelia.packet.conversion as conv
from tests.mocks.packet.MockPacket import MockPacket


class MockDataPacket8401HS(MockPacket):
    def __init__(self, ch0=None, ch1=None, ch2=None, ch3=None,
                 ext0=None, ext1=None, ttl1=None, ttl2=None, ttl3=None, ttl4=None,
                 packet_number=0, status=0, seed=None, *,
                 command_number=0xB3):
        if command_number not in (0xBB, 0xB3):
            raise ValueError("Invalid HS binary command")
        self.command_number = command_number
        self.payload_length = 10 if command_number == 0xBB else 16
        rng = random.Random(seed)
        for name in ('ch0', 'ch1', 'ch2', 'ch3'):
            value = locals()[name]
            setattr(self, name, rng.randrange(65536) if value is None else value)
        for name in ('ext0', 'ext1', 'ttl1', 'ttl2', 'ttl3', 'ttl4'):
            value = locals()[name]
            setattr(self, name, rng.randrange(256) if value is None else value)
        self.packet_number = packet_number & 0xff
        self.status = status & 0xff

    def to_bytes(self):
        payload = bytearray(self.payload_length)
        payload[0:2] = bytes((self.packet_number, self.status))
        for i, value in enumerate((self.ch3, self.ch2, self.ch1, self.ch0)):
            payload[2+2*i:4+2*i] = value.to_bytes(2, 'big')
        if self.command_number == 0xB3:
            payload[10:16] = bytes((self.ext0, self.ext1, self.ttl1, self.ttl2,
                                self.ttl3, self.ttl4))
        body = conv.int_to_ascii_bytes(self.command_number, 4) + bytes(payload)
        return b'\x02' + body + self.calculate_checksum(body) + b'\x03'
