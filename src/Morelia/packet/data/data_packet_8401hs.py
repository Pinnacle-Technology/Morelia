from Morelia.packet.data.data_packet import DataPacket
from Morelia.packet import PrimaryChannelMode, SecondaryChannelMode
from Morelia.signal import DigitalSignal


class DataPacket8401HS(DataPacket):
    """Decode the HS payload layout used by the C++ Binary2/Binary3 path.

    Primary channels are big-endian 16-bit samples in reverse channel order.
    Secondary analog readings are single bytes; digital readings use the TTL byte.
    """

    BINARY2 = 0xBB
    BINARY3 = 0xB3
    PAYLOAD_LENGTHS = {BINARY2: 10, BINARY3: 16}

    __slots__ = ('_preamp_gain', '_ss_gain', '_primary_channel_modes',
                 '_secondary_channel_modes', '_channel_invert', '_highpass',
                 '_adc_offsets', '_primary_cache', '_secondary_cache')

    def __init__(self, preamp_gain, ss_gain, primary_channel_modes,
                 secondary_channel_modes, raw_packet: bytes,
                 channel_invert=(False, False, False, False), *,
                 highpass=(0, 0, 0, 0), adc_offsets=(32768,)*4):
        if len(raw_packet) < 8:
            raise ValueError('Truncated HS packet')
        command = int(raw_packet[1:5], 16)
        if command not in self.PAYLOAD_LENGTHS:
            raise ValueError(f'Invalid HS binary command: {command}')
        length = self.PAYLOAD_LENGTHS[command] + 8
        if len(raw_packet) != length:
            raise ValueError(f'Expected {length} bytes for HS command {command}')
        super().__init__(raw_packet, length)
        self._preamp_gain = tuple(preamp_gain)
        self._ss_gain = tuple(ss_gain)
        self._primary_channel_modes = tuple(primary_channel_modes)
        self._secondary_channel_modes = tuple(secondary_channel_modes)
        self._channel_invert = tuple(channel_invert)
        self._highpass = tuple(highpass)
        self._adc_offsets = tuple(adc_offsets)
        self._primary_cache = [None] * 4
        self._secondary_cache = [None] * 6

    @property
    def packet_counter(self):
        """Candidate sequence byte (verify continuity before relying on it)."""
        return self._raw_packet[5]

    def _primary(self, ch):
        if self._primary_cache[ch] is None:
            start = 7 + 2 * (3 - ch)
            raw = int.from_bytes(self._raw_packet[start:start+2], 'big')
            gain = self._preamp_gain[ch]
            if gain is None:
                gain = 10000.0 if self._primary_channel_modes[ch] is PrimaryChannelMode.BIOSENSOR else 10.0
            board_gain = 1.577287e-6 if self._highpass[ch] == 3 else 10.090909e-6
            second_stage = 4.984 if self._ss_gain[ch] in (None, 5) else 1.0
            value = (raw - self._adc_offsets[ch]) * (4.096 / 65536.0) / (gain * board_gain * second_stage)
            self._primary_cache[ch] = -value if self._channel_invert[ch] else value
        return self._primary_cache[ch]

    def _secondary(self, ch):
        if self._secondary_cache[ch] is None:
            mode = self._secondary_channel_modes[ch]
            if mode is SecondaryChannelMode.DIGITAL:
                mask = (0x80, 0x40, 1, 2, 4, 8)[ch]
                value = DigitalSignal.HIGH if self._raw_packet[6] & mask else DigitalSignal.LOW
            elif mode is SecondaryChannelMode.ANALOG:
                index = 15 + ch
                if index >= len(self._raw_packet) - 3:
                    raise ValueError('HS packet does not contain this analog channel')
                # Match Sirenia's configured 12-bit auxiliary conversion, in
                # microvolts to preserve the Python HR secondary-channel API.
                value = self._raw_packet[index] * (3.3 / 4096.0) * 1e6
            else:
                raise ValueError('Invalid secondary channel mode')
            self._secondary_cache[ch] = value
        return self._secondary_cache[ch]

    @property
    def ch0(self): return self._primary(0)
    @property
    def ch1(self): return self._primary(1)
    @property
    def ch2(self): return self._primary(2)
    @property
    def ch3(self): return self._primary(3)
    @property
    def ext0(self): return self._secondary(0)
    @property
    def ext1(self): return self._secondary(1)
    @property
    def ttl1(self): return self._secondary(2)
    @property
    def ttl2(self): return self._secondary(3)
    @property
    def ttl3(self): return self._secondary(4)
    @property
    def ttl4(self): return self._secondary(5)
