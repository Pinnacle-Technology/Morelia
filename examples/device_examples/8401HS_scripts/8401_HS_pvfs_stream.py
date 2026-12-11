from Morelia.Devices.PodDevice_8401HS import Pod8401HS
from Morelia.Devices import Preamp
from Morelia.packet import PrimaryChannelMode, SecondaryChannelMode
from Morelia.Stream.sink import PvfsSink
from Morelia.Stream.data_flow import DataFlow

if __name__ == "__main__":
    pod = Pod8401HS(
        port="COM3",
        preamp=Preamp.Preamp8406_SE4,
        primary_channel_modes=(PrimaryChannelMode.EEG_EMG,) * 4,
        secondary_channel_modes=(SecondaryChannelMode.DIGITAL,) * 6,
        ss_gain=(5,) * 4,
        preamp_gain=(10,) * 4,
    )

    pod.sample_rate = 2000

    pvfs_sink = PvfsSink("8401HS_data.pvfs", pod)

    mapping = [(pod, [pvfs_sink])]
    flowgraph = DataFlow(mapping)
    flowgraph.collect_for_seconds(duration_sec=30)