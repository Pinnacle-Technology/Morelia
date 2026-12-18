# D2XX Direct USB Communication Setup

This guide explains how to use native FTDI D2XX USB access instead of a COM port. Native USB access bypasses the COM-port API; performance and reliability must be measured on your hardware.

**Diagnostic:** To verify your Python/PowerShell D2XX setup (library, drivers, device list, open, and read timeout), run:
```bash
python examples/d2xx_diagnostic.py
```
This checks that ftd2xx is available, devices are listed, the device opens, and reads respect the timeout (so the app does not hang).

## Dependencies

You need **one** of the following options, depending on your platform:

### Option 1: Windows (Recommended)

**Python Library:**
```bash
pip install ftd2xx
```

Or install via optional dependencies:
```bash
pip install ptech-morelia[d2xx-windows]
# or
pip install ptech-morelia[d2xx]  # Installs platform-appropriate library
```

**System Drivers:**
- Download and install **FTDI D2XX drivers** from: https://ftdichip.com/drivers/d2xx-drivers/
- Choose the appropriate driver for your Windows version (32-bit or 64-bit)
- After installation, the `FTD2XX.dll` should be available on your system

**Note:** The `ftd2xx` Python library wraps the official FTDI D2XX DLL, so you must have the drivers installed.

**D2XX configuration:** The example explicitly requests **115200 baud**. Use the baud rate and flow control appropriate for your device; D2XX does not inherently mean 115200 baud.

### Option 2: Linux/Mac

**Python Library:**
```bash
pip install pylibftdi
```

Or install via optional dependencies:
```bash
pip install ptech-morelia[d2xx-linux]
# or
pip install ptech-morelia[d2xx]  # Installs platform-appropriate library
```

**System Library:**
- Install `libftdi` library:
  - **Ubuntu/Debian:** `sudo apt-get install libftdi1-dev`
  - **Fedora/RHEL:** `sudo dnf install libftdi-devel`
  - **macOS:** `brew install libftdi`

**Note:** `pylibftdi` uses the open-source `libftdi` library, not the official FTDI drivers.

### Option 3: WSL (Windows Subsystem for Linux)

**Important:** WSL has limited USB device support. For reliable D2XX communication in WSL:

1. **Use USB passthrough:** WSL2 supports USB passthrough via `usbipd-win` (Windows) and `usbip` (Linux). However, this adds complexity and may not work reliably for FTDI devices.

2. **Recommended approach:** Use native Windows with `ftd2xx` instead of WSL for D2XX communication. The Windows D2XX implementation is more mature and reliable.

3. **If you must use WSL:**
   - Install `pylibftdi` in WSL: `pip install pylibftdi`
   - Install `libftdi` in WSL: `sudo apt-get install libftdi1-dev`
   - Set up USB passthrough (see WSL USB documentation)
   - If the SDK needs raw USB access, create a udev rule scoped to the device's vendor ID, product ID, and serial number when available. Set `MODE="0660"` and `GROUP` to a dedicated group for the SDK account. VCP access uses the `dialout` group for the serial port.

**Note:** Native Linux installations work better than WSL for D2XX. Consider using a native Linux system or Windows for production use.

## Finding Your Device

Before using D2XX, you need to identify your device:

### Using ftd2xx (Windows):

```python
import ftd2xx as ftd

# List all devices
num_devices = ftd.createDeviceInfoList()
for i in range(num_devices):
    info = ftd.getDeviceInfoDetail(i)
    print(f"Index {i}: {info['serial']} - {info['description']}")
```

### Using pylibftdi (Linux/Mac):

```python
from pylibftdi import Driver

driver = Driver()
devices = driver.list_devices()
for idx, (manufacturer, description, serial) in enumerate(devices):
    print(f"Index {idx}: {serial.decode('utf-8')} - {description.decode('utf-8')}")
```

### Using Morelia Helper:

```python
from Morelia.Devices.SerialPorts.d2xx_helpers import list_d2xx_devices

devices = list_d2xx_devices()
for dev in devices:
    print(f"Index {dev['index']}: {dev['serial']} - {dev['description']}")
```

## Usage Example

An 8206HR created with `use_d2xx=True` defers opening the port. A sink may
need the rate as soon as it is constructed, before the acquisition worker
can answer queued commands. Call `prepare_sample_rate()` first. It temporarily
opens the deferred port, reads and caches the device rate for the worker,
then releases the port. To request a different rate and verify it, pass
the rate in samples per second, for example `prepare_sample_rate(1000)`.

```python
from Morelia.Devices import Pod8206HR
from Morelia.Stream.sink import EDFSink
from Morelia.Stream.data_flow import DataFlow

if __name__ == "__main__":
    # Replace the serial number with your device's serial or use index 0.
    pod = Pod8206HR('FT123456', 100, use_d2xx=True, baudrate=115200)
    try:
        rate = pod.prepare_sample_rate()
        print(f"Recording at {rate} sps per channel")
        edf_sink = EDFSink('output.edf', pod)
        DataFlow([(pod, [edf_sink])]).collect_for_seconds(60)
    finally:
        pod.cleanup()
```

## Troubleshooting

### Error: "libftdi library not found"
- **Windows:** Install FTDI D2XX drivers from FTDI website, or use `pip install ftd2xx`
- **Linux/Mac:** Install libftdi library via package manager

### Error: "No D2XX library available"
- Install either `ftd2xx` (Windows) or `pylibftdi` (Linux/Mac)
- Ensure system drivers/libraries are installed

### Device not found
- Make sure the device is connected
- Check that no other program is using the device
- Check the exact serial, including leading zeros, case, and channel suffix
- Blank or duplicate serials require explicit hardware identification; do not guess by enumeration index
- On Windows, ensure FTDI D2XX drivers are installed (not just VCP drivers)

## Driver coexistence

Windows FTDI CDM can expose both VCP and D2XX. A COM port's presence does not mean the native interface is absent. Applications must not communicate through both interfaces at the same time. Native serials are not COM numbers; never convert `COM3` into FTDI device index 3. See [FTDI's driver documentation](https://www.ftdichip.com/Support/Knowledgebase/2000installingftdidevicedriver.htm).

## Fallback to COM Port

If a VCP interface is available, stop acquisition and reconnect over the COM port. Morelia does not switch interfaces automatically after a native error:

```python
pod = Pod8206HR('COM9', 100, use_d2xx=False)  # or omit use_d2xx parameter
```
