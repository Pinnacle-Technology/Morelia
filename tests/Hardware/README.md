# USB rate recovery

Run on one dedicated, idle device at a time. Ordinary pytest runs skip all hardware cases.
Use the same port after reconnecting. By default, configure the initial sample
rate yourself. Only the explicit 8401 rate sweep changes it for the test.
The 8274D constructor resets the receiver
and connects to the named transmitter, even for the idle test.

| Bench selection | Expected Hz by default | Rate reply |
| --- | ---: | --- |
| 8206 | 2,000 | STATUS configuration |
| 8206HR | 2,000 | GET SAMPLE RATE |
| 8401HR | 20,000 | GET SAMPLE RATE |
| 8401HS | 20,000 | GET SAMPLE RATE |
| 8274D | 1,024 | Legacy rate index |
| 8274D-HR | 2,000 | HR/M2 rate code times eight |

## Test 10 kHz and 20 kHz recovery on an 8401HR or 8401HS

Replace `SERIAL` with the FTDI serial of the dedicated pod. Use `8401HS` for
an HS pod. Run the cases sequentially, with one power cycle per rate.

```powershell
python -m pytest -s -v tests/Hardware --morelia-bench 8401HR --morelia-port d2xx:SERIAL --morelia-rate-sweep
```

The sweep checks the model, saves the idle hardware rate, then sets and reads
back each target. Wait for the baseline and power-cycle prompt at **each**
rate. Unplug for five seconds and reconnect within 30 seconds. Each acquisition
has a five-minute budget to allow time for the operator. Keep the device
connected after recovery so teardown can restore and verify the original
rate, including after a failed assertion. If the device stays unplugged,
restoration cannot be confirmed.

Use `-k 10000Hz` or `-k 20000Hz` to run one rate. Omit
`--morelia-expected-hz` when using the sweep. The test runs through
`source.get_data` and observes the driver's own restart. It never corrects
the rate during recovery. Check the printed hardware readback, measured
throughput and restart trace even when the sample timestamps look correct.

## Check the idle rate

From the repository root, replace COM7 with the correct port. To check a suspected
20 kHz 8206 without starting a stream, use the following command.

```powershell
python -m pytest -s tests/Hardware -k idle --morelia-bench 8206 --morelia-port COM7 --morelia-expected-hz 20000
```

The test prints the raw STATUS rate field in Hz. The current legacy driver rejects
20,000 Hz in configuration validation. The 8206HR startup helper also limits rate
requests to 2,000 Hz. A passing synthetic 20 kHz replay only exercises timing code.

## Run an operator-assisted USB power cycle

```powershell
python -m pytest -s tests/Hardware --morelia-bench 8206HR --morelia-port COM7
python -m pytest -s tests/Hardware --morelia-bench 8401HR --morelia-port d2xx:SERIAL
python -m pytest -s tests/Hardware --morelia-bench 8274D-HR --morelia-port COM8 --morelia-transmitter NAME
```

Choose one command. Substitute the correct model, port or stable D2XX serial number
and advertised transmitter name. Use `--morelia-baud` to override transport speed.
Wired 8206 tests assume a 100x preamp. The 8401 cases use the example scripts'
default channel configurations. Use a matching bench setup.

1. Wait for the baseline measurement and the power-cycle prompt.
2. Unplug USB for five seconds, then reconnect the same pod or receiver within 30 seconds.
3. Let the second measurement finish. The acquisition loop has a 90-second budget.
   A blocking driver call can extend it.

The test observes rate replies before restart, checks the first recovered counter
period, and reads the hardware rate again after streaming stops. Two five-second
windows count real samples using host elapsed time, excluding the first second
of each segment and all placeholders. Each window must be within 3% of the
target, and the recovered rate must be within 3% of the baseline. Exact
missing counts belong in deterministic replay tests because hand timing and
USB buffering introduce uncertainty.

To exercise retained settings, reset settings, ignored writes and missing replies
without a physical device, run `python -m pytest tests/Stream/test_rate_recovery.py`.
These tests require a fresh readback before STREAM 1. A driver that restarts
without one will fail even if the firmware happened to retain its setting.
