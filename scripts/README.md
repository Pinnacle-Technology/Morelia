# Fresh Windows / WSL setup

Requires a current Windows 11 installation, administrator access, internet access,
and hardware virtualization enabled. No Python, Node.js, Git, winget, or database
server needs to be installed beforehand.

Download this repository's **watchdog branch** as a ZIP from GitHub and extract it
(keep the entire `scripts` folder together). Open **PowerShell as Administrator**
under your normal Windows account, change to the extracted repository, and run:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\setup-windows.ps1
```

On a new machine the script installs usbipd-win and WSL with Ubuntu 24.04. If a
restart is requested, restart Windows. Open Ubuntu 24.04 from Start, create your
Linux username/password, exit Ubuntu, and rerun the same command. Windows feature
installation and Ubuntu account creation cannot be completed in one uninterrupted
run. If WSL reports a virtualization error, enable virtualization in firmware and
follow the reported Windows requirements before rerunning.

The second stage installs Git, Python and its venv/build dependencies, a
private Node.js 24 LTS runtime, USB utilities, Morelia, and the dashboard with all
sink client dependencies. It clones `https://github.com/Pinnacle-Technology/Morelia.git`
branch `watchdog` into `~/Morelia`, creates `.venv-wsl`, migrates SQLite, and builds
the frontend. Enter your Ubuntu password when sudo asks. Repository authentication,
if required, is handled by Git; no credentials are embedded in these scripts.

An existing matching checkout is reused without pulling/resetting changes. Reruns
reinstall dependencies and apply outstanding migrations; stop the dashboard and
back up an existing database before rerunning on a machine with recordings.
Python packages resolve from the declared project requirements; this is not a
fully version-locked Python environment. The frontend uses `package-lock.json`.

## USB device

The installer prints `usbipd list`. Close Windows software using your POD, then
rerun with the device's actual BUSID:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\setup-windows.ps1 -UsbBusId 4-4
```

Only that selected device is shared and attached. For later reconnects, keep a
WSL terminal open and run `usbipd attach --wsl --busid 4-4` in PowerShell; no full
setup rerun is needed. Use `usbipd list` again if the BUSID changes. Detach with
`usbipd detach --busid 4-4`. A device attached to WSL is unavailable to Windows
applications until detached.

Open a fresh Ubuntu login session after setup so `dialout` membership takes
effect. Check `id -nG`; if `dialout` is absent, run `newgrp dialout`. In Ubuntu:

```bash
lsusb
ls -l /dev/ttyUSB* /dev/ttyACM*
cd ~/Morelia
bash scripts/run-dashboard.sh
```

Use the Linux serial device path in Morelia's device configuration instead of a
Windows COM name. USB enumeration alone does not prove the device's Linux driver
is available; inspect `sudo dmesg` if no serial device appears.

## Running the dashboard

The launcher starts the Pinnacle daemon (with its shutdown handling and without
a Flask reloader) and Vite. Open **http://localhost:5173** in Windows. Ctrl+C stops
both servers and lets the daemon tear down its runtimes. Stop recordings through
the dashboard before exiting. Backend health is at http://localhost:5000/health.
Keep Windows copies of these servers stopped to avoid port conflicts.

The launcher finds the repository from its own location. It works inside
`scripts/` or when copied into the repository root. If setup is incomplete, it
prints the exact missing Python, Node, or frontend dependency paths.

SQLite needs no separate service. InfluxDB/QuestDB servers and their credentials
are only needed when selecting those external sinks; setup installs their Python
clients, not database servers. Native Qt plotting is also outside this dashboard
setup. No automatic startup service is registered.

## Options

```powershell
.\scripts\setup-windows.ps1 -RepoUrl https://github.com/Pinnacle-Technology/Morelia.git -Branch watchdog -LinuxPath '~/Morelia' -SkipUsb
```

For an existing Ubuntu/Debian environment, run the Linux helper directly:

```bash
bash scripts/setup-wsl.sh https://github.com/Pinnacle-Technology/Morelia.git watchdog ~/Morelia
```

The helper checks the package-manager family instead of requiring one Ubuntu
release. New project environments use Python 3.12: the system interpreter if it
is 3.12, or a private Python 3.12 installed using uv otherwise. This covers older
and newer Ubuntu releases without relying on native dependency wheels for the
latest system Python. It does not
replace the OS Python. Existing project environments older than 3.11 are rejected
with instructions to rename them first. Other Linux releases still need working
apt repositories and compatible Node/native-library support; they have not all
been tested. Windows setup continues to default to Ubuntu 24.04 for new installs.

From inside `vue-dashboard`, `bash setup.sh` invokes the same helper for the
current checkout. Keep `scripts/setup-wsl.sh` with the repository; the wrapper is
not a standalone installer.

Scripts must be present in the selected Git branch before distributing these
instructions to another machine. Downloading a ZIP avoids needing Windows Git;
the working clone and dependencies are installed inside the Linux filesystem.

References: [WSL installation](https://learn.microsoft.com/windows/wsl/install),
[USB passthrough](https://learn.microsoft.com/windows/wsl/connect-usb),
[usbipd-win releases](https://github.com/dorssel/usbipd-win/releases),
[Node.js 24 distributions](https://nodejs.org/dist/latest-v24.x/).
