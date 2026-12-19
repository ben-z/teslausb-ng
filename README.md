# teslausb-ng

A Rust implementation of [TeslaUSB](https://github.com/marcone/teslausb)'s dashcam
archiving system. It presents an ext4 camera disk over USB, copies XFS reflink
snapshots to an rclone remote, and removes saved events only after their files
have been verified in the archive.

## Requirements

- Linux board with a USB peripheral port and configfs gadget support
- Ext4 support, XFS with reflink support, and the system tools listed below
- Network access to an rclone archive destination
- Readable `/proc`, a CPU temperature sensor, and a status LED with timer and
  heartbeat triggers in sysfs
- Rust 1.89 or newer with Cargo to build the binary

The installed program is one binary. It uses `serde_json` for JSON and external
Linux tools for filesystems, USB devices, and transfers.

## Quick Start

1. [Connect to WiFi](#set-up-wifi).
2. [Build and install](#build-and-install).
3. [Enable the board's USB peripheral mode](#board-configuration).
4. [Configure the archive](#configure).
5. [Initialize new disk images](#initialize) and [start the service](#run).

## Set Up WiFi

Use the network manager configured by your Linux image.

### NetworkManager (nmcli)

```bash
# List available networks
sudo nmcli device wifi list

# Connect to a network
sudo nmcli --ask device wifi connect "YourNetworkName"

# Verify connection
nmcli connection show --active
```

#### Multiple Networks

You can save multiple WiFi networks (home, work, mobile hotspot):

```bash
sudo nmcli --ask device wifi connect "WorkWiFi"
sudo nmcli --ask device wifi connect "iPhone"
```

The device will automatically connect to whichever saved network is available.

### Netplan

For images using Netplan with `systemd-networkd`, replace `wlan0` with your
wireless interface name from `ip link`. Edit the existing WiFi configuration
under `/etc/netplan/` with `sudoedit`, using this structure:

```yaml
network:
  version: 2
  renderer: networkd
  wifis:
    wlan0:
      dhcp4: true
      dhcp6: true
      access-points:
        "YourSSID":
          password: "YourPassword"
```

Protect the file containing your password, validate it, and try the configuration:

```sh
sudo chmod 600 /etc/netplan/20-wifi.yaml  # Use the filename you edited
sudo netplan generate
sudo netplan try
networkctl status wlan0
```


## Build and Install

On a Debian or Ubuntu board, install the system dependencies:

```bash
sudo apt update
sudo apt install -y git rclone xfsprogs parted e2fsprogs util-linux kmod
```

With Rust and Cargo installed, build on the board:

```bash
git clone https://github.com/ben-z/teslausb-ng.git
cd teslausb-ng
cargo build --release --locked
sudo install -m 0755 target/release/teslausb /usr/local/bin/teslausb
```

A binary built elsewhere must target the board's Linux architecture.

### Update an Existing Installation

Keep existing ext4 disk images, complete ext4 snapshots with `snap.toc`, and the
root user's rclone configuration when updating. Check the
[filesystem requirements](#initialize) before updating an installation with a
FAT32 camera image. Remove `CAM_FILESYSTEM` from the configuration and process
environment; this key is rejected because the camera filesystem is always ext4.

From the source checkout:

```bash
git pull --ff-only
cargo build --release --locked
sudo systemctl stop teslausb
sudo teslausb gadget off
sudo install -m 0755 target/release/teslausb /usr/local/bin/teslausb
sudo teslausb service install --force
sudo systemctl start teslausb
sudo systemctl is-active teslausb
sudo journalctl -u teslausb -n 100 --no-pager
```

The forced service installation updates the executable path and lifecycle
commands. Initialization is for new installations; `deinit` permanently deletes
local recordings.

The service disables USB after a clean stop. An archiver failure leaves the USB
gadget in its existing state while systemd restarts the archiver, so a snapshot
recovery failure does not interrupt recording. Failed maintenance of the live
camera filesystem leaves USB disabled until the filesystem can be checked safely.
Stopping an already failed service can leave USB enabled. Before disk maintenance,
run `teslausb gadget off` after stopping the service. `service uninstall` also
removes the gadget explicitly.

## Board Configuration

### Rock 5C

For Armbian images providing the `rk3588-dwc3-peripheral` overlay, add its name to
the `overlays` line in `/boot/armbianEnv.txt`, preserving other entries. If there
is no `overlays` line, add:

```text
overlays=rk3588-dwc3-peripheral
```

Reboot and check that a USB Device Controller is listed:

```bash
ls /sys/class/udc/
```

The peripheral port connects to the car as a USB device. Use another port for
USB host peripherals.

### Raspberry Pi

Enable `dtoverlay=dwc2` in the boot configuration used by your image, commonly
`/boot/firmware/config.txt` or `/boot/config.txt`. Add `modules-load=dwc2` to the
corresponding `cmdline.txt`, keeping its contents on one line. Reboot and verify
`/sys/class/udc/` contains a controller.

## Configure

The systemd service runs as root. Configure its rclone remote as root:

```bash
sudo rclone config
```

For browser authorization on a headless device, follow
[rclone's headless instructions](https://rclone.org/remote_setup/). Answer `n`
when asked to authenticate with a local browser, then run the displayed
`rclone authorize` command on a computer with a browser.

Create `/etc/teslausb.conf` with `sudoedit`:

```text
ARCHIVE_SYSTEM=rclone
RCLONE_DRIVE=gdrive
RCLONE_PATH=/TeslaCam
```

Use the remote name you created and verify access:

```bash
sudo rclone lsd gdrive:
sudo teslausb doctor
```

`doctor` checks required commands, versions, and GNU `cp` reflink support.
`doctor --startup` limits these checks to the tools used to mount the disk,
enable USB, and archive recordings.
Required minimum versions are rclone 1.50.0, XFS tools 4.9.0, and GNU coreutils
8.23.0.

| Variable | Description | Default |
| --- | --- | --- |
| `ARCHIVE_SYSTEM` | `rclone` or `none` | `none` |
| `RCLONE_DRIVE` | rclone remote name | |
| `RCLONE_PATH` | Path within the remote | |
| `ARCHIVE_PAUSED_SSIDS` | JSON array of Wi-Fi network names on which uploads pause | `[]` |
| `RCLONE_FLAGS` | Extra rclone flags, separated by whitespace | |
| `ARCHIVE_SAVEDCLIPS` | Archive SavedClips | `true` |
| `ARCHIVE_SENTRYCLIPS` | Archive SentryClips | `true` |
| `ARCHIVE_RECENTCLIPS` | Archive the car's rolling buffer | `false` |
| `ARCHIVE_TRACKMODECLIPS` | Archive TrackMode clips | `true` |
| `ARCHIVE_PHOTOBOOTH` | Archive Photobooth files | `true` |
| `MUTABLE_PATH` | Directory containing `backingfiles.img` | `/mutable` |
| `BACKINGFILES_PATH` | Mount point for the backing filesystem | `/backingfiles` |

Boolean values must be `true` or `false`. File settings take precedence over
environment variables. To install a service using another configuration file,
use `sudo teslausb --config /absolute/path/teslausb.conf service install --force`.

teslausb owns rclone's comparison and batch retry policy because confirmed files
can be removed from the camera disk. `RCLONE_FLAGS` must not contain `--checksum`
(`-c`), `--ignore-size`, `--size-only`, `--ignore-checksum`, `--modify-window`, or
`--retries`. Their native `RCLONE_*` environment variables must also be unset.
Each copy batch has one high-level attempt; rclone retains its low-level request
retries, and teslausb retries the pending snapshot after a failed archive.

### Pause Uploads on Mobile Hotspots

Add the exact Wi-Fi names to `/etc/teslausb.conf`, for example:

```text
ARCHIVE_PAUSED_SSIDS='["Example Mobile Wi-Fi"]'
```

Install `iw` (`sudo apt install iw`) and restart the service after changing the
configuration. Names are case-sensitive; spaces, punctuation, and Unicode are
preserved. The setting also works as an environment variable. An empty list
keeps uploads unrestricted and requires no additional tools.

The service pauses uploads whenever any connected Wi-Fi interface uses a listed
SSID, even if Ethernet is also connected. USB recording continues and pending
archive snapshots remain available for retry. The service checks again every
five seconds and resumes automatically on an allowed network. Manual
`teslausb archive` exits unsuccessfully with a pause message on a listed network.
`status` reports the pause without contacting the archive. In `status --json`,
`archive.paused` is true during a Wi-Fi pause and `archive.reachable` stays
false until a probe succeeds. While waiting, the service logs the pause only
when it first detects a paused network or the network name changes.

The policy uses `iw dev` and `iw dev <interface> link`, independently of the
network manager. Failed or unrecognized network detection stops uploads with an
error. Running transfers are checked every five seconds and terminated when a
listed network is detected; bytes can still transfer between checks or while
`iw` is running. This is a Wi-Fi name policy, not a data cap: it does not detect
cellular connections through Ethernet, USB tethering, or a router using the
same SSID for multiple uplinks. Recordings remain subject to the car's normal
rolling buffer and available local storage while uploads are paused.

### Deploy Shared Settings with Private Values

[`deploy/teslausb.conf`](deploy/teslausb.conf) contains the shared appliance
settings. Keep real network names, archive destinations, transfer flags, and
credentials out of the checkout. Store the device's private values in
`/etc/teslausb/private.conf`, owned by root with mode `0600`; the
[`private configuration example`](deploy/private.conf.example) uses fictional
values. Wi-Fi passwords remain in the device's existing Netplan files, and
rclone credentials remain in its existing configuration.

For a new device, create the private file on the device:

```bash
sudo install -d -m 0700 /etc/teslausb
sudoedit /etc/teslausb/private.conf
sudo chown root:root /etc/teslausb/private.conf
sudo chmod 0600 /etc/teslausb/private.conf
```

For an existing installation, preserve its private values in that file before
installing the shared settings. Shared and private files must use different
keys. The installer rejects overlapping keys and network identities in the
shared file, validates the saved values independently of the shell environment,
and atomically writes the combined runtime file with mode `0600`:

```bash
sudo /usr/local/bin/teslausb config install \
  --base deploy/teslausb.conf \
  --private /etc/teslausb/private.conf \
  --output /etc/teslausb.conf
```

Change the shared file or private input and reinstall them to update the device;
direct edits to the combined `/etc/teslausb.conf` are replaced by installation.
Populated private files are never deployment artifacts in the public repository.

### Persist Wi-Fi Priorities

On systems using Netplan with `networkd`, the priority command gives networks in
`ARCHIVE_PAUSED_SSIDS` the `WIFI_PAUSED_PRIORITY` value and gives every other saved
network `WIFI_DEFAULT_PRIORITY`. The normal priority must be greater than the
paused priority. The shared deployment file owns the appliance's numeric policy;
the SSID list stays in the private file, so no second network list is needed.

Paused profiles also use wpa_supplicant's built-in `simple` background scanner.
It keeps looking for permitted networks even while the paused hotspot has a
strong signal. Set `WIFI_PAUSED_SCAN_INTERVAL_SECS` to change the interval in
positive whole seconds. Once a higher-priority permitted network is discovered,
the supplicant selects it and the archiver resumes automatically.

This requires a wpa_supplicant build with the `simple` background-scan module.
Discovery covers permitted networks that broadcast their SSID; the scanner's
directed probes use the current SSID, including a hidden paused hotspot.
Returning hidden permitted networks are not reliably discovered by this module.
The command owns per-profile `priority` and `bgscan` values, removing background
scanning from profiles that are no longer paused. Other settings are preserved.

For an installation whose Wi-Fi interface is `wlan0`, install the tracked systemd
drop-in after updating the binary and installing the combined configuration:

```bash
sudo install -D -m 0644 \
  deploy/systemd/netplan-wpa-wlan0.service.d/50-teslausb-priorities.conf \
  /etc/systemd/system/netplan-wpa-wlan0.service.d/50-teslausb-priorities.conf
sudo systemctl daemon-reload
sudo netplan apply
sudo systemctl restart teslausb
```

Applying Wi-Fi settings can briefly disconnect SSH. The drop-in applies priorities
before the supplicant starts and before `systemctl reload netplan-wpa-wlan0`
reconfigures it. Netplan application and system restarts regenerate the network
file and run the same hook. The command preserves authentication settings and
writes the file privately; it does not print network names or passwords.
Preferences affect the supplicant's network selection; they do not introduce a
separate roaming service. Adapt the unit name and supplicant path together when
using an interface other than `wlan0`.

To inspect the effective settings without displaying passwords:

```bash
sudo wpa_cli -i wlan0 list_networks
sudo wpa_cli -i wlan0 get_network NETWORK_ID priority
```

## Initialize

For a new installation, create the XFS backing image and camera disk:

```bash
sudo teslausb init --reserve 10G
```

The camera filesystem is ext4. Existing FAT32 and other unsupported images are
rejected without repair or conversion. Initialization never reformats an
existing image. Before migrating a FAT32 installation, preserve its recordings
in the archive and verify file hashes and restore reads, then prepare a separate
ext4 camera image. Keep the old image until preservation is verified. The XFS
backing filesystem remains unchanged.

Ext4 journals metadata to support recovery after interrupted writes. It cannot
recover video that the car has not written or made durable. Camera images use
an explicit feature set without newer ext4 extensions such as metadata checksums,
fast commits, or orphan files; compatibility still requires validation with the
car's firmware.

This creates `/mutable/backingfiles.img`, `/backingfiles/cam_disk.bin`, and
`/backingfiles/snapshots/`. Sizing uses the free space available when initialized:

```text
backingfiles_size = available_disk - reserve
cam_size = (backingfiles_size - 3% XFS overhead) / 2
```

The remaining XFS space accommodates snapshot copy-on-write growth. Camera
images are aligned to 512-byte sectors.

## Run

Install the service, start it, and check the result:

```bash
sudo teslausb service install
sudo systemctl start teslausb
sudo systemctl is-active teslausb
sudo journalctl -u teslausb -n 100 --no-pager
```

The service starts at boot, checks dependencies, mounts the backing image, and
enables the USB gadget. It archives when the destination is reachable and
restarts after failures. Stopping the service turns off the USB gadget.

To run manually while the service is stopped:

```bash
sudo teslausb mount
sudo teslausb gadget on
sudo teslausb run
```

CPU temperature logs a caution above 70°C and a warning above 80°C. A missing or
unreadable sensor is reported as an error. The default sensor is
`/sys/class/thermal/thermal_zone0/temp`; set `TESLAUSB_THERMAL_PATH` in the process
environment or systemd unit when the board exposes its CPU sensor elsewhere.

The status LED blinks slowly while waiting, quickly while archiving, and uses
the heartbeat trigger during cleanup and after a successful cycle. Set
`TESLAUSB_LED_PATH` to the board's LED directory when its name is not recognized.
Missing LED capabilities and failed writes are reported as errors.

## Archive and Storage Behavior

Saved and Sentry event directories must remain unchanged across snapshots for
at least ten minutes before removal. Every file must have positive rclone
confirmation, and live files must still match the archived sizes and modification
times. Incomplete events and events containing only metadata stay on the camera
disk.

TeslaUSB checks the size and modification time of each TrackMode clip and
Photobooth file against the uploaded snapshot before removing the local file.

When enabled, RecentClips videos go into `RecentClips/YYYY-MM-DD/`; the known
`thumb.png` and `event.json` files go into `RecentClips/metadata/`. The car
manages the local RecentClips buffer. TeslaUSB retains those local files so
saving a recent event can still use them.

If an existing flat `RecentClips` archive has reached the provider's directory
limit, it cannot accept the new date subfolders. Stop the service and rename the
old archive folder to `RecentClips-before-YYYY-MM-DD`, using the migration date
and preserving its files. Verify that the destination name is unused before
moving it. Restart the service to create a new `RecentClips` tree beside the
preserved archive.

TeslaCam Replay reads Recent videos only from `RecentClips/YYYY-MM-DD/`. Before
using the dated-only reader, move recognized videos from preserved archives
into the canonical date folders, using the recording date in each filename.
Use Google Drive parent moves that retain the existing file IDs. Check for
destination name conflicts before moving files. Record every file's ID, size, and checksum
before the move, and verify them afterward. Keep metadata, unidentified files,
and recovery artifacts, including empty files, in the preserved archive. Do not
delete or automatically deduplicate them. Complete and verify this backfill
before deploying the dated-only reader.

The camera filesystem and XFS backing filesystem have separate space
limits. Deleting snapshots frees XFS space. Removing confirmed saved events
frees camera filesystem space.

## Commands

Run device commands as root.

| Command | Description |
| --- | --- |
| `teslausb init [--reserve SIZE]` | Initialize new disk images |
| `teslausb deinit [-y]` | Permanently delete disk images |
| `teslausb mount` | Mount `backingfiles.img` |
| `teslausb run` | Run the archive loop |
| `teslausb archive` | Run one archive cycle |
| `teslausb status [--json]` | Show space, snapshots, and archive reachability |
| `teslausb snapshots [--json]` | List complete snapshots |
| `teslausb clean [--dry-run]` | Remove incomplete snapshots; preserve pending uploads |
| `teslausb gadget on/off/status` | Manage USB gadget mode |
| `teslausb service install/uninstall/status` | Manage the systemd service |
| `teslausb config install --base PATH --private PATH --output PATH` | Install shared settings with private device values |
| `teslausb wifi-priorities --supplicant-config PATH` | Apply saved network priorities before supplicant start or reload |
| `teslausb doctor [--startup]` | Check external dependencies |

## Troubleshooting

Check service logs, kernel errors, and both storage layers:

```bash
sudo teslausb status
sudo teslausb gadget status
sudo journalctl -u teslausb -n 100 --no-pager
sudo journalctl -k -n 100 --no-pager
df -h /mutable /backingfiles
```

For archive failures, test the configured remote with the root user's rclone
configuration. Cloud quota or directory limits must be resolved before those
uploads can succeed.

For XFS space occupied by unused snapshots, inspect before deleting:

```bash
sudo teslausb clean --dry-run
sudo teslausb clean
```

For filesystem errors or missing Saved/Sentry recordings, preserve the disk image and
inspect the logs before attempting repair. Keep the service stopped and the
USB gadget disabled during manual filesystem repair. Mounting the live camera
filesystem read-write while the car is connected can corrupt recordings.

If the car cannot see the drive, check the gadget status and
`/sys/class/udc/`, then verify the board's peripheral configuration.

## Development

```bash
cargo fmt --check
cargo test --locked
cargo clippy --locked -- -D warnings
cargo llvm-cov --locked --summary-only --fail-under-lines 85
cargo build --release --locked
scripts/run-linux-integration.sh
```

Install the coverage tool with `cargo install cargo-llvm-cov --locked`.
Snapshot and archive unit tests use `MockFileSystem`. Offline CLI tests use fake
Unix tools. Linux integration tests exercise real loop devices, XFS, and ext4
on a privileged Linux host or VM; the integration script requires those
capabilities. The test fixtures use `TESLAUSB_LED_PATH`, `TESLAUSB_THERMAL_PATH`,
`TESLAUSB_PROC_PATH`, and `TESLAUSB_IDLE_TIMEOUT_SECS` for monitor inputs.

The separate filesystem failure experiments compare ext4 with an unsupported
FAT32 reference filesystem. They require a disposable Linux VM with root access,
loop devices, ext4, Python 3, `dosfstools` for the FAT32 comparison, and the
`dm-log-writes` kernel target. Build
`replay-log` from [log-writes](https://github.com/josefbacik/log-writes) at commit
`7b70d8a6863c5de30933d42a7672d35d01d2dc6c` and install it on `PATH`. Run:

```bash
export TESLAUSB_RUN_FILESYSTEM_FAILURES=1
export TESLAUSB_FAILURE_ARTIFACT_DIR=/var/tmp/teslausb-filesystem-artifacts
cargo test --locked --test filesystem_failures -- --ignored --test-threads=1
for promotion in rename copy; do
    python3 scripts/filesystem-replay.py --filesystem fat32 --promotion "$promotion"
    python3 scripts/filesystem-replay.py --filesystem ext4 --promotion "$promotion"
done
```

These experiments retain raw images, write logs, file hashes, and JSON reports.
They cover premature clip deletion, disk exhaustion, every recorded write prefix,
and first-sector-only persistence of multi-sector writes. File contents and both
affected directories are synced before each acknowledged save. Both rename-based
and copy-based promotions are tested. Zero-write,
fully-written, and acknowledged-save controls must preserve exact bytes.
Experiment completion means every cut was evaluated; `summary.json` records
losses, read errors, and rejected recovery separately. This model does not emulate
the car's firmware, USB cache behavior, or every possible storage failure.

## Safety Model

- A snapshot becomes complete when `snap.toc` is written after its data and
  archive plan. It remains pending until all intended files have positive
  archive confirmations. Interrupted uploads retry the same snapshot.
- Snapshot creation, recovery, acquisition, and deletion share a catalog lock.
- Snapshot handles keep an exclusive lock until their final release.
- Retirement after confirmed upload keeps both locks, removes `snap.toc` first,
  then removes the data. Ordinary cleanup preserves complete pending snapshots.
- Runtime recovery removes incomplete snapshots; status and dry-run inspection
  preserve them.
- Snapshot loops are read-only. Ext4 journals are replayed and independently
  checked on a private reflink copy before that copy is mounted read-only.
- `snapshots/recovery.state` records recovery as pending, ready, or failed. At
  startup, pending preparation is rebuilt from the preserved raw snapshot and
  verified; a ready workspace can be released once its images have no loop owners.
- Failed recovery keeps its images and state for inspection. Malformed state and
  recovery directories without a state record also block archiving. Normal
  snapshot cleanup preserves this evidence.
- Live camera cleanup disables the gadget, checks its filesystem, mounts the image,
  removes verified files, and unmounts it before reconnecting.

See [DESIGN.md](DESIGN.md) for architecture and [AGENTS.md](AGENTS.md) for coding
guidelines. [teslacam-replay](https://github.com/ben-z/teslacam-replay) displays
archived footage with synchronized camera views.

## License

MIT
