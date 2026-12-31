# mqtty

`mqtty` bridges MQTT topics to either your local terminal or a pseudoterminal (PTY), and now also ships log capture and replay helpers for the same serial stream format.

This is useful for debugging, automation, or tunneling serial communication through a networked MQTT broker.

## Commands

```bash
mqtty [-b <baud-rate>] mqtt://<host>/<topic> [--pts-only]
mqtty [-b <baud-rate>] <path-below-$MQTTY_URI> [--pts-only]
mqtty [--config /path/to/mqtty-serial-bridge.toml] /dev/ttyUSB0
mqtty --list [mqtt://<host>/<topic-base>] [--config /path/to/mqtty-serial-bridge.toml]
```

`mqtty` runs in bidirectional terminal mode by default:

* bytes from `stdin` are published to `.../device_serial_input`
* bytes from `.../device_serial_output` are written to `stdout`
* if `stdin` is a TTY, it is placed into raw mode while `mqtty` is running
* type `Ctrl-A Ctrl-X` to exit, matching picocom's default exit sequence
* type `Ctrl-A Ctrl-A` to send a literal `Ctrl-A`
* before forwarding data, mqtty asks the serial bridge to activate the port and waits for a ready response
* `--startup-timeout SECONDS` sets the initial deadline for connecting to the broker and activating the port (default `10`)
* the default serial baud rate is 115200

Use `-b` or `--baud-rate` to request a different baud rate for the connected device:

```bash
mqtty -b 9600 mqtt://broker.local/mydevice
mqtty -b 57600 /dev/ttyACM0
```

Pass the local device alias, such as `/dev/ttyUSB0`, to resolve it through discovery and connect to its MQTT topic. When `MQTTY_URI` is unset, mqtty reads the broker and topic base from `/etc/mqtty-serial-bridge.toml`, the default config used by `mqtty-serial-bridge`:

```bash
mqtty /dev/ttyUSB0
```

Use `--config` to select a different bridge config file. The configured topic base scopes discovery to that bridge, so local listing includes devices below it without requiring hostname segments in device paths. For `/dev/...` aliases and `mqtty -l` without a URI, an available bridge config takes precedence over `MQTTY_URI`; pass a full `mqtt://` URI to select a different scope. Device paths must exactly match the advertised alias, including `/dev/`.

Use `--pts-only` if you only want a PTY device:

* `--pts-only`, `-p`:
  Print the path to the PTS device and keep it open without attaching local stdin/stdout. Useful for tools or scripts that want to use the virtual serial port.

Use `--list` to discover serial ports below a base topic:

* `--list`, `-l`:
  Subscribe below `<topic-base>` for retained `.../_mqtty/available` discovery messages, print local bridge devices, and exit. If no URI is provided, mqtty uses `MQTTY_URI` or the bridge config's broker and topic base. With the bridge config, direct device entries under `topic_base` are local; `-a` includes nested host paths too.
* `-a` with `--list` (for example, `-la`):
  Include devices advertised by all hostnames below the topic base.
* `--list-timeout`:
  Seconds to wait for retained discovery messages. Defaults to `1.0`.

`mqtty-log` records `.../device_serial_output` into replay files:

```bash
mqtty-log device mqtt://<host>/<serial-server>/<device> capture.jsonl.zst
mqtty-log prefix mqtt://<host>/<topic-prefix> logs/
```

* `device` records one full device URL into a single compressed replay file and adds `.zst` if omitted
* `prefix` subscribes to `<topic-prefix>/#`, keeps topics ending in `device_serial_output`, and rotates per-device logs under `<outdir>/<topic-path-below-prefix>/YYYY-MM-DD_replay.jsonl.zst`
* each replay record stores an absolute Unix epoch timestamp in milliseconds (`ts`) before relative delay (`t`) and payload (`d`)

`mqtty-log-replay` replays either plain or compressed replay logs:

```bash
mqtty-log-replay path/to/replay.jsonl.zst [--raw] [--follow] [--info]
```

Raw `.jsonl` logs are still accepted for replay and inspection. With `--raw`, stdout contains only the recorded bytes.

`mqtty-serial-bridge` discovers local serial devices and bridges them to MQTT:

```bash
mqtty-serial-bridge [--config /etc/mqtty-serial-bridge.toml]
```

By default the bridge opens all USB serial ports it discovers. Add a `[[usb_exclude]]` entry to the bridge config to leave a device available for another program. For example, this skips all serial interfaces on devices with USB ID `35b0:0001`.

```toml
[[usb_exclude]]
vid = "35b0"
pid = "0001"
```

Use `[[usb_match]]` to limit discovery to specific devices. Both lists accept multiple entries and match hexadecimal IDs regardless of case. Omit a field or use `"*"` to match any value. Exclusions take precedence over `[[usb_match]]`.

It subscribes to:

* `<topic_base>/<port>/device_serial_input`

And publishes:

* `<topic_base>/<port>/device_serial_output`
* retained `<topic_base>/<port>/_mqtty/available`

The retained availability payload is JSON and is published as soon as the bridge opens a device; it does not wait for serial output:

```json
{"port":"<port>","alias":"<alias>","active":true,"baud_rate":115200}
```

The bridge listens on `<topic_base>/<port>/_mqtty/control` for activation and baud-rate commands, and replies on `<topic_base>/<port>/_mqtty/status`. Control messages are non-retained JSON with a request ID; status replies acknowledge whether the port is open and report its baud rate. Serial bytes continue to use `device_serial_input` and `device_serial_output` unchanged.

The MQTT broker stores retained discovery messages, so clients only need to connect to the broker. The bridge does not use a database. The bridge clears a port's retained availability message during normal unplug and shutdown paths. If the bridge process crashes before cleanup, removed ports may remain listed until the bridge restarts or the retained messages are cleared from the broker.

Port aliases are resolved in this order:

1. `[serial_aliases]` entries in the bridge config
2. `<serial-base-path>/<port>.alias` text files
3. the resolved local device path, such as `/dev/ttyACM0`

Default config path:

1. `/etc/mqtty-serial-bridge.toml`

The `<topic>` segment of the URI is used as the base path for MQTT messages across both live commands:

* `.../device_serial_input` receives bytes from local input and sends them to the device
* `.../device_serial_output` carries device output back to your terminal or PTY

## Example

```bash
mqtty mqtt://broker.local/mydevice
```

This connects your terminal directly to `mydevice/device_serial_input` and `mydevice/device_serial_output`.

To expose a PTY instead:

```bash
mqtty mqtt://broker.local/mydevice --pts-only
```

This prints the local PTY path and keeps it bridged to the same MQTT topics until interrupted.

For repeated use, set `MQTTY_URI` to your usual broker and base topic:

```bash
export MQTTY_URI=mqtt://broker.local/testbench/mark-desktop
mqtty --list
mqtty usb-c
mqtty platform-ci_hdrc.1-usb-0:1.2:1.0
mqtty --pts-only platform-ci_hdrc.1-usb-0:1.2:1.0
```

Short paths are appended to `MQTTY_URI`; full `mqtt://`, `ws://`, and `wss://` URLs are still accepted anywhere a URI is accepted. Bare names, such as `usb-c`, are resolved against discovered port names and aliases before connecting. If a bare name is not listed by discovery, `mqtty` exits before opening the MQTT session.

To capture a replay log while a device is running:

```bash
mqtty-log device mqtt://broker.local/mydevice mydevice.jsonl.zst
```

To capture every device under one serial-server or a broader base prefix:

```bash
mqtty-log prefix mqtt://broker.local/testbench/mark-pantry logs/
mqtty-log prefix mqtt://broker.local/testbench logs/
```

To inspect or replay that log later:

```bash
mqtty-log-replay mydevice.jsonl.zst --info
mqtty-log-replay mydevice.jsonl.zst
```

To run the serial bridge:

```bash
mqtty-serial-bridge
```

To list retained serial bridge ports under a base topic:

```bash
export MQTTY_URI=mqtt://broker.local/testbench/serial
mqtty --list
mqtty --list mqtt://broker.local/testbench/serial
mqtty --list mqtt://broker.local/testbench/
```

Example output:

```text
mqtt://broker.local/testbench/serial/platform-ci_hdrc.1-usb-0:1.2:1.0 (/dev/ttyACM0)
mqtt://broker.local/testbench/mark-desktop/platform-ci_hdrc.1-usb-0:1.2:1.0 (/dev/ttyACM0)
```

## Testing

Run the test suite with:

```bash
pytest
```

Integration tests in `tests/test_integration_mqtt_apps.py` spin up a temporary local `mosquitto` broker and use Linux PTYs (`pty.openpty`) as fake serial devices.

Integration tests require `mosquitto` and fail if it is not available on `PATH`.

Repeatable Docker run (includes `mosquitto` in the container):

```bash
./scripts/run-tests-docker.sh
```

Show each executed test (verbose):

```bash
./scripts/run-tests-docker.sh --verbose
```

## License

MIT
