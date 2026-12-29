# Troubleshooting

This page lists common problems and what to do about them. Start with the log:
use `docker compose logs matter-rs-server` or `journalctl -u matter-rs-server`.

## Home Assistant Cannot Connect

Check that the server runs and answers. On the machine it runs on:

```bash
curl http://localhost:5580/health
```

If that works but Home Assistant still cannot connect:

- **Address** — Home Assistant needs `ws://<address>:5580/ws`, including `/ws`.
  `localhost` only works if both run on the same machine, and Home Assistant in
  a container also needs the network of the host for that.
- **`LISTEN_ADDRESS`** — With `127.0.0.1`, only programs on the same machine can
  connect.
- **Firewall** — Let Home Assistant reach TCP port 5580.
- **Two servers** — matterjs-server uses the same port. Stop it first.

## A New Device Is Not Found

The server and the device must be on the same network. Check these:

- **Interface** — The log says `using network interface` followed by its name.
  If that is not the one your devices are on, set `PRIMARY_INTERFACE`.
  `ip -brief address` lists them.
- **IPv6** — Matter needs it. `ip -6 address show scope link` must list your
  interface.
- **Guest networks and VLANs** — Devices on another network cannot be found.
- **Bluetooth** — A device straight out of the box has no network yet. Add it
  with the Home Assistant app on your phone, or let the server use
  [Bluetooth](bluetooth.md).

## A Thread Device Stays Unavailable

If the log says `Network is unreachable`, Linux ignores the route that your
border router announces. This is the default, and the most common cause.

[Follow this link to let Linux accept routes to Thread devices.](networking.md#reaching-thread-devices)

## A Device Keeps Going Away and Coming Back

A firewall that forgets the connection between two messages causes this. See
[Keeping Connections Open](networking.md#keeping-connections-open).

If it runs on a battery, see [Battery Devices](battery-devices.md): the firewall
may stop its messages, or it is asleep.

## A Firmware Update Does Not Start

The device fetches the firmware from the server. A firewall must let your
devices reach the server on any UDP port, see [Networking](networking.md#ports).
A device may also wait ten minutes, and one on a battery much longer.

## The Server Does Not Start

The last lines of the log give the reason. Common ones:

- **`Permission denied`** — The data belongs to another user. In Docker that
  must be user 65532, see [Docker](docker.md#backing-up).
- **An unknown option** — See the list of options in
  [Configuration](configuration.md).
- **`server.json` cannot be read** — Restore it from a backup. Do not delete it:
  it has the keys of your network, and without them every device must be paired
  again.

## Reporting a Problem

Set `LOG_LEVEL` to `debug`, repeat the problem, and
[open an issue](https://github.com/Jensderond/matter-rs-server/issues) with the
log, the version, and the brand and model of the device. Remove pairing codes
and Wi-Fi passwords from the log first.
