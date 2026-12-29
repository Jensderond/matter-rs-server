# matter-rs-server

A lightweight Matter server for Home Assistant. It connects Home Assistant to
your Matter devices over Wi-Fi, Ethernet, and Thread, and takes the place of
[matterjs-server](https://github.com/matter-js/matterjs-server): it speaks the
same protocol on the same port, so the Matter integration of Home Assistant
works without changes.

- **Small** — One program written in Rust, without Node.js or Python. The
  container image is a download of about 8 MB.
- **Light on memory** — See the table below.
- **Keeps your devices** — It takes over the Matter network of an existing
  matterjs-server. Your devices stay paired, and you can keep adding new ones.
- **More than the basics** — Among others, it can install firmware updates, pair
  over Bluetooth, handle battery devices that sleep, and draw a map of your
  network.
- **Closed to web pages** — The Matter API has no password. This server refuses
  connections that a web page from elsewhere makes through your browser.

| Memory in use    | matter-rs-server | matterjs-server 1.6.2 |
| ---------------- | ---------------: | --------------------: |
| No devices       |           11 MiB |               184 MiB |
| 10 on/off lights |           14 MiB |               196 MiB |
| 40 on/off lights |           17 MiB |          Not measured |

[Follow this link to see how we measured this.](https://github.com/Jensderond/matter-rs-server/blob/master/docs/memory.md)

> [!IMPORTANT]
>
> This is a young project that few people use so far. We tested most of the
> functions of version 0.2.0 with virtual devices only, not with real ones. It
> has no dashboard and no support for cameras, and it does not check whether a
> device is genuine. Read the
> [known limitations](https://github.com/Jensderond/matter-rs-server/blob/master/docs/limitations.md)
> before you switch.

## Installation

You need a 64-bit Linux machine, x86-64 or ARM, on the same network as your
Matter devices and with IPv6 enabled. Coming from matterjs-server? Follow
[Moving from matterjs-server](https://github.com/Jensderond/matter-rs-server/blob/master/docs/migration.md)
instead, to keep your devices.

With Docker, download the compose file and start the server:

```bash
curl -fLO https://raw.githubusercontent.com/Jensderond/matter-rs-server/master/docker-compose.yml
docker compose up -d
```

Without Docker, install the program as a systemd service:

[Follow this link to install the server as a Linux service.](https://github.com/Jensderond/matter-rs-server/blob/master/docs/linux-service.md)

> [!WARNING]
>
> Anything that can reach port 5580 can control your devices. If Home Assistant
> runs on the same machine, set `LISTEN_ADDRESS` to `127.0.0.1`. Otherwise, let
> a firewall admit only Home Assistant.

## Usage

Connect Home Assistant to the server, then add your devices in its app:

1. In Home Assistant, go to **Settings** > **Devices & services** > **Add
   integration** and choose **Matter**.
2. If Home Assistant offers to install its own Matter server, decline.
3. Enter `ws://localhost:5580/ws`. If the server runs on another machine, use
   the address of that machine instead of `localhost`.
4. Add devices with the Home Assistant app on your phone. The phone does the
   Bluetooth part of pairing. The server can also do that itself, see
   [Pairing over Bluetooth](https://github.com/Jensderond/matter-rs-server/blob/master/docs/bluetooth.md).

If a device does not show up or stays unavailable, see
[Troubleshooting](https://github.com/Jensderond/matter-rs-server/blob/master/docs/troubleshooting.md).

## Documentation

The manuals are in the `docs` directory:

- **[Docker](https://github.com/Jensderond/matter-rs-server/blob/master/docs/docker.md)**
  — Settings, updates, and backups of the container
- **[Linux service](https://github.com/Jensderond/matter-rs-server/blob/master/docs/linux-service.md)**
  — Installing the program with systemd, or building it yourself
- **[Moving from matterjs-server](https://github.com/Jensderond/matter-rs-server/blob/master/docs/migration.md)**
  — Keeping your devices, and going back
- **[Networking](https://github.com/Jensderond/matter-rs-server/blob/master/docs/networking.md)**
  — Thread, IPv6, firewalls, and ports
- **[Troubleshooting](https://github.com/Jensderond/matter-rs-server/blob/master/docs/troubleshooting.md)**
  — Common problems and what to do about them
- **[Configuration](https://github.com/Jensderond/matter-rs-server/blob/master/docs/configuration.md)**
  — Options, endpoints, and stored files
- **[Pairing over Bluetooth](https://github.com/Jensderond/matter-rs-server/blob/master/docs/bluetooth.md)**
  — Through Home Assistant or an adapter of the machine
- **[Firmware updates](https://github.com/Jensderond/matter-rs-server/blob/master/docs/firmware-updates.md)**
  — How they work, and installing an image of your own
- **[Battery devices](https://github.com/Jensderond/matter-rs-server/blob/master/docs/battery-devices.md)**
  — What to expect from devices that sleep
- **[Network map](https://github.com/Jensderond/matter-rs-server/blob/master/docs/network-map.md)**
  — How your devices are connected, and Thread diagnostics
- **[Time synchronization](https://github.com/Jensderond/matter-rs-server/blob/master/docs/time-sync.md)**
  — Giving your devices the right time
- **[WebSocket API additions](https://github.com/Jensderond/matter-rs-server/blob/master/docs/websocket-api-additions.md)**
  — What the API has on top of schema 13, for developers of clients
- **[Vendor clusters and test nodes](https://github.com/Jensderond/matter-rs-server/blob/master/docs/vendor-clusters-and-test-nodes.md)**
  — Functions that only some makers have, and trying a device you do not own
- **[Known limitations](https://github.com/Jensderond/matter-rs-server/blob/master/docs/limitations.md)**
  — What is missing, and where it differs from matterjs-server
- **[Development](https://github.com/Jensderond/matter-rs-server/blob/master/docs/development.md)**
  — Running the tests, and design notes
