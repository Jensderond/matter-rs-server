# Configuration

This page describes the options of the server, its HTTP and WebSocket endpoints,
and the files it stores.

## Options

`matter-rs-server --help` lists all options. The ones you are most likely to
need also have an environment variable:

| Option                           | Variable                       | Default                      |
| -------------------------------- | ------------------------------ | ---------------------------- |
| `--storage-path`                 | `STORAGE_PATH`                 | `~/.matter_server`           |
| `--import-matterjs`              | `IMPORT_MATTERJS`              | None                         |
| `--primary-interface`            | `PRIMARY_INTERFACE`            | The one of the default route |
| `--listen-address`               | `LISTEN_ADDRESS`               | All addresses                |
| `--port`                         | `PORT`                         | `5580`                       |
| `--log-level`                    | `LOG_LEVEL`                    | `info`                       |
| `--allowed-origin`               | None                           | None                         |
| `--ble-proxy`                    | `BLE_PROXY`                    | Off                          |
| `--bluetooth-adapter`            | `BLUETOOTH_ADAPTER`            | None                         |
| `--enable-time-sync`             | `ENABLE_TIME_SYNC`             | Off                          |
| `--disable-ota`                  | `DISABLE_OTA`                  | Off                          |
| `--dcl-offline`                  | `DCL_OFFLINE`                  | Off                          |
| `--disable-thread-diagnostics`   | `DISABLE_THREAD_DIAGNOSTICS`   | Off                          |
| `--custom-cluster-poll-interval` | `CUSTOM_CLUSTER_POLL_INTERVAL` | `60`                         |

These pages explain the options of one function:
[Moving from matterjs-server](migration.md),
[Pairing over Bluetooth](bluetooth.md), [Time Synchronization](time-sync.md),
[Firmware Updates](firmware-updates.md), [Network Map](network-map.md), and
[Vendor Clusters and Test Nodes](vendor-clusters-and-test-nodes.md).

An option that is on or off also takes a value: `true` or `false`, `1` or `0`,
`yes` or `no`, `on` or `off`.

`--listen-address` takes an IP address or the name of a network interface, which
stands for all its addresses. Repeat it, or separate values with a comma, for
more than one.

`matter-rs-server --health-check` asks the server that already runs on this
machine for its health, with the same `--port` and `--listen-address`. It ends
with exit code 1 if there is no answer.

## Endpoints

The server has these:

- **`GET /health`** — The version and the number of devices, as JSON
- **`/ws`** — The WebSocket API of python-matter-server, schema 13, with some
  [additions](websocket-api-additions.md)
- **`/ble`** — For programs that lend the server their Bluetooth, only with
  [`--ble-proxy`](bluetooth.md)
- **`/ota-upload/<id>`** — For
  [firmware images of your own](firmware-updates.md#images-of-your-own)

Commands on one connection run concurrently, so an unreachable node does not
hold up the rest, and replies can arrive in a different order than the requests
(match them on `message_id`). Commands for the _same_ node do run one at a time,
in the order sent. When a client disconnects, its running commands finish and
its queued ones are dropped.

## Options of matterjs-server

The options follow those of matterjs-server, so that its start command also
works here. A few are accepted but do nothing: `--disable-dashboard`,
`--production-mode`, `--certificates-dir`, `--revocation-sets-dir`,
`--disable-dcl-seed`, and `--disable-auto-subscription`. The log has a warning
about each.

[Follow this link to read what happens instead of the ignored options.](ignored-options.md)

## Access from Web Pages

The WS API has no authentication, so any web page opened on your LAN could
otherwise connect to it from the browser. An upgrade whose `Origin` header names
another host or port than the server's own (`Host`) is therefore answered with
a 403. Clients that send no `Origin`, Home Assistant among them, are not
affected. To use the API from a web page of your own, name its origin; repeat
the flag for more than one:

```bash
--allowed-origin http://192.168.1.10:8123 --allowed-origin https://ha.example.com
```

This is not access control. Any program that can reach port 5580 can still use
the API (narrow that with `--listen-address` or a firewall), and so can a page
that gets its own hostname to resolve to the server (DNS rebinding).

## Choosing the Network Interface

One interface carries mDNS and the Matter traffic. Without
`--primary-interface`, the server takes the one of the IPv4 default route,
unless that is a tunnel. Otherwise it guesses, and prefers an interface with
both an IPv6 and an IPv4 address. The log says which one it uses.

Set it yourself on a machine with several networks: on the wrong interface, no
device is ever found.

On macOS, joining the IPv4 multicast group fails, and the log repeats
`Failed to send mDNS broadcast to 224.0.0.251:5353`. This is harmless: discovery
then runs over IPv6. There is no automatic choice by default route on macOS.

## Storage Layout

Everything lives under `--storage-path` (default `~/.matter_server`), JSON,
written atomically (temp file + rename). The files with key material,
`server.json`, `config.json` and those in `icd/`, are `0600`. rs-matter writes
the files in `sessions/`, which hold CASE shared secrets, with the default
umask, so that directory is made `0700` on every start.

```text
server.json      fabric identity: CA private key, RCAC, controller key + NOC, IPK
config.json      fabric_label, next_node_id, wifi_credentials, thread_datasets
nodes/<id>.json  one file per commissioned node: dates, device fabric index,
                 addresses, and the last full attribute snapshot
icd/<id>.json    the key and counter of a registered battery device
ota/             downloaded and uploaded firmware images
sessions/        rs-matter's DirKvBlobStore: CASE resumption records (its fabric slots
                 stay empty: `server.json` owns the fabric)
```

Losing `sessions/` costs one handshake for each device, nothing more.

`server.json` is the fabric. Lose it and every commissioned node is orphaned —
they will still hold a fabric entry pointing at a CA that no longer exists, and
have to be factory-reset. Back it up with the same care as HA's own storage.

A `server.json` that exists but will not parse is a **hard startup error**,
never a "first run": regenerating over it would destroy recoverable key
material. A stored identity also always beats `--fabricid` / `--vendorid`, with
a warning, for the same reason.
