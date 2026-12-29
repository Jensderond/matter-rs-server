# Configuration

This page describes the options of the server, its HTTP and WebSocket endpoints,
and the files it stores.

## Options

`matter-rs-server --help` lists all options. The ones you are most likely to
need also have an environment variable:

| Option                           | Variable                       | Default                      |
| -------------------------------- | ------------------------------ | ---------------------------- |
| `--storage-path`                 | `STORAGE_PATH`                 | `~/.matter_server`           |
| `--primary-interface`            | `PRIMARY_INTERFACE`            | The one of the default route |
| `--listen-address`               | `LISTEN_ADDRESS`               | All addresses                |
| `--port`                         | `PORT`                         | `5580`                       |
| `--log-level`                    | `LOG_LEVEL`                    | `info`                       |
| `--allowed-origin`               | None                           | None                         |
| `--custom-cluster-poll-interval` | `CUSTOM_CLUSTER_POLL_INTERVAL` | `60`                         |

`matter-rs-server --health-check` asks the server that already runs on this
machine for its health, with the same `--port` and `--listen-address`. It ends
with exit code 1 if there is no answer.

## Endpoints

The server has two:

- **`GET /health`** — The version and the number of devices, as JSON
- **`/ws`** — The WebSocket API of python-matter-server, schema 13, with some
  [additions](websocket-api-additions.md)

Commands on one connection run concurrently, so an unreachable node does not
hold up the rest, and replies can arrive in a different order than the requests
(match them on `message_id`). Commands for the _same_ node do run one at a time,
in the order sent. When a client disconnects, its running commands finish and
its queued ones are dropped.

## Options of matterjs-server

The options follow those of matterjs-server. The ones for features that do not
exist here (`--bluetooth-adapter`, `--ble-proxy`, `--disable-ota`,
`--ota-provider-dir`, `--disable-dashboard`, `--enable-test-net-dcl`,
`--production-mode`) are accepted, warned about once at startup and ignored.

Any other flag stops the server at startup, so remove these from an existing
unit file: `--dcl-offline`, `--disable-dcl-seed`, `--certificates-dir`,
`--revocation-sets-dir`, `--enable-time-sync`, `--disable-thread-diagnostics`,
`--thread-rest-probe-port`, `--disable-auto-subscription`,
`--ota-upload-max-in-flight` and `--ota-upload-max-size-mb`. `--listen-address`
takes IP addresses only, not interface names or socket paths.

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
`server.json` and `config.json`, are `0600`. rs-matter writes the files in
`sessions/`, which hold CASE shared secrets, with the default umask, so that
directory is made `0700` on every start.

```text
server.json      fabric identity: CA private key, RCAC, controller key + NOC, IPK
config.json      fabric_label, next_node_id, wifi_credentials, thread_datasets
nodes/<id>.json  one file per commissioned node: dates, device fabric index,
                 addresses, and the last full attribute snapshot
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
