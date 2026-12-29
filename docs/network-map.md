# Network Map and Thread Diagnostics

The server can draw a map of how your Matter devices are connected, find the
Thread border routers in your home, and ask them about the Thread network. It
uses the same commands, answers and events as matterjs-server.

## Network Map

`get_network_topology` returns the devices, border routers and Wi-Fi access
points as `nodes`, and the links between them as `connections`, with the signal
strength where it is known.

- The map is made from what the server already knows, so asking for it is free.
  It works for devices on Wi-Fi and Thread, and needs no border router.
- With `"refresh": true` the server first reads the current values from every
  device on Wi-Fi or Thread that is online. That takes up to 30 seconds. Devices
  that do not answer keep their last known values.
- Thread devices rarely report changes in their links by themselves. The server
  therefore reads those links from each Thread device 6 minutes after it starts,
  and again every 24 hours.
- After a client used this command, it receives `network_topology_updated` with
  the whole map whenever it changes. Clients that never asked do not get this
  event.

## Border Routers and Thread Diagnostics

`get_thread_border_routers` lists the border routers that announce themselves on
your network (over mDNS, as `_meshcop._udp` and `_trel._udp`). One that
disappears stays in the list for a day.

`get_thread_diagnostics` returns what a border router knows about the devices in
its Thread network, also those that are not in Matter. It takes the `ext_pan_id`
of the network, 16 hexadecimal characters. Without it, you get everything that
was collected before.

- This needs a border router with the REST API of OpenThread, such as the
  OpenThread Border Router add-on of Home Assistant **with its REST port open to
  the network**. Border routers from Apple, Google and Amazon do not have one.
- An answer comes within about 5 seconds, and can be incomplete. What arrives
  later is sent as `thread_diagnostics_updated` to every client that used one of
  these two commands.
- Results are kept for an hour. Use `"force": true` to collect them again.

When there is nothing to show, `partialReason` says why:

| Value                       | Meaning                                                                  |
| --------------------------- | ------------------------------------------------------------------------ |
| `border_router_unreachable` | No border router of this network was found, or none has a usable address |
| `no_credentials`            | There is a border router, but none with a REST API                       |
| `rest_unreachable`          | The REST API stopped answering                                           |
| `rest_protocol`             | The REST API gave an answer that makes no sense                          |
| `rest_no_responses_yet`     | Still collecting; more follows as an event                               |

## Options

| Option                            | Environment variable         | Default |
| --------------------------------- | ---------------------------- | ------- |
| `--disable-thread-diagnostics`    | `DISABLE_THREAD_DIAGNOSTICS` | off     |
| `--thread-rest-probe-port <port>` | `THREAD_REST_PROBE_PORT`     | `8081`  |

With `--disable-thread-diagnostics` the server does not look for border routers
and never contacts them. The network map keeps working, without the names of
border routers, and without the daily reading of links from Thread devices.

The server only contacts addresses that a border router announced, on this one
port, and only goes on if the API there says it belongs to the same Thread
network. The connection is plain HTTP, because that is all the API has.

## Differences from matterjs-server

- matterjs-server can also ask a border router over the encrypted MeshCoP
  protocol, with the Thread credentials you stored. This server cannot. For a
  border router without a REST API it answers `no_credentials`, as
  matterjs-server does without credentials.
- If a network has several border routers, this server tries all of them for a
  REST API.
- Border routers are looked for on one network interface: the one the server
  uses for Matter (`--primary-interface`).

## What Was Tested

- **On real hardware: nothing yet.** No real border router, Thread device or
  Wi-Fi device was used.
- **With virtual devices:** matter.js devices that say they are on Wi-Fi and
  Thread, and a stand-in for a border router with the older version of the REST
  API, found over real mDNS on IPv4. In that network, matterjs-server 1.6.2 and
  this server gave the same answers to all three commands and sent the same
  events. You can repeat the part for this server:

  ```bash
  MRS_E2E=1 MRS_E2E_INTERFACE=eth0 cargo test -p matter-rs-server --test e2e_network -- --ignored
  ```

  On a system without IPv6, see `scripts/e2e-virtual-device.md` first.

- **With a scripted server only:** the newer version of the REST API, slow and
  incomplete answers, and errors.
- **Not tested:** finding border routers over IPv6.
