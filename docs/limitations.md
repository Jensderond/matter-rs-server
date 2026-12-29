# Known Limitations

This page lists what matter-rs-server does not do, and where it differs from
matterjs-server.

## Little Tested on Real Devices

Wi-Fi and Thread devices were tested with version 0.1.0. We tested what came
after that with virtual devices only: Bluetooth, firmware updates, battery
devices, the network map, time synchronization, and the functions of single
makers. The page of each function says what was tested and how. If something
does not work with your device, please
[open an issue](https://github.com/Jensderond/matter-rs-server/issues).

## Missing Features

If you need one of these, keep using matterjs-server for now:

- **Cameras** — The server cannot show the picture of a Matter camera or
  doorbell.
- **Attestation** — The server does not check whether a device is genuine and
  certified. It accepts any device you give it the code of.
- **Dashboard** — There is no web page to look at devices.
- **Thread diagnostics without a REST API** — They need a border router that has
  one, see [Network Map](network-map.md#border-routers-and-thread-diagnostics).
- **Subscriptions of your own** — The commands `subscribe` and `unsubscribe` do
  not exist. The server always subscribes to everything.

## Technical Limitations

These matter if you develop with the server or look into a problem:

- **One Matter stack per process, and `shutdown()` does not release it.**
  rs-matter keeps the `Matter` instance, the exchange buffer pool and the IM
  state in process-wide statics. Restarting the controller means restarting the
  process; a dead stack thread is reported by exiting non-zero rather than by
  rebooting itself.
- **Fixed mDNS hostname `matter-rs-server`.** rs-matter's `BuiltinMdns` does no
  name-conflict resolution, so two instances on one LAN segment publish
  conflicting records for `matter-rs-server.local`. For a run on a developer
  machine, set `MRS_MDNS_HOSTNAME` to another name (the smoke and boot tests
  do).
- **At most 64 sessions.** That is the most rs-matter offers, and each connected
  device takes one. With more devices than that, connections push each other out
  and devices keep going away and coming back. We have tested with 40.
- **mDNS degradation is log-only** — no event and no flag on the WS API. When
  the mDNS runner fails (say, because the interface has no IPv4 address yet at
  boot), it is retried after 2 s, doubling to 60 s, with one `mDNS is down`
  warning per failure. Until it is back, nodes with a live session keep working,
  but no other node can be reached — right after a start, that is all of them.
- **`node_addresses` is empty for nodes this process run did not commission**
  until their first CASE session refreshes it, so `get_node_ip_addresses` and
  `ping_node` answer from the stored record alone right after a restart.
- **Shutdown drops in-flight work.** A commissioning attempt in progress is
  abandoned, and up to 500 ms of CASE resumption records are lost (cost: one
  handshake).

## Differences from matterjs-server

These are deliberate, so discuss a change to them first:

1. **`read_attribute` issues one IM read for all paths**, letting rs-matter
   chunk the response, instead of Node's 9-paths-per-request batching.
2. **`node_updated` fires on priming, interview and availability changes**, not
   on Node's 6-second basic-information debounce — so a client can see more of
   them, and sooner, than the Node server would send.
3. **`set_loglevel` drives one global filter.** `file_loglevel` mirrors
   `console_loglevel` when `--log-file` is set and is `null` otherwise; there is
   no independent per-sink level. It replaces any `RUST_LOG` directives, which
   at startup do take precedence over `--log-level`.
4. **`discover` / `discover_commissionable_nodes` find at most 6 devices**, and
   only those in pairing mode. See [Finding Devices](discovery.md).
5. **No backpressure send-classes.** Node's reliable/ordered/coalescable event
   classes stay deferred; the WS API fans out over one broadcast channel, so a
   slow client drops events (with a warning) instead of being throttled.
6. **Device attestation is skipped**, also with `--certificates-dir`. See
   [Options That Do Nothing](ignored-options.md).
