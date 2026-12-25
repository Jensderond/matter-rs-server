# matter-rs-server

Rust port of the OHF matterjs-server: a Matter controller daemon speaking the
python-matter-server-compatible WebSocket API that Home Assistant's Matter
integration uses.

**Status: running in production.** The Matter stack is rs-matter 0.5
(see below), all 31 WS commands are implemented, and
commissioning / control / subscriptions / restart persistence are verified end
to end against a virtual matter.js device and real Wi-Fi and Thread hardware.
Most existing matterjs-server installations can be migrated — same fabric, no
re-commissioning (see the next section for the exceptions). Idle RSS is a few MB where
the Node server uses hundreds. See `docs/superpowers/specs/` for the design,
`spike/SPIKE-RESULTS.md` for the rs-matter validation, and
`scripts/e2e-virtual-device.md` for the acceptance runbook.

## Drop-in replacement for matterjs-server

matter-rs-server speaks the python-matter-server WS API (schema 13) on the
same default port, so Home Assistant's Matter integration works unchanged:
point it at `ws://<host>:5580/ws` as before. It also accepts matterjs-server's
common CLI flags, but not all of them: check an existing systemd unit against
[Run](#run) before reusing it.

### 1. Install the prebuilt binaries

Each [release](https://github.com/Jensderond/matter-rs-server/releases) has static
binaries for 64-bit Linux, x86-64 and ARM, without runtime dependencies. As root:

    NAME=matter-rs-server-v0.1.0-$(uname -m)-unknown-linux-musl
    URL=https://github.com/Jensderond/matter-rs-server/releases/download/v0.1.0
    curl -fLO "$URL/$NAME.tar.gz"
    curl -fLO "$URL/SHA256SUMS"
    sha256sum --check --ignore-missing SHA256SUMS    # must print "OK"
    tar -xzf "$NAME.tar.gz"
    install -m 755 "$NAME/matter-rs-server" "$NAME/matter-rs-migrate" /usr/local/bin/

Then create the service user and the unit file from the
[deployment notes](#deployment-notes). The
[release notes](docs/release-notes/v0.1.0.md) walk through the whole installation.

### Or build from source

    cargo build --release -p matter-rs-server -p matter-rs-migrate
    install -m 755 target/release/matter-rs-server target/release/matter-rs-migrate /usr/local/bin/

Building on one machine for another (e.g. a Mac building for a Debian LXC)?
A static musl build runs on any x86-64 Linux with no runtime dependencies:

    cargo zigbuild --release --target x86_64-unknown-linux-musl

(`cargo install cargo-zigbuild`, plus `rustup target add
x86_64-unknown-linux-musl`.)

### 2. Migrate the existing fabric — or start fresh

**Fresh install:** skip this step; a first run mints a new fabric identity
under `--storage-path`, and you commission (or re-commission) devices through
HA as usual.

**Migration** carries the matter.js fabric over, so commissioned devices keep
working without a factory reset or re-commissioning. The tool reads the
matterjs-server store, extracts the CA key, the fabric identity and the
commissioned nodes, and writes a matter-rs-server store serving the same
fabric. The source store is never modified. Start with a dry run, which is the
default: it runs six offline self-checks and prints the plan.

    matter-rs-migrate --from /var/lib/matterjs-server --to /var/lib/matter-rs-server

**Compare the listed nodes with your devices, and read the warnings.** The tool
exits non-zero if a self-check fails; `node-coverage` names nodes in the store that
would not be carried over. A store without any device passes, with `nodes: NONE`
and a warning: `--from` is then probably not the store that is in use.

It handles stores that matterjs-server created itself and stores it imported from
the Python server. This version has been tested with virtual devices only, on stores
from 1.4.0 and 1.6.2, not with 0.x stores or stores with several fabrics. It cannot migrate:

- a fabric first created by matterjs-server 1.1.1 or older, also not after an
  update: the key identifier of its root certificate is one that our certificates
  would not match. The tool says so and writes nothing;
- a Python Matter Server store that matterjs-server never opened.

Wi-Fi and Thread credentials are not migrated; set them again if you need them.

### 3. Cut over

With the binaries, the service user and the unit file in place:

    systemctl disable --now matterjs-server
    # only if migrating; matterjs-server must be stopped
    matter-rs-migrate --from /var/lib/matterjs-server --to /var/lib/matter-rs-server --write
    systemctl enable --now matter-rs-server

`--write` refuses to overwrite an existing `server.json`.

Nodes CASE-connect and re-subscribe within seconds; reload the HA Matter
integration if it was connected to the old server. **Revert** is symmetric —
the matterjs-server store was never touched:

    systemctl disable --now matter-rs-server
    systemctl enable --now matterjs-server

Thread devices additionally need the RA route-info sysctl from the
deployment notes below — without it they are unreachable and the migration
looks broken when it is not.

## Run

    cargo run -p matter-rs-server -- \
      --storage-path /var/lib/matter-rs-server --primary-interface eth0

- `GET /health` -> `{"version", "node_count"}`
- `ws://host:5580/ws` -> python-matter-server WS API (schema 13)

Commands on one connection run concurrently, so an unreachable node does not hold
up the rest, and replies can arrive in a different order than the requests (match
them on `message_id`). Commands for the *same* node do run one at a time, in the
order sent. When a client disconnects, its running commands finish and its queued
ones are dropped.

The CLI follows matterjs-server's. Flags that are out of scope for v1
(`--bluetooth-adapter`, `--ble-proxy`, `--disable-ota`, `--ota-provider-dir`,
`--disable-dashboard`, `--enable-test-net-dcl`, `--production-mode`) are accepted,
warned about once at startup and ignored.

Any other flag stops the server at startup, so remove these from an existing unit
file: `--dcl-offline`, `--disable-dcl-seed`, `--certificates-dir`,
`--revocation-sets-dir`, `--enable-time-sync`, `--disable-thread-diagnostics`,
`--thread-rest-probe-port`, `--custom-cluster-poll-interval`,
`--disable-auto-subscription`, `--ota-upload-max-in-flight` and
`--ota-upload-max-size-mb`. `--listen-address` takes IP addresses only, not
interface names or socket paths.

### `--allowed-origin`

The WS API has no authentication, so any web page opened on your LAN could
otherwise connect to it from the browser. An upgrade whose `Origin` header names
another host or port than the server's own (`Host`) is therefore answered with a
403. Clients that send no `Origin`, Home Assistant among them, are not affected.
To use the API from a web page of your own, name its origin; repeat the flag for
more than one:

    --allowed-origin http://192.168.1.10:8123 --allowed-origin https://ha.example.com

This is not access control. Any program that can reach port 5580 can still use the
API (narrow that with `--listen-address` or a firewall), and so can a page that
gets its own hostname to resolve to the server (DNS rebinding).

### `--primary-interface`

**Pass it.** One interface carries mDNS and the Matter transport, and the
auto-pick heuristic has no way to tell your LAN from a VM or container bridge — a
dev machine with Docker or virtualisation installed typically offers several
`bridgeN`/`docker0` interfaces, and picking one of those means no device is ever
discovered (spike finding 3). Use the interface that holds the address your Matter
devices can reach: `eth0` on the Debian/LXC target, `en0` on a dev Mac.

On macOS an IPv4 multicast join on the LAN address fails
(`join_multicast_v4 … Invalid argument (os error 22)`) and rs-matter logs a
recurring `Failed to send mDNS broadcast to 224.0.0.251:5353`. Both are harmless:
discovery runs over IPv6 link-local, which is what devices advertise anyway.
Neither appears on Linux.

## Storage layout

Everything lives under `--storage-path` (default `~/.matter_server`), JSON,
written atomically (temp file + rename). The files with key material, `server.json`
and `config.json`, are `0600`. rs-matter writes the files in `sessions/`, which hold
CASE shared secrets, with the default umask, so that directory is made `0700` on
every start.

    server.json      fabric identity: CA private key, RCAC, controller key + NOC, IPK
    config.json      fabric_label, next_node_id, wifi_credentials, thread_datasets
    nodes/<id>.json  one file per commissioned node: dates, device fabric index,
                     addresses, and the last full attribute snapshot
    sessions/        rs-matter's DirKvBlobStore: CASE resumption records (its fabric slots
                     stay empty: `server.json` owns the fabric)

`sessions/` being a **directory** is a deliberate deviation from the design spec's
single `sessions.json` — rs-matter's `DirKvBlobStore` owns that tree and we hand it
the path rather than reimplementing its layout. Same best-effort intent: losing it
costs one CASE handshake per node, nothing more.

`server.json` is the fabric. Lose it and every commissioned node is orphaned —
they will still hold a fabric entry pointing at a CA that no longer exists, and
have to be factory-reset. Back it up with the same care as HA's own storage.

A `server.json` that exists but will not parse is a **hard startup error**, never
a "first run": regenerating over it would destroy recoverable key material. A
stored identity also always beats `--fabricid` / `--vendorid`, with a warning,
for the same reason.

## RCAC-direct mode

The controller signs node certificates with the root CA key directly and ships an
empty ICAC, rather than the RCAC → ICAC → NOC chain rs-matter defaults to. This is
spec-legal and explicitly supported upstream (`NocGenerator`'s "RCAC-direct
mode"), and it keeps the stored identity smaller.

Spike finding 1 recorded this as "with an ICAC, matter.js rejects `AddNOC`
outright", and that framing was wrong twice over. The real cause was rs-matter
emitting a certificate's random serial number verbatim as a DER INTEGER: half of
all generated certificates got a *negative* serial, which any peer that
re-encodes the TLV to DER — matter.js does — hashes differently and rejects with
"Signature verification failed". rs-matter fixed that in 0.4.0, for the RCAC and
the ICAC alike, so an ICAC chain is not a closed door; RCAC-direct is just one
fewer thing to get right. See the amendment on spike finding 1.

A `server.json` from before this server worked around that bug has a 50% chance of
holding a non-canonical RCAC, and it is never reminted
(that would discard the CA key every commissioned node trusts), so startup logs a
warning naming the symptom instead. If you see it, the only fix is to delete
`server.json` and re-commission every node — a deliberate, destructive operator
decision.

### Roots without a FabricId

`crates/stack` uses the released `rs-matter`, unpatched. Migrated matter.js
fabrics need one thing it lacks: their root carries no FabricId RDN in its
subject, which rs-matter's `NocGenerator` refuses. `crates/stack/src/noc.rs`
mints certificates for them on rs-matter's public `CertGenerator`, mirroring the
root's actual subject in the issuer DN. As rs-matter's `Commissioner` takes no
other generator than its own, `ops/commissioner.rs` runs the commissioning steps
itself. Both can go once rs-matter accepts such a root.

## Deployment notes

Create a user for the service:

    useradd --system --user-group --no-create-home --shell /usr/sbin/nologin matter-rs-server

and `/etc/systemd/system/matter-rs-server.service`, with your own interface instead
of `eth0`. Run `systemctl daemon-reload` afterwards.

    [Unit]
    Description=Matter server for Home Assistant (matter-rs-server)
    Documentation=https://github.com/Jensderond/matter-rs-server
    Wants=network-online.target
    After=network-online.target

    [Service]
    User=matter-rs-server
    Group=matter-rs-server
    StateDirectory=matter-rs-server
    StateDirectoryMode=0700
    ExecStart=/usr/local/bin/matter-rs-server --storage-path /var/lib/matter-rs-server --primary-interface eth0
    Restart=on-failure
    RestartSec=5

    [Install]
    WantedBy=multi-user.target

`StateDirectory` creates `/var/lib/matter-rs-server` and gives it to the service
user, also when `matter-rs-migrate` made it as root. After restoring a backup into
it as root, run `chown -R matter-rs-server: /var/lib/matter-rs-server`.

`Restart=on-failure` matters: the binary exits non-zero if the Matter stack thread
dies, and there is no in-process recovery (see the limitations below).

**Thread devices need RA route-info accepted** (spike finding 4). A Thread device
sits behind a border router on a `fd??:.../64` prefix advertised by RA
route-information options, which a Debian host — and in particular an
unprivileged LXC container — ignores by default. Without this, sending to a Thread
device fails with `Network is unreachable`:

    # /etc/sysctl.d/99-matter-thread.conf
    net.ipv6.conf.eth0.accept_ra_rt_info_max_plen = 64

then `sysctl --system`, and `rdisc6 eth0` (package `ndisc6`) to solicit an RA
rather than waiting for the next periodic one. This matches the Node server's
`os_requirements` doc.

**Raise the conntrack UDP timeout** if the host firewalls or NATs Matter traffic.
The controller's UDP flows are long-lived and mostly idle between subscription
heartbeats (60+ s), while `nf_conntrack_udp_timeout_stream` defaults to 120 s — so
the conntrack entry for a live subscription expires between reports, and the next
one from the device is dropped as unsolicited. The symptom is a node that keeps
going unavailable and re-subscribing:

    net.netfilter.nf_conntrack_udp_timeout_stream = 300

**Ports.** Being a controller rather than a commissionable device, the Matter
transport binds an **ephemeral** dual-stack UDP port, not 5540 — nothing to
port-forward, but a stateful firewall has to let the replies back in (hence the
conntrack note above). Devices are reached on the UDP port
they advertise over mDNS, usually 5540. Also needed: UDP
5353 inbound for mDNS (bound with `SO_REUSEPORT` so it coexists with
avahi/mDNSResponder), and TCP 5580 for the WS API. `--listen-address` and `--port`
narrow the WS bind only; they do not affect the Matter transport.

## Known limitations (v1)

- **One Matter stack per process, and `shutdown()` does not release it.**
  rs-matter keeps the `Matter` instance, the exchange buffer pool and the IM state
  in process-wide statics. Restarting the controller means restarting the process;
  a dead stack thread is reported by exiting non-zero rather than by rebooting
  itself.
- **Fixed mDNS hostname `matter-rs-server`.** rs-matter's `BuiltinMdns` does no
  name-conflict resolution, so two instances on one LAN segment publish
  conflicting records for `matter-rs-server.local`. For a run on a developer
  machine, set `MRS_MDNS_HOSTNAME` to another name (the smoke and
  boot tests do).
- **mDNS degradation is log-only** — no event and no flag on the WS API. When the
  mDNS runner fails (say, because the interface has no IPv4 address yet at boot), it
  is retried after 2 s, doubling to 60 s, with one `mDNS is down` warning per
  failure. Until it is back, nodes with a live session keep working, but no other
  node can be reached — right after a start, that is all of them.
- **`node_addresses` is empty for nodes this process run did not commission**
  until their first CASE session refreshes it, so `get_node_ip_addresses` and
  `ping_node` answer from the stored record alone right after a restart.
- **Shutdown drops in-flight work.** A commissioning attempt in progress is
  abandoned, and up to 500 ms of CASE resumption records are lost (cost: one
  handshake).
- **`sessions/` is a directory, not the spec's `sessions.json`.** rs-matter's
  `DirKvBlobStore` owns that tree (CASE resumption records, never a fabric); same
  best-effort intent as the spec, different shape on disk.
- **Out of scope in v1, not deviations:** no BLE commissioning, no OTA provider, no
  dashboard, no DCL. Device attestation is not checked at all, because rs-matter has
  no PAA-chain verification path yet: any device is accepted, genuine or not.

### Accepted parity gaps vs the Node server

The plan fixes these six deliberately (its "known, accepted v1 deviations"),
recorded here **so nobody "fixes" them silently.** Plan 3's fixtures are where the
ones that need tightening get tightened.

1. **`read_attribute` issues one IM read for all paths**, letting rs-matter chunk
   the response, instead of Node's 9-paths-per-request batching.
2. **`node_updated` fires on priming, interview and availability changes**, not on
   Node's 6-second basic-information debounce — so a client can see more of them,
   and sooner, than the Node server would send.
3. **`set_loglevel` drives one global filter.** `file_loglevel` mirrors
   `console_loglevel` when `--log-file` is set and is `null` otherwise; there is no
   independent per-sink level. It replaces any `RUST_LOG` directives, which at
   startup do take precedence over `--log-level`.
4. **`discover` / `discover_commissionable_nodes` return instance name + address
   only.** rs-matter's browse does not expose the mDNS TXT metadata, so every other
   field carries Node's own default (`host_name: "000000000000"`,
   `vendor_id: -1`, `product_id: -1`, …) rather than the device's real value.
5. **No backpressure send-classes.** Node's reliable/ordered/coalescable event
   classes stay deferred; the WS API fans out over one broadcast channel, so a slow
   client drops events (with a warning) instead of being throttled.
6. **`get_vendor_names` is the static CSA table only** — 1245 entries compiled in,
   no DCL lookup, so a vendor id newer than the table has no name.

## Test

    cargo test --workspace

The virtual-device acceptance test is `#[ignore]`d and additionally gated on
`MRS_E2E=1`, since it needs `npx`, a LAN interface and multicast:

    MRS_E2E=1 cargo test -p matter-rs-server --test e2e_virtual -- --ignored --nocapture

`MRS_E2E_INTERFACE` overrides the interface it passes (default `en0`).
`scripts/e2e-virtual-device.md` is the manual runbook and the authoritative gate.
