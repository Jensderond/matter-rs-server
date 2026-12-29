# WebSocket API Additions

matter-rs-server reports schema 13, but it already has the parts of schemas 14
and 15 of matterjs-server that this page lists. The number stays at 13 because
clients read it as a promise of everything up to it, and the camera commands of
schema 14 are missing. Check for a field or try a command; do not look at the
schema version.

The shapes and error codes are those of matterjs-server.

[Follow this link to read the full description of each command.](https://github.com/matter-js/matterjs-server/blob/main/docs/websockets_api.md)

## New Fields in Existing Messages

Clients that do not know these fields can ignore them.

- **`endpoint_parents` in node data** — The direct parent of each endpoint, for
  bridges and composed devices. An endpoint directly under the device has
  parent 0. An endpoint is left out when its parent is not known.
- **`status` and `cluster_status` in errors** — The status the device answered
  with, for commands you send to the device itself. They are not there for what
  the server does on its own behalf, such as opening a commissioning window.
- **`reason` in commissioning errors** — `not-discovered`, `passcode-mismatch`,
  `invalid-payload`, `timeout` or `other`.
- **`ClusterStatus` in `write_attribute` results** — Only there when the device
  sent one.
- **`discriminator`, `vendor_id`, `product_id` and `commissioning_timeout`** —
  In the result of `open_commissioning_window`.

> [!note]
>
> A commissioning attempt that finds no device now fails with error 1 and reason
> `not-discovered`. Before, it was error 4. A mistyped pairing code is error 8.

## New Arguments for Existing Commands

Without these arguments, the commands do what they did before.

- **`discovery_timeout_s`** — For `commission_with_code` and
  `commission_on_network`: how many seconds to search for the device and set up
  the first session with it.
- **`filter_type` 4** — For `commission_on_network`: search by device type.
- **`ip_addr`** — For `commission_on_network`: when the device does not answer
  at this address, the server now searches for it on the network.
- **`*` as the endpoint** — For `write_attribute`: write to every endpoint that
  has the attribute. The result has one entry per endpoint.
- **`timed_request_timeout_ms`** — Now also for `write_attribute`.

A malformed `attribute_path` in `write_attribute` is refused with error 8, so
that a typing error does not write to every endpoint.

## New Commands

Each command is one request to the device, except the atomic write.

- **`parse_onboarding_payload`** — Decodes a QR code or manual pairing code
  without contacting a device.
- **`read`** — Reads attributes and events in one request, with the data version
  of each cluster.
- **`batched_device_commands`** — Sends several commands in one request. The
  device sets the maximum; many devices accept only one.
- **`write_atomic_attribute`** — Writes an attribute that only takes atomic
  writes, such as the presets of a thermostat. It opens the write, writes, and
  commits, or rolls back when a step fails.

## Keepalive

The server pings every client after each 30 seconds, so that a proxy does not
close a quiet connection. A client that leaves three pings unanswered and sends
nothing else is disconnected 30 seconds later. WebSocket libraries answer pings
by themselves.

## Limits

These are differences from matterjs-server.

- **Large values** — A written value has to fit in one Matter message, about
  1200 bytes. A larger one, such as a very long list of presets, is refused with
  error 8. rs-matter 0.5.1 cannot split a write.
- **`interaction_timeout_ms`** — Checked but not used. rs-matter 0.5.1 has no
  time limit per request.
- **`passcode-mismatch`** — rs-matter does not tell a wrong passcode from
  another refusal during the first session setup, so this reason can be wrong in
  rare cases.
- **`attestation-rejected`** — Never reported.
- **`status` in errors** — Left out when the device refuses a whole request with
  a status that rs-matter has no error for.
- **`read` results** — Not stored in the node data. The subscription of the
  server keeps that up to date.
- **`subscribe`, `unsubscribe` and `--disable-auto-subscription`** — Not
  available.

## What Was Tested

Nothing on this page was tested on real hardware, or with a running Home
Assistant.

| Part                                                        | Tested with                                                             |
| ----------------------------------------------------------- | ----------------------------------------------------------------------- |
| `endpoint_parents`                                          | Virtual matter.js bridge with two lights                                |
| `read`, `write_attribute`, `batched_device_commands`        | Virtual matter.js bridge and thermostat                                 |
| `write_atomic_attribute`                                    | Virtual matter.js thermostat with presets                               |
| Commissioning reasons, `discovery_timeout_s`, window fields | Virtual matter.js devices; the `timeout` reason only in unit tests      |
| `filter_type` 4, `ClusterStatus`                            | Unit tests only                                                         |
| Keepalive                                                   | Automated test with simulated time                                      |
| New fields with Home Assistant                              | The message parsers of its current and previous Python client libraries |
