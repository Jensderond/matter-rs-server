# Memory Use

This page explains the memory figures in the README and how to repeat the
measurement.

| Devices          | matter-rs-server | matterjs-server 1.6.2 |
| ---------------- | ---------------: | --------------------: |
| None             |         11.0 MiB |             184.0 MiB |
| 10 on/off lights |         14.0 MiB |             195.8 MiB |
| 40 on/off lights |         16.8 MiB |          Not measured |

The figures are the resident memory (`VmRSS`) of the server process, on x86-64
Linux on 29 December 2026. Both servers had their default settings, plus
`--enable-test-net-dcl` for matterjs-server with 10 lights, because it refuses
virtual devices otherwise. matterjs-server ran on Node.js 24. We measured each
case once: without devices about a minute after the start, with 10 lights 30
seconds after the last one was paired, and with 40 lights after 60 seconds.

Of the 14 MiB with 10 lights, 4 MiB is data. Most of the rest is the program
itself, which Linux can drop from memory and read again when it needs the space.

Keep these limits in mind when you compare:

- **matterjs-server does more.** It has a dashboard, camera support, and device
  attestation, among others. Part of the difference is the price of those.
- **The machine had no internet access to Matter's device registry (DCL).** Both
  servers read it, and may use a different amount of memory when they can.
- **The lights are simple.** Real devices, bridges above all, have more to
  remember, and more devices use more memory in both servers.
- **It is a short run.** It says nothing about growth over weeks.

## Repeating the Measurement

The scripts in `scripts/memory` create virtual lights and pair a server with
them. You need Node.js 22 or later, and a server that has no devices yet.

1. Install matter.js next to a copy of the scripts:

   ```bash
   cp -r scripts/memory /tmp/memory
   npm install --prefix /tmp/memory @matter/main
   ```

2. Start ten lights, and leave them running:

   ```bash
   MATTER_STORAGE_PATH=/tmp/memory/lights node /tmp/memory/lights.mjs 10
   ```

3. In another terminal, pair the server that listens on port 5580 with them. The
   script prints its memory use 30 seconds after the last light is available.
   Pass the pairing codes from step 2:

   ```bash
   node /tmp/memory/measure.mjs 5580 "$(pgrep -f '^\S*matter-rs-server')" 30 MT:... MT:...
   ```
