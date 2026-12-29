# Migrating from matterjs-server

Your devices stay paired: the new server takes over the same Matter fabric. The
matterjs-server store is only read, never changed, so you can go back to it.

There are two ways to do it, with the same code and the same checks:

- **Let the server import the store on its first start.** The way for containers.
- **Run `matter-rs-migrate` yourself.** It prints what it would do before it does it.

**Stop matterjs-server first**, and keep it stopped. Two controllers with the same
identity disturb each other.

## Import on the first start

Give the server the old storage directory, and an empty one of its own:

    matter-rs-server --storage-path /var/lib/matter-rs-server \
      --import-matterjs /var/lib/matterjs-server

In a container, mount the old directory read-only and use the environment variable:

    docker run ... -v /path/to/matterjs-data:/import:ro -v matter-rs-data:/data \
      -e STORAGE_PATH=/data -e IMPORT_MATTERJS=/import <image>

- The import runs only while the storage path has no `server.json`. On later starts
  the option does nothing, also when the old directory is gone. You can leave it or
  remove it.
- When something is wrong (the directory is not there, a check fails, the store has
  no paired devices), the server stops with the reason. It does not go on with a new,
  empty fabric.
- An interrupted import is done again on the next start.
- The log lists every device that was imported. Compare it with your devices.

## With the tool

    matter-rs-migrate --from /var/lib/matterjs-server --to /var/lib/matter-rs-server
    matter-rs-migrate --from /var/lib/matterjs-server --to /var/lib/matter-rs-server --write

The first command writes nothing. The tool exits non-zero when a check fails. It does
migrate a store without devices, with a warning.

## What is migrated

- The fabric: the root key and certificate, the controller's identity, the label.
- Every paired device, with its date and last known addresses. Attributes are read
  from the devices again.
- The next free node ID, so the ID of a removed device is not used again.
- Stored Wi-Fi credentials and Thread datasets, the named ones too. The report shows
  their names and the Wi-Fi network, never a password or dataset. One that cannot be
  used is left out with a warning.

## Which stores can be read

| matter.js storage driver | Used by | |
| --- | --- | --- |
| `wal` | matterjs-server 0.7.0 and newer | yes |
| `file` | matterjs-server before 0.7.0 | yes |
| `json` | no released matterjs-server that we know of | yes |
| `sqlite` | only with `MATTER_STORAGE_DRIVER=sqlite` | no, convert it first |

To convert a SQLite store, start matterjs-server 0.7.0 or newer once on it *without*
`MATTER_STORAGE_DRIVER`, and stop it when it is up. It rewrites the store as `wal`
and keeps the old one in `.migrations/`.

Not possible:

- a fabric that matterjs-server 1.1.1 or older created, also after an update. Devices
  would not accept our certificates for it. A fabric that came from the Python Matter
  Server is not affected;
- a Python Matter Server store that matterjs-server never opened. Start
  matterjs-server on it once.

## What was tested

With one virtual device paired to a real matterjs-server 1.6.2: stores in the `wal`,
`file` and `json` format, a SQLite store before and after its conversion, and an
import on first start from the `file` store, after which the device could be controlled. A
store from 0.6.8 is refused with the reason above. Not tested: Docker itself, stores
with several fabrics, and Thread datasets with a real Thread network.
