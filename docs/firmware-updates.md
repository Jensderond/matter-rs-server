# Firmware Updates

The server can update the firmware of your Matter devices. It finds updates in
the DCL, the public registry where vendors publish their firmware, and it can
install images of your own. Home Assistant shows them as normal updates.

## What Was Tested

- A virtual matter.js 0.18.2 device was updated twice in a row: from version 1
  to 2 with an image from a ledger we faked, and from 2 to 3 with an uploaded
  image. The test is `crates/server/tests/e2e_ota.rs`.
- **The real DCL was never contacted.** It was not reachable from where this was
  written. The requests follow its public API and are tested against the fake
  one.
- **No real device was ever updated**, over Wi-Fi, Ethernet or Thread. Try it
  first on a device you can do without.

## How an Update Goes

1. The client asks whether there is an update. The server compares the version
   the device runs with the DCL. It remembers the answer for an hour.
2. When you start the update, the server downloads the image. It has to match
   the size and checksum in the DCL, and its header has to name this product and
   version. Otherwise you get an error and the device is not told anything.
3. The server tells the device, which then fetches the image from the server. A
   device may wait up to ten minutes before it starts, and a device that sleeps,
   or is on Thread, can take hours.
4. The device restarts and reports its new version.

The device itself checks the signature of the image, so it refuses firmware that
is not from its vendor.

Only devices with an OTA Requestor cluster can be updated this way. For all
others the server reports that there is no update.

## Options

| Option                       | Environment variable       | Default |                                                                 |
| ---------------------------- | -------------------------- | ------- | --------------------------------------------------------------- |
| `--disable-ota`              | `DISABLE_OTA`              | off     | No update checks, no updates, no uploads.                       |
| `--dcl-offline`              | `DCL_OFFLINE`              | off     | Never contact the DCL. Images that are already here still work. |
| `--enable-test-net-dcl`      | `ENABLE_TEST_NET_DCL`      | off     | Also use the test DCL and images of your own.                   |
| `--ota-provider-dir`         | `OTA_PROVIDER_DIR`         |         | Import the images in this directory when the server starts.     |
| `--ota-upload-max-in-flight` | `OTA_UPLOAD_MAX_IN_FLIGHT` | 5       | Uploads at the same time.                                       |
| `--ota-upload-max-size-mb`   | `OTA_UPLOAD_MAX_SIZE_MB`   | 64      | The largest image that can be uploaded.                         |

The server also asks the DCL for the names of vendors it does not know.

## Images of Your Own

This needs `--enable-test-net-dcl`, as in matterjs-server. There are two ways:

- Put the image in `--ota-provider-dir` and restart the server. An image that is
  accepted is **moved** out of that directory. `*.json` files are left alone.
- Upload it. Send the WebSocket command `initiate_ota_upload`, then send the
  file to the id you get back, within a minute and from the same address:

  ```bash
  curl --data-binary @lamp.ota http://localhost:5580/ota-upload/<upload_id>
  ```

  An id works once, and only while the WebSocket connection that asked for it is
  open.

## Good to Know

- Devices connect to the server for the image. A firewall has to let them reach
  the server's UDP port, which is a different one after every start.
- Images are kept in `ota/` in the storage directory. Downloading a newer image
  from the DCL removes the older ones of that product. Your own images stay
  until you delete them.
- After a restart of the server, start the update again if the device had not
  finished fetching the image. The same goes for a device that takes more than a
  day.
- At most four devices can fetch an image at the same time. The others are told
  to try again later.
- The server supports SHA-256, SHA-384 and SHA-512 checksums. An update with
  another kind in the DCL gives an error.

## Run the Test Yourself

It needs Node.js and npm. The first run downloads matter.js. Set `NODE_OPTIONS`
only on a system without IPv6.

```bash
export NODE_OPTIONS="--require $PWD/scripts/matterjs-without-ipv6.cjs"
MRS_E2E=1 MRS_E2E_INTERFACE=eth0 cargo test -p matter-rs-server --test e2e_ota -- --ignored
```
