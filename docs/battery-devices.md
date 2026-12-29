# Battery Devices

Many battery devices turn their radio off most of the time. Matter calls them
intermittently connected devices (ICD). There are two kinds:

- **SIT** (short idle time) sleeps for seconds. It works like any other device,
  only slower.
- **LIT** (long idle time) can sleep for hours. The server cannot reach it in
  between, so the device has to tell when it is awake. It does that with a
  Check-In message, but only to controllers that registered with it.

## What the Server Does

- It registers with a LIT device by itself, as soon as it is subscribed to it.
  For a device that can switch between SIT and LIT, it also does that when
  another controller is registered. Any other device has to be registered with
  `register_icd`.
- When a device checks in, the server subscribes to it again at once.
- A sleeping LIT device stays available until its next Check-In is overdue: its
  idle time plus 10 seconds, and never less than the 3 minutes that every device
  gets.
- A command, read or write to a sleeping LIT device waits until it wakes up, and
  fails if it does not do so in time. That can take as long as the device
  sleeps. A client can have 16 commands in progress on one connection, and these
  count.
- After a restart, the server tries a sleeping device once, and then waits for
  its Check-In. Until then the device is unavailable.

## Commands

They take a `node_id`, and are the same as those of matterjs-server.

| Command          | What it does                                                                                                                                                                                           |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `get_icd_state`  | Whether the device is registered with, awake, and when its next Check-In is due                                                                                                                        |
| `register_icd`   | Registers with the device. Fails with error 100 if the device also has administrators of other vendors, as those may not be able to reach a LIT device. Pass `allow_multi_admin: true` to do it anyway |
| `unregister_icd` | Ends the registration. `force: true` only forgets it here, for a device that is gone                                                                                                                   |
| `resync_icd`     | Forgets the registration and subscribes again, after which a LIT device is registered with anew                                                                                                        |

`available` in the result of `get_icd_state` is about the Check-Ins, and `false`
for a device that is not registered with. Whether the device can be used is the
`available` of the node.

`remove_node` also removes the registration.

## The Key

Each registration has its own key, which proves that a Check-In comes from the
device. It is in `icd/<node id>.json` in the storage directory, which only the
user that runs the server can read. The same file has the counter of the last
Check-In, so that a recorded one cannot be sent again. Keep it out of anything
you share. It is not in the log, at any level. For that reason, the Matter
library's own messages stop at `debug`.

If the file is lost, a LIT device is registered with again the next time that it
is subscribed to.

## What Was Tested

- **Real battery devices:** nothing yet.
- **Virtual matter.js 0.18 devices** (SIT, LIT, and one that can switch), over
  IPv4 on one machine: registering by itself and with the command, error 100
  with a second controller, Check-Ins, sending a Check-In again, commands to a
  sleeping device, a restart of the server, `unregister_icd` with and without
  `force`, `resync_icd` and `remove_node`. These devices sleep on command, and
  ignore the network while they do.
- **Unit tests only:** sleeping for longer than a few minutes, and replacing a
  key after 2³¹ Check-Ins.
- **Not at all:** Thread, IPv6, and more than one battery device at a time.

To repeat the main part of it:

```bash
MRS_E2E=1 MRS_E2E_INTERFACE=eth0 cargo test -p matter-rs-server --test e2e_icd -- --ignored
```

`scripts/matterjs-icd-device.cjs` is the virtual device, and says how to use it
by hand.
