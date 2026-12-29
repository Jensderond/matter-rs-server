# Vendor Clusters, Polling, and Test Nodes

## Vendor Clusters

Some manufacturers put functions in clusters of their own, which are not in the
Matter specification. The server knows the ones matterjs-server knows: Aqara,
Eve, Heiman, IKEA, Inovelli, Neo, TCL, ThirdReality, WAGO, Yeelight and Zimi,
and a few attributes that Apple and WAGO add to standard clusters.

For these clusters, `device_command` takes the command and its fields by name,
`write_attribute` sends the type the device expects, and events have named
fields. A cluster the server does not know can still be read, by number.

The definitions are in `crates/gen/idl/vendor-clusters.matter`. They come from
matterjs-server (Apache-2.0); the top of the file says which version.

Differences from matterjs-server:

- A number outside the range that a vendor allows is sent anyway, and it is up
  to the device to refuse it. matterjs-server refuses it itself. The server does
  check the length of the lists that have a fixed or limited length.
- In Yeelight's `updateTopology`, the entries must be 0 to 3. That is not
  checked.
- Apple's `applePresetParticipationList` needs `write_atomic_attribute`; a
  device refuses it with `write_attribute`. We have not tried this on a device.

## Polling

The first Eve Energy plugs measure power, energy, voltage and current, but do
not report changes. The server reads those four values itself, and sends
`attribute_updated` when one has changed.

| Option                           | Environment variable           | Default | Allowed             |
| -------------------------------- | ------------------------------ | ------- | ------------------- |
| `--custom-cluster-poll-interval` | `CUSTOM_CLUSTER_POLL_INTERVAL` | 60      | 60 to 86400 seconds |

The first read comes 30 to 60 seconds after the start, or after such a plug was
added. A longer interval means less traffic on the Thread network.

Only devices that need it are polled: made by Eve, with these attributes, and
without the standard cluster for power measurement. Eve plugs with newer
firmware have that cluster and report through it. A device that is not connected
is skipped.

## Test Nodes

`import_test_node` adds the devices from a diagnostics file, to see how Home
Assistant shows a device you do not have. Its `dump` argument is the text of the
file. These work:

- the diagnostics of one Matter device, downloaded from Home Assistant
- the diagnostics of the Matter integration, with all its devices

Every device in the file gets a node id from 18446744065119617024 up, which real
devices never have, and is announced with `node_added`.

Test nodes are in memory only, so a restart removes them, and `remove_node` does
too. The server never contacts a device for them:

- `read_attribute` answers from the file.
- `device_command`, `batched_device_commands`, `write_attribute` and
  `write_atomic_attribute` report success and change nothing.
- `ping_node` and `get_node_ip_addresses` give a made-up answer.
- Commands that make no sense for them, such as `open_commissioning_window`,
  fail with "Node … does not exist".

## What Was Tested

| Part                                                   | Real devices | Virtual device (matter.js) | Unit tests                   |
| ------------------------------------------------------ | ------------ | -------------------------- | ---------------------------- |
| Command, attribute write and event of a vendor cluster | no           | Heiman and Aqara clusters  | also Yeelight                |
| The other vendor clusters                              | no           | no                         | a few names and types        |
| Polling                                                | no           | a plug with Eve's cluster  | yes                          |
| Test nodes                                             | no           | next to a virtual device   | yes, with an Eve Energy dump |

The virtual device is `scripts/matterjs-vendor-device.cjs`. No Eve plug or other
device with a vendor cluster was available, and test nodes were not tried in
Home Assistant itself.
