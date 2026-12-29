# Finding Devices That Can Be Paired

The commands `discover` and `discover_commissionable_nodes` list the devices on
the network that are in pairing mode. The server listens for 3 seconds and
answers with what each device announces over mDNS, in the same form as
matterjs-server:

| Field                                                  | Meaning                                       | When the device does not say |
| ------------------------------------------------------ | --------------------------------------------- | ---------------------------- |
| `instance_name`                                        | The random name of this announcement          | always there                 |
| `addresses`, `port`                                    | All its IP addresses, the best one first      | always there                 |
| `long_discriminator`                                   | The number that is also in the pairing code   | `0`                          |
| `vendor_id`, `product_id`                              | Who made it, and what it is                   | `-1`                         |
| `commissioning_mode`                                   | `1`: new or reset, `2`: opened by another app | `1`                          |
| `device_type`, `device_name`                           | For example `256`, a light                    | `0`, empty                   |
| `pairing_hint`, `pairing_instruction`                  | How to put it in pairing mode                 | `-1`, empty                  |
| `mrp_retry_interval_idle`, `mrp_retry_interval_active` | In milliseconds                               | left out                     |
| `supports_tcp`                                         | Accepts TCP connections                       | `false`                      |
| `rotating_id`                                          | An id for its maker's service                 | empty                        |
| `host_name`                                            | Always `000000000000`, as in matterjs-server  |                              |

Limits:

- At most 6 devices per request.
- Only devices on the IP network. A new Wi-Fi or Thread device that is not on a
  network yet announces itself over Bluetooth, which this command does not look
  at.
- What a device announces is not verified. Anyone on the network can announce
  anything.

## What Was Tested

On virtual matter.js devices, over IPv4: with two devices in pairing mode, this
server and matterjs-server 1.6.2 gave exactly the same answer. Not tested on
real devices, and not over IPv6.
