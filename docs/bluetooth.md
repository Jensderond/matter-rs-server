# Pairing Over Bluetooth

Most new Matter devices are not on your network yet: they wait for a phone or a
hub to connect over Bluetooth and hand them the Wi-Fi password or the Thread
network key. With one of the two flags below, `matter-rs-server` can do that.
Without them it does not touch Bluetooth, and only pairs devices that are on the
network already.

> **Not yet tested with real hardware.** See
> [what was tested](#what-was-tested).

## `--ble-proxy`: Use Home Assistant's Bluetooth

```bash
matter-rs-server --ble-proxy
```

Home Assistant lends its Bluetooth to the server, both its own adapters and
ESPHome Bluetooth proxies. The server needs no adapter, and can run in a
container or on another machine. It listens for this on `/ble`, on the same port
as `/ws`. It is the protocol of matterjs-server, so a Home Assistant that can do
this with matterjs-server can do it with this server.

`/ble` has no password, just like `/ws`. Keep the port off networks you do not
trust. Web pages are refused, unless `--allowed-origin` lists them.

## `--bluetooth-adapter <n>`: Use an Adapter of This Machine

```bash
matter-rs-server --bluetooth-adapter 0   # hci0
```

Linux only. The server uses BlueZ, so `bluetoothd` has to run, and the server
needs access to the system D-Bus. In a container, that means mounting
`/run/dbus/system_bus_socket`. If BlueZ cannot be reached, the server still
starts, and pairing over the network still works.

If you give both flags, `--ble-proxy` wins.

## Pairing

1. Store the credentials of your network: `set_wifi_credentials` for Wi-Fi
   devices, `set_thread_dataset` for Thread devices. Home Assistant does this
   for you.
2. Pair with the code on the device (`commission_with_code`).

The server looks for the device over Bluetooth and on the network at the same
time, for at most three minutes. `"network_only": true` leaves Bluetooth out. So
does `commission_on_network`.

`server_info` says whether Bluetooth is on (`bluetooth_enabled`), and whether
that is through the proxy (`ble_proxy_enabled`). It does not say whether an
adapter or a proxy client is present; you find that out when you pair.

### When It Fails

| Message                                                                                               | What to do                                                                                                               |
| ----------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `BLE proxy client did not connect within 30s`                                                         | Nobody lends the server a Bluetooth adapter. Check that Home Assistant is connected and has one.                         |
| `cannot reach BlueZ over D-Bus`, `cannot scan with hci0`                                              | `bluetoothd` does not run, the server may not use D-Bus, or the adapter number is wrong.                                 |
| `No Wi-Fi/Thread network credentials are configured`                                                  | Do step 1 first.                                                                                                         |
| `The device needs Thread, but only Wi-Fi network credentials are configured`, or the other way around | Store the credentials for the other kind of network too.                                                                 |
| `failed to connect to WiFi network "…": status=AuthFailure`                                           | The stored password is wrong. `NetworkNotFound` means that the device cannot see the network; many only support 2.4 GHz. |
| `was set up over Bluetooth, but could not be reached on the network`                                  | The device joined, but the server does not see it. For Thread this is often a missing IPv6 route to the border router.   |

A device that failed can be tried again at once in most cases. If it lost its
Bluetooth connection halfway, it may need up to seven minutes, or a restart, to
give up on the first attempt.

## Differences from matterjs-server

- Before it changes anything on the device, the server checks that it has the
  right credentials. matterjs-server also has the device scan for networks, to
  give a better error message. This server does not.
- A device has 30 seconds to answer that it joined the network. After that, the
  server stops waiting for the answer and looks for the device on the network,
  for five minutes.
- The proxy client has to report an MTU that the link really carries, or 23 if
  it does not know. If larger packets get lost, matterjs-server starts over with
  small ones. This server cannot, as rs-matter leaves the packet size to the
  device, and pairing fails with `the device disconnected` or
  `the device stopped answering over Bluetooth`.
- As with pairing over the network, the server does not check the certificate
  that says who made the device.

## What Was Tested

|                                           |                                                                                                                                                                                                                               |
| ----------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Real devices, adapters or ESPHome proxies | **Not tested.**                                                                                                                                                                                                               |
| Home Assistant as the proxy client        | **Not tested.**                                                                                                                                                                                                               |
| `--ble-proxy`                             | Complete pairings of a virtual device (matter.js 0.18.2), for Wi-Fi and for Thread, with everything real except the radio. Also a wrong Wi-Fi password, missing credentials, and a device that drops Bluetooth when it joins. |
| `--bluetooth-adapter`                     | **Not tested with an adapter or with BlueZ itself.** It did pair the virtual device through a stand-in for BlueZ, written for that occasion. The Bluetooth part is rs-matter's.                                               |

To repeat the first of these, with `eth0` as the network interface:

```bash
MRS_E2E=1 MRS_E2E_INTERFACE=eth0 cargo test -p matter-rs-server --test e2e_ble -- --ignored
```

On a machine without IPv6, first set
`NODE_OPTIONS="--require $PWD/scripts/matterjs-without-ipv6.cjs"`. The virtual
device is [`scripts/virtual-ble-device.cjs`](../scripts/virtual-ble-device.cjs),
and can also be run by hand.
