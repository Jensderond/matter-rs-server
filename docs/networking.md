# Networking

This page covers what the host needs for Matter: a route to Thread devices,
firewall settings, and ports. In Docker these belong on the host as well, not in
the container.

The server must be on the same network as your devices and the border routers of
Thread, with IPv6 enabled.

## Reaching Thread Devices

A Thread device sits behind a border router, such as a HomePod, a Nest Hub, or a
Home Assistant Connect ZBT-1. The border router announces a route to it, which
many Linux systems ignore by default. Sending then fails with
`Network is unreachable`.

1. Accept these routes, with your own interface instead of `eth0`:

   ```bash
   echo 'net.ipv6.conf.eth0.accept_ra_rt_info_max_plen = 64' | sudo tee /etc/sysctl.d/99-matter-thread.conf
   sudo sysctl --system
   ```

2. If the machine forwards IPv6 traffic, as one with Docker may do, also accept
   the announcements themselves. `sysctl net.ipv6.conf.all.forwarding` prints
   `1` in that case:

   ```bash
   echo 'net.ipv6.conf.eth0.accept_ra = 2' | sudo tee -a /etc/sysctl.d/99-matter-thread.conf
   sudo sysctl --system
   ```

3. Wait a few minutes for the next announcement, or ask for one with
   `rdisc6 eth0` from the package `ndisc6`. `ip -6 route` then lists a route
   that starts with `fd` and goes through your border router.

If NetworkManager or systemd-networkd manages the interface, it can override
these settings. Change them there instead.

## Keeping Connections Open

The connection to a device can be silent for more than a minute. Linux forgets a
silent UDP connection after 120 seconds, and a firewall then drops the next
message of the device. The device keeps becoming unavailable and coming back. If
the host has a firewall or NAT, raise the limit:

```bash
echo 'net.netfilter.nf_conntrack_udp_timeout_stream = 300' | sudo tee /etc/sysctl.d/99-matter-conntrack.conf
sudo sysctl --system
```

## Ports

Allow these in the firewall:

| Port          | From                | For                                     |
| ------------- | ------------------- | --------------------------------------- |
| TCP 5580      | Home Assistant only | The WebSocket API                       |
| UDP 5353      | Your network        | Finding devices (mDNS)                  |
| UDP, any port | Your devices        | Matter, on a port that differs each run |

Most devices only answer the server. A firmware update, and a battery device
that reports that it is awake, begin on the side of the device. Those need UDP
open for all ports from your devices, as the server uses another port after each
start.

You do not have to forward ports on your router. The server shares port 5353
with other programs, such as Avahi. `--listen-address` and `--port` only affect
the WebSocket API.
