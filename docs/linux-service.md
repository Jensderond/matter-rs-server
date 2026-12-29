# Installing as a Linux Service

This page is for running matter-rs-server on 64-bit Linux with systemd, without
Docker. Run all commands as root.

## Step 1: Install the Programs

Each [release](https://github.com/Jensderond/matter-rs-server/releases) has
programs for x86-64 and 64-bit ARM that need nothing else installed. Download
and check them:

```bash
VERSION=0.2.0
NAME=matter-rs-server-v$VERSION-$(uname -m)-unknown-linux-musl
URL=https://github.com/Jensderond/matter-rs-server/releases/download/v$VERSION
curl -fLO "$URL/$NAME.tar.gz"
curl -fLO "$URL/SHA256SUMS"
sha256sum --check --ignore-missing SHA256SUMS
```

The last command must print `OK`. Then install them:

```bash
tar -xzf "$NAME.tar.gz"
install -m 755 "$NAME/matter-rs-server" "$NAME/matter-rs-migrate" /usr/local/bin/
```

## Step 2: Create the Service

Create a user for the service:

```bash
useradd --system --user-group --no-create-home --shell /usr/sbin/nologin matter-rs-server
```

Save this as `/etc/systemd/system/matter-rs-server.service`, with your own
interface instead of `eth0`. `ip -brief address` lists them: pick the one with
your LAN address.

```ini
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
```

If Home Assistant runs on the same machine, add `--listen-address 127.0.0.1` to
`ExecStart`. Nothing else can then control your devices.

> [!NOTE]
>
> Keep `Restart=on-failure`. If the Matter part of the server fails, the server
> stops with an error and relies on systemd to start it again.

## Step 3: Start the Server

Coming from matterjs-server? Do the steps in
[Moving from matterjs-server](migration.md#with-systemd) now, before the first
start. Otherwise start the server and look at its log:

```bash
systemctl daemon-reload
systemctl enable --now matter-rs-server
journalctl -u matter-rs-server
```

For Thread devices, also do the steps in
[Networking](networking.md#reaching-thread-devices). Then
[connect Home Assistant](../README.md#usage).

## Backing Up

Back up `/var/lib/matter-rs-server` somewhere private. It holds the keys of your
Matter network: without them you have to pair every device again, and whoever
has them can control your devices. After restoring it as root, give it back to
the service:

```bash
chown -R matter-rs-server: /var/lib/matter-rs-server
```

## Building It Yourself

With [Rust](https://rustup.rs) installed, this replaces step 1:

```bash
cargo build --release -p matter-rs-server -p matter-rs-migrate
install -m 755 target/release/matter-rs-server target/release/matter-rs-migrate /usr/local/bin/
```

Building on one machine for another (e.g. a Mac building for a Debian LXC)? A
static musl build runs on any x86-64 Linux with no runtime dependencies:

```bash
cargo zigbuild --release --target x86_64-unknown-linux-musl
```

(`cargo install cargo-zigbuild`, plus
`rustup target add x86_64-unknown-linux-musl`.)
