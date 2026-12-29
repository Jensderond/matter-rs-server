# Docker

This page is for running matter-rs-server in a container next to Home Assistant.
The image is `ghcr.io/jensderond/matter-rs-server`, for x86-64 and 64-bit ARM.
It holds the same programs as the release, and nothing else: there is no shell
in it.

## Starting the Server

Download the compose file and start it:

```bash
curl -fLO https://raw.githubusercontent.com/Jensderond/matter-rs-server/master/docker-compose.yml
docker compose up -d
```

Check that it works. This prints the version and the number of devices:

```bash
docker compose exec matter-rs-server matter-rs-server --health-check
```

Without Compose, this does the same:

```bash
docker run -d --name matter-rs-server --restart unless-stopped --network host \
  -v matter-rs-data:/data ghcr.io/jensderond/matter-rs-server:latest
```

> [!IMPORTANT]
>
> The container needs the network of the host (`network_mode: host`). Matter
> finds devices with multicast and reaches them over IPv6, and Docker's own
> networks pass neither. For the same reason it does not work in Docker Desktop
> on a Mac or Windows computer, or on a Docker host on another network than your
> devices.

Thread devices also need a setting on the host itself, not in the container. See
[Networking](networking.md#reaching-thread-devices).

## Settings

Set these under `environment` in the compose file, then run
`docker compose up -d` again:

| Variable            | Meaning                                                      | Default                      |
| ------------------- | ------------------------------------------------------------ | ---------------------------- |
| `PRIMARY_INTERFACE` | Network interface your devices are on                        | The one of the default route |
| `LISTEN_ADDRESS`    | IP address on which Home Assistant connects                  | All addresses                |
| `BLE_PROXY`         | `true` to pair over Bluetooth, see [Bluetooth](bluetooth.md) | Off                          |
| `ENABLE_TIME_SYNC`  | `true` to give your devices the time                         | Off                          |
| `TZ`                | Time zone for that, such as `Europe/Amsterdam`               | UTC                          |
| `PORT`              | Port on which Home Assistant connects                        | `5580`                       |
| `LOG_LEVEL`         | `error`, `warning`, `info`, or `debug`                       | `info`                       |

Options without a variable, such as `--allowed-origin`, go under `command`. See
[Configuration](configuration.md) for all of them.

## Updating

Pull the new image and start it. Your devices stay paired:

```bash
docker compose pull
docker compose up -d
```

The tag `latest` follows every release. To decide yourself when to update, use a
version instead, such as `0.2.0`, or `0.2` for only the fixes to that version.

## Backing Up

The volume `matter-rs-data` holds the keys of your Matter network. Without them,
you have to reset and pair every device again. Store the backup somewhere
private: whoever has it can control your devices.

```bash
docker compose stop
docker run --rm -v matter-rs-data:/data:ro -v "$PWD:/backup" busybox tar -czf /backup/matter-rs-data.tar.gz -C /data .
docker compose start
```

> [!NOTE]
>
> The server runs as user 65532. If you use a directory of the host instead of a
> volume, give it to that user first: `sudo chown -R 65532:65532 ./data`.

## Building the Image Yourself

This compiles the program from your checkout, which takes a few minutes:

```bash
docker build -t matter-rs-server .
```

## Related Documentation

- **[Moving from matterjs-server](migration.md)** — Keeping your devices, also
  from a container
- **[Troubleshooting](troubleshooting.md)** — Common problems and what to do
  about them
