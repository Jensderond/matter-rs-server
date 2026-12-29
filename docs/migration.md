# Moving from matterjs-server

This page moves your Matter network from matterjs-server to matter-rs-server.
Your devices stay paired, and you can add new ones afterwards. The old data is
only read, never changed, so you can go back at any time.

It works for data that matterjs-server created itself, and for data it took over
from the older Python Matter Server.

> [!IMPORTANT]
>
> We have tested this with virtual devices only, with data from matterjs-server
> 1.4.0 and 1.6.2, and with the older `file` format that versions before 0.7.0
> used. We have not tested data with several fabrics.

It cannot move:

- **A network first created by matterjs-server 1.1.1 or older** — Also not after
  updating matterjs-server. The tool says so and writes nothing.
- **Data of the Python Matter Server that matterjs-server never opened** — Run
  matterjs-server on it once.
- **A SQLite store** — matterjs-server only makes one with
  `MATTER_STORAGE_DRIVER=sqlite`. Start it once without that variable, version
  0.7.0 or newer, and it converts its data by itself.

Stored Wi-Fi and Thread credentials move along with your devices.

## With Docker

This assumes that the data of matterjs-server is in `./data`, as in its manual.
In the commands below, use the full path of your own directory if it is not.

1. Download the compose file into a new directory, but do not start it yet:

   ```bash
   mkdir matter-rs-server && cd matter-rs-server
   curl -fLO https://raw.githubusercontent.com/Jensderond/matter-rs-server/master/docker-compose.yml
   ```

2. Stop matterjs-server, so that its data no longer changes:

   ```bash
   docker stop matterjs-server
   ```

3. Do a trial run, which writes nothing:

   ```bash
   docker compose run --rm --user 0 -v /path/to/data:/old:ro \
     --entrypoint matter-rs-migrate matter-rs-server --from /old --to /data
   ```

4. Compare the list of nodes with your devices, and read the warnings.
   `nodes: NONE` means that this is probably not the directory in use.

5. Run the same command again with `--write` at the end.

6. Start the new server, and keep the old one from starting again:

   ```bash
   docker update --restart no matterjs-server
   docker compose up -d
   ```

## With systemd

This assumes that the data of matterjs-server is in `/var/lib/matterjs-server`,
and that you have done steps 1 and 2 of
[Installing as a Linux Service](linux-service.md). Run all commands as root.

1. Stop matterjs-server, so that its data no longer changes:

   ```bash
   systemctl disable --now matterjs-server
   ```

2. Do a trial run, which writes nothing:

   ```bash
   matter-rs-migrate --from /var/lib/matterjs-server --to /var/lib/matter-rs-server
   ```

3. Compare the list of nodes with your devices, and read the warnings.
   `nodes: NONE` means that this is probably not the directory in use.

4. Run the same command again with `--write` at the end.

5. Start the new server:

   ```bash
   systemctl daemon-reload
   systemctl enable --now matter-rs-server
   ```

## Importing on the First Start

The server can also do the move itself, when it starts for the first time. There
is no trial run then. Use this for automated installations.

Stop matterjs-server, and start the new server with `--import-matterjs` and the
directory of the old data, or with the variable `IMPORT_MATTERJS`. The user of
the server must be able to read that directory, which in Docker is user 65532.

- **It runs once** — As soon as the server has data of its own, the option does
  nothing. You can leave it or remove it.
- **It never starts empty** — If something is wrong with the old data, the
  server stops with the reason, rather than make a new network without your
  devices.
- **The log lists every device** — Compare the list with your devices.

## Checking the Result

Home Assistant finds the new server at the same address. Reload the Matter
integration if it does not connect by itself. Wi-Fi devices are back within
seconds.

If only the Thread devices stay unavailable, the host lacks a setting that
matterjs-server needs as well.

[Follow this link to let Linux accept routes to Thread devices.](networking.md#reaching-thread-devices)

## Going Back

Stop the new server and start the old one, which still has its data. Never run
both at once.

> [!CAUTION]
>
> matterjs-server does not know the devices that you added in the meantime.
> Remove those from Home Assistant first, or reset and pair them again
> afterwards.

With Docker, start with `docker compose down` in the directory of
matter-rs-server. This keeps its data:

```bash
docker compose down
docker update --restart unless-stopped matterjs-server
docker start matterjs-server
```

With systemd:

```bash
systemctl disable --now matter-rs-server
systemctl enable --now matterjs-server
```
