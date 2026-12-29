# Options That Are Accepted but Do Nothing

A start command written for matterjs-server should also start this server. These
options are therefore accepted, and each gives one warning in the log:

| Option                        | Variable                    | What happens instead                                                                           |
| ----------------------------- | --------------------------- | ---------------------------------------------------------------------------------------------- |
| `--certificates-dir`          | `CERTIFICATES_DIR`          | **Device attestation is not checked.** The server also accepts a device that is not certified. |
| `--revocation-sets-dir`       | `REVOCATION_SETS_DIR`       | The same: a device whose certificate was revoked is accepted too.                              |
| `--disable-dashboard`         | None                        | There is no dashboard.                                                                         |
| `--production-mode`           | None                        | Nothing.                                                                                       |
| `--disable-dcl-seed`          | `DISABLE_DCL_SEED`          | Nothing.                                                                                       |
| `--disable-auto-subscription` | `DISABLE_AUTO_SUBSCRIPTION` | The server always subscribes to every device.                                                  |

If you rely on one of the first two to keep uncertified devices out, do not use
this server for that.

## `--listen-address`

It takes IP addresses and, as in matterjs-server, names of network interfaces. A
name stands for all addresses that the interface has when the server starts:

```sh
matter-rs-server --listen-address lo --listen-address eth0
```

If the interface has no address yet, the server stops with an error. The path of
a Unix socket, which matterjs-server also takes, is not supported.
