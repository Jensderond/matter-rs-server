# Time Synchronization

Some Matter devices have a clock: a thermostat with a schedule, a display, a
lock that logs who came in. Many of them cannot get the time by themselves and
lose it when the power goes. With this option the server gives them the time:

```sh
matter-rs-server --enable-time-sync     # or ENABLE_TIME_SYNC=true
```

It is off by default, as in matterjs-server.

## What Is Sent

- The current time, in UTC, to every device that has the TimeSynchronization
  cluster.
- The time zone of this host, to devices that keep a local time as well.
- The coming daylight saving changes, if the device says it needs them.

## When

- About 3 minutes after the server starts, plus 10 seconds for each device, so
  that they can connect first.
- Then every 24 hours, or a minute after the clocks change if that is sooner.
- When a device connects later, at most once every 24 hours.
- Within a second when a device reports that it lost its time, at most once a
  minute.

## The Clock of the Host Must Be Right

Nothing is sent while the clock of the host is not synchronized, because devices
also use the time to check certificates. The server then logs this, and looks
again every 5 minutes:

```
The clock of this host is not synchronized (NTP), so no time is sent to the nodes.
```

On Linux it asks the kernel. `timedatectl` shows the same under "System clock
synchronized". A time service such as systemd-timesyncd or chrony has to run on
the host itself; one in the container is not needed. On other systems the server
cannot ask, and trusts that the clock is right when you turn this on.
(matterjs-server has no such check.)

## The Time Zone

The server uses the `TZ` variable if there is one, for example
`TZ=Europe/Amsterdam`, and otherwise the setting of the system. A container
usually has no such setting and then runs in UTC, so set `TZ` there. The rules
for daylight saving are built into the server. When they change by law, you need
a newer version.

A device may refuse the time because it has a better source, such as a time
server on the internet. The log then says "declined the provided time", and that
is fine.

## What Was Tested

- On a virtual matter.js device with a clock and a time zone, over IPv4: this
  server and matterjs-server 1.6.2 sent it the same time zone and daylight
  saving changes, and the time in the same form. The test machine had no
  synchronized clock, so for this the answer of the kernel was replaced by
  "synchronized".
- With the real answer of that machine, the server logged the warning and sent
  nothing.
- When that device reported that it lost its time, it got it again at once, and
  not a second time two seconds later.
- The repeat after 24 hours and devices that connect later: only in unit tests.
- Not tested on real devices, in a Docker container, or on a host with a time
  service.
