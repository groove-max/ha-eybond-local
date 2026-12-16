# Troubleshoot EyeBond Local connections and readings

[Українська](TROUBLESHOOTING.uk.md)

Keep the existing setup and collect evidence before resetting or deleting the
integration. A collector connection, inverter response and vendor-cloud update
are different stages; identify which one stopped.

| What you see | Where to start |
|---|---|
| No collector listed | [First connection](GETTING_STARTED.md). On a routed subnet, include the known IP. |
| Readings return only after a manual scan | [Compare the saved discovery port with the current route](#scan-only). |
| Connected collector, no inverter values | Check detection status and [whether the model needs a manual map](COMPATIBILITY.md#maps). |
| HA updates, vendor app does not | [Check the connection mode and last sample time](#cloud-updates-stop). |
| Recovery requested after learning | [Restore the connection](LEARNING.md#recovery), not another learning run. |
| Need to document an outage | [Save evidence](HELP.md) before restarting. Leave live queries off in RC2. |

## Collector not found or callback fails

Check collector Wi-Fi, HA's selected interface and the return route from the
collector. For another subnet, enter its known IP instead of expecting local
broadcast to cross the router. A reply on UDP 58899 is not proof of a TCP
callback or verified identity. [Connection guide](GETTING_STARTED.md) and
[advanced routed setup](REMOTE_SETUP.md) explain the addresses and ports.

Check the PN, particularly when several collectors share a TCP listener.
An existing sibling collector reconnecting does not confirm a response from the
target. If setup could not create an entry, note the exact error and time.

<a id="scan-only"></a>
## Readings return only after a manual scan

After a network move, a scan can find the collector on UDP `58899` while
automatic reconnection still uses the port saved for the previous route.

1. Match the PN to the existing entry. Open **Configure → Polling and inverter detection → Connection settings → UDP discovery port**.
2. Compare the saved port with the current route. For example, a router
   might have forwarded `58898` to `58899`. Keep the external port if you
   still use that route. On a direct LAN connection with the standard
   discovery port, use `58899` instead.
3. Save and check that readings resume without starting another scan.
   Leave the TCP listener (normally `8899`), cloud destination and driver
   unchanged. If the port already matches, check the [return route](REMOTE_SETUP.md).

## Collector exists but inverter sensors do not

Runtime identifies the inverter after the collector is added. Check **Poll
Context** and detection status; verify the inverter cable and UART settings
against the manufacturer's information. Do not cycle through unrelated drivers.
Create a [Support Archive](SUPPORT_ARCHIVE.md) if detection cannot complete.

## HA address after a restart or network change

From RC2, HA preserves the configured HA listener/callback address even if its
LAN interface is temporarily absent during startup. Automatic selection is only
used when no address is configured, and excludes known Docker/internal host
interfaces. The TCP listener's wildcard bind address is not an address to give
to the collector.

If an older build replaced the LAN address with `172.30.32.1` (`hassio`) or a
Docker bridge address, restore the correct address through the existing entry's
connection settings. Updating does not guess the former address. If HA's LAN IP
really changed, update it explicitly there. Preserve any separately configured
advertised/NAT address and port; do not delete the entry or change the inverter
profile, UART or vendor-cloud endpoint for this issue.

## Readings are unavailable, stale or zero

An unavailable sensor is not the same as a disabled entity. Check the entity's
enabled state and whether the whole device is offline. Compare live readings
with the inverter display, noting time and time zone. Some energy/flow sensors
are estimates: a zero without a supported direct measurement is not independent
proof of no physical power flow. Report the exact sensor and a same-time reading.

For intermittent gaps, retain automatic polling or increase an overly short
manual interval. **Poll Duration**, **Poll Utilization** and **Recommended Poll
Interval** help explain whether requests fit. Faster polling is not a general fix.

Starting with RC2, HA expires cached inverter measurements after
a complete read outage of three poll intervals, with a minimum of 60 seconds.
Expiry is applied when the runtime next builds a snapshot; a collector heartbeat
alone does not renew it. The collector may therefore remain connected while its
inverter readings become unavailable. Short misses and healthy partial updates
are tolerated; after a long gap, only newly received fields return. Estimated
energy stops accumulating when its source power expires. This does not itself
repair the lost inverter stream. Save a Support Archive and the existing log
before requesting a callback if practical; do not deliberately prolong an outage.

<a id="cloud-updates-stop"></a>
## Cloud updates stop while HA works

Check that the entry is using **Cloud + Home Assistant**. The collector
may be intentionally disconnected from the cloud in **Home Assistant only**,
during a proxy switch or while a learning run awaits recovery.

In **Cloud + Home Assistant**, some collectors stop updating the vendor app
while HA readings keep changing. There is no confirmed general cause or fix.

To check whether polling frequency affects the gaps, note your current
settings under **Configure → Polling and inverter detection**. If readings
normally refresh every 10 seconds, try 30 seconds temporarily:

- From automatic polling, set **Sensor refresh mode → Manual**, submit
  and enter the new interval on **Manual refresh interval**.
- If already on Manual, change **Poll interval** on the same form.

Keep the connection mode and other settings unchanged. Compare gaps over
equal periods, then restore the previous refresh mode and interval.

When practical, collect a Support Archive during the event before restarting.
Report the version/commit, mode, local time/time zone, last cloud data time,
whether HA still updates and when the cloud recovers. A cloud timestamp can
use another time zone or represent history rather than a live sample.
Continue your existing issue or open a new support issue; do not reset the
collector merely to prepare a report.

## Missing settings or changes that revert

Check **Control mode** and whether HA has disabled the entity. **Full control**
cannot add a missing map or guarantee a write. For settings available only
in the vendor app, see [Write Controls learning](LEARNING.md). If a write
is rejected or unconfirmed, check the actual value before doing anything
else. Avoid repeated commands or simultaneous edits in HA and the app.

On the **Anenji 4200 (Protocol 1)** profile, programs **08** (nominal output
voltage) and **09** (nominal output frequency) are editable only when the
inverter reports **Standby**. Check the operating-mode sensor, not just the
front-panel switch. If the reported mode is **Bypass**, both selectors stay
unavailable even with the switch off. There is no need to disconnect the
battery or change bypass settings to test this. For old numeric entity IDs,
see [migrating programs 08/09](INSTALLATION.md#anenji-08-09).

## After replacing files

Fully restart HA. Keep only the intended integration directory inside
`custom_components`; backup copies with the same manifest can load old code.
For a main build, report the commit or source ID as well as the displayed version.
[Installation and rollback](INSTALLATION.md).

## Still stuck?

[Prepare a useful support report](HELP.md). Do not post passwords or provide
remote access publicly. Support may request a bounded debug log or capture;
you do not need to run every diagnostic tool in advance.
