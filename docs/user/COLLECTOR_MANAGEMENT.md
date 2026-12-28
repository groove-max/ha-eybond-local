# Collector Management

This guide explains the collector side of EyeBond Local: what the collector device is for, which mode to choose, and which actions are meant for normal use.

## Collector and inverter devices

EyeBond Local usually creates two devices in Home Assistant for one installation:

- the **collector device**, which holds network, connection, and troubleshooting actions
- the **inverter device**, which holds the live power, battery, PV, and control entities you use day to day

<p align="center"><img src="../images/collector-management.png" alt="Collector device page" width="320"></p>

For connection settings, open **Settings → Devices & Services → EyeBond Local → Configure** on the existing entry. The device page shows entities and buttons, not the full configuration menu.

## Getting the collector online

For first setup, [connect the collector to Wi-Fi](SETUP_AND_DISCOVERY.md#choose-the-first-step) using the vendor app or the supported Bluetooth setup in HA. HA and the collector need a working network route in both directions.

On an existing entry, use **Configure → Change collector Wi-Fi** while the current connection is still working. Keep the old network available until you can confirm the new one.

If you change the collector network and it receives a new IP address, keep the
existing entry. Wait for the collector to reconnect, then reload the entry if
needed. If it stays offline, run normal or background discovery so EyeBond Local
can observe the same collector identity on its new route. Removing the entry is
a last resort because it also removes the established device relationship.

For initial setup, scan result meanings, and background discovery, see
[Setup and Discovery](SETUP_AND_DISCOVERY.md).

## Collector connection and cloud

The normal user choice describes the result you want, not an internal polling
method:

### Cloud + Home Assistant

Choose this when the collector should remain usable in its vendor cloud or app,
such as SmartESS or SmartValue.

- the collector normally keeps its external cloud endpoint
- Home Assistant asks it to connect when local data is needed
- the vendor app can continue receiving data

### Home Assistant only

Choose this when the collector should connect directly to Home Assistant.

- Home Assistant keeps a permanent collector connection
- normal cloud reporting stops
- a previously confirmed external endpoint is remembered when possible so a
  later verified switch can offer it for restoration

The implementation still records a connection strategy internally, but it is
not a separate user mode. Polling and inverter detection are configured on
their own screen.

### Changing the operating profile

Use **Configure → Collector connection and cloud** for normal switching. This
is a verified endpoint transaction, not just a saved preference:

1. Home Assistant shows the endpoint it will use and asks for confirmation.
2. The collector is reconfigured through its current trusted session.
3. Home Assistant accepts the change only after the same collector identity
   returns on the expected connection path.
4. If activation is interrupted after proof was saved, the options menu offers
   a recovery or load-only continuation instead of silently starting over.

This screen is also available when the collector is known but its inverter has
not been identified yet. Opening it does not change the connection or enable
inverter controls. A confirmed local-only ESP collector instead offers its
Home Assistant endpoint settings, without vendor-cloud modes.

Advanced endpoint actions and services exist for recovery and developer use,
but they are not a second operating-profile selector. Polling and inverter
detection remain on their own screen.

> The older writable **Collector Operation Mode** is retired. The similarly
> named sensor is now a read-only operating-profile view and reports a custom
> configuration when the saved architecture does not safely match either
> normal profile.

### When the collector does not call back

If you use **Cloud + Home Assistant** and the collector never appears after a
connection request, the diagnostics report a clear reason:

- **callback timeout** — Home Assistant could not confirm an identified collector
  connection in time. A TCP connection can arrive without identifying data;
  that alone does not prove the collector protocol or identity. Check the network
  path, the server the collector points at, and any firewall in between. If TCP
  already reaches Home Assistant, keep the entry and use **Reconfigure** for the
  [guided identity repair](SETUP_AND_DISCOVERY.md#repairing-an-older-unidentified-entry).
- **identity mismatch** — HA received a new, different collector identity.
  Verify the target IP and PN before retrying. An unrelated connection from a
  collector already assigned to a different entry on the same listener is not
  proof that the target answered.
- **already bound to another entry** — find the existing entry with that PN
  and check its connection settings. Do not delete it to force a new pairing.

<p align="center"><img src="../images/settings.png" alt="EyeBond Local configuration menu" width="480"></p>

## Control mode is a different setting

- **Collector connection and cloud** decides whether the collector normally
  uses its cloud service or connects directly to Home Assistant.
- **Polling and inverter detection → Control mode** decides which inverter
  settings Home Assistant can change.

Choose **Read only** for monitoring. **Auto** shows tested controls on a
confident match and learned controls you explicitly enabled. **Full control**
may also expose untested settings. None of these choices changes the
collector's destination. See [control mode](RUNTIME_AND_INVERTER.md#control-mode)
for write confirmation and model-specific limits.

## Everyday collector actions

The collector device can expose a few practical actions.

### Change collector Wi-Fi

Use this when the collector must join a different SSID or when you are moving it to another router or access point.

The integration scans nearby networks only when you explicitly refresh the Wi-Fi list.
Normal polling reads the current SSID and signal strength without requesting
another network scan.

- enter the new SSID and password
- apply the new settings
- expect the collector to reconnect, sometimes on a new IP address

Keep the existing entry after a Wi-Fi change. The collector identity, not its
old IP address, is the durable device key. Wait for reconnect and reload the
entry; use discovery only if the new route is not observed automatically.

<p align="center"><img src="../images/collector-wifi-settings.png" alt="Change collector Wi-Fi dialog" width="480"></p>

### Restart collector

Use this after changing collector networking, or when the collector stopped responding and you want a quick reconnect without power-cycling hardware.

The action is available only when the collector's current connection has a
negotiated local management channel. Home Assistant sends the restart through
that exact active connection. Setup and connection-recovery flows additionally
wait for the collector to disconnect and reconnect with the same identity before
accepting the operation as a successful recovery.

If the restart button is unavailable, the current session has not negotiated a
management adapter that can safely send the command. This is a capability
decision for the live session, not a guess based on the collector model.

### Change inverter UART speed

This option appears only when the collector exposes UART management. It changes
the collector-to-inverter baud rate; it does not change the Home Assistant TCP
listener or Wi-Fi settings.

- Use **Refresh UART status** to read the current setting.
- Use **Save once** only when you know the inverter's required baud rate.
- PI30/Voltronic devices commonly use `2400`; SMG/Modbus devices commonly use
  `9600`, but the exact inverter documentation is authoritative.
- A wrong speed can leave the collector online while all inverter entities
  become unavailable. Return to this screen and restore the previous speed.

For a **factory collector**, open **Configure → Change inverter UART speed**.
The collector must already be bound to this entry and use framed EyeBond
management. The inverter does not need to be identified yet. AT-only sessions
do not offer this action.

1. Note the current speed. If it cannot be read, use **Refresh UART status**.
   The integration does not use a cached value to authorize a change.
2. In Auto or Full control mode, choose the required speed, select **Save once**
   and confirm. Read-only mode does not allow speed changes.
3. Check the inverter readings. The integration sends one speed change
   (FC3 parameter 34) and checks the collector's reply by reading the speed
   back (FC2 parameter 34). It does not restart the collector. If the change
   cannot be confirmed, refresh the status before doing anything else.

Readback confirms the **current** speed, not whether the collector will retain
it after a restart. Leave restoration off and check the speed after the next
normal **collector** restart (not a Home Assistant restart). If the setting
sticks, no other action is needed. For the
[MANYI 8 kW / 48 V in #121](https://github.com/groove-max/ha-eybond-local/issues/121),
the owner reported replies at `9600` and silence at `2400`.

If the speed reverts, select **Save and restore this speed on reconnect** and
confirm the known working speed. This is **off by default**. Enabling it at
the speed just read from the collector does not send a write.

- On a new connection HA first verifies the same collector PN and reads the
  live speed. It writes only if the speed is recognized and different, then
  reads it back. There is no speed scan or forced restart.
- HA skips writes in read-only mode, during protected operations or if the
  read fails. The reconnect-only option attempts at most one correction per
  connection, with at least 60 seconds between automatic writes while running.
- To disable it, select **Stop restoring (leave current speed unchanged)**.
  This only removes the preference and also works while the collector is
  offline. Disable it before using **Save once** again.

**If the speed changes without a disconnect** (development builds on `main`,
not RC3), select **Restore on reconnect and during polling** instead. Existing
reconnect-only settings do not enable this. Use a speed you have already
verified with the inverter. For example, the MANYI 8 kW in #121 answered
EyeBond 099E / VPHB at 9600 baud; that is not a default for all 099E models.

1. A normal collector status update must actually report a different speed.
   HA checks it again on the same connection. A timeout, an old reading or
   an inverter going unavailable is not enough to change the speed.
2. HA writes only when both readings agree and verifies the result. There
   is no extra periodic query. The check depends on the collector metadata
   refresh interval, not every inverter poll.
3. This option allows two automatic attempts in a rolling 15-minute window
   while HA runs, at least 60 seconds apart. Reconnects and entry reloads
   share the limit. Even an unconfirmed write counts. If a third correction
   is needed, HA leaves the speed alone, disables both kinds of automatic
   restoration for this entry and shows a notification.

Check whether another client or the collector itself is changing the speed.
After resolving the conflict, return to **Change inverter UART speed** and
enable the desired option again. Restarting HA does not re-enable it.

ESP EyeBond Collector exposes this action when its platform supports runtime
UART changes. BK72xx/LibreTiny builds require changing `baud_rate:` in the
ESPHome YAML and reflashing instead; the options screen reports that limitation.

### Capture collector traffic

This is a support tool. Most users do not need it for normal operation.

Use it only when a developer asks you to collect extra evidence. Open
**Configure → Expand device support → Capture collector cloud traffic**. Duration,
start/stop, live status, and the saved result are owned by this one flow; the
old proxy buttons and duration entity on the collector device are removed.

A new capture can start only while the collector uses the **Cloud + Home
Assistant** profile. If a capture was already started, its stop or recovery
action remains available until the original collector connection is restored.

For the full user guide, see [Collector Proxy Capture](PROXY_CAPTURE.md).

### Run diagnostic commands (advanced)

This is a developer-directed tool for adding or debugging support for a specific model. Most users never need it. It is available under **Configure → Diagnostics and service tools → Run diagnostic commands**, and the same tool is available as the `eybond_local.run_diagnostic_commands` action under *Developer Tools → Actions*.

It runs a small scenario of `read` / `write` / `write_bit` / `ascii` commands directly against the inverter over the existing collector connection, and returns the raw result plus a redacted file you can share with a developer. It does **not** change the integration's saved settings, and runs one scenario per device at a time. See [Diagnostic Commands](DIAGNOSTIC_COMMANDS.md) for the complete safety and result-download guide.

> Register writes, ASCII commands and raw payloads can change device settings.
> On main after RC2, [`reconnect_tcp`](DIAGNOSTIC_COMMANDS.md#testing-a-new-tcp-session)
> can interrupt this collector's connection without rebooting it. Both require
> explicit confirmation (`confirm_write`). Only run a scenario supplied for your device.

## Virtual bridge collectors

EyeBond Local also works with the community **[ESP EyeBond Collector](https://github.com/groove-max/esp-eybond-collector)** firmware.

This is useful when your inverter has no factory collector. The ESP bridge connects to the inverter and presents itself to Home Assistant like a collector.

When a bridge is detected:

- It is shown as **ESP EyeBond Collector**.
- Cloud-only actions are hidden because the bridge does not talk to a vendor cloud.
- Collector mode is Home Assistant only.
- **Home Assistant connection address** changes the host and port saved in the
  bridge. Home Assistant applies the address and accepts it only after the same
  collector reconnects.
- If the connected bridge reports its current server address, that address is
  prefilled as an editable suggestion. It is not treated as verification: the
  normal reconnect check still runs before a changed address is saved.
- A callback discovery redirect is not a permanent user mode for this firmware:
  the bridge saves the received Home Assistant address and subsequently connects
  to it on its own.
- Local actions still work: diagnostics, connection settings, Wi-Fi, and UART.

If the integration does not recognize the bridge, update the bridge firmware first.

## When you need advanced networking

If Home Assistant and the collector are on the same LAN, you usually do not need any advanced networking options.

If the collector is remote, behind another router, or must call back through VPN or port forwarding, read the [Remote / NAT Setup Guide](REMOTE_SETUP.md).

For driver detection, Fast versus Full protocol checks, polling, controls, and
disabled entities, see [Runtime Detection and Entities](RUNTIME_AND_INVERTER.md).

## Need help?

If something still does not look right:

1. Open the integration's **Configure** menu.
2. Create a **Support Archive**.
3. Attach the ZIP to a GitHub issue.

That usually gives enough information to understand whether the problem is setup, networking, or model compatibility.
