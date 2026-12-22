# Remote / NAT Setup Guide

Most users do not need this page.

Use remote setup only when the collector is not on the same local network as Home Assistant, for example through VPN, another router, or port forwarding.

For the normal local flow, start with [Setup and Discovery](SETUP_AND_DISCOVERY.md).

For a normal home network:

- use auto-discovery;
- keep Home Assistant and the collector on the same subnet;
- leave advanced callback fields empty.

The bounded local fallback probes one `/24`; it does not enumerate every host
in a `/16`. Broadcast discovery can still cover a larger subnet when the
network permits it. For another subnet, add known collector IPs to a scan or
enter an address manually as described below.

## Routed subnet: add known addresses to the normal search

If both directions are already reachable through your router or VPN:

1. Run a scan, then choose **Device not found? Advanced setup**.
2. Choose **Add known collector IPs to scan**.
3. Enter the collector IPv4 address (or up to eight addresses separated by commas).
4. Submit and select the collector from the resulting list.

This supplements local discovery with direct UDP requests to the entered
addresses. It does not forward broadcast between subnets or change router
settings. The list is retained only for this setup flow, including **Scan again**.
No Python edit is required.

A routed subnet and NAT are not the same thing. If the collector cannot use
Home Assistant's selected local address/port for its return connection, use
manual setup with **Advertised callback IP/TCP port** instead. The UDP target,
Home Assistant's local listener, and the callback destination can all differ.

An acknowledgement such as `rsp>server=1;` proves that the collector answered
the UDP request, not that its TCP callback or inverter telemetry works. Setup
still verifies collector identity and recovery separately. A router's observed
source IP is not used as a replacement collector address or as its identity.

## The collector already connects through a gateway

Use this path when the collector **already reaches EyeBond Local on its own**.
For example, a gateway might forward a compatible collector TCP stream to
Home Assistant. The collector can still have the manufacturer's server saved.
NAT by itself does not create this route. Home Assistant does not configure the
gateway, and accepting this connection does not forward data to the cloud.

**New collector**

1. Look in **Settings → Devices & Services** for the discovered collector.
   Match its PN to the label on the device. If you have already run a scan,
   select the matching incoming connection and, when asked for a route, choose
   **Collector connects on its own (no UDP request)**. A scan itself can send
   UDP discovery packets; use background discovery to avoid that scan.
2. Confirm the brief interruption only when the collector can be restarted.
   Home Assistant asks the collector to restart, leaves its server address
   unchanged and waits for a new connection from the same collector.
3. Complete setup and check for fresh inverter readings. The saved local port
   is the one that received the verified connection, not the public port.

**Existing Cloud + Home Assistant entry**

While the collector is connected, open **Configure → Collector connection
and cloud**. Choose **Check incoming connection without changing the server
address** and confirm the restart. This check requires a live session. It
does not send a UDP request to obtain one. If verification fails, the previous
profile stays selected; normal callback requests may resume under that profile.

After a successful check, Home Assistant waits for the collector after a
disconnect or HA restart. It does not request a callback or rewrite the
collector's server address. If it stays offline, check the forwarding rule
and the **local** listener port. Do not enter the gateway's source IP as
the collector address just because it appears in the log.

**Retrying a switch after HA wrote the collector address**

This is different from the gateway check above. If the collector is already
pointed at HA but did not confirm a software restart, an
[optional separate collector restart](SETUP_AND_DISCOVERY.md#if-the-collector-does-not-confirm-a-restart)
may be available. Behind NAT, keep the **collector-facing** address and
forwarded port. HA checks the incoming connection on its **local** port.
Do not use this option to assume that an external redirect is a saved HA
address.

## When to use remote setup

Use these fields only if at least one is true:

- the collector is at another site;
- Home Assistant and the collector are connected through VPN;
- auto-discovery cannot cross your router;
- the collector must connect back to Home Assistant through a public IP, DDNS name, or forwarded port;
- you already know the collector IP and need manual setup.

If you are not sure, do not change these fields. Try normal scan first.

## What the fields mean

| Field | Plain meaning | Normal local setup |
|---|---|---|
| **Local listener IP** | The Home Assistant address that should wait for the collector connection. | Home Assistant LAN IP |
| **Collector IP** | The collector address when you already know it. | Empty or collector LAN IP |
| **Local TCP port** | The local Home Assistant port used for the collector connection. | Usually keep default |
| **Advertised callback IP** | The address the collector should use to reach Home Assistant when local address is not enough. | Empty |
| **Advertised callback TCP port** | The external or VPN port the collector should use. | Empty |
| **UDP discovery port** | The discovery port used to wake/probe the collector. | Usually keep default |
| **Discovery target** | Where Home Assistant sends the discovery/probe packet. | Local broadcast or collector IP |

The most common mistake is filling **Advertised callback IP** for a normal local setup. Leave it empty unless the collector really needs a different address to reach Home Assistant.

## Recommended setups

### Same LAN

Use this when Home Assistant and the collector are at the same location.

- Prefer auto-discovery.
- In manual setup, enter the collector IP only if you know it.
- Leave **Advertised callback IP** empty.
- Leave **Advertised callback TCP port** empty.

### VPN

Use this when both sides can reach each other through private VPN addresses.

- **Local listener IP**: Home Assistant VPN IP, if Home Assistant listens on that interface.
- **Collector IP**: collector VPN IP.
- **Discovery target**: usually the collector VPN IP.
- **Advertised callback IP**: leave empty if the collector can reach the local listener IP directly; otherwise use the Home Assistant VPN IP.
- **Advertised callback TCP port**: leave empty unless your VPN or router changes the port.

VPN is usually safer and more reliable than public port forwarding.

### Public IP or DDNS with port forwarding

This callback example requires a route **in both directions**, including a
reachable UDP target at the collector site. A public IP shared by several
collectors is not sufficient. If only incoming TCP works, see the gateway
setup above.

Example:

- Home Assistant local IP: `192.168.1.50`
- Router forwards public `203.0.113.10:18899` to
  `192.168.1.50:8899`
- Remote collector IP: `198.51.100.44`

Then use:

- **Local listener IP**: `192.168.1.50`
- **Collector IP**: `198.51.100.44`
- **Discovery target**: `198.51.100.44`
- **Advertised callback IP**: `203.0.113.10`
- **Advertised callback TCP port**: `18899`

Your router/firewall must allow the collector to connect back to Home Assistant.
Use a callback port accepted by the collector firmware; `8899` and `18899` are
common EyeBond choices, while some variants use `502`. An arbitrary external
port may be rejected even when the router forwards it correctly.

## Step by step

1. Open **Settings → Devices & Services → EyeBond Local**.
2. Try normal scan first if the collector is local.
3. For a direct routed search, use **Add known collector IPs to scan** above.
   For different callback addresses/ports or finer settings, choose **Enter address manually**.
4. Enter **Local listener IP**.
5. Enter **Collector IP** if you know it.
6. Open **Advanced connection settings**.
7. Fill **Advertised callback IP** and **Advertised callback TCP port** only for VPN/NAT/port-forwarding cases.
8. Choose **Ask the collector to connect when needed** to request a callback.
   This uses **Collector IP** as the exact UDP target. For incoming-only
   connections select the collector by PN as described above. A manual form
   without a selected identity cannot pick a collector just because there is
   only one open connection.
9. Confirm the check and wait. Home Assistant accepts the route only after the
   expected collector identity reconnects through this attempt.
10. If setup stays partial, create a Support Archive.

## Troubleshooting

### After moving from a remote network to the same LAN

Check the **existing entry**, even if a new scan finds the collector. Compare
the HA listener address with the current LAN address. The advertised TCP
address and port must reach HA from the collector (normally TCP 8899). The
discovery destination and UDP port must reach the collector from HA (normally
UDP 58899). A router's external UDP port may differ from the local port.
Remove obsolete overrides only if the route has actually changed.

A successful scan does not confirm that the saved callback route works.
Verify the PN and a fresh inverter reading before changing anything else.

### The collector is not found

Check:

- the collector IP is correct;
- Home Assistant can reach that network;
- VPN is connected, if you use VPN;
- the router/firewall is not blocking the probe.

### The collector is found, but never connects back

Check:

- **Advertised callback IP** is reachable from the collector side;
- **Advertised callback TCP port** matches your forwarding/VPN setup;
- your router forwards the connection to the Home Assistant host;
- Home Assistant is listening on the selected local IP.

### Local setup stopped working after changing advanced fields

Return to the safe local configuration:

- clear **Advertised callback IP**;
- clear **Advertised callback TCP port**;
- restore **Discovery target** to normal local discovery;
- make sure **Local listener IP** is the Home Assistant LAN IP.

## Safe default

If you are not sure whether you need remote setup, you probably do not.

Use the normal setup wizard and keep the collector on the same network as Home Assistant.
