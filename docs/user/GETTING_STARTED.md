# Connect your inverter to Home Assistant

[Українська](GETTING_STARTED.uk.md)

[Install EyeBond Local](INSTALLATION.md). If you are updating a working system, [check the existing entry](INSTALLATION.md#upgrade) instead of running a second setup.

Three separate checks matter: **the collector is reachable**, **HA verifies its identifier (PN)**, then **the inverter returns readings**. The collector can be online while the inverter is not.

## Find and add the collector

1. Open **Settings → Devices & Services → Add Integration → EyeBond Local**.
2. If the collector already uses your network, choose **Yes, the collector is already on my network**. Otherwise, use the vendor app first, or choose the Bluetooth Wi-Fi setup if supported. HA needs a nearby Bluetooth adapter or an active ESPHome Bluetooth Proxy. After provisioning, continue with the network scan.
3. Choose the HA interface that can reach the collector. Scan and match the PN, especially if you have several loggers. Confirm the address or a collector restart only if the wizard requests it and a brief interruption is acceptable.
4. Finish setup with automatic polling. The collector appears first. Leave the driver on **Auto** unless your model requires an explicit selection.

[![RC2 scan result: one collector ready to set up, identified by its PN and address](../images/rc2-results-en.png)](../images/rc2-results-en.png)

*RC2 example with a simulated collector.* Match the PN to your own logger. The inverter model may only appear after setup. [See how the two devices appear in HA](INTERFACE_SCREENSHOTS.md#devices).

On success, open the **inverter** device, not just the collector. Check that a live value such as input voltage agrees with the display and keeps updating. You do not need to run learning, switch modes or enable writes to test readings.

## If the scan finds nothing

Check the chosen interface and collector Wi-Fi. Broadcasts usually do not
cross routers. For another subnet, choose **Device not found? Advanced setup**
and then **Add known collector IPs to scan** or **Enter address manually**.
The HA callback address must be reachable **from the collector**, not just
from your browser.

UDP discovery normally uses port 58899; the collector then opens a TCP callback
to HA's listener, normally 8899. A successful UDP response alone does not prove
the TCP return path or identity handshake. Do not expose ports to the Internet
just to make a local scan work; use a VPN for remote setups where practical.

Already configured, but only a scan brings readings back?
[Check the saved discovery port](TROUBLESHOOTING.md#scan-only).

[Detailed discovery](SETUP_AND_DISCOVERY.md) · [Routed / NAT networks](REMOTE_SETUP.md)

## If only the collector appears

Open **Configure → Polling and inverter detection** and check the detection status and **Poll Context**. Full scan compares compatible automatic drivers over the existing connection. It does not test every transport or select a manual map. See [which profile to choose](COMPATIBILITY.md#maps). If the casing says something different from the protocol, **Configure → Inverter display** changes the displayed brand/model only, not the selected driver or entity IDs.

## Check readings before controls

Compare battery voltage, PV and load with the inverter display. Leave automatic
polling enabled initially. A stale or unavailable reading needs diagnosis,
not a faster polling interval.

The driver determines how HA reads the inverter. **Sensor refresh mode**
sets how often it does so. **Control mode** separately determines what
you can change:

- **Read only:** no local writes.
- **Auto:** tested controls for a confident match, plus any learned controls
  you explicitly enabled for this device.
- **Full control:** may also show untested settings. Visibility does not
  guarantee that the inverter accepts a command.

Change only values you understand and verify the inverter's read-back. If a
setting is missing, [learning](LEARNING.md) may help; you do not need to enable
every entity or run learning on a working installation.

## Choose a connection mode deliberately

**Cloud + Home Assistant** keeps the vendor endpoint and adds a local connection
on compatible collectors. **Home Assistant only** explicitly changes the
collector endpoint and stops vendor-cloud access. Review the restoration option
before switching. Cloud Bridge is separate 0.4 development, not the same mode.

Normal local monitoring needs no cloud password. Optional cloud analysis and
learning ask for credentials separately. See [collector management](COLLECTOR_MANAGEMENT.md).

## Next steps

- [Troubleshooting](TROUBLESHOOTING.md)
- [Runtime sensors and control modes](RUNTIME_AND_INVERTER.md)
- [Optional dashboard card](https://github.com/groove-max/ha-eybond-local-card)
- [Getting useful support](HELP.md)
