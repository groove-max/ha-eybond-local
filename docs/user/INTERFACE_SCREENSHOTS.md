# EyeBond Local in Home Assistant

[Українська](INTERFACE_SCREENSHOTS.uk.md)

<a id="interface-screenshot-guide"></a>
These screenshots use **EyeBond Local 0.3.0-rc.2** in Home Assistant 2026.9.1.
The collector, SMG 6200 inverter, identifiers and readings are simulated. The number of
entities and available controls depend on your hardware and settings.
Select a screenshot to see it at full size.

## 1. Find the collector

[Install EyeBond Local](INSTALLATION.md), then add the integration. If the logger
already uses your network, choose the first option. Bluetooth here is for Wi-Fi
setup, not continuous monitoring.

[![Network setup: use the existing network, set up Wi-Fi via Bluetooth or enable background discovery](../images/rc2-network-en.png)](../images/rc2-network-en.png)

Look for **Ready to set up** and check the PN against your logger before you
submit. This step identifies the collector, not the inverter model.

[![A single simulated collector ready to set up](../images/rc2-results-en.png)](../images/rc2-results-en.png)

<a id="devices"></a>
## 2. Open the inverter

Expand the entry. The **collector** reports the connection. Open **SMG 6200**
for the inverter readings. If only the collector appears, [check the first connection](GETTING_STARTED.md#if-only-the-collector-appears).

[![Expanded entry with a Wi-Fi collector and a separate SMG 6200 inverter](../images/rc2-devices-en.png)](../images/rc2-devices-en.png)

## 3. Check power and energy

In this example, the panels produce **2,440 W**. The home uses **1,376 W** and
the battery receives **1,064 W**. The daily figures in kWh are energy totals,
not instantaneous power.

[![Standard entities beside an optional power flow card showing solar powering the load and charging the battery](../images/rc2-dashboard-en.png)](../images/rc2-dashboard-en.png)

This is a dashboard example, not an automatically created view. The left side
uses a standard Entities card with custom labels. The right side uses the
optional [EyeBond Local Card](https://github.com/groove-max/ha-eybond-local-card)
v0.3.0 with charts off. Select the inverter device, not the collector.

## 4. Find settings and controls

The gear icon (**Configure**) next to the collector opens the integration settings. Check the
build here when reporting a problem. You don't need to change the cloud
destination or start learning to check readings.

[![RC2 configuration menu showing the build, connection, polling and diagnostics](../images/rc2-options-en.png)](../images/rc2-options-en.png)

Inverter controls are separate entities. Here an Entities card groups five
of them under custom labels. These are **examples, not recommended settings**.
If you only need monitoring, use **Read only**. For missing settings, check
[control mode and disabled entities](TROUBLESHOOTING.md#missing-settings-or-changes-that-revert).

[![Example controls for output and charging priorities, current limits and buzzer](../images/rc2-controls-en.png)](../images/rc2-controls-en.png)

## Earlier versions

The following images are kept for older support threads. They are not the RC2
setup sequence. For example, the old device overview showed an earlier build:

[Archived device overview (0.2.0-beta.2)](../images/device-overview.png)

## Setup flow examples

These earlier beta screens show the same broad setup stages used today: start
the integration, review an identified collector, and confirm the proposed
device. Current setup adds the collector first and lets runtime detection
identify the inverter afterward, so the confirmation screen no longer needs to
contain a fully detected inverter.

<p align="center"><img src="../images/setup-01-welcome.png" alt="Earlier EyeBond Local setup welcome screen" width="720"></p>

<p align="center"><img src="../images/setup-03-detected-devices.png" alt="Earlier setup result with an identified collector and inverter" width="720"></p>

<p align="center"><img src="../images/setup-04-confirm.png" alt="Earlier setup confirmation screen" width="720"></p>

The repository also retains `setup-06-detected-devices.png` and
`setup-07-confirm.png` because those stable paths may be used by existing issue
reports and external links. They are exact copies of the two corresponding
screens above, not additional setup stages.

## Settings and proxy controls

### Earlier network setup screens

These screens were previously embedded in the README. They illustrate network
selection, Bluetooth provisioning and manual connection fields; follow the
current [setup guide](SETUP_AND_DISCOVERY.md) for the exact sequence.

![Collector network setup choice](../images/setup-02-collector-network.png)

![Earlier Bluetooth Wi-Fi provisioning](../images/setup-03-bluetooth-wifi.png)

![Earlier local discovery progress](../images/setup-02-scanning.png)

![Earlier advanced interface selection](../images/setup-04-scan-interface.png)

![Earlier scan progress with selected interface](../images/setup-05-scanning.png)

![Manual callback and collector connection settings](../images/setup-manual.png)

### Runtime and capture screens

The following screens show capabilities that remain supported, although their
navigation changed:

- polling, control, and connection choices are now separated so changing how
  often the inverter is read cannot silently change the collector endpoint;
- the old writable **Collector Operation Mode** was replaced by the verified
  **Collector connection and cloud** flow;
- proxy duration, start/stop, recovery, status, and download are now owned by
  one **Expand device support → Capture collector cloud traffic** flow instead of
  separate device entities.

<p align="center"><img src="../images/runtime-settings.png" alt="Earlier combined runtime settings screen" width="720"></p>

<p align="center"><img src="../images/proxy-capture-settings.png" alt="Earlier collector device-card proxy controls" width="480"></p>

These images are still useful when reading an older support report or comparing
the previous and current interaction model. They should not be used as the
current click-by-click procedure; see [Collector Management](COLLECTOR_MANAGEMENT.md)
and [Collector Proxy Capture](PROXY_CAPTURE.md) for that.

## Inverter entity examples

The exact entity list depends on the detected inverter driver, firmware,
available measurements, and control mode. These two real examples therefore
show different sets and operating conditions; neither is a mandatory checklist
for every inverter.

<p align="center"><img src="../images/inverter-sensors.png" alt="Example inverter entity list with PV production and power-flow sensors" width="320"></p>

<p align="center"><img src="../images/sensors.png" alt="Example inverter entity list while running from battery" width="320"></p>
