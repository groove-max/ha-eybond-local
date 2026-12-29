# EyeBond Local for Home Assistant

**Using SmartESS, SmartValue or DESSMonitor?** A compatible EyeBond Wi-Fi logger can send solar, battery and load readings directly to Home Assistant. No cloud account needed for local monitoring.

[Українська](README.uk.md) · [Documentation](https://groove-max.github.io/ha-eybond-local/en/) · [Compatibility](docs/user/COMPATIBILITY.md) · [Get help](docs/user/HELP.md)

[![Latest release](https://img.shields.io/github/v/release/groove-max/ha-eybond-local?label=latest)](https://github.com/groove-max/ha-eybond-local/releases/latest)
[![Validate](https://github.com/groove-max/ha-eybond-local/actions/workflows/validate.yml/badge.svg)](https://github.com/groove-max/ha-eybond-local/actions/workflows/validate.yml)
[![License: MPL 2.0](https://img.shields.io/badge/License-MPL_2.0-brightgreen.svg)](LICENSE)

<!-- ha-marketplace:exclude-start -->
[![Open EyeBond Local in Marketplace or HACS](https://my.home-assistant.io/badges/marketplace_repository.svg)](https://my.home-assistant.io/redirect/hacs_repository/?owner=groove-max&repository=ha-eybond-local&category=integration)
<!-- ha-marketplace:exclude-end -->

<a id="is-this-integration-for-my-inverter"></a>
<a id="what-it-does"></a>

[![SMG 6200 demo: 2.44 kW of solar power supplies the home and charges the battery at 76%](docs/images/rc2-dashboard-en.png)](docs/images/rc2-dashboard-en.png)

*Demo data, not a default dashboard.* Standard Home Assistant entities on the left, the optional [EyeBond Local Card](https://github.com/groove-max/ha-eybond-local-card) on the right. [See setup, devices and controls](docs/user/INTERFACE_SCREENSHOTS.md).

You may already have the hardware: the *collector* can be a built-in Wi-Fi module or an external logger. [Check your inverter and collector](docs/user/COMPATIBILITY.md) before installing. The app name alone doesn't tell you whether local monitoring or controls will work.

| I want to… | Start here |
|---|---|
| Check my inverter or logger | [Compatibility](docs/user/COMPATIBILITY.md) · [Model catalog](docs/generated/INVERTER_MODEL_CATALOG.generated.md) |
| Install or update from RC1 | [Installation and upgrade checks](docs/user/INSTALLATION.md) |
| Add a collector, including one behind a router | [First connection](docs/user/GETTING_STARTED.md) · [Routed networks](docs/user/REMOTE_SETUP.md) |
| Find a missing reading or setting | [Sensors and controls](docs/user/RUNTIME_AND_INVERTER.md) · [Shadow Learning](docs/user/LEARNING.md) |
| Get readings back after a disconnect | [Troubleshooting](docs/user/TROUBLESHOOTING.md) |

<a id="setup"></a>
## Installation

**Already installed?** [Update in place and check RC1 automations](docs/user/INSTALLATION.md#upgrade). Keep your entry and skip the setup steps below.

<!-- ha-marketplace:exclude-start -->
Use **Settings → Marketplace** (HA 2026.11 or newer) or **HACS** on older versions. [Open EyeBond Local](https://my.home-assistant.io/redirect/hacs_repository/?owner=groove-max&repository=ha-eybond-local&category=integration), add it as a custom integration if prompted, then install it. [Other installation methods](docs/user/INSTALLATION.md).
<!-- ha-marketplace:exclude-end -->

After installation, restart HA if prompted. If setup does not open, go to **Settings → Devices & Services → Add Integration → EyeBond Local**.

Select the network that reaches the collector and scan. Add the identified collector, then let HA identify the inverter. Compare live PV, battery, load and grid readings with the display before enabling controls.

[Latest published version](https://github.com/groove-max/ha-eybond-local/releases/latest) · [Release notes](https://github.com/groove-max/ha-eybond-local/releases). An RC in the regular release channel is still a candidate, not the final 0.3.0.

### Testing the unreleased main branch

Use `main` only for a specific change. [Replace the whole component and verify its build](docs/user/INSTALLATION.md#testing-main); the displayed version alone may be shared by several commits.

## Should the vendor app keep working?

- **Cloud + Home Assistant:** the collector keeps its vendor destination. HA asks it to open a separate local connection. Some firmware cannot maintain both reliably.
- **Home Assistant only:** the collector connects directly to HA. Normal cloud reporting stops. Check the [switch and recovery procedure](docs/user/COLLECTOR_MANAGEMENT.md) before changing modes.
- **Local-only ESP collectors** already connect directly. They do not need a vendor endpoint.

**Cloud Bridge and continuous Bluetooth telemetry are not part of 0.3.** Bluetooth can help join Wi-Fi or inspect supported collectors. Normal monitoring uses the network.

## After setup

Leave automatic polling on initially. **Control mode** is separate: use **Read only** for monitoring or **Auto** for tested controls on a confident match and any controls you activated after learning. **Full control** can expose untested settings; it cannot add an unknown protocol or guarantee a write.

### Device learning

Missing a setting that works in the vendor app? Check the control mode and disabled entities on the inverter first. [Write Controls](docs/user/LEARNING.md) temporarily reroutes the collector to verify additional settings on supported devices. Read-only analysis gathers evidence without adding controls. Neither is required for normal operation.

## Troubleshooting

[Start with the symptom](docs/user/TROUBLESHOOTING.md). A working Wi-Fi connection, a verified collector identity and fresh inverter measurements are separate checks.

### Known cloud telemetry issue

If HA keeps updating but the app stops, [check the mode and compare timestamps](docs/user/TROUBLESHOOTING.md#cloud-updates-stop). Some collectors have intermittent cloud gaps. A mode switch or faster polling is not a general fix.

## Getting help

[Report a problem](docs/user/HELP.md) with the build, model, time zone and what still works. In RC2, **Configure → Diagnostics and service tools → Create support archive** uses saved data by default. Review the ZIP before sharing. Do not include passwords or repeat a power interruption for diagnostics.

## Companion projects

- [EyeBond Local Card](docs/user/INSTALLATION.md#card) — bundled since RC4. Add the card to your dashboard; no separate download is needed.
- [ESP EyeBond Collector](https://github.com/groove-max/esp-eybond-collector) — community collector firmware for supported wired inverters. It does not supply vendor-cloud features.
- [iSolar EyeBond USB Bridge](https://github.com/tac2sc/isolar-eybond-bridge-addon) - Home Assistant app that connects supported SRNE/EASUN inverters with USB interface to EyeBond Local by emulating an EyeBond TCP collector. Tested with EASUN iSolar SMX-II.

## Documentation

[Online documentation](https://groove-max.github.io/ha-eybond-local/en/) · [All repository guides](docs/README.md) · [Contributing](CONTRIBUTING.md)

## License

[MPL-2.0](LICENSE). Community project; not affiliated with EyeBond, the cloud apps or inverter manufacturers.
