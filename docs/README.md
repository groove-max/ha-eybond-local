# Documentation

All EyeBond Local documentation is publicly readable, but it serves two
different audiences. Use the first section for installation and day-to-day
operation. The maintainer references describe implementation boundaries and
release work; they are not required to use the integration.

## User guides

Start with the [online English](https://groove-max.github.io/ha-eybond-local/en/)
or [Ukrainian](https://groove-max.github.io/ha-eybond-local/uk/) guide. The site
publishes only selected user documentation; maintenance references remain here.

**Already using RC1?** [RC2 upgrade checklist](user/INSTALLATION.md#upgrade) ·
[Перехід із RC1 на RC2](user/INSTALLATION.uk.md#upgrade). If readings have
stopped, [identify the failed connection](user/TROUBLESHOOTING.md) before
changing the profile or removing the entry.

### Essential guides / Основні посібники

- Install and update: [English](user/INSTALLATION.md) · [Українська](user/INSTALLATION.uk.md)
- First connection: [English](user/GETTING_STARTED.md) · [Українська](user/GETTING_STARTED.uk.md)
- Compatibility: [English](user/COMPATIBILITY.md) · [Українська](user/COMPATIBILITY.uk.md)
- Shadow Learning: [English](user/LEARNING.md) · [Українська](user/LEARNING.uk.md)
- Troubleshooting: [English](user/TROUBLESHOOTING.md) · [Українська](user/TROUBLESHOOTING.uk.md)
- Getting help: [English](user/HELP.md) · [Українська](user/HELP.uk.md)

### Detailed references (English)

- [Main README](../README.md) — installation, setup, connection settings, troubleshooting, and support flow
- [Known cloud telemetry issue](../README.md#known-cloud-telemetry-issue) — cloud updates may pause while local readings continue; current status and useful support evidence
- [Testing the unreleased main branch](../README.md#testing-the-unreleased-main-branch) — manual installation of a maintainer-requested test build
- [Setup and Discovery](user/SETUP_AND_DISCOVERY.md) — collector-first setup, scan results, address confirmation, background discovery, and manual setup
- [Runtime Detection and Entities](user/RUNTIME_AND_INVERTER.md) — driver detection, Fast and Full protocol checks, polling, controls, and entity availability
- [Kevolt / Deye-Compatible Advanced Controls](user/KEVOLT_DEYE_CONTROLS.md) — opt-in testing, read-back behavior, and intentionally excluded operations for the experimental 8 kW control surface
- [Collector Management](user/COLLECTOR_MANAGEMENT.md) — cloud connection profiles, Wi-Fi, restart, UART, virtual bridges, and proxy-capture basics
- [Device Learning](user/DEVICE_LEARNING.md) — read-only cloud evidence and active verification of extra sensors and controls
- [Diagnostic Commands](user/DIAGNOSTIC_COMMANDS.md) — advanced, developer-provided read/write scenarios and shareable results
- [Support Archive](user/SUPPORT_ARCHIVE.md) — what to attach when asking for hardware support
- [Collector Proxy Capture](user/PROXY_CAPTURE.md) — use this only when support asks for a temporary capture
- [Remote / NAT Setup Guide](user/REMOTE_SETUP.md) — only for collectors outside the normal Home Assistant network
- [Inverter Model Catalog](generated/INVERTER_MODEL_CATALOG.generated.md) — supported and partially supported inverter models
- [Interface Screenshot Guide](user/INTERFACE_SCREENSHOTS.md) · [Українська](user/INTERFACE_SCREENSHOTS.uk.md) — RC2 setup, devices, dashboard and controls; earlier examples are archived in the English guide
- [ESP EyeBond Collector](https://github.com/groove-max/esp-eybond-collector) — community firmware bridge for inverters without a factory collector (detected and supported automatically; see [Collector Management](user/COLLECTOR_MANAGEMENT.md#virtual-bridge-collectors))

Ukrainian readers can also use the [Ukrainian README](../README.uk.md).

## Documentation policy

Committed documentation describes the product. It does not describe one
installation. Do not put a site name, a household, a person's deployment, a
LAN or Tailscale address, a collector serial or PN, or a dated incident from
one unit into `docs/`, `README`, `CONTRIBUTING`, or architecture notes. State
what any collector of that class can do. Installation-specific evidence
belongs in local notes that are not part of the published tree.

## Contributing and maintenance

If you are extending or maintaining the project, use [../CONTRIBUTING.md](../CONTRIBUTING.md).

- [Adding Drivers](maintainer/ADDING_DRIVERS.md) — driver structure, registration, tests, and documentation updates
- [FGI-S5000 / 5KU register coverage](maintainer/FGI_5KU.md) — address index, hardware readbacks, detection boundaries and tested settings
- [LVYUAN Evidence](maintainer/LVYUAN_EVIDENCE.md) — what a passive capture proves, infers and cannot establish for the TY-SIC-6.5KBE-W1 pack
- [Xindun 094B Evidence](maintainer/XINDUN_094B.md) — vendor map, observed address space and read-only subset for the Xindun LS-T pack
- [Short-ASCII MIXED socket](maintainer/SHORT_ASCII_MIXED_SOCKET.md) — EyeBond and AABB overlap, claim ownership, and when a mixed frame closes the session
- [Validation](maintainer/VALIDATION.md) — focused tests, quality gate, and Home Assistant compatibility lanes
- [Releasing](maintainer/RELEASING.md) — maintainer-only release preparation and publication checklist
- [Issue Triage](maintainer/ISSUE_TRIAGE.md) — manual status labels, evidence requests, retest handling, and closing rules
- [Map audit](maintainer/MAP_AUDIT.md) — inventory saved XMLs, compare revisions and replay support captures against HA schemas offline
- [Reviewed Learning Recovery](maintainer/LEARNING_RECOVERY.md) — supervised recovery of old, fully reviewed original/retry histories
- [Graphify](maintainer/GRAPHIFY.md) — regenerating and querying the local architecture knowledge graph
- [Graphify Architecture Audit](maintainer/GRAPHIFY_ARCHITECTURE_AUDIT.md) — findings and follow-up work from the current graph snapshot

## Architecture and design references

- [SMG Protocol Maps](architecture/SMG_PROTOCOL_MAPS.md) — evidence, independent protocol branches, generic controls, and model-specific overrides.
- [SRNE Map Boundaries](architecture/SRNE_MODBUS.md) — common read-only telemetry and SMX-II map differences.
- [Sumry/GES 0x7530 Qualification](architecture/SUMRY_GES_7530.md) — exact-match read-only binding for Anenji GES48120, nine-field subset, and remaining telemetry/control limits.
- [Collector Connection Architecture](architecture/CONNECTION_ARCHITECTURE.md) — maintainer reference for the connection axes, session/PN ownership, `callback_on_demand`, endpoint ownership rules, and what must not be reintroduced.
- [Callback Socket Storm](architecture/CALLBACK_SOCKET_STORM.md) — one collector dialing again without closing the previous session, and which sockets the listener resets.
- [Cloud Learning Architecture](architecture/CLOUD_LEARNING_ARCHITECTURE.md) — provider-neutral learning methods, typed API sources, trust boundaries, and read-only metadata evidence.
- [Typed Telemetry Migration](architecture/TYPED_TELEMETRY.md) — staged replacement of the broad runtime value mapping with a strict measurement contract.
