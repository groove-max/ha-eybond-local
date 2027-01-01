# Changelog

All notable changes to this project are documented in this file.

The format is inspired by Keep a Changelog, with one practical rule for this repository:
the GitHub release body should be rendered from the matching version section here.

## [Unreleased]

### Added

- Show **System Running Time** in hours on the manual EyeBond 099E / VPHB
  profile (#121). The inverter reports tenths of an hour in its regular
  status reply. No extra polling or writes are needed.
- Preview PV2, equalization, LED codes, factory settings, configured limits
  and supported charge currents in explicit PI30 diagnostic reads and
  shareable JSON. These previews do not enable controls or extra polling.

- Expose SRNE grid and inverter-inductor currents from the existing read
  block. Neither is a signed measurement of grid power.
- Use the F2-09 and F2-10 current ranges for the Anenji ANJ-11KW-48V-WIFI-P.
  When the inverter rejects a limit, explain its relationship to the other
  limit and show the other value if fresh. Never adjust it automatically.
- Show separate readings for both outputs of the Sandisolar SD 11KP48V
  WIFI and for output 1 of the Anenji 11 kW variants 0x8000 and 0x8401.
  Total power still comes from the inverter, not the sum of sequential polls.
- Show active output and charging priorities and secondary schedules on
  these models and the Anenji HHS 11 kW. Add output 1 low-voltage readback
  on the three Protocol 4 variants. On supported SMG Protocol 11 maps,
  expose PV temperature and SOC protection thresholds as diagnostics.
  The 0x7801 and 0x7803 variants also show the discharge current limit.
  Include the separate output 2 permission read in support packages for
  0x7801, 0x7803 and 0x7903. No new settings are written.
- Read grid apparent and reactive power and PV charger battery voltage
  on numeric MUST PV1800 models. On MUST PV3300, read output apparent
  power, DC heatsink temperature and the hour and minute parts of the PV
  runtime counter. PV3300 also reports the grid relay state. Read the
  inverter power rating once per connection on both variants. Unsupported
  readings do not block the main telemetry.
- On MUST PV3900, look for a second MPPT (#125). Once seen, show both
  charger powers plus PV2 voltage and charger current. Combined PV power,
  estimated energy and flows require both readings from the same poll.
  The inverter's own energy counter and recorded history are unchanged.
- Read eight optional lifetime energy counters on numeric MUST PV1800
  models. Verify readings against the inverter before adding the counters to
  the Energy dashboard.
- Offer **Change inverter UART speed** for bound factory collectors with
  framed management (#121), even before inverter identification. The change
  requires confirmation and a matching readback. Optionally restore the
  selected speed on reconnect or also during polling if the same collector
  changes speed without disconnecting. Live monitoring rechecks the speed
  before writing and disables restoration with a notification if a third
  attempt is needed within 15 minutes. Both options are off by default;
  no speed scan or restart is performed.
- Experimental PV1 and PV2 voltage, power and a separate same-cycle sum for
  the AGH-10.2KW-PLUS reporting VMII-NXPW5KW / 79.04 (#120). The PI30 MAX
  driver uses two supplementary read-only Modbus requests on the observed
  EyeBond route. Existing PV Power, energy statistics and controls are unchanged.
- Keep the latest backward seconds jump within one minute on SMG clocks
  (#116). The passive support archive includes the three clock samples and
  whether each was read together or separately. No extra polling or clock
  adjustment is involved.
- Add separate output readings to the existing 4.2 kW W-Pro profile
  (Protocol 11, model 30723) reported as Anenji ANJ-4.2KW-24V-W-Pro
  (#113). Nine new sensors and the OP1 cutoff readback are enabled by
  default. OP2 overload warning remains an optional diagnostic.
  The original totals and existing controls are unchanged.
- Add **OP2 Output Enabled** (LCD program 43) for that W-Pro profile only.
  The switch requires Full Control and is disabled by default. Both states
  were verified by reading register 354 (#113). A SmartESS capture (#60)
  identifies the command, but physical write acceptance is unverified.
- Add an opt-in **OP1 Off-Grid Battery Low Voltage** number (W-Pro, LCD 31,
  #113). It requires User or LiB voltage mode, valid readbacks and a value
  above program 29, below program 12 and no higher than 27 V. It cannot set SOC.
- Add opt-in **Sync Inverter Clock** to ANENJI Protocol 4 model 0x8401
  (#116). A press uses HA local time; it does not enable scheduled or DST
  writes. Check inverter timers before synchronizing. Both new controls
  require Full Control and explicit entity activation. Hardware write
  acceptance is unverified.
- Add an experimental manual GOOTU GT-H4865M27P9PL (B5C3) profile with
  21 default readings and 12 optional diagnostics (#18). PV1 power uses
  voltage and current from the same reply because register 0x0098 may
  include battery discharge. BMS readings require a normal link status.
  Seven experimental settings (two priorities, power saving, buzzer mute
  and three SOC thresholds) require Full Control and are disabled by
  default. Unknown codes block the corresponding write. Writes through
  this integration and the original Wi-Fi logger remain unverified. This is not the
  JSY-H4862E120-D installation in the same issue.
- Document the Anenji ANJ-4.2KW-24V-WIFI (Protocol 11, 0x7801) and separate
  the three tested controls from protected cloud command mapping (#77, #94).
  This does not change Auto controls or the dual-output 0x7804 profile.
- Expose additional opt-in Short-ASCII settings from MP, RH and MPPT 0202
  (#103). Keep inverter and auxiliary charger settings separate.

### Fixed

- Show the exception type in refresh warnings and diagnostics when a poll or
  reconnect fails without an error message (#121).
- Correct battery power, current and derived flows for the confirmed MUST
  PV18-2012 ECO 2 kW and Manyi PV3900 12 kW revisions. Preserve the BMS
  sign and existing custom sign overrides (#124, #125).
- Show 13% rather than 0.13% on the confirmed Manyi PV3900 12 kW
  revision. Once the second solar input has been confirmed in daylight,
  keep valid night zeros for both inputs after a reconnect, live detection
  or HA restart. A missing reply is still unavailable (#125).
- Retry an unanswered status poll once on the same connection for EyeBond
  099E / VPHB, Q1, 09C1 and Short ASCII. On 099E, unexpected reply lengths
  report the received byte count and share that same retry (#121).
- SmartESS 0925: confirm a changed setting from a fresh register read even
  when the configuration block isn't due. Do not resend the write.

- PI30: avoid misreading the extension fields in alternate QPIRI layouts.
  Decode battery warnings by variant and rating. Keep total counters
  available but skip dated queries when the inverter clock is invalid.

- Bundle EyeBond Local Card 0.3.1. With an external battery power override,
  live flows use the BMS measurement and show it below the battery. Existing
  standalone resources and daily energy totals are not changed.
- On MUST PV1800, show load in whole percent and grid import as positive
  power (#124). The short PV18 marker and the battery direction convention
  are unchanged.
- When retrying a failed Shadow Learning return at startup with no possible
  cloud command and no hold, wait for late connections without blocking
  other collectors' callbacks for the entire recovery timeout.
- A collector's shortened heartbeat ID can no longer select a different
  collector with a conflicting full serial number on the same listener.
- Finish a split heartbeat before asking for the collector ID on reconnect.
  Check a full ID arriving with the heartbeat before handing the connection
  to a collector with the same short prefix.
- Diagnostic commands now check the collector channel after any running poll.
  A register read can request the normal on-demand callback without changing
  the endpoint. The form shows connection status and the redacted file path,
  and its JSON link downloads the file instead of opening the dashboard (#114).
- Do not treat an unknown register value such as 65535 as confirmation
  that a Modbus switch with explicit off/on values was turned on.
- Unloading an entry no longer starts a second endpoint recovery attempt
  for an already failed Shadow Learning return with no possible cloud command
  and no active session or hold. The pending return is kept for startup or
  manual retry. Stopping a live study still restores and checks the address.
- Keep a failed Short-ASCII MP read from blocking charger settings after a
  reconnect. Two consecutive link losses pause only the affected settings
  request for an hour. Cached settings do not carry over (#103).
- On AT collectors, Auto can now reach drivers missed when a silent raw
  Modbus read forced the connection to close. On a new connection from the
  same collector, it tries the remaining drivers first. It does not reuse
  replies or assume a particular inverter model.
- A collector reconnecting during an unload can still update its saved
  connection details without starting the unloaded integration again.

## [0.3.0-rc.6] - 2026-12-30

**RC6 is a maintenance update based on RC5.** Update in place and restart
Home Assistant. Existing entries, dashboards and collector settings are unchanged.

- During Proxy Capture, Home Assistant now checks for a restore request in a
  worker instead of accessing the filesystem on the event loop every 250 ms.
  If the connection ends during the check, the relay finishes without sending
  a restore command on the closed connection.
- The standalone capture tool also opens its trace file outside the event loop
  and closes it if startup fails.
- The integration loads several modules used by Shadow Learning and the options
  menu during setup instead of importing them on first use in a running task.
- BLE setup loads optional scanner libraries in a worker. Discovery and device
  connections still run on the Home Assistant event loop.

## [0.3.0-rc.5] - 2026-12-29

**RC5 is a maintenance update based on RC4.** Update in place, restart Home
Assistant, then refresh your browser. Keep existing entries and dashboards.

- An old failed Shadow Learning return no longer delays HA startup, reload
  or shutdown when no cloud command was possible and no protection is active.
  HA waits for the same collector to reconnect and checks its address before
  acting. A different destination is left alone. You can retry manually or
  explicitly forget an unprotected return without changing the collector.
- Returning from the 0.4 preview preserves registry IDs and user settings
  for configured power balance sensors. Calculations remain unavailable
  until you return to 0.4.
- Entry reloads prepare the saved inverter binding in a worker before the
  coordinator starts. While you reload, activate or roll back local profiles,
  other inverters keep polling with their current profiles and register maps
  until the replacements are ready. A first G-ASCII family match also uses a
  preloaded profile.
- Network discovery checks host interfaces in a worker when no listener
  address is configured. An explicit callback address remains unchanged.
  The standalone capture tool no longer blocks while waiting for UDP replies.
- Shadow Learning validates profile and schema files and checks support
  artifact paths outside the Home Assistant event loop. G-ASCII command
  definitions load before the first frame arrives.
- Support, capture and diagnostic downloads check the requested files in a
  worker. Existing authentication and entry-scoped access rules still apply.
- Standalone SmartESS and DessMonitor requests require HTTPS and refuse
  redirects. SmartESS limits response size and no longer includes response
  bodies or network error details in user-facing exceptions.
- The bundled card's documentation button opens the integration's
  [card setup instructions](https://github.com/groove-max/ha-eybond-local/blob/main/docs/user/INSTALLATION.md#card).
  Separate dashboard resources are not replaced.

## [0.3.0-rc.4] - 2026-12-29

**RC4 is a security and dashboard update based on RC3.** Update in place
and restart Home Assistant. Keep your existing entries, drivers and polling
settings. This is a release candidate on the regular release channel.

### Security and access changes

- ValueCloud now requires HTTPS. The client refuses redirects instead of
  forwarding credentials. There is no unencrypted fallback.
- Only administrators can call the integration's HA actions directly.
  **Read only** rejects diagnostic writes, free-form ASCII and binary payloads,
  even when confirmed. Register reads remain available.
- Download support archives in **Configure → Diagnostics and service tools**.
  Download captures in **Proxy Capture**. Signed links no longer appear in
  shared notifications, button attributes or URL sensors.
- Collector management debug messages no longer log frame contents. If you
  shared debug logs from a Wi-Fi setup, remove the public copy and change
  the Wi-Fi password if it may have been exposed. Review active ValueCloud
  sessions if you signed in through an earlier version.

### Dashboard and diagnostics

- **EyeBond Local Card 0.3.0** is bundled. With HA-managed resources, edit
  your dashboard and choose **Add card → EyeBond Local Card**. No separate
  download is needed. Existing manual or HACS resources take precedence.
  [Migration and YAML instructions](https://github.com/groove-max/ha-eybond-local/blob/v0.3.0-rc.4/docs/user/INSTALLATION.md#card).
- Opening diagnostics or checking local metadata for rollback no longer
  performs filesystem checks on the HA event loop.

## [0.3.0-rc.3] - 2026-12-28

**RC3 is a release candidate based on RC2.** It corrects several readings
and adds support for two inverter reply formats. There are no new write
commands or changes to connection modes, polling intervals or recovery.

### Updating

Install over your existing copy, keep the integration entry and restart
Home Assistant. Check the version in **Configure** and compare live values
with the inverter display. You do not need to repeat setup or learning.
If you are upgrading from RC1 or earlier, also review the
[RC2 upgrade notes](https://github.com/groove-max/ha-eybond-local/releases/tag/v0.3.0-rc.2).

### What changed

- **Solar charging:** Measured PV charging takes precedence over a conflicting
  Utility flag. The grid contribution estimate counts PV only once (#68).
- **G-ASCII:** A fresh, signed BMS discharge reading can now supply the
  missing battery current when the inverter reports zero in Battery mode.
  This also corrects battery power and the direction of energy flow (#70).
- **SAKO APEX ESS:** The verified 11 kW PI30 variant no longer shows a
  truncated 1,000 W rating. Its VMII-1000 firmware ID is unchanged (#109).
- **SUN D SSD P-3-70:** Auto detection now accepts a dash instead of a
  parallel-unit limit. Unscaled PI30 temperature readings of 200 or higher
  stay in diagnostics rather than being shown as °C (#117).
- **MANYI 8 kW / 48 V:** The manual, read-only **EyeBond 099E / VPHB**
  driver accepts the 86-byte status reply. The extra 14 bytes are retained
  for analysis. This release does not change collector UART settings (#121).
- **Installation:** Updated Marketplace and HACS guidance. Removed six
  duplicate brand images. Home Assistant now uses the two original icons
  for both themes. CI now rejects Hassfest brand image warnings.

Corrections affect new readings, not past Home Assistant statistics.
[Upgrade guide](https://groove-max.github.io/ha-eybond-local/en/installation/#upgrade) · [Оновлення українською](https://groove-max.github.io/ha-eybond-local/uk/installation/#upgrade)

<!-- release-notes:end -->

### Verification scope

- Upgrade scenarios cover representative saved entries from 0.1.53, beta.5,
  RC1 and RC2. The Home Assistant suites use simulated devices.
- The SUN D owner confirmed monitoring on the [PI30 fix](https://github.com/groove-max/ha-eybond-local/issues/117).
  The [MANYI comparison](https://github.com/groove-max/ha-eybond-local/issues/121#issuecomment-8156469352)
  confirms load and inverter temperature, not the charger temperature label.
- The [RC2 observation](https://github.com/groove-max/ha-eybond-local/blob/v0.3.0-rc.2/CHANGELOG.md)
  remains evidence for that build only. RC3 changes decoding and display, not
  network session ownership, timers or the write protocol. No new 24-hour
  hardware run is claimed.

## [0.3.0-rc.2] - 2026-12-16

**RC2 is a release candidate, not the final 0.3.0.** It improves reconnection,
inverter detection and recovery after learning. Cloud Bridge and continuous
Bluetooth polling are not included.

### Updating from RC1

Update in place, **keep the existing entry** and restart Home Assistant.
Check **Integration build** at the top of **Configure** and confirm fresh
readings on the entities your automations use. No new scan, learning run
or test write is needed.

- **Anenji 4200 controls:** if you automated nominal output voltage or
  frequency, check the new `select` IDs and replace `number.set_value` with
  `select.select_option` using the exact option text. This affects single-output
  Protocol 1 (`0x3501`, programs 08/09, editable only in Standby) and users
  who enabled these controls on the generic Protocol 11 profile for model
  30724. Other Protocol 11 models are not affected by this change.
- **Stale readings:** after a complete loss of inverter data, measurements
  expire at the next snapshot after three polling intervals (minimum 60 s).
  A collector heartbeat alone no longer keeps them available. Estimated
  energy stops accumulating from expired power.

### What changed

- HA keeps the configured callback address across restarts. G-ASCII sensors
  can appear after delayed detection. Some collectors still have gaps when
  using Cloud + Home Assistant.
- After active learning, HA attempts to restore the previous destination
  even if the cloud reply was lost. Check recovery before starting another
  run. Do not repeat an unconfirmed one-shot action.
- **Anenji ANJ-4200W-24V-W** (Protocol 11, model 30724) now shows voltage,
  current, active power, apparent power and load for each output. The four
  totals keep their existing entity IDs. No learning or test writes are needed.
- Added Anern FGI-S5000 and SRNE SMX-II support, updated Anenji controls
  and expanded read-only coverage for LVYUAN, Xindun LS-T, 099E/VPHB and Q1.
  [Check your variant](https://groove-max.github.io/ha-eybond-local/en/devices/)
  before choosing a manual map.
- Support archives use saved data by default. Live device checks and cloud
  refresh are separate options.

**Verification:** The 24-hour run on SMG 6200 (Cloud + HA) and FGI-S5000
(HA only) preceded the Anenji addition. SMG reconnected automatically
three times. After we checked three local captures, the Anenji owner
[confirmed both sets of readings and all four totals](https://github.com/groove-max/ha-eybond-local/issues/112#issuecomment-7774819028).
These checks do not establish cloud uptime or verify control writes.

[Upgrade guide](https://groove-max.github.io/ha-eybond-local/en/installation/#upgrade) · [Оновлення українською](https://groove-max.github.io/ha-eybond-local/uk/installation/#upgrade)

<!-- release-notes:end -->

<details>
<summary>Technical changes, model evidence and diagnostic formats</summary>

#### Validation scope

- Upgrade tests use representative saved entries from 0.1.53, beta.5 and
  RC1 on HA 2026.2 and 2026.9. Recorded traffic replay covers SMG 6200 and
  PI30 MAX; the PI18 fixture is synthetic.
- The 24-hour HA 2026.12.1 run on `5bdc4555` covered SMG 6200 in Cloud +
  Home Assistant and Anern FGI-S5000 via an ESP collector in Home Assistant
  Only. It checked local availability and automatic recovery. Restoring a
  connection does not verify a pending command.
- The Protocol 11 / 30724 changes came later. Their regression tests use
  output registers from three read-only captures and synthetic identity
  data. They do not count as a third full-device recording.
- Check the [model catalog](https://groove-max.github.io/ha-eybond-local/en/devices/)
  for evidence and limits by variant. Sensor corrections do not rewrite
  historical HA statistics.

#### Added

- Recognize **Anenji ANJ-4200W-24V-W** (Protocol 11, model 30724, 4200 W)
  separately from other 4200 W inverters (#112). Keep aggregate readings
  and show voltage, current, active power (W), apparent power (VA) and load
  for each output by default. Also map PV temperature, OP2 alarms and SUF
  priority. No new writes in Auto. See [register coverage](docs/architecture/SMG_PROTOCOL_MAPS.md#anenji-anj-4200w-24v-w).

- Expand the manual, read-only EyeBond 099E/VPHB profile using the vendor
  map (#82): operating mode, solar controller charging current, status flags
  and diagnostic faults, from the same single status request. Read SOC from
  one byte and treat unavailable temperatures as missing instead of 255 °C.

- Add a read-only **Grid Power (CT)** sensor for the Anenji ANJ-6200-48PL.
  It reports the inverter's external CT reading separately from **Grid Power**.
  Positive grid import was verified; export polarity was not (#107).

- Add an explicit-selection-only, read-only map for the **Xindun LS-T**
  (EyeBond protocol 094B, devcode 2379). One FC04 read of `0x3000`-`0x3015`
  supplies input/output/battery voltage, load current, percent and power,
  input frequency, temperature, working state, PV1/PV2 voltage and current,
  and total solar generation, scaled per EyeBond's published 094B XML. No
  controls, fault bits or derived PV power. See
  [Xindun 094B evidence](docs/maintainer/XINDUN_094B.md).

- Detect the 24 V **Anern FGI-S5000 (5KU)** and expose its Modbus telemetry
  and user settings through the external WIFI stick port. See the
  [ESP32-C3 collector wiring and setup example](https://github.com/groove-max/esp-eybond-collector/blob/main/docs/integrations/anern-fgi-s5000/README.md)
  and [register coverage](docs/maintainer/FGI_5KU.md). Of 74 controls, 43 have
  independent change-and-restore readbacks; the other 31 require Full control.

- Add a manual-only **Q1-compatible (experimental; read-only)** driver for the
  captured Q1-only device in #97. One FC4 `Q1` request supplies input/output
  voltage, load percentage, reported AC frequency and temperature. Battery
  scaling is opt-in only: **Choose experimental inverter map → VS10048AMN
  (Q1, 48 V / 24 × 2 V)** adds pack voltage for the owner's confirmed
  24-cell configuration. The generic map never scales voltage and neither map
  interprets the status bits. No controls, inferred power/energy or additional probes are
  enabled, and automatic full-09C1 identification is unchanged.

- Add the LVYUAN TY-SIC-6.5KBE-W1 read-only telemetry pack behind an EyeBond
  dongle (6.5 kW / 48 V hybrid, Modbus RTU FC3 slave 1 at 9600 8N1 through the
  transparent tunnel). The register map was recovered from a passive btsnoop
  capture of the vendor app: 1068 CRC-valid exchanges, 125 distinct registers,
  no write function codes present, so the pack exposes monitoring only. The
  entities are cross-checked against the ValueCloud snapshot for the same
  hardware. This map requires explicit selection; it never binds in Auto.
  Adds the matching model-catalog entry with two private
  sources, the support-capture policy and the modbus_catalog probe action that
  reads the rating block for detection.

  Seventeen runtime entities are now exposed, all taken from blocks the vendor
  app already polls, so enabling them adds no traffic to the dongle: mains
  voltage/current/frequency, output voltage/current/frequency, output active
  and apparent power, load percent, battery voltage/current/SoC, input active
  power, and four energy counters. Register 33290 is the mains/input active
  power: across the capture it averages 1842 W against 1825 W at the output
  register, a 99.1% ratio consistent with conversion loss, and it leads the
  output reading by one cycle (+0.28 lag-1 correlation). Counters at
  448/454/546/552 are hundredths of a kWh: each advanced 27 counts (0.27 kWh)
  over 546 s against 0.277 kWh integrated from measured output power, a 2.5%
  discrepancy. They form two source pairs, (448, 454) and (546, 552): within
  a pair both counters advance on the same 94% of cycles, while across pairs
  agreement drops to 78-89%. The low member of each pair is the daily counter
  and the high member the lifetime total, because 448/546 read 14.x kWh and
  fell between August and November, whereas 454/552 read several hundred kWh
  and only grow. Which source is input and which is output is not provable
  from a passive capture whose increments are nearly simultaneous, so the
  entities are named Daily/Total Energy Counter A and B rather than claiming a
  direction. Because the direction and word width are not proven, they carry no
  state_class: Home Assistant keeps them
  as readable raw values instead of creating energy statistics that would assert
  a monotonic series. Register 33290 is likewise not published as canonical grid
  power, since a passive capture cannot establish its sign or whether it is grid
  import, export or a bus figure.
  Adds canonical mappings for grid voltage/frequency/power, output power, load
  and battery power/percent.

- Add `tools/valuecloud_probe.py`, a read-only ValueCloud (SmartValue) probe
  that prints the identity fields the local integration needs (devcode /
  devaddr) plus the normalized cloud readings for one collector PN. It logs
  in and reads only; it never writes to the collector, reroutes it or sends a
  control command to the inverter.
- Add explicit `wire raw_pi30` to the existing diagnostic command tool on
  framed and AT collector sockets. Keep the normal driver, wire selection,
  endpoint and UART unchanged; validate bounded CRC-protected replies on the
  single reader and close an uncertain diagnostic socket without retrying.
  Preserve confirmation for free-form ASCII commands and export wire evidence
  plus configured connection axes before/after the run. This enables targeted
  transport comparison, not automatic detection or a confirmed #6 repair.

- Add nine model-scoped controls for the single-output Anenji 4200 24 V
  (layout 1, model 0x3501) from the owner's report in #88, retaining untested
  status and explicit entity activation. Add SUF and correct its Auto Bypass
  labels. Use discrete output-voltage/frequency selectors under the existing
  capability keys, editable only in Standby; obsolete number entities are
  replaced, so review automations referring to those entities. The owner's
  follow-up led to FC16 for battery type and one-shot EQ (#88);
  both remain opt-in and untested in the built-in overlay. EQ requires
  Flooded/User plus enabled equalization; no completed EQ cycle is claimed.
  Program 46 uses the reported 0–500 A LCD range (0 disables protection), not
  a universal SMG limit. Do not infer voltage dependencies, unknown activation
  registers or compatibility with a similarly named 120 V AC variant.

- Add a manually selected experimental `EyeBond 099E / VPHB` read-only driver
  for the common status fields investigated in #82. The vendor map expands
  the initial ten readings. A single query handles validated 78/84-byte replies;
  there are no controls or automatic model inference. Field confirmation is
  partial, including for temperature meanings and the load-percentage basis.

- Add an explicit query-only BLE collector inspection to existing entries'
  diagnostic tools, through Home Assistant Bluetooth (local adapter or active
  ESPHome Proxy). Read identity, firmware and endpoint without provisioning or
  settings changes. Preserve partial results, bind support evidence only to a
  matching PN and unchanged device scope, and finish cleanup on dialog abort.
  Optional signed JSON downloads and support archives reuse the latest-diagnostic
  cache. This does not add BLE endpoint management or prove callback support.

- Include the latest matching redacted diagnostic attempt in support archives,
  with its original time, route and build identity. Bound the optional cache to
  1 MiB per entry and a seven-day inclusion window; do not reuse evidence across
  changed collector/inverter identities or rerun commands during attachment.
- Add passive structural candidate reports for SmartClient vendor variants
  `099E_06` and `09D5_01` using saved FC4 request/reply bytes. These static-analysis
  descriptors do not establish device support, decode sensors, change polling
  or enable controls.

- Add explicit `payload_hex` diagnostic commands for developer-supplied binary
  protocols (#82). Require the diagnostic-only `raw` codec, an explicit FC4
  route and confirmation; send the supplied bytes unchanged with no retries,
  automatic detection or profile changes. Distinguish an empty transport reply
  from received bytes without claiming decoded telemetry. Preserve known
  identity-range masking in shareable results. This does not add a Manyi driver
  or change normal polling; physical-device verification is still needed.

#### Fixed

- On a shared callback port, report a collector identity mismatch only when a
  new connection in this attempt confirms a different, unclaimed identity.
  An already connected second logger no longer masks a timeout (#105).

- Keep G-ASCII measurement sensors after a restart even when only the family
  was identified and the collector has not reconnected yet. Auto adds the
  sensors on first detection without reloading a measurement-only entry
  (#110; thanks to @oleksandr-roskovynskyi for #111).

- Send the FC1 heartbeat through the collector's request queue and wait for an
  FC1 back before the next request (#39). The heartbeat could be written while a
  forward request was in flight or right before one, and EyeBond/SmartESS
  loggers on firmware 8.50.x then answered that request as bare Modbus RTU
  without the EyeBond envelope. The session closed and, at every reconnect,
  the first request of the retry repeated it, so all inverter entities went
  unavailable for one poll. An unanswered heartbeat holds the queue for at
  most two seconds.

- Restore the previous collector connection after active Shadow Learning even
  when a cloud command times out or its reply is lost. Stop dispatch and briefly
  filter late writes; do not retry or mark an uncertain command as confirmed.
  Recovery after restart uses the original saved route, including protected
  retries (#94). Reopening the recovery wizard no longer replaces the original
  learning error in a support export with a generic recovery status (#95).

- Include all retained, stopped Shadow Learning runs in the support ZIP when
  an active protection hold needs historical review (#94), not just the latest
  trace. Read the same bounded, identity-checked history as the inventory and
  redact each exported run. Incomplete or changed history is reported as
  unavailable without blocking the rest of the ZIP. Export does not authorize
  recovery, clear protection or start a new learning run.

- Correct the PI18 fault/warning query to `^P006FWS`: its declared length must
  include the three command bytes, CRC and terminator (#99).

- Accept the captured four-character `x.xx` battery field in 09C1 Q1 replies
  without rejecting all telemetry (#97). Preserve it unscaled in diagnostics
  until its voltage basis is qualified; do not publish it as pack voltage or
  infer a cell count. Existing `xx.x` pack readings and the four-response
  protocol-identification contract remain unchanged.

- Allow explicit discovery of an address used by a disabled, fully unloaded
  entry, including a second collector behind the same NAT (#98). Enabled or
  incompletely unloaded entries remain protected, and collector PN checks still
  prevent duplicates and binding another collector's session.

- Handle the second captured empty-FC4 suffix variant: exactly 45 zero bytes,
  as well as 29 (#89). Accept the additional 16 bytes only at the adjacent
  boundary of a negative reply correlated to a request on the same socket;
  keep the original deadline and never interpret either suffix as telemetry or
  a successful write. Unknown lengths, corrupt/truncated tails and replies from
  a previous socket still fail closed. Neither reader may resynchronize over
  arbitrary extra bytes after an accepted suffix.

- Reject excess zero bytes after recognized empty-FC4 suffixes
  consistently in framed and AT sessions (#89). The framed reader could skip
  another eight zero bytes when TCP delivered a complete following reply in
  the same buffer. Report the original request route and bounded zero-prefix
  counts without recording subsequent payload content. Unobserved suffix
  lengths and unmatched responses remain unsupported.

- Preserve valid historical-learning SHA-256 digests unchanged in support
  archives, even when they contain digit runs resembling serial numbers (#94).
  Keep identifier and credential masking for other fields and malformed values.
  This fixes exported evidence only, not saved history or recovery approval.

- Scope every detection pass to its own explicit catalog-map choice, including
  the empty one. A ContextVar is inherited by child tasks, so a hub with no
  selection inherited whichever map its parent task had chosen and could bind
  an experimental map the user never named for it (#93). The pass now sets its
  own value unconditionally; nested and child-task regressions prove that an
  unselected entry stays unselected and that the enclosing scope is restored
  after success, failure and cancellation.

- Align the driver hint with an experimental map choice, in both directions.
  The map belongs to one driver, so choosing it now adopts that driver instead
  of leaving a stale manual hint that startup would refuse, and returning to
  automatic detection releases the pinned driver again (#93). The options step
  is covered by save-and-reload tests rather than resolver helpers alone.

- Keep the explicit experimental map when an unrelated save rebuilds the
  options. The runtime form has no field for the map, so a polling or
  control-mode save rebuilt the options without `device_catalog_entry_key`
  and the next reload stopped binding the inverter even though the driver was
  unchanged: such a map may only bind when the user named it, so the
  selection silently disappeared rather than merely being forgotten (#93).
  The commit path now carries the stored map through while it still belongs
  to the effective driver, and releases it from both `data` and options once a
  deliberate driver change (or Automatic) no longer matches it, so no stale
  copy can re-bind a map the user effectively replaced. The release is one
  shared helper used by the runtime, protocol and shadow steps, and the
  runtime form now says in its driver hint that keeping the same driver keeps
  the map. Real-HA tests drive the options manager through bind-map, edit
  polling, save and reload with a non-Auto hint already in entry data, and
  through a deliberate driver change that must leave no map in either source.

- Keep the experimental-map "automatic detection" dropdown label inside the
  runtime-flow translation bundle. That label is built in code for a selector
  option, not an HA-defined options field, so declaring it under the top-level
  options key in strings.json and translations/*.json made hassfest reject the
  integration schema (not a valid option at
  options.experimental_map_none_option). It now lives at
  common.dynamic.experimental_map_none_option in every flow_translations/*.json,
  which the shared flow loader already merges, and a regression pins the label
  resolving in EN/RU/UK while the unsupported key stays out of the HA
  translation files (#93).

- Make an options save actually change what the reloaded runtime runs. Every
  reader takes the driver hint and the explicit map key from entry options and
  falls back to entry data, but the options steps only wrote and cleared the
  options copy. Returning to automatic detection therefore left a non-Auto
  hint in entry data effective, and a released map could be re-bound from its
  data copy, so the saved settings and the runtime disagreed until the entry
  was deleted. One helper now both resolves those keys (options-then-data) and
  writes a real choice to both sources, which is what makes data and options
  agree (#93). A real-HA test drives the options manager through save, reset
  and reload with a non-Auto hint already in entry data; the polling scheduler
  now uses the same options-then-data resolution as startup.

- Preserve the August rating-block words that actually differ in the LVYUAN
  fixtures. The saved capture documented the 40/480/420/552/544 V thresholds in
  prose but stored only `{16646: 6, 16650: 552}`, so the replay helper
  zero-filled the drifted words the fixtures were meant to exercise. Both
  positive fixtures now carry the full observed block, so a matcher that pins a
  settable threshold fails the replay instead of passing on fabricated zeros.
  Add a regression test asserting that word 33290 does not alias canonical grid
  power: supplying only `input_active_power` must leave `grid_power` absent,
  because magnitude and correlation in one passive period do not establish the
  measurement direction in other modes.
- Stop endpoint verification between read requests if the collector session is
  replaced, rather than continuing on the new connection before rejecting the
  result. Preserve the management adapter and session-change context of a failed
  learning operation even after successful recovery. Label local route preparation
  separately from cloud metadata fetching, with a specific localized error. This
  does not change cloud providers, retry writes or relax recovery requirements.

- Handle the fixed 29-zero suffix observed after correlated empty FC4 replies
  in #89's packet capture, on framed and AT/mixed collector sessions. It remains
  a negative result, never telemetry or a write acknowledgement. Consume only
  this exact, immediately adjacent suffix within the request-evidence deadline;
  malformed tails and replies from a previous socket still require recovery.
  Do not infer a supported inverter protocol from an empty reply.

- Include the existing read-only historical learning review inventory in support
  exports, without requiring Core Python access from an HA OS terminal (#94).
  Scope it to the current entry, bound trace reads, and report unavailable history
  without blocking the archive or exposing private paths. Exporting is not
  recovery approval and does not release learning protection.

- Preserve existing inverter, polling and saved cloud-endpoint options when
  choosing to keep settings after a failed connection-mode change. Merge only
  the explicitly staged runtime edits; do not clear other options, overwrite
  newer unrelated settings or commit unverified connection/identity fields through this
  action. Unchanged settings no longer cause an unnecessary integration reload.

- A short-ASCII mixed session closes with `binary_frame_ambiguous` when the
  first eight bytes are a legal EyeBond header and an AABB prefix. A matching
  claim does not publish that 21-byte reply, and the decision does not depend
  on whether the declared tail has arrived. Collision wattages, where the
  voltage word is a legal length and the low byte of power/10 is a runtime
  function code, stay unpublished. A reply that starts with `aa bb` and is
  not a legal EyeBond header remains the 21-byte sample when the claim
  subtype matches (#45). An illegal EyeBond length header that does not start
  with `aa bb` closes with `collector_frame_length_invalid`. The production
  reader does not publish a following frame from bytes it has not read.
  On a mixed session, same-chunk resync still decodes the next frame unless
  that frame is itself the overlap, which closes with `binary_frame_ambiguous`.
  An EyeBond-only session still decodes that next frame.

- Retain SMG setting-write diagnostics when the acknowledgement is empty,
  malformed, rejected or interrupted (#88). Keep the acknowledgement outcome
  separate from subsequent normal register reads, without resending the setting,
  adding recovery reads or projecting the requested value into entity state.

- Stop inverter detection when its collector link is lost (#89). A disconnected
  or replaced session cannot establish an unsupported-protocol verdict or trigger
  a UART sweep, including when detection and the session guard finish together.
  This does not relax malformed-frame parsing or establish the cause of the
  collector's trailing zero bytes.

- Add maintainer-reviewed recovery for historical Shadow Learning holds whose
  current journal belongs to a later protected retry. Approval is explicit and
  bound to unchanged local history; normal HA recovery restores the original
  run's endpoint obligation and verifies the return. Updating alone never
  approves a history or clears a hold, and no new control requests are sent.

- Preserve a configured HA callback address across startup and network outages
  instead of replacing it with another active interface (#82). Runtime and
  setup share the filtered LAN/VPN inventory; a known internal-only inventory
  cannot reintroduce Docker addresses through the default-route fallback.
  Automatic selection fills an unset address only. If the HA LAN address really
  changes, update it explicitly in the existing entry's connection settings.

- Handle the observed zero-length FC4 no-result envelope only when its TID and
  complete route match a recently sent request on the same physical framed or
  AT/mixed socket (#89). Fail an active request rather than acknowledge a write;
  consume a correlated late negative without delivering it to the next request.
  Keep ordinary malformed-header rejection, identity and auxiliary framing
  unchanged. Correlation is bounded in time/count and reset on reconnect.

- Give runtime callback recovery its TCP/identity wait window after the bounded
  UDP trigger completes. A slow UDP reply no longer exhausts the window before
  existing or newly arrived sockets can be inspected. Preserve the same causal
  lease, pre-trigger baseline and strong PN checks; retain non-sensitive phase
  outcomes/timings in diagnostics even when offline telemetry is cleared.

- Include explicit localized action labels in manual collector verification and
  identity-repair menus, with readable English fallbacks. The silent-collector
  framed/AT actions no longer depend on the browser having current translation
  keys. Preserve action order, explicit selection and identity verification;
  this UI fix does not establish why a collector failed to identify itself.


- Decode SMG-family 4200 battery type and automatic mains-output settings with
  their model enum tables in full config polls (#94). Keep selectors and mirror
  sensors consistent without changing shared labels, entity IDs or write policy;
  learned schemas inheriting the built-in model receive the same correction.
- Recognize SmartESS's exact synthetic FC4 API envelope around a bare Modbus
  write-refusal response during protected learning (#94). Preserve the original
  API and wire evidence in the completion receipt, require the existing complete
  live exchange and route shutdown, and reject malformed or mismatched wrappers.
  Offline replay covers the owner's 90 captured writes; it does not release a
  historical hold, prove physical write execution, or authorize importing a
  support archive as recovery evidence.

- Retire desynchronized mixed AT/binary collector sessions on invalid headers
  or incomplete binary frames instead of repeatedly discarding eight-byte
  fragments and losing subsequent valid responses (#89). Fail pending requests
  through the existing disconnect/recovery path; preserve request ownership
  across replacement sockets. Keep idle connections open and use binary
  completion budgets rather than a 50 ms text gap for fragmented binary replies.
  Validated with offline log replay and synthetic TCP reconnects; the original
  on-device cause of the malformed stream is not yet established.

- Show LVYUAN grid and energy readings in the main sensor section instead of
  Diagnostics. The four raw counters carried `diagnostic: true`, and the
  shared `grid_voltage`/`grid_frequency` aliases mark themselves diagnostic for
  the driver families where they are only an internal cross-check. On a
  grid-tied unit mains voltage, mains frequency and the counters are ordinary
  telemetry, so they now sit next to the output values. The counters still
  declare no `state_class`, so no energy statistics are derived from a series
  whose input/output direction is unproven. Canonical aliases gained an
  optional per-pack `diagnostic_override`; it applies only when the caller
  names the pack, so the driver-wide surface and every other pack keep the
  shared flag.

- Anchor LVYUAN detection on stable identity words instead of the charge
  thresholds. The rating block is NOT constant: words 16645 and 16648-16651
  are user-settable charge limits and read 40/480/420/552/544 V in the August
  2026 capture versus 30/488/480/552/534 V on the same unit in November 2026.
  Pinning `fingerprint.layout_code` to `equals 480` therefore made a live unit
  fail detection and surface `driver_unbound` with an empty driver. Detection
  now binds word 16646 (6 kW class, constant across all captured cycles), and
  the pack is explicitly provisional, even after manual selection. Word 16650 is NOT identity evidence: it is
  one of the user-settable charge thresholds above, and it read 55.2 V in both
  observations only because it was never edited. Pinning it, even as a wide
  500-600 V range, still made an automatic exact-model claim rest on a value the
  installer can change, so it is no longer read, bound or anchored.
  The catalog entry now declares `provisional_identity`: detection still binds
  the read-only surface, but the resolution is downgraded to a `family` match at
  `medium` confidence, the flag rides along in `catalog_detection`, and
  `resolve_unique_persisted_model_surface` fails closed instead of reconstructing
  a durable startup choice from an unproven identity. The only plausibility guard
  left is the measured 48 V battery platform at word 128 (40-70 V window), which
  is a measurement rather than a setting, so a synthetic 96 V unit of the same
  6 kW class is refused. Regression tests assert the provisional label, the
  absence of any exact/high claim, and the 96 V refusal; a harness confirms no
  other device in the catalog changes its detection outcome.

- Report LVYUAN battery power with the canonical sign (charge > 0). Register
  129 is signed on the wire but uses the opposite polarity: DISCHARGE is
  positive and charge is negative. Measured on the live unit on 2026-11-11,
  +29.8 A coincided with the AC input dropping to 0 W while the load still drew
  1400 W (the pack was supplying), and -6.4 A coincided with a 1839 W input
  against a 1488 W load, a +351 W surplus that matches |52.9 V * -6.4 A| =
  339 W (the pack was absorbing). A plain `multiply` therefore surfaced a
  charging pack as discharging, which is what the energy card drew as a
  discharge arrow, and `estimated_battery_discharge_energy_today` accumulated
  that error (0.0022 kWh while charging). The new `multiply_negate` compute
  mode keeps the magnitude and flips the sign, so `battery_power`, the
  charge/discharge energy splits and the card agree with the physical flow.
  Regression test asserts a raw +29.8 A surfaces as negative and a raw -6.4 A
  as positive.

- Relabel the `modbus_catalog` driver from "Device Catalog / Modbus (Aohai
  FSA...)" to "Device Catalog / Modbus (detected model)". The old label named
  one specific vendor family, which reads as "this driver is the Aohai one"
  and misleads users whose model is detected automatically. Updated in
  `strings.json`, all three translations and the runtime fallback.
- Expire cached inverter measurements after a complete read outage lasting
  three poll intervals (at least 60 seconds), independently of the collector's
  TCP/heartbeat status. Preserve short misses and healthy DELTA/slow-field
  cadence; after a long gap only newly read fields return. Prevent carried
  snapshots/detection details from restoring expired values and stop derived
  energy accumulation when its power source expires. This addresses the stale
  availability part of #92, not the cause of its malformed wire traffic.
- Bound ordinary poll draining during unload to ten seconds, then cancel and
  join the exact owned poll before route/listener cleanup. Preserve cooperative
  transport cleanup and shielded endpoint restoration under cancellation. This
  covers a reproduced shutdown wait behind a blocked poll; #92's reported
  reload hang still needs its full log for root-cause confirmation.

- Preserve framed collector sessions when an idle-ended AT value is followed by
  its delayed CR/LF and a complete EyeBond frame. Handle only that reader-local
  boundary; retain valid binary headers, strict frame validation and bounded
  cancellation/timeouts. Covers a synthetic reproduction of #6's reported
  malformed header, not a confirmed fix for the collector's Cloud+HA limitations.

- Recheck a timed-out first BLE identity query once after the other three fixed
  metadata queries succeed. Keep both attempts in diagnostics, require a notify
  response for the recheck, and retain mismatch/cancellation/cleanup boundaries.
  Add payload-free categories for ignored BLE fragments. This supports a targeted
  check of first-query loss without assuming it caused #43, changing settings,
  accepting an advertised PN or retrying configuration writes.

- Fix fragmented BLE AT replies: continue consuming
  notifications after a partial header, keep notifications separate from GATT
  read snapshots, and wait for a complete or settled response. Reuse the 0.4
  response assembler without adding its BLE runtime or setup UX. Commands are
  serialized, receive buffers are bounded, and uncertain writes are not replayed.
  BLE inspection now exports payload-free per-query stages, notification/read
  counts and durations, including timeout/cancellation evidence. This fixes
  reproduced receive-path errors; it does not yet establish the cause of #43
  or validate that collector's endpoint management.

#### Changed

- Require an explicit choice before an experimental inverter map may bind.
  A catalog device can now declare explicit_selection_only, and such a
  device is filtered out of every automatic sweep at the single point where a
  provisional descriptor becomes bindable, so Auto reports unresolved instead
  of adopting a map on plausible evidence. The LVYUAN TY-SIC-6.5KBE-W1 entry
  declares it: its rating-block words identify the model family but cannot
  separate it from a sibling, and the maintainer reproduced Auto binding it on
  zero-filled identity words and then failing on the next read. The choice is
  carried to the detection pass out of band, so the shared detection signature
  and the driver registry are unchanged, and naming the entry is what the user
  does in the new Experimental map options step; leaving it automatic removes
  the stored key. Startup restores the bind from that stored choice alone, and
  an empty or unknown key stays unresolved. Abandoning a sweep-only label keeps
  the boundary enforced rather than described: the flag is fail-closed in the
  resolver, and the replay suite pins the negative case with Auto refusing the
  minimal-evidence fixture and the positive case through the explicit path.
  Four further routes into the same map are closed, because each could
  bind it with no user statement at all: a persisted snapshot no longer
  rebuilds the bind from its surface key, since that snapshot records the
  automatic match the boundary refuses and a restart would otherwise
  reinstate it on every boot; switching the driver intent clears a stored
  catalog entry instead of leaving a pair startup rejects and the UI no
  longer shows; and the options dropdown gains an explicit automatic value,
  because a select has no empty value and the old blank option could never
  be submitted. The choice also scopes the whole detection pass, not one sweep:
  when the first sweep matches nothing, the full-scan follower
  retries at other UART speeds, and that retry is a second detection that
  could otherwise bind the map without the user naming it. The catalog
  notes and the LVYUAN evidence document describe
  explicit-selection-only rather than a medium-confidence family match, and
  a strings.json parity test now fails when a key exists only in
  translations/en.json.

- Support explicit model-scoped `preset_removals` without changing the additive
  meaning of an empty inherited list. Anenji #88 equalization controls become
  unavailable for lithium rather than being deleted dynamically.

- Separate diagnostic runtime-lock waiting from scenario execution in exported
  timing evidence, and log export/cleanup waiting independently. A fast wire
  response no longer hides time spent waiting for an existing poll. Poll and
  endpoint-restoration ownership rules are unchanged.

- Recognize the observed 84-byte `099E_06` diagnostic reply from #82, checking
  its complete checksum and recording the 12-byte extension separately from
  the vendor parser's nominal body. Retain strict known-layout matching; this
  is passive support evidence, not a new Manyi telemetry driver or field map.

</details>

## [0.3.0-rc.1] - 2026-11-07

### Candidate scope and updating

This **release candidate** is deliberately published as a normal GitHub release
(not a prerelease), so it is available through the ordinary HACS release channel
without enabling beta versions. The distribution choice does not make it a
final 0.3.0 release or remove the qualification limits below. This is the 0.3
line and **does not include Cloud Bridge 0.4**.

The candidate collects the fixes since beta.5: collector identity and recovery,
shared-listener lifecycle, routed/NAT setup, PI30 settings/flag compatibility,
dynamic controls, polling load, Shadow Learning and support diagnostics.
Support and validation remain specific to the collector, protocol and firmware.

- Automated validation covers Home Assistant 2026.2 and 2026.9. Startup, entry
  reloads, configuration preservation and local telemetry recovery were also
  checked on a Home Assistant 2026.10.2 bench. These checks do not qualify every
  collector firmware, inverter profile or cloud-learning combination.
- Update the complete integration directory and fully restart HA. Keep existing
  entries; deleting/re-adding is not an upgrade step. Preserve entity IDs used by
  automations. Do not leave backup component copies under `custom_components`.
- Existing learning protection and PI30 flag-case overrides must survive the
  update. Updating does not authorize learning, inverter writes or cloud return.
- Review the MUST energy/operating-days corrections and control permissions
  described below when upgrading from older versions; historical statistics
  are not rewritten automatically.
- Some collectors still have unresolved local/cloud coexistence outages. This
  candidate does not claim a universal firmware fix. Native PI30 cloud learning,
  DESSMonitor and ValueCloud have automated coverage, but a complete successful
  physical-device learning/activation/return run on this candidate is not yet
  confirmed. Historical SmartESS results do not qualify those combinations.
  These functions remain available for public testing with that limitation.
  An uncertain learning outcome may leave cloud access protected;
  do not delete protection records or downgrade to bypass recovery.
- The PI30 MAX lowercase flag fix is covered by protocol evidence and regression
  tests; confirmation of the published fix on the reporting user's device is
  still pending (#64). Keep the correct model profile and any deliberate flag-case
  override. This is not automatic detection of every PI30 firmware's flag format.
- This is a frozen release, not a copy of the newest `main`. Experimental
  099E/VPHB telemetry, the newer Anenji 4200 controls from #88 and the query-only
  BLE inspection tools on `main` are not included. If you installed a newer
  `main` snapshot for those features, keep that snapshot rather than treating
  RC1 as its upgrade. Report the installed build ID, not just the version label.
- GitHub **Latest release** now points to RC1 instead of the older 0.1.53.
  A subsequent final 0.3.0 release remains a separate publication decision.

### Added

- Identify intermediate integration builds independently of the release label.
  GitHub source archives carry their commit automatically; raw copies also get
  a deterministic source fingerprint. Configure, startup logs and Support
  Archives show the identity captured at startup. Local edits change the source
  ID without pretending the embedded commit proves an unmodified installation.
  This does not change collector firmware labels or bypass the required HA restart.

### Changed

- Preserve a partially read frame when a pending callback is handed to its
  runtime, and resume socket observation if a claim is cancelled (#81). Recheck
  named ownership after the handoff wait, including shortened heartbeat PNs;
  an unrelated collector's owner does not block a qualified legacy IP route.
  These are specific routing/recovery fixes, not a claim that every malformed
  frame or local/cloud coexistence outage is resolved.

- Finish BLE connection cleanup after failed setup, unsubscribe errors and
  cancellation. Do not reuse a disconnected client or deliver notifications
  from an earlier session into a new one. This repairs the existing BLE Wi-Fi
  setup path; it does not add BLE inverter operation or the 0.4 setup workflow.

- Make number, select and switch availability follow the same editability
  conditions as the existing write guard. Disabled controls no longer look
  usable in an incompatible operating state; warning-only conditions remain
  usable. No new device controls or model-specific limits are included here.

- Do not send application commands to an unidentified silent callback socket
  merely because it shares a configured collector IP (#81). Keep that socket
  watched until it presents protocol/identity evidence or an explicit onboarding
  or runtime session claim owns it. Preserve server-first identity probing and
  prevent IP-only callers from taking a named collector's session behind NAT.

- Preserve a known full collector PN when a reconnect initially reports only
  its heartbeat prefix. Passive discovery no longer shortens the stored PN,
  title or unique ID and triggers avoidable config-entry reloads. Legitimate
  short-to-full identity enrichment and missing protocol metadata upgrades
  remain supported. This fixes recovery churn, not the cause of a network loss.

- Repeat an addressed callback trigger after a pre-existing silent socket
  closes during identity verification (#75). Some collectors do not reconnect
  until another UDP request arrives; waiting longer alone cannot fix that
  sequence. Keep the same exclusive attempt, destination and 60-second wait
  budget, with at most two closure-driven repeats and exact trigger accounting.
  Never adopt or probe an old socket, infer closure from missing diagnostics,
  repeat a broadcast or continue triggering after a new candidate appears.
  Real loopback TCP/UDP tests cover the previously failing sequence and an
  unrelated same-address collector. The #75 owner confirmed onboarding on
  WFBLE firmware 8.50.12.3; this is not long-term or universal qualification.

- Allow a full reconnect cycle during callback identity checks (#75): wait up
  to 60 seconds for a new socket, but offer the explicit read-only identity
  query after a short silent-settle interval while that socket is still live.
  Keep pre-existing connections outside the attempt; discard closed offers,
  preserve ambiguity across socket churn and require uncontaminated trigger
  provenance. Clarify that a timeout means no new connection was observed.
  Deterministic timing and real loopback TCP/UDP tests cover the repair path;
  subsequent closure-driven retry and the owner's confirmed onboarding result
  are described above; long-term qualification remains separate.

- Preserve partial ValueCloud Write Controls evidence when an HTTP request
  times out or fails (#46): retain the plan, previous captures and the uncertain
  attempt in the support package, including a command intercepted before its
  HTTP response was lost. Keep failure diagnostics separate from endpoint
  recovery failures and exclude provider response text from the partial report.
  Do not retry the uncertain command, activate a partial draft or release the
  existing learning protection. Loopback HTTP/TCP and real-HA activation tests
  exercise the legacy `ctrlDevice` path; a successful run on the affected
  physical device and the meaning of its `Ongrid Switch` remain unconfirmed.

- Keep query-echo AT status replies such as `AT+HTBT?\r\n:R001\r\n`
  separate from binary collector frames (#70). Both runtime readers preserve
  the following frame across TCP fragmentation and report the matching query
  as failed, without storing the status as a setting or write acknowledgement.
  Only an immediately preceding complete query echo permits this bounded
  continuation; unrelated bytes and binary payloads are not skipped. This
  addresses the reproduced short parser disconnects, not the separate long
  periods without a local callback.

- Preserve a successful, correlated collector identity reply as liveness when
  its exact socket moves from the shared listener to the framed runtime (#66).
  FC2-only reconnects no longer lose this evidence while waiting for an FC1
  heartbeat. Keep its original age, do not manufacture heartbeat freshness,
  and do not transfer evidence from an old socket or unmatched response.

- Keep the required SmartESS 0925 live telemetry block in normal polling (#59).
  Failed reads no longer permanently disable it as an unsupported optional
  command. Remove previously saved live-block skips automatically, including
  a live-only saved set, without clearing unrelated optional-command evidence.
  Failed cycles retain last-good readings as carried data, not fresh telemetry;
  recovered reads update normally without reloading the integration.

- Bound FC2 collector-metadata reads after lost replies (#70): stop a sweep
  after two response timeouts, resume deferred parameters on the same owned
  session, and wait between attempts even when no metadata was obtained.
  Keep previously observed fields during partial reads without treating
  timeouts as unsupported parameters or cached data as a new observation.
  Reset continuation on a new session and expose deferred-read counts in
  support diagnostics. This reduces work after a failure; it does not establish
  the cause of the collector's intermittent local connection loss.

- Keep dynamically discovered selects on the current config-entry generation
  during metadata reloads (#72). Retiring platforms must not add controls that
  retain a stopped runtime and reject writes while fresh sensors keep working.
  Preserve stable entity IDs, read-only policy and live PI30 control discovery;
  collector connection checks and heartbeat timeouts are unchanged.

- Give persistently overloaded manual polling measured recovery time without
  changing the saved interval or switching to Automatic. Expose the temporary
  backoff in polling diagnostics and restore the target after recovery.
- Spread G-ASCII setting reads over periodic, oldest-due groups while retaining
  live telemetry every cycle and observing changes made on the inverter or in
  the cloud. Local writes require immediate fresh readback, not just an ACK or
  cached value. Avoid duplicate shared setting queries and misleading raw-only
  timing counters on framed connections. This reduces repeated polling work;
  it does not establish or fix the cause of intermittent cloud outages (#70).

- Keep raw Modbus replies owned by one request and physical collector session
  (#46). Validate complete replies before recording success, retain mixed AT /
  EyeBond traffic, and close the original socket after an uncertain dispatched
  RTU request so late fragments cannot complete a newer request or crash its
  reader. Unknown mixed-stream RTU reads try correlated FC4 before raw RTU;
  known raw routes and PI ASCII retain their order. Do not retry an uncertain
  RTU request through FC4 or move a fallback to a replacement socket. This
  fixes response handling after timeouts, not the cause of earlier TCP resets
  or an unconfirmed collector Wi-Fi/cloud outage.

- Bound silent EyeBond G-ASCII runtime polls (#70): stop after unanswered core
  reads, and recheck an already answered core query after three consecutive
  optional-command timeouts. Preserve partial reads on a responsive inverter;
  disconnected links stop immediately. Interrupted cycles do not blacklist
  commands or hide controls based on outage evidence. Existing same-session
  retry and collector recovery policies remain unchanged. This fixes excessive
  polling after lost replies, not the unconfirmed cause of cloud outages.

- Explain rejected OP1 SOC writes on the exact Sandisolar SD 11KP48V WIFI
  profile using the owner's manual dependency (BMS-linked lithium mode).
  Include the requested value and a recent grid-SOC reading when available;
  never substitute cached/offline readings, infer the exact rejection cause,
  change UI limits, retry the rejected write or adjust other protection settings.

- Retain bounded, payload-free identity-query progress in collector diagnostics
  and support packages after a silent connection closes (#56). Distinguish
  local write/drain completion, bytes read, timeouts and peer closure; do not
  treat these observations as proof of remote receipt or a verified identity.
  Avoid queries on already closed or proxy-reserved sockets, and require a
  complete bounded AT identity line without consuming the following payload.
  No new probe retries, protocol guesses or endpoint/UART writes are introduced.

- Include per-exchange socket progress and FC4 transaction IDs in explicit
  Diagnostic Commands exports (#43). Distinguish lock waits, write/drain errors
  and response waits without changing routing, retries or timeouts. Local
  socket writes and empty replies are not reported as successful inverter
  commands; an unsent timeout no longer includes a previous raw reply fragment.
  Shareable results retain the same identity redaction.

- Avoid duplicate select entities when first inverter identification reloads
  a collector-only entry (#66). Preserve controls discovered later on an
  already identified inverter, existing entity IDs and read-only behavior.
  This does not change probe timeouts, retry policy or collector settings.

- Extend Diagnostic Commands with run-scoped `wire auto/fc4/raw_modbus`, a
  model-independent Modbus codec, input-register reads (FC04), single-register
  writes (FC06), and bounded request/reply evidence in the redacted download.
  Explicit overrides stay on one physical session, do not negotiate or change
  endpoint/UART/profile settings, and retain mandatory write confirmation.
  Uncertain bare-RTU exchanges close only their owned socket; no automatic
  retries or fallback writes. Existing `auto` routing remains unchanged.

- Remove structured cloud credentials and account fields at the final support
  ZIP boundary, including old saved evidence and JSONL records (#66). Keep
  numeric register data and protocol signatures; source files remain unchanged.
- Retain the failing SMG register range and a sanitized failure reason when
  runtime detection fails after recognizing a model (#66). No additional reads,
  retries, automatic profile changes or relaxed validation are introduced.

- Do not report a synthetic zero for unmeasured PV-to-grid power (#62).
  Derived energy becomes unavailable during missing power readings, retains
  counters across reloads/restarts, and resumes without integrating the gap.
- Add an explicitly selected, read-only MarsRock grid-tie map (#43): grid and
  DC voltage, protocol generation power and total generated energy. Qualified
  from captured RTU replies and documentation; local polling needs field testing.
  No generic SUN autodetection, padded temperature/frequency values or controls.
  Support archives add bounded, paced candidate point reads and small raw
  history samples, without changing runtime sensors or enabling writes.

- Learning accepts driver-declared split tunnel routes only after matching
  successful seed reads from the same bound inverter (#62). SmartESS 0925's
  configuration route no longer rejects its independently captured data route;
  unrelated devcodes, units and unproven routes remain blocked.
- Scope the owner-confirmed three-option PI30 charger-priority map to
  VMII-NXPW5KW 6200 W / 28-field QPIRI / main firmware 31.07 (#62). Detection
  verifies model and firmware; generic PI30/MAX controls are unchanged. Selected
  control enums now also override generic schema labels during readback.

- Memory-blocked learning reports available RAM and the admission threshold
  instead of a generic preparation failure (#62). The same bounded numeric
  evidence is included in logs and support diagnostics, including protected
  retries. The existing 400 MiB headroom guard and prior holds are unchanged.

- Qualify SmartESS SMG6200's explicit parsed read-only refusal against the
  captured bare FC16 request and drained negative response. Generic API errors
  still retain protection. Shadow-only clock/UART setup no longer invalidates
  command completion; traces preserve the final completion diagnostic summary.

- Learning preparation accepts bare cloud reads against a verified collector's
  existing local seed. Matching codec and device address remain mandatory;
  an absent EyeBond wrapper no longer rejects a compatible SMG cloud session.

- Automatically restore the original collector endpoint after a fully confirmed
  learning run through a shared provider/codec-neutral completion policy.
  SmartESS/DESSMonitor wire echoes and Modbus/PI30/GASCII refusal adapters cover
  framed and single-flight raw exchanges. Per-command wire/API completion receipts
  are persisted after interception drains; uncertain, legacy, acceptance-only and
  earlier held studies remain protected. Recovery can finish after restart.

- SmartESS 0925 polling decodes activated device-scoped controls from live
  registers, including single-register fallback reads. Learned writes use the
  activated capability and its observed FC06/FC16, with readback confirmation.

- Retire the previous metadata snapshot when confirming a cloud-compatible
  profile. Startup rejects profile/schema bindings owned by another driver;
  live metadata takes precedence over an older snapshot. Support archives
  preserve binary read-request bytes while still masking embedded identifiers.

- Preserve the exact registry-owned socket when equally identified connections
  coexist on different listener ports. Listener enumeration order no longer
  returns protected learning to the old callback after a verified handoff.
  Closed, foreign and weakly identified sessions keep their existing guards.

- Generalize cloud/local protocol compatibility checks around driver-declared
  wire capabilities. Recognize supported read dialects independently of the
  selected profile, preserve ambiguous/unknown diagnostics, and require explicit
  profile confirmation. Framed preparation verifies protocol/route and learning
  support before cloud test controls; read compatibility alone does not enable
  writes or remove restoration/protection obligations.

- Include SmartESS 0925 in read-only cloud-Modbus/local-PI30 compatibility checks,
  allowing only its catalogued split-route identity read. Reuse fresh probe
  measurements instead of polling all settings before offering an explicit switch.

- Shadow Learning reports cloud Modbus/local PI30 mismatches even when their
  tunnel addresses differ. After connection restoration, users can run a
  read-only compatible-profile check and explicitly switch to a confirmed
  Modbus profile. The checked slave address survives reload; PI30 remains
  unchanged when compatibility is unconfirmed. No controls are tested or
  activated by this check.

- Shadow Learning recovery journals are isolated per HA entry. A retained hold
  on one collector no longer blocks learning on another. Existing legacy
  journals remain intact; removing/re-adding a collector cannot hide its hold.
  Failure diagnostics include safe code locations without exception contents.
  Protected learning also honors host-only collector endpoints and their fixed
  listener port, while preserving explicitly configured NAT port mappings.
  Exact-session activation waits for the listener inventory to converge before
  releasing its temporary pin, avoiding a read on the closing pre-reset socket.
  Pending native PI30 preparation forwards validated collector clock/heartbeat
  and bounded metadata reads (excluding credential/system-action parameters)
  without treating them as inverter-protocol proof or allowing writes.

- SmartESS/DESSMonitor learning samples quantitative choice lists instead of
  sending hundreds of numeric variants, supports decimal PI30 choices, and
  bounds ambiguous lists to 32 exact mappings. Mixed voltage-family lists do
  not supply device limits. SmartESS automatic learning skips destructive
  cloud actions and system-clock changes.

- Learned native PI30 controls now use fresh QFLAG/QPIRI readback for known
  settings, preserving cloud choice labels even when provider and inverter
  codes differ. External changes refresh their state; missing/unrepresented
  values invalidate old learned state. ACKs and cached values cannot confirm
  unknown native commands. PI30 drafts no longer inherit G-ASCII read keys.

- PI30 battery and other primary live measurements are ordinary sensors rather
  than diagnostics. Rated values and charging-threshold sensor readbacks are
  diagnostics; writable controls, entity IDs and user-disabled state are
  unchanged (#62). This does not change charger-source command mappings or add
  equalization controls.

### Added

- MUST PV3900 (retail PV39-8048 TLV) gets its own catalog entry and reads the
  same optional BMS block as PV3300 (registers 109-113: state of charge, BMS
  voltage, signed current and temperature), confirmed against the BMS app and
  SmartValue on a CAN-connected PACE BMS. PV3900 keeps the common MUST map,
  profile and direction conventions. The optional BMS read is now enabled by a
  schema that declares the `bms` block, not by a PV3300 file-name check; other
  MUST models are unchanged. Confirmed PV3900 entries leave the generic cached
  binding on restart, as PV3300 entries already do. Support Archives include
  the same independently bounded raw BMS read for both models.

- Classic protected Shadow Learning can prepare native PI30 learning from local
  query data and a matching CRC-checked cloud read on the identified inverter
  route. Test controls remain blocked until the current socket proves that
  protocol; reconnects require new proof. Modbus/cloud-format mismatches stop
  explicitly instead of inventing a register bank. Native learned command
  drafts retain exact case, padding and evidenced numeric formatting.

- PI30 runtime options offer an explicit, per-entry PE/PD flag-letter case
  override for firmware that rejects the profile default (#58/#64). Saving sends
  no inverter writes. Defaults, non-flag/learned/custom commands, control gates
  and fresh readback stay unchanged; rejected commands are not retried in another
  dialect. The owner of the Easun in #58 confirmed buzzer/backlight acceptance
  with the lowercase override; this is not confirmation for every PI30 model.

- Protected Shadow Learning can be explicitly repeated while retaining the
  original cloud protection hold. An exact local identity/endpoint/telemetry
  check precedes each new filtered route; prior journals are archived, ownership
  changes atomically, and stale wizards cannot send through the new session.
  No endpoint rewrite or direct cloud return is permitted. Retry drafts exclude
  ambiguous and single-sample write correlations; original evidence is retained.

- Cloud-tool handoff drains the confirmed collector's existing primary and
  callback sockets before waiting for a new connection. The fixed session
  baseline excludes newly arrived sockets, weak identities and other collectors
  sharing the same IP; ownership is rechecked before each disconnect.

- Classic active Shadow Learning now requires explicit cloud-outage consent and
  a verified permanent local route before sending test commands. A durable
  command-intent journal and independent per-collector hold are persisted before
  the first request across SmartESS, DESSMonitor and ValueCloud. Completion,
  cancellation and HA restart preserve the local route instead of automatically
  reconnecting to the cloud. Successful results can still be applied; cloud
  telemetry/control remain disabled pending reviewed recovery. Interrupted
  legacy sessions are quarantined rather than silently resumed. Read-only
  analysis does not arm this protection. This is not Cloud Bridge.

- Active Shadow Learning verifies the exact collector PN on each new proxy
  socket, using the existing known-wire identity probes before opening the
  upstream cloud connection. Cached metadata, short heartbeats and a different
  collector cannot authorize cloud test commands. Proxy teardown joins both
  forwarding tasks before closing trace files, including repeated cancellation.
  These checks do not establish settlement of queued cloud commands.

- Debug logs report callback identity attempt stages and typed outcomes,
  distinguishing no incoming session, a silent session and a failed identity
  probe. Runtime reconnects also report the selected probe and identity source,
  without including collector identifiers or packet contents in these summaries.

- The device-learning guide distinguishes endpoint restoration from settlement
  of a cloud test command whose delivery is unknown. A restored connection alone
  is not clearance to repeat active learning after such a failure.

- Aninerel ANL-4200T-24L-W-PRO gains five captured numeric controls: four SOC
  thresholds and maximum discharge-current protection (#60). They remain
  untested and require Full Control unless already activated through learning.
  No ranges or tested flags are borrowed from other models. Reviewed equivalent
  learned controls retain their entity IDs, custom names and saved selections
  after upgrading, without duplicate builtin controls.

- Support exports distinguish missing, unreadable, malformed, foreign and
  matching Shadow Learning recovery records, alongside the coordinator's cached
  recovery state. This read-only diagnostic does not clear recovery, expose saved
  endpoints or identifiers, or treat a missing file as successful restoration.

- SmartESS and DESSMonitor active Shadow Learning reuse one verified HTTPS
  connection per control-discovery run. Unknown-delivery failures stop the run
  without retrying commands; cancellation drains the outstanding request before
  cleanup. Safe phase diagnostics omit signed URLs and credentials. Read-only
  preparation, ValueCloud and ordinary polling are unchanged.

- Active control learning shares numeric command evidence across SmartESS,
  DESSMonitor and generic ValueCloud controls. Missing cloud ranges no longer
  exclude numeric discovery; two intercepted values must agree on the supported
  Modbus encoding. Provider hint ranges remain device-scoped, writes remain
  untested, and incomplete captures receive explicit review explanations.
  Existing G-ASCII command codecs and read-only cloud analysis are unchanged.

- PI30 devices without model-specific charge-current controls can expose
  **Max Total Charge Current** and **Max Utility Charge Current** in Full
  Control, using only the selectable values read from that inverter (#58).
  These writes remain untested. Bounded read-only acquisition can finish after
  detection, including restored bindings, so a slow initial probe does not
  permanently omit the controls. Acquisition stops after a limited number of
  attempts; existing model-specific controls are unchanged. Diagnostics separate
  recurring telemetry from this metadata phase and retain the full command
  sequence and total read duration.

- Anenji GES48120M250-500P auto-binds through exact Sumry/GES identity anchors
  (model 45, product class 10, protocol raw 220) and exposes the existing
  nine-field read-only 0x7530 subset (#49, #55). Broader telemetry, derived
  power totals and controls remain out of scope.

- Victor NM-PRO-6.2KW in the supported model catalog, backed by the owner's
  PI30 archive and specifically reported working controls. It reuses the
  existing VMII profile; no new device commands are introduced.

- MUST PV3300 exposes documented BMS state of charge plus separate BMS voltage,
  signed current and temperature, backed by a successful local capture (#46).
  Missing/invalid BMS data is withdrawn without suppressing core telemetry;
  bounded reads and retry delays protect devices without the optional block.
  Support Archives retain a separate raw BMS read. Other MUST variants keep
  their existing telemetry map.

- Advanced setup can include up to eight known collector IPs in the ordinary
  scan, alongside local discovery. Routed/VPN collectors no longer require a
  hardcoded scan target. The list is setup-flow scoped; identity and recovery
  checks remain mandatory.

- Added a separate read-only **EyeBond 09C1 family** profile, qualified against
  the manufacturer's map and ZL Power GSIII captures (#50). It reports input
  and output voltage/frequency separately, battery voltage, load percentage,
  temperature, PV voltage/current, status and ratings. No retail identity,
  measured power, energy counters or controls are inferred from these replies.

- EyeBond 09C1 adds separate PV1/PV2 voltage and current from optional queries
  confirmed in ZL Power captures (#50). One bounded extra query per poll, a
  slower channel cadence and per-device unsupported-command tracking protect
  existing devices. Failed or expired channel readings are withdrawn; the
  original `PV?` readings keep their entity IDs. Channel numbers follow the
  protocol, not necessarily the inverter's physical labels; no combined power
  or fault state is invented.

- Support archives include individual MUST PV3300 current-register checks
  when the combined block reports all three as zero (#46). These read-only
  results stay separate from normal telemetry and do not enable controls.

- Added a **Hopewind String (Protocol 0237)** profile, based on the
  manufacturer's map and successful local reads from a Bluesun BSM15K-B (#23).
  It exposes PV and AC generation, electrical readings, energy counters and
  diagnostics. Detection identifies the protocol family, not the retail model.
  AC generation is not household load or site grid import/export. Full Control
  can expose three document-backed, untested settings: active-power mode and
  ratio, and reactive-power mode. Current settings are readable; selecting Full
  Control sends no writes. Protection, reset and grid-code controls stay absent.

- SRNE support archives can check five smaller, documented battery/PV register
  groups after the inverter explicitly rejects the combined DC block (#44).
  These read-only diagnostics share a 15-second limit and stop on communication
  errors. They do not change normal polling, enable sensors or add controls.

- Added an offline MPPT-frame inspector for maintainers, with strict runtime
  decoding and explicit warnings about overlapping wire formats. This does not
  enable live PV polling or create additional Home Assistant entities.

- Added a generic read-only **EyeBond Short-ASCII family** profile for the
  captured MP/Q1/MD dialect seen on some Anern and Maxinn devices (#45).
  It provides grid/output voltage, load percentage, output frequency,
  temperature and status diagnostics. Battery Reference Voltage is shown
  separately from full-pack voltage. No retail model, serial number, PV power
  or inverter controls are inferred.

- Short-ASCII devices can also expose documented BMS and rated readings through
  optional read-only RB/F/RH queries. These entities are disabled by default.
  Missing, invalid or expired BMS samples remove their old values without
  interrupting basic telemetry. Charge/discharge currents and measured
  `battery_power` publish at 19B4 segment-7 `multiply=0.1` only while optional
  RH reports BMS current display accuracy `1` (with decimals) and F ratings are
  present for I/P bounds; RH `0`, unread or failed RH omits those keys. RH=1 is
  the discriminator (no retail-model gate). One live family member has
  SmartValue correlation for that path; other members (e.g. Maxinn) are not
  separately live-proven. This is not full device or control support (#45).

- Optional short-ASCII **live PV/MPPT** uses the documented auxiliary `0200`
  runtime read, gated by config-entry option `admit_short_ascii_mppt` (stock
  installs do not poll until admitted). Live PV/MPPT measurement sensors stay
  **disabled by default**. Quiet fault diagnostics `short_ascii_fault_code`,
  `short_ascii_fault`, `inverter_fault`, `mppt_error_code`, and `mppt_error`
  are `enabled_default: true` (entity state only — no per-poll WARNING spam).

### Fixed

- A framed PN is still read when an AT line that is not AT+DTUPN shares the
  first chunk. The frame is not at byte 0, so the socket used to look
  unidentified and an IP-only claim could take a named collector. AT+DTUPN
  still wins when both are present. A lone AT line still has no PN.

- Only a complete frame directly after complete AT lines gives that PN. A
  newline inside a following frame, non-AT bytes before the frame, or a short
  declared frame is not a collector PN. The remaining bytes stay for the
  normal read, which finishes a split frame before identity is decided. An
  unfinished or overlong AT line is not read as a frame header.

- A weak heartbeat PN after an AT line does not block the IP-only AT owner.
  A strong PN still selects its named owner and stays off the peer IP map.

- A callback whose first bytes already carry a strong PN is no longer also
  stored under that peer IP. An IP-only entry on the same address was sending
  on the named collectors socket. The PN owner still receives that socket.

- Only length and payload-too-large may drop one 8-byte EyeBond window, and
  only when the whole next frame is already buffered.
  `collector_frame_function_invalid` stays fatal. A second illegal window
  still closes the session. The discard logs `Discarded illegal EyeBond
  header` with the dropped hex.

- Extra sockets for the same strong collector PN are aborted with TCP RST.
  A socket is not reset before its PN is known, and a shared IP is not
  ownership. A quiet same-PN redial is not reset while the old socket has
  had no exchange since the new one was accepted; both stay through a short
  grace, then the newcomer replaces the old socket when the old exchange
  predates the new accept, and after grace also when the old socket has no
  exchange and is not a live routed session. A live routed session with no
  exchange stays. Quiet grace still keeps both until it ends. A live routed
  AT session is kept when neither socket has an exchange, and a completed
  AT reply counts as that exchange. The DTUPN line that first records the
  session PN is not an exchange, including when that line is split across
  reads. A quiet redial that arrives while grace is open does not move the
  grace deadline, and a connected socket is never dropped from the session
  inventory, so repeated redials and short dials cannot hide the old socket.

- A completed, owned raw ASCII, raw Modbus or auxiliary reply on an AT
  callback socket now updates the storm exchange clock when the reader
  delivers it, so a working raw incumbent is kept after a same-PN redial.
  The recorded time is the delivery time, even while the sender is still
  draining. A request, a timeout, a PN announcement, an AT query-status
  error or a reply from a replaced session does not update it. The same
  applies to an owned diagnostic raw Modbus or auxiliary reply on a framed
  session; a CRC failure, an unowned or wrong-subtype auxiliary reply or an
  inbound heartbeat does not update it. A completed owned AT reply on a
  framed session also updates it when the reader delivers it; a
  query-status error, unsolicited metadata and the first identity
  announcement do not.

- PI30 periodically rereads priorities, charging thresholds/currents and flags
  changed through the vendor app or inverter panel (#62). `QPIRI`/`QFLAG` run
  after telemetry, at most one extra request per poll and no more often than
  once a minute per group, with a three-second request limit. Startup metadata
  and immediate HA write confirmation take priority. Failed settings reads
  retain last-known values without discarding live readings; retries remain
  bounded. This does not correct firmware-specific mode mappings.

- SmartESS 0925 refreshes supported individual configuration registers on the
  slow polling cadence when a bulk read fails or is already skipped (#59).
  Cached fallback values no longer prevent later panel/cloud changes from being
  read. Failed refreshes do not publish stale values as new samples; unsupported
  individual reads remain skipped. Runtime polling omits schema ranges with no
  decoded fields or readable controls, including the unused time-settings range.
  Control permissions, write commands and explicit diagnostic plans are unchanged.

- PI30 MAX flag switches use case-sensitive lowercase flag letters (`PEa`/`PDa`,
  etc.) from their profile instead of the legacy PI30 uppercase commands that
  some MAX firmware rejects with NAK (#64). Exact command maps preserve wire
  case through profile loading; legacy PI30/PIP-GK commands remain unchanged.
  Writes still require QFLAG readback and never retry a rejected command with
  another spelling. This does not qualify additional flags as hardware-tested.

- Aninerel ANL-4200T-24L-W-PRO source-priority presets now use this model's
  five-value enum: the PV/grid-backup preset selects SUB (3), not SOL (1).
  Model-specific button names and descriptions distinguish source priorities
  from forced grid disconnection and explain unchanged-setting no-ops. Existing
  preset keys are preserved; other models and untested-control policy are unchanged.

- SmartESS/DESSMonitor learning now distinguishes a confirmed zero-request
  connection failure from an uncertain submitted command. Exact no-request
  receipts allow normal endpoint recovery, survive interrupted finalization,
  and archive the original hold for review. No command is automatically retried;
  earlier requests, partial sends, lost responses and unknown legacy runs remain
  held. A maintainer-only audit tool records reviewed no-send evidence for old
  builds without pretending to settle cloud commands.

- A cloud-learning protection hold no longer blocks the support-expansion menu
  from reaching read-only cloud analysis. Ordinary active starts and direct cloud
  restoration remain blocked; only the explicit protected retry described above
  can start a new active run. Opening the menu does not weaken the hold. A failed
  read-only request shows its actual error alongside the existing hold notice,
  instead of presenting that hold as the cause of an unrelated API failure.

- Classic learning and endpoint restoration tolerate unsupported binary reboot
  status on framed E500 firmware without treating it as a confirmed clear flag.
  Existing endpoint readback and reset/recovery verification remain enforced.
  A textual `0` no longer blocks the local learning handoff.
- Configured callback ports stay visible to the domain session registry for the
  loaded entry's lifetime, including custom ports. A foreign entry probing a
  shared listener no longer invalidates another collector's confirmed identity.
- A transport pinned to a new collector session now activates that exact socket
  instead of falling back to an older live connection with the same PN/IP during
  reset recovery. This applies to framed and AT management/payload paths.
- Framed collector replies match the requested parameter as well as transaction
  and function, so buffered identity replies cannot complete endpoint requests
  during handoff. Learning dispatch also retains live proxy identity evidence
  through the coordinator status projection.

- Endpoint restoration waits for live management readback after a collector
  restart, with a bounded reconnect window and no repeated endpoint write or
  apply command. A session replacement beginning during the first connection
  attempt now receives the existing bounded handover recovery (#46).
- AT replies must match the pending command on both AT and mixed framed
  sessions. Unsolicited identity/metadata replies no longer complete a different
  management read or acknowledge a different write.
- Shadow Learning recovery records are replaced atomically; cancellation waits
  for the filesystem worker before cleanup. Finalization preserves a historical,
  owner-scoped outcome before clearing the matching active record. Support
  archives distinguish verified endpoint readback from explicit discard and
  failed-start cleanup; none of these proves cloud-command settlement.

- Manual callback setup starts the shared listener service on first installation,
  and editing connection settings creates a fresh verification attempt instead
  of reusing a closed one (#62). A failed TCP bind is reported as a local listener
  error without sending a callback request to the collector.

- SmartESS/DESSMonitor active learning stops on the vendor's `ERR_TIMEOUT`
  response without sending the next test command. An API error response is no
  longer described as proof of definitive non-delivery; captured proxy writes
  remain available for correlation, and the persistent protection described
  above remains after the temporary learning route stops.

- Learning failure messages no longer claim that the collector's cloud
  connection was restored without evidence. The setup guide and README explicitly
  explain the continuing cloud outage, including after successful learning.

- Cancelling an active cloud-learning request now remains cancellation if its
  blocking HTTP worker subsequently fails. The worker is still drained before
  cleanup; its late error no longer changes the caller's cancellation path or
  produces an abandoned-shield exception on Python 3.14.

- Active learning HTTP dispatch shares the coordinator's stop/unload boundary
  and rechecks the original study owner, collector identity, route and saved
  protection before sending. An old dialog cannot borrow a replacement study's
  route. This serialization is not proof of cloud-command settlement or a
  completed durable offline/local handoff.

- Completed inverter control writes and presets wait for the Home Assistant
  state refresh instead of leaving it queued behind the refresh debounce timer
  (#58). Values still come from device reads, not optimistic assignments;
  write confirmation, rejection handling and transport serialization are unchanged.

- PI30 charging-current sensors retain numeric ampere values while selects show
  their labelled choices. Accepted built-in setting writes request fresh QPIRI
  or QFLAG readback instead of relying on cached settings; missing or unchanged
  readback remains an explicit failure, without resending the write.
- Cloud-learning recovery takes priority at the support menu and every wizard
  entry, including stale consent screens and a freshly loaded recovery record.
- Options explain how to reconfigure older entries with no saved collector
  identity, without deleting the entry or guessing its transport from its IP.

- Shared SMG battery-voltage templates no longer impose guessed 48 V limits on
  24 V inverters. Removed the earlier arbitrary 0–70 V workarounds as well.
  Explicit profile limits remain enforced; missing limits use only the scaled
  register encoding bounds required by HA, not a claimed safe battery range.
  Numeric writes reject encoding overflow and non-finite scaled values before
  transport I/O. Existing inherited learning overlays need no new learning run.

- Inactive cloud-history sensor drafts preserve the actual source and provider
  instead of attributing SmartESS evidence to DESSMonitor. Power correlated in
  kW is correctly encoded in the draft's native W unit. These review artifacts
  remain inactive; existing sensors and controls are not changed automatically.

- Proxy Capture recognizes CRC-checked raw PI30 commands when checking cloud
  session activity. Stopping or cancelling capture drains relay tasks and pending
  trace writes before closing the recording file. Startup diagnostics report
  connection, identity and activity separately; the existing timeout and live
  endpoint-restoration checks remain unchanged.

- An initially silent collector that reveals a short framed heartbeat can
  confirm its full PN through FC2 on the same socket instead of being closed
  and retried with another dialect (#23). A short PN alone still cannot claim
  a device; foreign identities, deadlines and cancellation remain guarded.
- Enum controls discovered after HA platform setup are added without an entry
  reload. Updated device-specific choices replace stale options, and controls
  become unavailable when their live capability is withdrawn.

- Framed collector connections accept AT metadata replies preceded by CR/LF
  without treating them as oversized binary frames and disconnecting. Binary
  transaction IDs and payloads remain intact; this does not change inverter
  transport selection or establish support for previously unreadable devices.

- Collector onboarding and recovery can confirm identity through a correlated
  FC1 full-PN reply when the framed FC2 identity query does not answer. Existing
  FC2/AT paths remain preferred; unsolicited or short heartbeats are not enough
  to bind a device. This does not imply support for its inverter or controls.

- Reconfiguring an older unidentified collector preserves its saved Home
  Assistant interface when that interface is still available, instead of
  silently selecting the host's default interface. Explicit NAT callback
  settings and the existing identity-verification requirements are unchanged.

- Endpoint readback checks the current registry-owned socket directly, rather
  than treating a delayed background session-counter update as a reconnect.
  Actual socket replacement still invalidates the read. Support archives now
  distinguish a changed socket from a changed observer counter; collector
  timeouts still leave recovery unconfirmed.

- PI30 polling preserves successful replies when another command times out,
  returns NAK or has an invalid payload (#57). Required readings are carried
  for a bounded period and then withdrawn individually; their commands remain
  enabled. Diagnostics identify missed commands and sample age. Empty reads
  no longer advance runtime success time or confirm a recovered session.

- Collector connection recovery after cloud learning/proxy capture checks live
  endpoint and apply state before repeating any changes (#46). An already
  restored connection no longer needs another endpoint write. Recovery excludes
  background polling, checks uncertain write outcomes without resending them,
  and retains the recovery warning when application cannot be confirmed.
  Support diagnostics distinguish write stages and retain the last failure
  even after a successful verification read.

- Device learning keeps the original cloud API when the collector is temporarily
  redirected to Home Assistant. A local port or AT traffic cannot replace a
  known ValueCloud, SmartValue or SmartESS server with another provider (#46).
  Unconfirmed endpoint restoration blocks a new active scan and offers an
  explicit recovery action instead of reporting the connection as restored.

- Collector metadata polling no longer requests nearby Wi-Fi scans. Connected
  SSID and signal readings remain local queries; Wi-Fi setup still offers scans
  on demand. This removes unnecessary background work without assuming it was
  the cause of reported connection interruptions.

- Newly learned Modbus controls retain the captured FC06 or FC16 write command
  through profile generation and runtime dispatch. Incomplete, conflicting or
  unrepresentable write shapes remain support evidence instead of guessed
  controls. The SMG driver also honors explicit FC06 declarations in existing
  profiles; FC16 remains the default when no override is declared. Older learned
  profiles need a new learning run to regenerate their command metadata.

- Collector connection settings remain reachable before the inverter is
  identified (#49). Unknown collector capabilities no longer imply a local-only
  ESP collector or hide callback diagnostics. Endpoint changes still require
  explicit confirmation and verified reconnection; known ESP restrictions stay.

- Shared PI30 `VMII-NXPW5KW` identification no longer labels every matching
  inverter as PowMr 4.2kW. It displays a neutral firmware-family name while
  preserving the old name as a compatibility alias, the profile and entity IDs.

- MUST PV/PH18 controls no longer claim local write verification based only on
  cloud-catalog presence. The shared 27-control profile requires Full Control.
  For PV3300 only, the owner has since confirmed four local writes and HA
  readbacks: grid/combined charge-current limits, charge-source priority and
  energy-use mode (#46). Those four are available in Auto; the other 23 and
  other MUST variants remain untested. Updating sends no setting changes;
  review automations that used previously overqualified controls.

- Manual callback identity checks now honor the configured advertised callback
  IP and port, separately from Home Assistant's local listener. NAT overrides
  no longer apply only to later recovery/runtime requests.
- Corrected the issue #6 catalog attribution: PI30 captures from Sumry devices
  do not confirm Yingfa YF6.2K-2K-LEL-IF support. That model is now unresolved;
  generic PI30 support and the independently evidenced issue #27 model remain.

- Keep the configured callback IP when local-interface enumeration fails (#52).
  The default-route address is no longer treated as a complete interface list;
  existing BusyBox and collector-subnet discovery remain unchanged.

- Refreshing the capture dialog no longer waits for an inverter poll or protocol
  search (#49). Refreshing an already-stopped capture also stays local to the
  dialog; neither action extends the capture timer.

- Anenji ANJ-6200-48PL (layout 2/model `0x2300`) now uses its own
  SUB/SBU/SUF/ZEC output-priority table instead of the SMG 6200 enum (#51).
  Readings and the selector agree; existing entity IDs are preserved. The
  owner confirmed all four selections in HA and on the inverter display, so this
  selector is available in Auto. This does not validate grid-export/CT operation.
  Device rejections are still reported, and updating sends no setting changes.

- Capture guidance explains how Read-only mode blocks the temporary collector
  redirect and that Auto is sufficient (#49). It also explains that Refresh
  updates the capture dialog without extending the timer (#43).

- Proxy capture and active device learning now wait for an in-flight poll
  before preparing the collector connection. New polls cannot interrupt the
  preparation or its rollback; unloading waits for startup cleanup before
  closing the link (#43). This fixes a reproduced overlap, not a confirmed
  cause of every reported collector disconnect.

- SRNE polling can recover battery and PV readings through five documented
  short register groups after an explicit illegal-address rejection of the
  combined DC block (#44). Timeouts and malformed responses do not trigger
  this fallback. Missing groups remain unavailable instead of becoming zero.
  The detected read-only family also retains the catalog proof required to
  recreate its sensors after a Home Assistant reload.

- MUST current labels now match the documented nodes: **Inverter Current**,
  **Grid Current**, and **Load Current** (#46). Existing entity IDs and values
  are unchanged; current is not estimated from power and voltage.

- MUST PV3300 reports whole load percent and normalizes battery/grid directions
  for HA energy flows (#46): positive battery power/current means charging;
  positive grid power means importing. These corrections are model-scoped;
  other MUST maps and native inverter-converter power are unchanged. Existing
  confirmed PV3300 entries leave the older generic cached map automatically,
  without deleting entities or rewriting historical energy statistics.

- Generic Modbus catalog detection retains the evidence identifiers needed to
  restore a read-only device profile after a Home Assistant reload.

- Framed collector replies must match both the request's transaction ID and
  function code. An unrelated heartbeat or response can no longer complete a
  collector-management or inverter request merely by reusing its transaction
  ID. Reply devcode/address differences remain supported. This is an independently
  reproduced safeguard, not a confirmed fix for the connection resets in #43.

- MUST PV/PH18 telemetry distinguishes signed inverter-converter power from
  load power (#46). Corrected cumulative PV energy uses a new **PV Energy Total**
  entity in kWh so the old incorrectly scaled statistics are not continued.
  The former **PV Generation Day** reading was elapsed operating days, not
  energy; it is replaced by an optional **PV Charger Operating Days** diagnostic.
  Re-select the new total in Energy Dashboard if you used the old counter.
  Historical statistics are not rewritten. Controls and transport are unchanged.

- Local metadata path checks and missing-override messages handle configuration
  directories reached through symbolic links (#47). Relative paths escaping a
  configured metadata root remain rejected.

- Read-only cloud analysis delivers queued progress updates before its final
  stage, including when a background request completes immediately.

- SmartClient read-only analysis accepts the native device-info array and can
  obtain the history timezone from the same verified collector. Foreign or
  ambiguous identities remain rejected. Background local observation is only
  offered when the bound driver has a register read plan; cloud-only evidence
  remains available for unidentified inverters (#23).

- A recovered inverter payload read clears its old timeout diagnostic. Empty
  scheduled reads and collector metadata updates do not falsely report recovery;
  the diagnostic cannot leak to a replacement inverter (#44).

- Collector endpoint-read failures identify the framed sub-request that failed
  and record session generations. That context now reaches the Support Archive,
  including its collector-management section, rather than remaining only in the
  internal operation record. Later actions cannot inherit an earlier failed
  request, and transport diagnostics omit free-form exception text. Live-endpoint
  checks before proxy capture and transport behavior are unchanged (#43).

- Collector listener shutdown now fences and drains TCP admission before
  clearing its sessions. Reconnecting during an entry reload no longer enters
  the `asyncio.Server` accept/close race or leaves a late socket in a retired
  listener. Collector identity, protocol selection and polling are unchanged.

- Proxy capture now renders its instructions, available actions and default
  selection from the same current collector state, including after a failed
  start. A stale poll snapshot can no longer contradict the reconnect/start
  choice. Live connection and endpoint checks before redirect are unchanged (#43).

- Older entries without a confirmed collector identity can now use the same
  explicit read-only framed/AT identity check as manual setup. Successful repair
  updates the existing entry and its selected connection settings in place;
  failed checks preserve it. Runtime timeout diagnostics no longer imply that
  no TCP connection arrived when identity was not confirmed (#18, #46).

- SMG live voltage, current, frequency, power and temperature measurements are
  ordinary sensors instead of diagnostics, including inherited model profiles
  and OP2 apparent power. Entity IDs, units and default enablement are unchanged;
  settings, protocol information and fault details remain diagnostic (#38).

- Support archives preserve numeric-looking hex sequences in explicitly typed
  wire-evidence fields instead of replacing their bytes with identifier masks.
  Embedded ASCII identifiers remain masked. Short-ASCII archive creation and
  authenticated download are covered for successful, partial, malformed and
  offline reads through real Home Assistant.

- Retired collector readers can no longer deliver buffered replies, identity
  observations or read errors to a replacement connection during slow socket
  shutdown. Auxiliary read results also retain their original session owner.

- Queued collector commands now stay bound to the TCP session on which they
  started. A reconnect cannot redirect an old read, write or UART bootstrap
  to the replacement socket. A confirmed reply followed by normal peer closure
  remains a valid result.

- Closing an old collector socket no longer clears requests that already belong
  to its replacement connection. This covers both framed and AT sessions when
  socket shutdown is delayed.

- Confirmed catalog-backed read-only metadata can now survive an entry reload
  without a controls profile. Schema-only hints with no matching catalog
  evidence remain invalid; this change does not enable inverter writes.

- Callback identity checks now return their borrowed shared-listener reference
  even if sending the trigger fails or the operation is cancelled before waiting
  for a session. Existing session ownership and callback retry timing are unchanged
  (#45).
- Proxy capture now offers an explicit reconnect-and-start attempt when only
  the last connection snapshot is offline and the route is known. The existing
  live endpoint checks still run before any redirect; inverter identification
  is not required (#43).
- Read-only cloud analysis now retains its results for collector-only entries
  with no local inverter driver. Recognized cloud readings no longer cause the
  result-building step to fail while checking local sensor coverage (#23).
  Failure artifacts now also include the selected source, workflow stage and
  exception category without exception messages or credentials.
- Proxy-capture guidance now distinguishes the collector's configured server
  address from Home Assistant's callback address (#43). Capture still requires
  a connected collector and a known endpoint that can be safely restored.

## [0.3.0-beta.5] - 2026-09-09

### Added

- Added a separate **SmartClient / ShineMonitor** source for read-only device
  analysis. It collects exact-identity cloud readings, setting descriptions,
  available daily history and raw-packet fingerprints without changing the collector
  endpoint or sending control commands. Existing SmartESS/DESSMonitor defaults
  and active learning are unchanged; this source does not yet offer active
  verification or a built-in map for previously unsupported PV inverters.
- Added protocol-level fallback profiles for unknown SMG models reporting
  protocol 1, 2, or 11. Protocols 1 and 11 expose 30 compatible basic controls;
  the July 2024 GM6200 protocol-2 document supplies a separate 54-capability
  profile, CT power, schedules, clock and PV-energy decoding. All generic
  controls remain untested and require Full Control; blocked operations stay
  unavailable. Exact model profiles retain their existing behavior.
- Added version-specific, document-backed write profiles for Anenji
  Communication Protocol No. 3-10 variants 3, 4, 5, and 6. The exact HHS-11kW
  Protocol 3 fingerprint can now opt into its documented controls through Full
  Control; all new controls remain untested, and destructive reset/counter-clear
  operations stay blocked.
- Added built-in detection and telemetry mapping for the Sandisolar SD 11KP48V
  WIFI fingerprint (`layout=4`, `model=0x8003`) from issue #13 evidence.
  Its two hardware-confirmed Secondary Priority controls are available normally;
  the other compatible controls remain explicitly untested and Full-Control-only.
- Added a typed support-acquisition boundary so read-only cloud evidence can be
  collected for an identified collector before an inverter driver is known.
- Added 118 opt-in, document-backed settings for the exact Kevolt
  PD0080G-TPM-EU / Deye-compatible 8 kW fingerprint. They remain untested,
  hidden in Auto mode, and disabled by default; six Time of Use schedule fields
  use native Home Assistant time entities.

### Changed

- Marked the documented Anenji `0x8401` Protocol 4 control surface as tested for
  this exact fingerprint after device-owner validation included working OP2
  controls that are not exposed by the vendor apps. The irreversible
  generation-data clear and user-parameter reset actions remain blocked by the
  independent destructive-action safety policy even though the profile is
  treated as compatible.
- Unknown inverter models that report documented Anenji Communication Protocol
  3, 4, 5, or 6 now select the matching protocol-specific telemetry map
  automatically instead of requiring a new exact-model catalog entry. Their
  document-backed controls remain untested and monitoring-only in Auto mode;
  users can opt into non-blocked controls through Full Control.
- Replaced the ambiguous writable `modbus_smg/base.json` profile with one
  explicit, document-backed classic SMG RS232 V1 map shared by compatible
  layout 1/2/11 model profiles. Exact hardware overlays retain their existing
  tested controls and model-only registers. Unknown fingerprints now use the
  compatible protocol profiles described above, not a known model's tested
  write surface. The V1 document version is no longer presented as proof
  that register 184 must contain protocol number 1.
- Rebuilt the Anenji Protocol No. 3-10 telemetry layer as one documented shared
  schema with separate Protocol 3 and Protocol 4 output projections. ANJ-11KW,
  HHS-11kW and Sandisolar fingerprints now select registers by protocol identity,
  never by a zero/non-zero value fallback, while ordinary SMG Protocol 1 devices
  retain their existing map.
- Moved device-support analysis and collector cloud-traffic capture under one
  **Expand device support** menu with separate readiness rules for read-only
  metadata, active learning, and proxy capture.
- Active-learning consent now explicitly covers the temporary collector
  endpoint change, bounded cloud test commands, local interception, and route
  restoration.
- Large Modbus settings surfaces now refresh one compact block per poll and
  keep their cache in non-persisted per-session driver state. Confirmed writes
  update that same cache only after immediate wire read-back.

### Fixed

- A failed temporary proxy or cloud-learning connection no longer disables
  normal collector callback recovery. Auxiliary port conflicts and upstream
  failures preserve the primary listener's status; cancelled cloud-route
  startup also releases its resources and ownership before a retry.
- Collector protocol hints no longer label SmartClient/SmartValue devices as
  SmartESS merely because they expose the same metadata fields. Cloud source
  selection remains explicit and independent of those hints.
- Device-learning credentials preserve intentional password whitespace before
  cloud authentication.
- Modbus exception `03` no longer claims that a rejected write was necessarily
  outside the inverter's allowed setting range. Diagnostics distinguish the
  profile's UI bounds from the device's unexplained rejection; write validation
  and confirmation behavior are unchanged.
- Schema-driven Modbus polling now reports a failed cycle when every runtime
  block fails, instead of publishing an empty successful snapshot. Cached
  settings cannot hide the failure; valid partial telemetry remains available,
  and a disconnected transport stops the sweep immediately.
- Fixed long diagnostic states exceeding Home Assistant's 255-character limit.
  Write-capability sensors now show a count with the full list in the
  `capabilities` attribute; other long texts retain their full value in
  `full_value`. Support archives keep the original data.
- Fixed false rejection of successful secondary-priority schedule writes:
  normal SMG polling now uses the same native capability decoder as write
  confirmation, including HHMM times such as `655` → `06:55`.
- Updated device-registry access for Home Assistant 2026.9, preserving
  entry-scoped ownership, collector links, entity ids and older HA compatibility.
  The current real-HA CI lane now runs on 2026.9.1.
- Moved SMG battery voltage and Protocol 3-10 lifetime PV generation out of the
  diagnostic category without changing registers, entity ids or statistics.
- Corrected the exact Anenji `0x8401` display name to ANJ-11KW-48V-WIFI after
  owner clarification; existing profile keys and the `0x8000` WIFI-P identity
  remain unchanged. The fingerprint is not a parallel-capability test.
- Fixed a framed-transport desynchronization where one unexpected unwrapped
  Modbus RTU response could be combined with the next EyeBond header, consume
  subsequent valid frames, and stall telemetry until the socket was replaced.
  Malformed, oversized, or incomplete frames now close only the affected
  session with a typed diagnostic reason, after which a fresh callback can
  resume normally.
- Preload the SmartESS semantic catalog with the other JSON metadata caches in
  Home Assistant's executor, avoiding a first-use blocking file read from the
  event loop when diagnostics or cloud evidence first resolves a field.
- Restored exact Anenji 11kW identification for the captured
  Protocol 4 fingerprint `layout=4`, `model=0x8401`. Unlike the broad legacy
  heuristic, the new catalog entry affects only this proven fingerprint; it
  uses the documented Protocol 4 telemetry map and its own control profile.
  The old displayed name remains a compatibility alias so an existing entry
  cannot accidentally select the other hardware variant before a live probe.
- Fixed cancellation cleanup for an in-progress inverter driver sweep on
  Python 3.14. Expected late probe failures are now consumed by an owned
  no-fail outcome relay instead of being reported as unhandled event-loop
  exceptions after Home Assistant cancels or replaces the refresh.
- Fixed AT-text collector restart verification by separating the vendor's
  dedicated soft-reset command from its staged-settings apply command. A command
  acknowledgement still does not count as recovery until the old session drops
  and the same collector reconnects on a new physical session.
- Fixed canonical power-flow estimates that could count the same PV watts both
  as home consumption and battery charging when asynchronously sampled
  Protocol 3/4 registers disagreed. Instantaneous routes and their accumulated
  energy now share bounded source/sink budgets and leave unexplained remainder
  unattributed instead of inventing a second power path.
- Fixed stale callback-session inventory that could outlive its physical TCP
  socket, suppress a new callback request, and leave Home Assistant waiting for
  a connection that no longer existed.
- Fixed Protocol 3/4 optional-register polling so one silent collector session
  fails fast instead of expanding into minutes of per-register retries. Support
  archives also refresh their runtime snapshot after a capture reconnect.
- Fixed fully silent callback collectors that open a TCP session without an
  initial payload. Home Assistant now performs one bounded FC=1 identity
  challenge on the exact observed session, accepts only a correlated full-PN
  response, and never falls back to peer-IP routing. Unknown wire dialects are
  tried only on separate callback attempts and separate physical sockets.
- Corrected the canonical grid and inverter power projection for documented
  Protocol 3/4 layouts. Grid Power now comes from holding register 340, with
  protocol-specific output/load blocks; legacy total fields remain diagnostic
  evidence rather than speculative runtime fallbacks.
- Corrected the Kevolt PD0080G-TPM-EU rated-power scale from 80 kW to its
  hardware-confirmed 8 kW rating without changing the stable internal
  fingerprint key or its already-correct battery-value sign.
- Treat a catalog-declared previous model name as the same runtime inverter
  identity after a display-name correction. Unknown and ambiguous aliases still
  fail closed instead of replacing a durable binding.
- Fixed the admission failure menu so switching a failed selected-route attempt
  to manual setup starts a fresh callback transaction instead of raising an
  internal lifecycle error into the Home Assistant UI.
- Preserve the exact collector-management error in the normal Home Assistant
  log when restart confirmation fails during recovery verification.
- Renamed the four optional PI30 Q1 temperature channels to neutral numbered
  names. Clone manufacturers can wire the same protocol fields to different
  physical components, so the integration no longer presents an inferred
  tracker, inverter, battery, or transformer location as a confirmed fact.
- Fixed SMG-family setting confirmation when firmware applies a write after a
  short delay. The integration now records the exact-register read-back and
  subsequent full-poll convergence, never exposes the requested value as if it
  had already been observed, and includes the bounded trace in Support
  Archives for field diagnosis.
- Fixed stale generic-SMG projections that could survive a stronger runtime
  fingerprint and hide the correct model-specific telemetry surface.
- Added typed per-route probe evidence so support diagnostics can distinguish
  framed and raw-serial attempts without exposing endpoints or payloads.
- Kept support evidence and proxy diagnostics available when the collector is
  identified but the inverter driver is still unresolved, while active
  route-owning operations continue to fail closed.
- Fixed AT-primary collectors that accept AT management commands but carry
  inverter payloads in correlated EyeBond FC4 frames. The exact live session
  now negotiates raw serial versus FC4 from replies instead of inferring the
  data plane from model, endpoint, PN, cloud family, or peer address.

### Docs

- Documented the unresolved intermittent cloud-telemetry issue in both READMEs,
  including how to distinguish it from intentional HA-only operation and what
  evidence to collect during an outage.
- Added safe instructions for manually testing the unreleased `main` branch
  without creating a tag or GitHub release.
- Updated device-learning and proxy-capture guides for the current menu names,
  trust boundaries, and recovery behavior.
- Added a Kevolt / Deye-compatible advanced-controls guide covering explicit
  opt-in, read-back guarantees, and deliberately excluded service operations.

### Known issues

- Intermittent vendor-cloud telemetry gaps remain under investigation on some
  **Cloud + Home Assistant** setups, even while local readings continue. The
  fixes above do not establish that these gaps are resolved; see the
  [README guidance](https://github.com/groove-max/ha-eybond-local/blob/main/README.md#known-cloud-telemetry-issue) and
  [issue #13](https://github.com/groove-max/ha-eybond-local/issues/13).

## [0.3.0-beta.4] - 2026-08-25

### Added

- Added a built-in profile for the Anenji HHS 11 kW Wi-Fi inverter family from
  redacted field evidence, including its model-specific entity scope.
- Added exact-session identity bootstrap for silent framed collectors so a
  collector can be admitted without trusting a stale or foreign connection.

### Fixed

- Fixed mixed-protocol collector negotiation so the framed channel remains the
  primary inverter and management authority while AT is used only for
  compatible supplemental metadata.
- Fixed collector metadata ownership and refresh merging so an empty or failed
  supplemental observation cannot erase a current SSID or other live metadata.
- Hardened capability-aware reboot, recovery, driver detection, and device
  routing for E500-class collectors that expose both framed and AT interfaces.
- Fixed Support Archive build diagnostics so the loaded integration version is
  read from the actual package manifest instead of an adjacent runtime folder.
- Replaced collector identifiers in newly tracked regression fixtures with
  synthetic allowlisted values so release privacy validation remains effective.

### Docs

- Added collector-first setup and runtime inverter-detection guides covering
  discovery results, background discovery, Fast versus Full protocol checks,
  polling, controls, UART management, and entity availability.
- Updated device-learning, proxy-capture, remote-network, and Support Archive
  instructions to match the current options flows and safety boundaries.
- Added a plain-language legend to the generated inverter model catalog and
  strengthened documentation checks for the current public workflows.

## [0.3.0-beta.3] - 2026-08-24

### Added

- Added a strict typed-telemetry boundary between drivers, runtime state, Home
  Assistant entities, derived energy, diagnostics, and support tooling. Values
  now retain their source and observation state instead of being passed through
  one broad untyped mapping.
- Added focused architecture guards and a tiered validation command for fast,
  affected, full-unit, real-Home-Assistant, and two-lane release checks.
- Added a fixture-backed release-readiness gate that refuses publication when
  required hardware evidence is missing or no longer replays cleanly.
- Added a provider-neutral **Expand support for this device** workflow. Users
  choose read-only analysis or advanced active verification first, then choose
  a compatible SmartESS, DESSMonitor, or ValueCloud API without silent
  cross-provider fallback.
- Added bounded SmartESS and DESSMonitor history evidence plus an optional
  background series of local read-only snapshots. Cloud labels remain hints;
  no local sensor or register binding is created without local proof.
- Added advanced diagnostic-command scenarios in the options flow and as a
  Home Assistant action, with explicit write confirmation and a short-lived,
  entry-scoped download for the redacted result.

### Changed

- Unverified manual attempts no longer create **Pending device** entries. The
  setup flow now keeps failures inside the active flow and offers retry or
  background discovery; an identified session can then be added through the
  normal collector admission path.
- Collector admission, callback continuation, recovery verification, endpoint
  switching, runtime orchestration, config/options flows, transport, proxy
  capture, and device learning now use explicit package boundaries. This is an
  internal reorganization with no configuration-path migration required.
- Cloud-traffic tools are hidden for local-only ESP EyeBond Collector firmware,
  while its local endpoint, connection, UART, diagnostics, and Wi-Fi controls
  remain available.
- Device-support analysis now defaults to read-only evidence. Active
  verification, temporary cloud routing, and applying locally proven controls
  remain separate, explicitly confirmed steps.
- Proxy capture duration, start/stop, recovery, live status, and saved downloads
  are managed through one options-flow screen instead of separate device
  entities.

### Fixed

- Restored Anenji point-read identity detection and made late inverter
  identification reload the entity set without losing the established
  collector session.
- Fixed callback and inbound admission around silent collectors, shared/NAT
  peer addresses, routed collector addresses, exact-session ownership, and
  cancellation cleanup. A stale or foreign connection can no longer substitute
  for the collector selected by the user.
- Fixed a discovery-flow completion race that could create the entry and then
  show **Invalid flow specified** in Home Assistant.
- Hardened connection-profile switching and recovery: callback-listener routes
  and direct collector endpoints remain distinct, endpoint formats without an
  explicit port stay valid for collectors that require them, and a failed
  transition keeps enough durable state for a safe retry.
- Fixed slow cloud-evidence reads blocking the Home Assistant event loop and
  tightened callback-listener cleanup during replacement, cancellation, and
  shutdown.
- Fixed proxy-capture startup after the coordinator package split and preserved
  safe, localized cloud failure reasons when device learning cannot finish.
- Fixed DESSMonitor login/provider validation, partial device reads, history
  pagination and time-basis handling; fixed SmartESS history collection and
  monotonic progress so long cloud waits no longer make the progress bar move
  backwards.
- Fixed cancelled inverter-detection and cloud-learning tasks so their expected
  cancellation cannot surface later as an unhandled task exception.
- Hardened diagnostic result downloads: only the redacted shareable copy is
  served by the signed API route; raw local results remain outside `/config/www`.
- Fixed sensor, capability, collector-endpoint, cloud metadata, and derived
  energy projections so they all publish from the same validated runtime
  snapshot.
- Fixed offline and reload startup so persisted inverter metadata creates the
  model-specific entity set before a disconnected live refresh can replace it;
  removed a self-waiting entity-migration timeout from the same lifecycle.
- Fixed PI30 serial identity handling: repeated factory placeholder values stay
  diagnostic-only, supported extended serials are read through QSID, and stale
  serial metadata is removed instead of being exposed as device identity.

### Docs

- Reworked the English and Ukrainian setup guides around collector-first
  onboarding, one bounded scan, runtime inverter detection, the current
  connection/profile menus, and provider-neutral device-support analysis.
- Updated the proxy capture, remote/NAT, Support Archive, collector management,
  and release-validation guides; added a dedicated diagnostic-command safety
  guide and an automated public-link/anchor/index check.

### Migration

- Existing obsolete **Pending device** config entries are removed automatically
  during integration startup. They never owned a verified collector session or
  endpoint, so removing them does not reconfigure the collector.
- Existing normal collector entries require no manual migration. Their saved
  connection strategy, endpoint, recovery proof, detected inverter, and entity
  registry identities are retained.
- Obsolete proxy start/stop buttons and the proxy-duration entity are removed
  from the entity registry. Existing or interrupted captures remain recoverable
  from **Configure → Cloud traffic tools → Capture collector traffic**.

## [0.3.0-beta.2] - 2026-08-18

### Added

- Added a **Show discovered devices again** action to the
  **EyeBond Local — Discovery** entry. It clears only temporary in-memory
  discovery suppression and immediately rechecks connected, unconfigured
  collectors without restarting Home Assistant or the collector.
- Added a persistent **EyeBond Local — Discovery** service entry so passive
  callback discovery remains available after all collector entries are removed
  and across Home Assistant restarts.
- Added model-specific support backed by protocol documents and sanitized
  hardware evidence:
  - **Gootu GT-H2436M14P5** — exact G-ASCII fingerprint, telemetry, and only the
    charging-priority writes confirmed by the captured device.
  - **Kevolt PD0080G-TPM-EU 8 kW** — exact Deye-compatible high-register
    fingerprint and read-only three-phase, PV, battery, generator, and energy
    telemetry.
  - **Anenji ANJ-11KW-48V-WIFI-P** — documented Secondary Output Priority
    read-back; writes remain conditional and appear only in Full Control until
    hardware confirms them. Its separately confirmed Secondary Charging
    Priority remains available.
  - **Yingfa YF6.2K-LEL-1B** — a separate commercial model record and replay
    evidence confirming the existing PI30 MAX runtime path.
- Added collector-first onboarding: setup saves the identified collector, then
  runtime detection identifies the inverter and creates its entities on the
  owned session.
- Added one bounded network scan that combines broadcast responses, reachable
  local addresses, and already connected unconfigured collectors. The old
  quick/deep split is no longer presented to users.

### Changed

- **Collector connection is now presented as one product-level operating
  profile:** **Cloud + Home Assistant** keeps the vendor cloud working and asks
  the collector to connect when needed; **Home Assistant only** verifies a
  permanent collector connection and stops normal cloud reporting.
- Switching profiles is a verified endpoint transaction. Home Assistant records
  the previous cloud endpoint when it can, checks that the same collector PN
  returns, and retains a recoverable transition state if activation is
  interrupted.
- Proxy capture and device learning now share one exclusive cloud-traffic
  operation path. New operations start from **Cloud + Home Assistant**, restore
  the original endpoint on exit, and retain explicit recovery state if restore
  cannot be confirmed.
- Inverter protocol selection is now a runtime concern. When more than one
  protocol genuinely matches, the options flow offers the proven candidates
  instead of persisting a speculative setup-time identity.
- The legacy writable **Collector Operation Mode** is retired. Its existing
  entity identity is retained only as a read-only operating-profile view for
  compatibility.
- Remote / NAT collectors are identified and owned by collector PN and exact
  session, never by peer IP. Multiple collectors behind one router remain
  distinct.

### Fixed

- PI30 polling now uses its own measured `2s` lower bound instead of inheriting
  the generic ASCII `10s` floor. Manual recommendations use the same
  driver-owned policy and therefore reflect the observed cycle duration.
- Kept one passive-discovery flow alive while a short collector PN is enriched
  to its full PN, instead of replacing the flow underneath the Home Assistant UI.
- Fixed the failed inbound-verification and discovery-listener options steps so
  Home Assistant no longer reports `Invalid flow specified` / `UnknownStep`.
- Preserve the full runtime profile and controls for a previously detected,
  high-confidence inverter when a startup catalog probe temporarily times out;
  the saved model is resolved through one unambiguous full catalog surface and
  remains provisional until live detection confirms it.
- Fixed 24 V Anenji control validation so model-specific 48 V limits no longer
  reject valid writes before the inverter can validate them.
- Fixed duplicate placeholder inverter serials collapsing separate
  collector-PN devices.
- Fixed signed SMG output-power decoding and clamped negative idle noise.
- Added the confirmed PI30 MAX `MCHGC` / `MUCHGC` charge-current controls.
- Hardened silent callback identification, same-IP/NAT admission, cancellation,
  ownership handoff, and recovery so stale or foreign sessions cannot be saved
  as the selected collector.

### Migration

- **Existing entries are migrated automatically** to the new connection settings
  the first time they load — no manual reconfiguration is needed.
- **Your collector's server endpoint is not touched on upgrade.** If it pointed at
  the vendor cloud, it still does; if it pointed at Home Assistant, it still does.
- **Remote / NAT collectors are identified by their PN, not their IP address.**
  Two collectors behind the same public IP stay distinct, and a collector's public
  IP is never used as its identity.
- If a collector's vendor app stops showing data because it was pointed at Home
  Assistant only, use **Restore previous collector endpoint** to bring it back.
- If anything looks wrong after the upgrade, open the integration's **Configure**
  menu and create a **Support Archive**, then attach it to a GitHub issue.

## [0.3.0-beta.1] - 2026-07-06

### Added

- Added a **catalog-driven generic Modbus driver**: supporting a new Modbus inverter family
  is now a declarative device pack (identity anchors + register schema JSON) instead of a
  Python driver. Detection uses plausibility anchors (device-type codes, rated power, value
  envelopes) so one pack covers a whole family, and electrical variants (24 V vs 48 V) never
  fork the map.
- Added four inverter families from vendor protocol documents. These are
  **datasheet-based and not yet confirmed on hardware** — telemetry should work out of the
  box, and we would love a support package from early adopters:
  - **Sandi Aohai FSA** (read-only telemetry).
  - **Growatt SPF** off-grid series (telemetry + controls).
  - **Deye single-phase LV storage hybrids** (SUN-3/3.6/5/6K-SG04LP1 class; telemetry +
    controls). String inverters and microinverters share the wire protocol but not the
    register meanings, so detection strictly gates on the storage device type.
  - **Solis / Ginlong storage hybrids** speaking the ESINV energy-storage protocol
    (read-only telemetry; the public protocol document ships without control registers).
- Added **untested controls** as a first-class support state: controls derived only from a
  vendor document and never corroborated by cloud evidence or hardware are hidden in the
  default control mode and appear only when the user explicitly selects **Full control**.
  Growatt SPF and Deye LV ship their control sets this way (priorities, charge-current limits,
  grid/generator charge enables, and similar settings).
- Added **model-specific control surfaces** for three EyeBond/SmartESS-collector inverters,
  cross-referenced from cloud evidence and vendor register maps:
  - **MUST PV/PH18** now exposes a control surface built from the SmartESS cloud
    device-settings catalog and the vendor 1.4.15 register map — output voltage/frequency,
    energy-use mode, grid-protection standard, charge-source priority, battery type, PV/grid/
    combined charge-current limits, discharge current, and the battery voltage windows. The
    20 controls the cloud exposes ship visible in the default control mode; datasheet-only
    settings the cloud does not expose (grid charging, the battery-equalization block) stay
    in Full control. Every control reads back its current value. Hardware write confirmation
    is still pending a tester report, and the inverter validates its own writes (a locked or
    absent register self-disables).
  - **Aninerel ANL-4200T-24L-W-PRO** binds a model-specific full-control surface instead of
    the read-only family fallback; a tester confirmed writes on hardware, so the
    family-proven SMG settings are visible in the default control mode. Battery-voltage
    windows are left wide because this is a 24 V unit and the family templates carry 48 V
    windows, so the inverter's own validation is the authority.
  - **SMG family 4200 variant** (a new SMG model) ships controls graduated from a full
    shadow-learning run that correlated the SmartESS cloud's writes to real registers
    (input/buzzer/LCD/boot mode, output voltage/frequency, and mains/off-grid battery
    low-voltage protection).
- Added a **raw AT wire-evidence probe** to support archives for `at_text` collectors: when
  detection fails on a raw-serial ASCII collector, the archive now records a bounded PI30 and
  G-ASCII read sweep with per-command request/response bytes, and the collector diagnostics
  surface the raw request/response counters from the AT connection.
- Added a **transactional inverter-link baud sweep** to the deep scan for ESP EyeBond
  Collector bridges: when the inverter stays silent on the configured UART speed, the scan
  walks the candidate speeds a protocol family declares, probing only the drivers expected at
  each speed, and always restores the original speed. This finds e.g. SRNE/MUST-class units
  on 19200 behind a bridge provisioned at 9600 (ESP32/ESP8266 bridges only; bk72xx UARTs are
  fixed at runtime).
- Added Modbus **input-register (FC 0x04) support** to the shared Modbus core, plus new
  decode features packs needed: per-spec raw offset (Deye-style `(raw-1000)*0.1`
  temperatures), low-word-first 32-bit counters, and divisor-implied precision.

### Changed

- Detection internals were consolidated around single owners: one anchor-matching semantic,
  one resolution engine (the compiled decision tree), one decision-DAG walker shared by all
  catalog probers, and one register decoder shared by SMG, SmartESS, and the generic packs.
  Along the way a real mis-detection was fixed: integral-float signature values
  (`220.0` vs `220`) could push a known LVYUAN unit into the read-only family fallback.
- The deep-scan silence verdict is now grounded in transport-observed responses instead of
  driver-reported outcomes, so "no supported device" and "device never answered" are
  distinguished honestly.
- Switching the control mode now reloads the config entry, so control entities that only
  materialize at platform setup (the untested/Full-control set) appear and disappear
  immediately instead of after a manual restart.
- Support packages are now uniformly share-safe: every archive member masks long numeric
  identifiers (collector PN, serial numbers) with the same rule, including identifiers
  embedded in hex payload dumps; replay fixtures keep an anonymized twin, and the manifest
  always references the real archive file.

### Fixed

- **MUST PV/PH18 battery power vs current**: register 25274 is the battery *current* (A),
  which a third-party map mislabeled "Battery_Load"; it is now exposed as Battery Current,
  and the vendor's actual "Batt power" register 25273 is exposed as Battery Power (W).
- **MUST PV/PH18 control read-back**: the settings blocks were widened to gap-free register
  ranges so the inverter no longer rejects them, and every control decodes its current value
  (previously the wide blocks spanned absent registers and left the controls blank).
- Pack control entities are registered enabled by default, so a device that exposes its pack
  controls no longer needs each entity enabled by hand; the enabled-defaults self-heal
  re-enables entities that a previous version had left disabled.
- **ESP EyeBond Collector bridges**: the Home Assistant callback endpoint written into the
  collector is now always the entry's own listener port (a proxy-template port could
  previously leak into the collector and strand it), and bridge entries always resolve to the
  framed transport profile — both at onboarding and through runtime reconciliation — fixing
  scans that silently probed the wrong protocol after SmartESS-style metadata answers.
  Endpoint changes pair best with esp-eybond-collector **v0.1.8**, which defers the endpoint
  apply until the acknowledgement is flushed.
- **Collector transport lifecycle**: a replacing collector session can no longer tear down
  its successor (previously a live collector could "vanish" until it redialed); teardown no
  longer inherits a dead peer's TCP timeout or a swallowed task cancellation (both could hang
  Home Assistant shutdown); unidentified callback sockets are parked under a watcher instead
  of lingering unwatched where a dead socket blocked same-IP routing; and the byte-shape
  sniff defers to registered per-PN session owners.
- **Phantom daily grid import on SMG-class hybrids**: the power-flow split now trusts the
  charger's own PV measurement over headroom derived from an under-reading `pv_power`
  register. A PV-only system no longer accrues fake grid-import energy.
- Onboarding fixes from a deep review pass: the scan aggregator no longer cancels an
  extendable deadline based on a stale snapshot, probe logs survive scan errors, a slow first
  refresh no longer blocks entry setup, restricted re-scans no longer spend probes on
  excluded drivers, and explicit `decimals: 0` is honored in register decoding.

## [0.2.0] - 2026-07-02

### Added

- Added first-class support for the community **ESP EyeBond Collector** virtual bridge
  (firmware for inverters without a factory collector). The bridge is detected from the
  collector hardware-version token read through FC=2 parameter 6
  (`collector_hardware_version = esp-collector/<version>/<platform...>`); detection never uses
  the collector PN, devcode, or factory firmware-version string, and no extra AT probe is sent
  during detection. A detected bridge is shown as an honest **ESP EyeBond Collector** device
  (manufacturer, model, firmware version, and project link) and its cloud-only actions —
  device learning / shadow learning, proxy capture, and cloud-assist actions — are hidden
  unless a future firmware explicitly advertises cloud capabilities. Its collector operation
  mode is fixed to **Home Assistant only** (the Cloud + HA choice is not shown), and reverse
  discovery stays on so it can reconnect. Local actions (runtime settings, diagnostics, and
  Change Collector Wi-Fi) stay fully available. Already-onboarded bridges keep working from
  their persisted bridge identity; fresh bridge onboarding requires esp-eybond-collector
  firmware that emits the `esp-collector/<version>/<platform...>` token.
- Added an adaptive sensor refresh scheduler. New entries default to
  **Automatic** refresh, where EyeBond Local chooses the next poll interval from
  the observed device response time and protocol-specific limits; **Manual**
  refresh keeps the existing fixed-interval behavior for upgraded entries and
  users who want a fixed cadence.
- Added collector diagnostics for poll mode, current/next interval, poll
  duration, utilization, recommended interval, and scheduler delay.
- Added poll-context diagnostics so collector-only, detection, and runtime
  polling cycles are visible separately.
- Added an offline device identification catalog: inverters are now identified by a
  deterministic register fingerprint (protocol layout + model code + rated power) with explicit
  support tiers, and the catalog — not heuristics — decides which schema and controls apply.
- Added a detection summary step to onboarding: after the scan you see the identified model,
  its support tier (full / partial / not recognized), and what to do next, before the device
  is created.
- Added canonical power-flow telemetry for the SRNE and MUST PV PH18 drivers: `pv_power`
  (SRNE: PV1+PV2 sum, MUST: solar-charger power), signed `battery_power` (SRNE register 270,
  MUST register 25274), and the six `*_to_*_power` flow-split sensors now populate from
  registers these drivers already poll, so the power-flow card renders fully for both
  families. SRNE has no grid-power register and MUST has no battery-SOC register, so those
  two slots stay empty until the registers are identified.
- Added a guided control-discovery wizard ("Add controls (device learning)") for partially
  supported and unrecognized inverters: one linear flow (consent → vendor-app sign-in → progress
  → review → apply) replaces the old technical action menu. Sessions are fail-closed: the
  collector is always restored even when a run fails.
- Added read-sensor learning: during a learning session the integration also captures which
  registers the cloud reads, binds cloud sensor labels to registers by value correlation and
  enum matching, and can apply the learned read sensors even when no controls were selected.
- Added new supported models from community-donated captures: **Anenji 6200 (dual output)** —
  full support including second-output telemetry (power, apparent power, load, voltage,
  cut-off SOC, overload threshold) and an **Output 2 on/off switch** — and **Anenji 6200**
  (single output, full support with the SMG control set).
- Added more supported models: **Anenji ANJ-4000W-24V** (full SMG telemetry), and read-only
  telemetry support for **MUST PV18**, **SRNE-compatible Modbus** inverters, and **LVYUAN**
  units on the new **SmartValue / EyeBond G-ASCII** protocol. The full, always-current device
  matrix is the generated [inverter model catalog](docs/generated/INVERTER_MODEL_CATALOG.generated.md).
- Added collector **callback identity routing**: collector callbacks are routed by collector
  identity (PN) instead of peer IP, so several collectors behind one router/NAT are tracked
  separately, and a collector callback-identity diagnostic sensor surfaces the routing state.
- Added bit-level write capabilities: controls that own a single bit of a shared register are
  written read-modify-write, preserving the other bits (this enables the Output 2 switch).
- Added a memory guard to learning: on memory-tight hosts the scan refuses to start
  (`insufficient_memory`) instead of risking an out-of-memory crash.
- Added a contribution toolchain for donated captures: contribution record builder, vetting
  tool, and a GitHub issue template for sharing support packages.
- Added a validation toggle (`EYBOND_FORCE_UNSUPPORTED=1` env var, or a
  `force_unsupported.flag` sentinel file in the HA config data dir) that treats every model as
  unsupported so the learning flow can be exercised on a fully supported device.
- Added a developer-directed **diagnostic command runner** — the
  `eybond_local.run_diagnostic_commands` action and an "Run diagnostic commands" options screen
  (shown only with Home Assistant Advanced Mode) — that runs a small read/`write`/`write_bit`/
  `ascii` scenario against the inverter over the existing collector connection, for adding or
  debugging device support. It never changes config-entry settings, runs one scenario per entry
  at a time, and requires an explicit `confirm_write` before any scenario that writes to the
  device. Results are saved locally; the shareable copy has known identifiers redacted.

### Changed

- Deep scan is now a real extended detection path instead of a lightly longer quick scan:
  it keeps structured evidence for each target, does not stop a target batch after the first
  matched inverter, uses a distinct extended timeout budget, and surfaces detection timeouts
  separately from ordinary collector-only results.
- The deep-scan time budget is now derived from the registered drivers' own signature and
  probe budgets instead of a hand-maintained constant that was smaller than the worst-case
  driver sweep, and each connected target gets its own sweep deadline so one slow target
  cannot starve the identification of another. Together these remove the main cause of
  connected collectors finishing as "detection ran out of time".
- Driver detection now uses the protocol metadata a collector reports (mapped through the
  protocol catalog, not a hardcoded family list) to probe the matching local driver first.
  Previously the probe order fell back to the registry order when the signature pre-pass
  did not match, so a PI30-family inverter could burn most of the deep-scan budget on
  Modbus drivers before its own driver was ever tried.
- Deep detection now records a per-driver probe log (driver, elapsed time, outcome) into
  the detection evidence and the created entry (`detection_probe_log`), so real
  installations produce the data needed to validate and tune the per-driver probe budgets
  instead of guessing.
- The driver-choice step was made human-readable: options are now
  "model — driver (recommended)" with the measured identification time per candidate,
  the raw probe-route digits are gone (the device address is shown only when two
  candidates differ by nothing else), and the summary explains that protocols can
  differ in polling speed. Candidates show the localized driver display names
  ("SmartESS 0925 / Modbus", "SMG / Modbus", "PI30") instead of internal keys, and the
  missing English fallback label for the SmartESS-local driver in the driver selector
  was added.
- After a deep scan the repeat action is labeled "Repeat deep scan" (repeating always
  re-ran the same scan mode, but the generic label made it look like a quick scan and
  sent users through the advanced menu to reach deep scan again).
- Scan targets whose probe was deliberately cancelled because another target already
  matched are no longer reported as detection timeouts: they carry the dedicated
  `cancelled_first_match_found` evidence status, keep what was learned about the
  candidate, and present by their actual state (collector replied / connected) instead
  of "detection ran out of time".
- The scan-results screen lets you add a found device directly: the device list and the
  follow-up actions (refresh, advanced setup) live in one selector, replacing the extra
  "Add detected device" menu hop and its separate selection step.
- Deep scan now starts immediately when the selected interface has a known, normally
  sized network; the intermediate confirmation step remains only where the user has a
  real decision to make (a large subnet, or an unknown network).
- The deep-scan identification headroom now sits on top of the discovery budget instead
  of sharing one ceiling with it, so scanning a /16 network (whose discovery alone takes
  ~14 minutes) no longer consumes the identification budget.
- Collectors owned by existing entries are now visible in the scan results as
  "Already added" (previously the unprobed marker was filtered out of the list, so the
  summary claimed zero configured devices).
- The scan-results list was decluttered: the status chip is not repeated in the details
  (no more "SmartESS hint — ... SmartESS metadata ... collector connected"), the
  "Unconfirmed inverter" filler is gone, serial numbers are shown only when known, and
  confidence is lowercased mid-line.
- The deep-scan time budget now follows the discovered work instead of being fixed
  upfront: every collector that connects and is admitted for identification extends the
  shared scan deadline by one full driver-sweep budget (bounded by a 15-minute runaway
  ceiling). A site with many inverters gets one sweep per collector instead of all of
  them starving on a budget sized for one or two.
- Scans no longer probe collectors that already belong to a configured entry: probing
  stole the collector's callback session from the running entry and burned the shared
  scan time budget on devices that cannot be added again anyway. Such collectors are
  listed as "Already added" without being touched.
- A collector that dials back in now triggers an immediate refresh when the entry is not
  bound, instead of idling until the next scheduled poll — after failed detection cycles
  that could be more than a minute away. Together with the next change this removes most
  of the "one update, then unavailable for a minute" churn right after adding a device.
- Consecutive failed refresh cycles no longer re-run the full (slow) collector AT metadata
  sweep every time: the caches are invalidated once per outage, and collector liveness is
  proven with the cheap framed query when available. This also stops the failed-cycle
  duration — and therefore the retry backoff derived from it — from being inflated by our
  own metadata reads.
- Deep scan now keeps every successful local driver/protocol probe for the same device.
  When one inverter responds through multiple protocols, onboarding shows a driver choice
  step with the successful candidates instead of silently keeping only the first match.
  Choosing an alternative keeps the full probe metadata (SmartESS details included) and
  re-runs the confirm-time detail refresh with the chosen driver, and if the deep-scan
  time budget runs out mid-probe the candidates found so far are kept instead of being
  discarded with a bare timeout.
- New entries persist detection evidence (`detection_depth`, `detection_status`,
  `detected_probe_route`, and the candidate driver list when more than one protocol
  matched) so the support package can explain how a device was onboarded.
- Onboarding UX overhaul: the welcome form is gone, the happy path is decluttered, cloud
  assist is an explicit optional choice (never an interstitial), developer tooling is
  removed from the options flow, and long wall-of-text screens were rewritten into short
  actionable guidance (en/ru/uk).
- Unknown-but-SMG-family inverters now onboard at the partial tier with base read sensors and
  a clear pointer to device learning, instead of being rejected with
  "no supported driver matched".
- Inverter-communication loss during detection now surfaces as "inverter link down / retry"
  instead of a false "no supported driver matched".
- Startup is lighter: metadata catalogs are warmed off the event loop, removing blocking file
  reads during driver detection (matters on slow or throttled hosts).
- The runtime settings flow now hides the fixed poll interval while Automatic
  refresh is selected and shows it only for Manual refresh.
- High-utilization warnings now point Manual-mode users either to a larger
  interval or to Automatic refresh.
- Automatic refresh no longer learns from collector-only, offline, or inverter
  detection cycles, so a missing or unsupported inverter does not permanently
  inflate the normal runtime poll interval.

### Fixed

- The poll-debugging diagnostic sensors (Poll Phase Breakdown, Refresh Phase Breakdown,
  Slowest Driver Requests) are disabled by default — enable them per collector when
  chasing a slow poll — and all of them live on the collector device (the refresh
  breakdown and slow-requests sensors previously landed on the inverter device).
- Added "Refresh Phase Breakdown" and "Slowest Driver Requests" diagnostic sensors: the
  runtime refresh reports where its time went (collector metadata, driver detection,
  driver read, snapshot build) and the SmartESS-local driver reports its five slowest
  register requests per cycle with outcomes.
- Added a "Poll Phase Breakdown" diagnostic sensor: each poll cycle reports where its
  wall-clock time actually went (network reconcile, session profile, runtime refresh,
  snapshot profile, endpoint reconcile), so a slow cycle is explained by a sensor read
  instead of a packet capture.
- The Collector Protocol Asset ID and Collector Devcode diagnostics no longer flip
  between two values every cycle. Parameter 14 on some collectors returns a composite
  serial-protocol config string ("02FF,0,0,#0#") — the id is now parsed from its first
  field, and an asset id is claimed from parameter 14 only when the protocol catalog
  knows it, so it cannot fight the asset id the bound driver reports. The devcode
  diagnostic now shows the collector's stable heartbeat devcode instead of the devcode
  of whatever frame happened to arrive last.
- Whether a collector answers the AT metadata channel at all is now a learned per-device
  fact, like unsupported inverter commands: framed collectors tunnel AT via raw
  passthrough and only some firmwares support it, so after two evidence-gated failures
  the channel is skipped entirely (persisted as `collector:at_metadata`, cleared by the
  same "Re-check Supported Commands" button). Collectors where AT-over-passthrough works
  (Wi-Fi scan, signal metadata) keep it.
- Fixed the actual cause of the stable ~60-second poll cycles on EyeBond collectors with
  a framed callback session: the collector AT-metadata sweep (12 commands: DTUPN, ATVER,
  WFSS, ...) ran against an AT channel that never answers, burning a full request timeout
  per command, and the empty result was never cached — so the sweep repeated every
  cycle. The sweep now aborts after the first timeout (a dead AT link times out for
  every command), and its retry cadence is keyed on attempts instead of successful
  results. The refresh-phase diagnostic additionally splits collector metadata into its
  framed (FC) and AT parts.
- The SmartESS-local (Modbus) driver applies the same unsupported-command memory to its
  register blocks: a bulk read the inverter rejects or ignores was retried every cycle
  (block failures never marked the block as read), spending most of a ~60-second poll on
  consecutive request timeouts while the wire carried only a few seconds of real traffic.
  Rejected blocks and dead fallback registers are now remembered per device
  (`block:config`, `register:5005`, ...), the capability values keep coming from the
  cheap single-register fallbacks, and the same "Re-check Supported Commands" button
  clears the memory.
- The ASCII drivers (PI30, PI18, EyeBond G-ASCII) no longer re-send unsupported commands
  on every poll cycle. On inverters that only answer the core command set, every optional
  or energy command burned a full request timeout each cycle, turning a ~2-second poll
  into a ~60-second poll. A command that fails twice — in cycles where the device
  answered something else, so a link outage never counts as evidence — is marked
  unsupported for this device permanently: the learned set is persisted into the config
  entry (`driver_unsupported_commands`), survives restarts and reconnects, and is shown
  as a diagnostic value. A new "Re-check Supported Commands" diagnostic button clears the
  learned set and probes everything again (for example after an inverter firmware
  update).
- One collector seen through two scan sources (the configured-IP marker plus a
  PN-carrying callback-session result) is now collapsed into a single scan line; the
  PN-carrying duplicate wins so the line keeps the identity.
- Collector callbacks that no config entry owns are now parked (held open passively,
  bounded and with a TTL) instead of being closed after classification. Closing made the
  collector firmware redial within seconds, producing a permanent connect/close loop for
  collectors whose entry was removed; a parked callback also stays instantly claimable by
  a scan or a newly added entry, including its already-received identity bytes.
- A collector whose management link answers but whose inverter sends no heartbeat is no
  longer reported as offline. The runtime now separates the two layers: collector-level
  sensors keep updating, the state becomes `driver_unbound` with the new
  `inverter_heartbeat_missing` code (instead of the misleading `collector_heartbeat_timeout`),
  and a bound inverter still goes through the normal reconnect/recovery path. This fixes the
  esp-collector bridge appearing stuck as "waiting for collector" after a power cycle even
  though its TCP session was live.
- Stale UDP discovery details (`collector_udp_reply`, `collector_udp_reply_from`) are now
  dropped when the collector goes offline instead of being shown from the previous session.
- The manual-mode high-utilization warning no longer misfires after a device outage. Cycles
  that bound the driver or recovered the collector connection measure that recovery work,
  not the normal poll cost, so they are now excluded from the warning streak, from the
  poll-duration statistics (average/max/recent sensors), and from the adaptive scheduler's
  learning samples — a device coming back online no longer inflates the reported
  utilization or the recommended minimum interval. The warning is also dismissed
  automatically once polling stays within the configured interval again.
- Device learning now actually works on the partial / unrecognized tier it targets. Two
  coupled defects made it unusable there: those devices silently inherited the full controls
  profile (so overlay generation deduped against the wrong base), and the readiness check kept
  reporting `missing_effective_metadata_snapshot` because that tier never persists a snapshot.
- Changing the collector Wi-Fi no longer fails with
  "collector_listener_bind_failed … address in use" while the entry is loaded.
- Guided control discovery is more robust: closing the dialog mid-scan now still restores the
  collector route (fail-closed), a single bad cloud value can no longer abort a successful run,
  a successful-but-empty run is no longer shown as a failure, and re-running the wizard no
  longer shows the previous run's results.
- The Output 2 / bitmask switches no longer get permanently blocked when a transient read error
  happens while toggling them.
- Partially supported devices: the add flow now tells you the next step to unlock controls,
  and the learning consent dialog is correctly translated (ru/uk).
- Removed a harmless but noisy "Unable to remove unknown job listener" error on unload.
- Catalog entries are validated on load (support tier and its controls-profile invariant), so a
  malformed entry fails fast instead of silently degrading onboarding.
- Privacy: all real device identifiers (collector PNs, serials, credentials, network details)
  were replaced with synthetic stand-ins across tests and catalog provenance, and a guard test
  now fails the suite if a real-looking identifier enters the source tree.

### Performance

- Lighter coordinator refresh on resource-constrained hosts: metadata base-name resolution is
  cached instead of reading overlay files from disk every poll, the shadow-learning session
  state is no longer re-read from disk every refresh, and redundant per-poll Modbus reads on
  multi-output variants were removed.

### Docs

- Updated the README hardware table, device-learning guide, and setup walkthrough (en/uk) for
  the catalog-based identification, the guided learning wizard, and the new Anenji 6200 models.

## [0.2.0-beta.1] - 2026-05-12

### Beta Notice

- This is a prerelease for the 0.2.0 line; install it only when testing the new collector-first onboarding, local callback ownership, and collector operation mode flows.
- Keep a Support Archive before reporting collector matching, callback ownership, proxy capture, or inverter detection issues.

### Added

- Added a collector-first onboarding flow with collector network choice, optional Bluetooth Wi-Fi provisioning, scan-interface selection, and clearer quick-scan / deep-scan / manual-setup branching.
- Added separate collector device management with collector operation mode, Wi-Fi change, restart, proxy capture, and collector-scoped diagnostics.

### Changed

- EyeBond Local now presents collector and inverter devices as separate parts of one installation, with user-facing runtime settings centered on collector mode and control mode.
- User-facing setup and runtime copy now explain the two everyday collector modes, `Cloud + HA` and `HA only`, in plain user terms.
- Support artifacts now split collector, inverter, and integration roles so beta reports are easier to triage.

### Fixed

- Switching between `Auto` and `Full Control` now reloads the entity set correctly instead of leaving stale expert entities behind.
- Collector callback endpoint override is available again in `Full Control`, and hidden full-control entities are cleaned up correctly when returning to safer modes.
- Legacy EyeBond cloud endpoints now resolve with the legacy port default when only the host name is known.
- Legacy collector signal entities are cleaned up from existing installs instead of remaining visible after their defaults changed.
- Removed collector entries and Home Assistant Core restarts now close owner-specific callback sockets and avoid accepting orphan collector callbacks.
- Local onboarding no longer offers cloud assist before creating a local entry, and HA-only mode applies its callback binding silently.

### Docs

- Updated the English README around the new onboarding flow and collector modes, added a public collector-management guide, refreshed the docs index, and replaced outdated setup screenshots.

## [0.1.53] - 2026-04-25

### Added

- Collector diagnostics now track connection churn, dropped pending requests, disconnect reasons, and discovery restarts to make local write-path contention easier to diagnose.

### Changed

- Declarative SMG runtime gates now surface advisory warnings instead of locally hiding or hard-blocking controls; the inverter response and immediate readback confirmation are now the final authority for non-action writes.

### Fixed

- Non-action writes no longer report silent success when the refreshed value stays unchanged; EyeBond Local now raises an explicit `write_not_confirmed` error after readback.
- Temperature sensors backed by the affected PI18 and Anenji schemas now report `°C` instead of plain `C`.

### Docs

- Updated the English and Ukrainian READMEs plus the SMG support matrix to describe advisory runtime warnings, explicit readback confirmation, and the new collector contention diagnostics.

## [0.1.52] - 2026-04-23

### Added

- Added an explicit built-in `anenji_4200_protocol_1` SMG runtime path for classic protocol-1 hardware that matches the documented `device_type=0x3501`, `protocol_number=1`, and `rated_power=4200` anchors.
- Added documented `power_flow_status` decoding for classic SMG protocol-1 layouts, exposing diagnostic connection, battery, load, and charge-source states instead of leaving the raw register uninterpreted.
- Added documented classic protocol-1 fault/log support-capture coverage for `700..744`, so support archives retain a broader evidence window for SMG 6200 and the document-backed Anenji 4200 path.

### Changed

- SMG protocol-1 writable metadata is now layered through a real shared base plus model overlays, so the common path carries only the shared protocol-1 controls and presets while 6200-only extras stay model-scoped.
- The support workflow and support-bundle markers now treat explicit but still-unverified model-specific profiles separately from the read-only SMG family fallback, keeping the new Anenji 4200 path at partial support instead of labeling it as a generic fallback.

### Fixed

- SMG common protocol-1 schemas and probe metadata no longer leak 6200-only diagnostics like `341..343` and `max_discharge_current_protection` into other protocol-1 variants.
- The Anenji ANJ-11KW-48V-WIFI-P schema no longer depends on accidentally inherited low-DC measurement metadata after the SMG common/base cleanup.
- The project-wide support overview export now includes the new built-in Anenji 4200 protocol-1 runtime profile instead of silently omitting it from release documentation.
- Runtime control-mode labels in the options flow are now localized instead of falling back to hard-coded English labels.
- Re-adding the verified default SMG 6200 integration now restores the tested write controls that should be enabled by default, including the equalization settings and the previously verified battery threshold controls.
- `Sync Inverter Clock` no longer leaks into the verified default SMG 6200 runtime path; it now stays scoped to the Anenji ANJ-11KW-48V-WIFI-P model-specific tooling path.
- Pending onboarding no longer stalls when a saved manual or pending device keeps the default broadcast discovery target as `collector_ip`; the shared listener now aliases that placeholder to the real collector callback IP.

### Docs

- Updated the English and Ukrainian READMEs, the SMG support matrix, and the generated support overview to describe the new Anenji 4200 protocol-1 path, the stricter SMG common-vs-model layering, the verified default SMG runtime path wording, and the current protocol-1 read coverage more accurately.
- Expanded the English and Ukrainian READMEs and onboarding copy to explain what the Pending Device / `EyeBond Setup Pending` state means, what to expect from it, and which retry steps to use before opening a support issue.

## [0.1.51] - 2026-04-18

### Fixed

- Anenji inverter date/time sensors no longer stay unavailable on hardware that returns valid clock registers only when the optional inverter clock range is read as one contiguous block.

## [0.1.50] - 2026-04-18

### Added

- Added a separate deep-scan onboarding path that can probe the full selected IPv4 network from both the first setup step and the scan-results screen.
- Added BusyBox-compatible IPv4 interface parsing for Home Assistant OS, so deep-scan network size and broadcast metadata still resolve correctly when `ip -j` is unavailable.
- Added runtime-schema-aware entity selection for model-specific SMG variants, which restores Anenji PV1/PV2 and other variant-only entities when the detected runtime metadata differs from the generic driver defaults.

### Changed

- The Anenji ANJ-11KW-48V-WIFI-P model-specific write surface is now marked as tested on real hardware, so its validated controls can participate in normal high-confidence `auto` exposure.
- The setup wizard now distinguishes quick scan from deep scan explicitly, with scan-mode-aware hints, timing estimates, and follow-up actions.

### Fixed

- Quick scan now stays effectively broadcast-first by removing duplicate broadcast targets and shortening reverse-connection waits when no UDP reply was received.
- Deep scan no longer reports zero-address networks on BusyBox-based Home Assistant OS hosts and remains available from the results screen even when candidates were already found.
- The scan progress bar now publishes its first determinate update immediately instead of briefly jumping from an indeterminate-looking state.

### Docs

- Updated the English and Ukrainian READMEs, SMG support docs, and generated support overview to describe deep scan, the validated Anenji control surface, and the current onboarding fallback flow more accurately.

## [0.1.49] - 2026-04-17

### Added

- Added a dedicated SMG `family_fallback` runtime path with explicit read-only/unverified markers in the support workflow, support bundle, and exported support archive.
- Added broader built-in Anenji ANJ-11KW-48V-WIFI-P monitoring, including PV1/PV2 telemetry, inverter date/time readback, native PV day/total counters, and a `Sync Inverter Clock` tooling button.
- Added broader SMG read-side diagnostics for the verified default path, including `program_version`, `protocol_number`, `device_type`, `battery_type`, `warning_mask_i`, `dry_contact_mode`, and `automatic_mains_output_enabled`, with cautious hidden-by-default exposure for lower-value raw fields.

### Changed

- SMG writable metadata is now layered through shared family/base/default/model profiles with capability templates instead of one duplicated monolithic profile file.
- The Anenji profile is now shipped as a real 47-capability model-specific control surface, but those writes remain intentionally untested and stay out of normal `auto` exposure.
- Runtime metadata and support reporting now label internal runtime paths separately from commercial hardware names, so docs and exported reports are less misleading.
- The daily grid-export helper now stays available when signed or direct export power keys are present, even if `solar_feed_to_grid_enabled` is missing.

### Fixed

- The default SMG binding now stays limited to verified 6200-class hardware; other SMG-like power classes fall back to the read-only family path instead of inheriting the default write surface.
- Optional SMG probe diagnostics now backfill missing details during normal refresh, so the surviving probe-only sensors remain available after Home Assistant restarts.
- Placeholder all-zero SMG `device_name` values are now suppressed instead of surfacing as misleading identifiers on the verified SMG 6200 path.
- Local draft and SmartESS bridge generation now copy fully resolved profile JSON, so profile shims and layered metadata do not leak into generated local files.

### Docs

- Updated the README, Ukrainian README, SMG support docs, and generated runtime-profile reports to describe the verified default SMG path, the Anenji-specific path, and the read-only SMG family fallback more explicitly.
- Release docs and CLI examples now use the changelog-first flow with version placeholders instead of stale hard-coded historical tags.
- Removed the extra README card badge while keeping the companion card link in place.

## [0.1.48] - 2026-04-17

### Added

- Added optional cloud assist for onboarding and diagnostics, including reusable cloud-evidence export for one collector identity.
- Added JSON-first SmartESS protocol and model-binding catalogs plus imported SmartESS assets `0912`, `0921`, and `0925` for metadata ownership, diagnostics, and local draft tooling.
- Added SmartESS local collector helpers for collector query/set commands, protocol-id parsing from query `14`, and known-family metadata planning.
- Added read-only SMG model coverage and wider support-archive capture windows for Anenji ANJ-11KW-48V-WIFI-P / Protocol 3-10 devices.

### Changed

- `Create support archive` is now the main diagnostics flow and can include saved cloud evidence automatically or refresh it inline before the ZIP is built.
- Runtime diagnostics, support export, and local draft tooling now resolve effective profile/register-schema ownership from saved or live SmartESS metadata hints, so imported SmartESS assets can be used before a native SmartESS runtime driver exists.
- PI30 default metadata now uses the canonical SmartESS `0925` compatibility paths, while user-facing naming presents raw `VMII-NXPW5KW` devices as PowMr 4.2kW.
- Advanced metadata tools now focus on raw JSON export plus SmartESS draft and bridge generation instead of duplicating routine archive and reload actions.

### Fixed

- Metadata cache priming now also warms catalog-driven metadata, avoiding blocking file reads when Home Assistant starts or reloads local overrides.
- Support archives now store matching cloud evidence only once inside the ZIP under `evidence/cloud_evidence.json`.
- Support-archive raw register capture now follows the effective schema name, so model-specific SMG evidence windows are not dropped for variant overlays.
- External relative metadata overrides can now fall back to built-in parent profile and schema files when the local parent file is missing.

### Docs

- Public docs now explain cloud evidence, inline archive refresh, and the retention behavior of saved cloud-evidence files.
- Public docs now call out PowMr 4.2kW and Sandisolar SD-HYM-4862HWP as the currently verified commercial examples for the PI30 and SMG families.

## [0.1.43] - 2026-04-15

### Added

- First public GitHub release of EyeBond Local.
- Built-in local support for SMG / Modbus and PI30-family collectors, plus experimental PI18 replay coverage.
- Support Archive export workflow for unsupported or partially supported inverters.
- SMG writable and readback coverage for registers `341`, `342`, and `343`.

### Changed

- Config-flow runtime copy now loads from private `flow_translations/` bundles while Home Assistant-validated translation files remain Hassfest-compatible.
- Public release validation now passes HACS Validation, Hassfest, and the repository quality gate in GitHub Actions.

### Fixed

- Publication blockers around config schema exposure, manifest ordering, and unsupported translation key placement.

### Docs

- Public README and release metadata were aligned for the first published release.
