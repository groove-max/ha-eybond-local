# Map audit

Start with a specific question: which field explains a reading, and on
which hardware? `tools/map_audit.py` compares saved inverter XMLs, built-in
HA schemas and optional Support Archives. It runs offline, without a cloud
account, an inverter or a running HA instance. It does not fetch files,
extract ZIPs, apply user overrides, change profiles or issue device writes.

Keep the inputs and reports in ignored `.local/` storage. Do not publish
customer archives, XMLs, individual readings, credentials or cloud sessions.
Run the examples below from the repository root with the unit-test Python.

## Audit a collection

Name the primary files by the four-digit hexadecimal inverter code, e.g.
`.local/maps/1916.vendor.xml`. A directory scan only takes `*.vendor.xml`.
If a sibling `1916.info.json` exists, the SHA-256 must match; supplied
byte count and name are checked too. This checks consistency with the saved
metadata, not authenticity. A duplicate primary code is an error.

```bash
python3 tools/map_audit.py .local/maps --inventory
python3 tools/map_audit.py .local/maps --inventory --extra .local/old/catalog-6514.xml --extra .local/old/099E.xml
python3 tools/map_audit.py .local/maps --inventory --batch .local/review/*.zip
python3 tools/map_audit.py .local/maps --code 099E --json
```

- **Inventory** prints Markdown. Add `--json` for all segments and fields,
  layout fingerprints, per-schema address overlap and detailed review flags.
  A primary and each `--extra` must refer to the same known code: e.g.
  decimal `catalog-6514.xml` compares with hex `1972.vendor.xml`. A revision
  comparison covers the parsed descriptors, not help text or decoder code.
- **Duplicates** are byte-identical XMLs. **Identical ordered read windows**
  requires complete FC03/04 layouts, in the same order, with the same
  function, start and length. Neither implies equivalent fields or controls.
- **Explicit comparisons** are review hypotheses in `tools/map_inventory.py`,
  including negative examples. The tool never picks a driver for a map.
  Read counts are distinct (function, register) pairs, not sensors. Write
  counts are distinct start addresses, not compatible commands. A dash
  means the profile is absent or ambiguous.
- **Batch** replays typed captures only. Deduplication is by normalized
  `raw_capture.json`, not device or owner. A duplicate with inconsistent
  cloud hints is excluded from pairing. Only a resolved replay plus a
  saved numeric `device_identity.devcode` can produce a map/schema pair.
  Candidate fields are unambiguous one-word reads outside that schema
  with at least two different nonzero, non-FFFF values. Reserved fields are
  excluded. A constant, a zero or a missing word cannot rule out support.

## From an issue to a comparison

1. Ask for one reviewed Support Archive with **Run live device diagnostics
   for this archive** enabled. A passive export lacks a fresh register dump.
   Ask for the operating mode, local time, time zone and matching display
   readings. Leave overrides in place. Saved cloud evidence is optional.
2. Replay the capture. Compare the driver-selected schema with the device
   code and the candidate windows. If they disagree, preserve both hypotheses.
   Do not use a collector asset, route code or product name as the inverter ID.
3. Select a candidate explicitly with `--code` for the field comparison.
   Use `--schema` to test a sibling schema without changing the replay.

```bash
python3 tools/map_audit.py .local/maps --archive .local/review.zip
python3 tools/map_audit.py .local/maps --archive .local/review.zip --code 1916 --json
python3 tools/map_audit.py .local/maps/09C4.vendor.xml --schema must_pv_ph18/pv18.json
python3 tools/map_audit.py .local/maps/1990.vendor.xml --schema modbus_smg/models/sandisolar_sd_11kp48v_wifi.json
python3 tools/map_audit.py .local/maps --archive .local/probes.zip --capture-index 0
```

Replay supports typed MUST PV/PH18, SMG, SRNE, catalog Modbus, SmartESS
0925 and MarsRock dumps. A generic probe ZIP requires a zero-based
`--capture-index`; only the selected target's coverage is considered.
MUST BMS and second-charger ranges are included. Later point reads do not
replace a bulk observation. SmartESS 0925 uses the raw register schema,
not the PI30 compatibility view. Replay can regroup archived words into
new requests: it tests decoding, **not** acceptance of those requests.

**Captured** counts shared (function, address) pairs. **Exact windows**
also require matching starts and lengths. **HA** measures overlap with the
selected schema, including driver-decoded MUST counters. Sorting uses these
three counts, not confidence. An incomplete replay can identify a model
but lack a later word; an unresolved probe does not identify the model.
Malformed, ambiguous or empty captures are rejected. In batch mode these
are counted separately from unknown capture kinds and duplicates.

## What the XML proves

- `mixed` combines fields; `rw` separates configuration and telemetry.
  Only complete, consistent FC03/04 windows count as addressed reads.
  FC02 is not FC04. Bits advance offsets without becoming whole-word
  sensors. Known virtual fields occupy no bytes. The JSON report keeps
  invalid segments for inspection instead of shifting subsequent offsets.
- `urtu` needs its own decoder. A `byte_layout` fits a known payload length
  (e.g. the 66-byte 099E window **after** the VPHB header). `declared_only`
  uses explicit XML widths alone; `width_only` balances a declared span
  without establishing a register space. `opaque` retains the descriptors
  without guessing positions. None of these contributes Modbus addresses.
- FC06/16 comparisons use the declared write base, not necessarily the read
  base. `no_read_spec`, `no_control`, signedness, direction, word order,
  enum and scaling flags are **review leads**. A kW display can represent
  the same underlying watts. A matched address or a mismatched function
  never establishes that a write works or that its range is safe.

## Examples from review

- 0925, 09AD and 1910 overlap the same HA telemetry. Compare FC03 request
  boundaries: 4501+61 vs 4501+45 and 4546+16; 1910 also lists 4563+2.
  A single capture of the combined words cannot distinguish them.
- 1990 describes output 1 at 347–350 and output 2 at 384–388. Check the
  exact model and protocol, then compare output 2 apparent power with its
  volts × amps and both active powers with the total. Sequential pages
  need not agree exactly. Only 0x8003 exposes both outputs; 0x8000 and
  0x8401 expose output 1. Keep total power at 254. Do not enable a second
  output on every model sharing the code. Inspect raw signed power for
  small negative readings; the HA load sensors clamp these to zero.
- On 1973/1990 compare active priorities (605/636) with the configured
  preferences and the two HHMM windows. They can legitimately differ.
  1972 uses 228 for PV temperature and 341–343 for SOC thresholds;
  171 identifies hardware, not a live reading.
- On 0x7801, 0x7803 and 0x7903, collect FC03 354+1 independently of the
  preceding page, as in the control readback. Older captures ending at 353
  cannot confirm the output permission. Never substitute an assumed zero.
  0x7903 uses bit 0, not the full word used by the other two variants.
- 0948 has an inconsistent packed reserved segment at 634. Exclude that
  segment only. 094B uses FC04 for telemetry; configuration in FC02 needs
  separate evidence. No read overlap is not proof of incompatibility.

## MUST review notes

| Evidence | Decision |
| --- | --- |
| PV1800: both 09C4 and 1916 covered the same 167 words in #124. The ECO reports HW/SW 10101/23516, 2000 W and 12 V; the earlier PV1800 reports 10101/22534, 3200 W and 24 V. | Neither the model number, hardware version nor XML overlap identifies this revision. Match 20004–20005, 25203 and 15215 together. Do not infer the cloud code. |
| #124: during confirmed float charging, 25273–25274 read −62 W and −4 A. The owner also observed the converse on discharge. | Normalize the two unmodified signed words only for the matching ECO. Preserve custom scaling. Whole-percent load (25216) and negative import (25214) apply to numeric PV1800 generally. |
| #124: 25245–25246 returned 0/0 while 25259–25260 returned 0/2258. Other PV1800 captures also showed a zero first pair and an advancing last pair. | Report 0 and 225.8 kWh separately. This does not establish a combined counter or justify a fallback, sum or relabeling. |
| 09C4 and 1916 use paired energy values at 25245–25260. | Each pair is `high × 1000 + low / 10` kWh, not a 32-bit integer. Reject invalid pairs and a completely empty page. |
| PV3900: 1916 covers all 176 mapped words in #125. The live capture has 1095 W at 15208 and 1237 W at 16208, distinct from the earlier snapshot. | Add both powers from the same poll (2332 W). The second charger block is under `pv2_read_diagnostics`: 16205 (0.1 V), 16206 (battery voltage), 16207 (0.1 A, charger side), 16208 (W). Never multiply panel voltage by charger current. |
| #125: PV3900, HW/SW 10005/10005, 12000 W, 48 V. During charge, 25273–25274 were −485 W and −9 A while BMS 110 was +9 A. The owner confirmed −1585 W after correction during discharge. | Reverse only the two inverter measurements on this revision. Never invert BMS current or require an active BMS. |
| Same Manyi: 25216 was 14 at 1789 W. At 1598 W HA showed 0.13%, while the panel showed 1.5 kW and the bottom load segment, not a numeric percentage. | The pairs fit whole percentages on this 12 kW revision. Undo only the stock divisor. Keep other PV3900 scales and custom maps unchanged. |
| PV1800: 25218 and 25222 agree with the grid power triangle. 15206 is on the charger side. | Use separate optional reads and preserve the primary voltage and grid power. Do not infer reactive direction from real power. |
| PV3300: 1916 places output VA at 25219 and the hour and minute components at 15220–15221. DC temperature at 25235 matched 25233 in the captures. | Keep the time components separate until rollover is verified. The DC reading is a disabled diagnostic, not evidence of an independent probe. Preserve existing polarity overrides. |
| PV3300 grid relay 25238 was 0 off-grid and 1 in bypass. PV1800 and PV3300 report nominal power in watts at 25203. | Read the relay directly, never infer it from mode. Other relay words lack transitions. The power rating is static per connection; do not use it to choose a model. |
| Both 09C4 and 1916 describe FC16 where six HA controls use FC06. | Keep the existing write policy. Require independent command evidence and hardware readback before changing a control. |

Capture a minimal synthetic regression for each accepted change. Keep a
negative case for a sibling model and check the canonical value, derived
flows and HA entity behavior as well as the raw decoder.
