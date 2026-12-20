# SMG protocol maps and generic controls

Register 184 is a runtime layout identifier, not a monotonically increasing
document revision. The integration selects a map from observed identity and
then validates its readable configuration. It does not choose a newer map
because a lower-numbered map partially responded.

## Evidence and scope

| Runtime number | Maintained basis | Generic control policy |
| --- | --- | --- |
| 1 | Classic SMG RS232 map; the later ANENJI RS232 document explicitly names number 1 | 30 untested basic capabilities |
| 2 | GM6200 Communication Protocol 2, July 2024, explicitly specifies register 184 = `0x02` | 54 untested capabilities, seven explicitly blocked |
| 3, 4, 5, 6 | Communication Protocol No. 3-10, with a separate layout for each of these four numbers | Existing document-backed, untested protocol matrices |
| 11 | Classic documented base corroborated by known layout-11 model maps and captures | 30 untested compatible capabilities, no guessed OP2 extensions |
| 7, 8, 9, 10 and other unknown numbers | No verified map in the maintained corpus | No inferred generic map or writes |

The title **Communication Protocol No. 3-10** does not establish support for
every number from 3 through 10. Its register-184 tables describe 3, 4, 5 and 6.
Similarly, the November 2021 **SMG RS232 V1.0.1** document marks register 184 as
invalid data; the document's V1 label cannot establish an inverter's identity.

Public primary-document copies used here:

- [Classic SMG RS232 V1.0.1](https://github.com/syssi/esphome-smg-ii/blob/main/docs/SMG-RS232%2BCommunication%2BProtocol%2BV1.0.1.pdf)
- [GM6200 Communication Protocol 2](https://github.com/syssi/esphome-smg-ii/blob/main/docs/GM6200%2BCommunication%2BProtocol%2B2_CN.html)

The corresponding source records are `documentation_classic_smg_rs232_v1`
and `documentation_gm6200_protocol_2` under `catalog/inverter_models/sources/`.
The December 2023 ANENJI document and the No. 3-10 PDF are retained in the
maintainer's local protocol corpus; they are not republished here.

A dedicated, trustworthy protocol-11 specification was not found in the
September 2026 research. Protocol-11 compatibility is therefore explicitly
limited, not presented as complete vendor documentation. The sanitized
`tests/fixtures/smg_protocol_11_7904.json` replay covers the unknown 6200 W
fingerprint from issue #41. A read capture does not verify writes.

## Anenji ANJ-4200W-24V-W

The [#112 capture](https://github.com/groove-max/ha-eybond-local/issues/112)
has layout 11 (184), model 30724 / `0x7804` (171) and 4200 W (643).
All three are required. Neither the power nor EyeBond devcode 6514 alone
selects this profile. The field IDs in the owner's cloud metadata match
EyeBond agreement 1972 (source record `register_map_eybond_1972`). This
shared XML is a map, not a successful local read or write.

| Reading | Output 1 | Output 2 | Total |
| --- | --- | --- | --- |
| Voltage (0.1 V) | 210 (existing `output_voltage`) | 244 | — |
| Current (0.1 A) | 235 | 236 | 211 |
| Active power (W) | 237 | 239 | 213 |
| Apparent power (VA) | 238 | 240 | 214 |
| Load (%) | 242 | 243 | 225 |

The initial archive covers the totals, output 1 voltage, PV temperature (228),
LCD icons (231, high byte bits 2–5, active low) and settings through 353.
The [three follow-up samples](https://github.com/groove-max/ha-eybond-local/issues/112#issuecomment-7752941815)
show 94/125, 143/165 and 139/166 at 239/240. Output 2 voltage times current
gives about 125, 166 and 166 VA respectively. This supports 239 = W and
240 = VA, unlike the OP2 6200 profile. The DessMonitor export is consistent
with that order but was sampled 21–29 seconds earlier, not simultaneously.

The two outputs are not assumed to be independent AC phases. Normal polls
and live support captures request **235–240** and **242–244** separately;
identification does not require them. Register 241 is not in the map.
A rejected block leaves its readings unavailable, never computed from totals.
All ten output readings and four totals are enabled by default.
The [owner's test on `4f7609e9eec4`](https://github.com/groove-max/ha-eybond-local/issues/112#issuecomment-7774819028)
confirmed that both sets of readings appear and the four totals update.
The screenshot shows zero readings on Output 1, not a test of that output
under load. No writes were verified.

Register 301 adds SUF (4), not ZEC. The agreement also covers battery
type (322), float delay (330), mains output and lithium activation (338–339),
SOC thresholds (341–344), discharge limit (351), OP1 cutoff (352),
OP2 overload threshold (353), and one-shot equalization (425).
OP2 permission (354) is XML-only. Exclude it from the poll, support capture
and controls: a capability alone can trigger an out-of-block read, and a
timeout would interrupt telemetry. Equalization is restricted
to FLD and the one-shot action additionally requires equalization enabled.
The single topology at 300 is not editable and 307 is not a documented
control. Remote on/off share 420. The profile uses the documented FC16
in Full Control only; no FC06 or verified flags carry over from 30721.

## Anenji ANJ-4.2KW-24V-W-Pro / Aninerel ANL-4200T-24L-W-PRO

The [W-Pro report in #113](https://github.com/groove-max/ha-eybond-local/issues/113)
uses the existing layout 11, 30723 (`0x7803`), 4200 W profile. Only the
nine readings at 235–240 and 242–244 are shared with 30724 above. The
original output voltage, totals, entity keys, controls and defaults stay
with the W-Pro profile. Generic Protocol 11 does not inherit these reads.

Poll 352–353 separately from the W-Pro configuration block (300–343).
The existing sensor for 352 (OP1 off-grid cutoff, LCD 31) is now a default
readback. Register 353 (OP2 overload warning, LCD 47) remains optional.
The extension reads are not used for detection. Skip the gap at 241.

**OP1 Off-Grid Battery Low Voltage (LCD 31)** is a separate, disabled
number in Full Control. The [W-Pro manual](https://cdn-files.myshopline.com/file/store/1675916196960/ANJ-4-2KW-24V-W-Pro.pdf#page=21)
distinguishes User and LiB voltage operation from BMS SOC operation.
The 24 V rows for programs 12, 29 and 31 together give the conservative
window: above the OP2 cutoff (329), at least 0.1 V below the mains
threshold (327), capped at 27 V. Program 29 explicitly requires a
lower value than 31, so equality is excluded. The number uses steps of
0.1 V. Missing or invalid settings block it. The hub checks the window
again after refreshing, without adjusting either neighbour. A change can
interrupt the main load. Do not change the battery type to enable the control.
The register 352 command captured in #60 is FC16, one word in tenths of
a volt. The captured trial input was not applied and is not a valid limit.

At low load the owner saw 8 W on OP2 even though its current and VA
read zero. At higher load OP2 reported 235.9 V, 4.2 A and 991 VA.
Per-output readings and the nearest total were acquired at different
times. Use the measured totals, not sums or differences. Voltage alone
does not establish the setting of program 43.

**OP2 Output Enabled (LCD 43)** is a separate setting. The owner
[read one word at 354](https://github.com/groove-max/ha-eybond-local/issues/113#issuecomment-7863120921)
with the panel on (1) and off (0). Keep this FC03 read separate from
352–353. Missing or unexpected values make the switch unavailable.
The [SmartESS capture for 30723](https://github.com/groove-max/ha-eybond-local/issues/60#issuecomment-6140130393)
shows FC16 at 354 with one word, 0 (prohibit) or 1 (allow). This is
not the 6200 bitmask or the 30721 FC06 command. No change for 30724.

The command was intercepted, not proven to work on hardware. The switch
is disabled by default in Full Control and absent in Auto and Read-only.
Only enable it if switching OP2 is safe for the connected loads. Check
the immediate readback and the next full poll, not just the write ACK.
An existing equivalent learned select retains its identity and selection.

## ANENJI Protocol 4 clock (0x8401)

The [non-parallel report](https://github.com/groove-max/ha-eybond-local/issues/116)
confirms clock reads, not writes. Use the existing profile without forcing
WiFi-P. In Full Control the disabled **Sync Inverter Clock** button can
be enabled manually. Check HA local time, the inverter display and any
time-based charging or output schedules first. The action uses local wall
time, not a timezone or DST flag. If the date differs it writes and confirms
696–698 first, then samples HA time again for 699–701. No background sync
is installed. A one-sample rollover anomaly is not a reason to write a clock.

## Numeric limits and shared battery maps

The seven shared battery-voltage templates intentionally have no `minimum` or
`maximum`: register compatibility does not establish a battery voltage class or
valid setpoint interval. The former 48 V template bounds and broad 0–70 V
workarounds are not specifications and must not be inherited as such. Explicit
profile or device-scoped learned limits continue to apply; this policy does not
infer limits from live battery voltage or divide a 48 V interval by two.

`WriteCapability.number_minimum/number_maximum` supply HA's required numeric
bounds from an explicit profile limit, or otherwise from the unsigned field's
encoding and scale. Schema attributes identify each side as `profile` or
`encoding`. These bounds are not a claim about safe battery settings. The Modbus
write codec also rejects values outside the encoded field, even if the profile
omits limits, so an unbounded u32 write cannot wrap and a scaled u16 cannot
overflow. The existing confirmation, access and readback policy is unchanged.

## Independent branches, not sequential upgrades

Protocol profiles 1, 2 and 11 independently extend the documented classic
control base. Protocol 2 overrides different enums and adds only its own
documented registers. Protocol 11 restricts charge-priority writes to the
shared values 1, 2 and 3; values 0 and 4 require an exact or learned profile.
Protocols 3–6 use their existing separate shared map and per-number overlays.

These differences prevent a single cumulative inheritance chain:

| Register | Classic / compatible base | Protocol 2 | Protocol 3–6 or exact-model extension |
| --- | --- | --- | --- |
| 301 | Classic output-source choices | SUB, SBU, SUF and ZEC; value 0 is not defined | Output settings live in the 600+ block |
| 344 | Not a generic protocol-1/11 write | PV grid-feed power limit, watts | Exact OP2 6200 uses this address for output-2 cutoff SOC |
| 345–348 | Not generic protocol-1/11 controls | Four secondary-priority HHMM schedule fields | Protocol 3–6 schedules use 603/604 and 679/680 |
| 434–439 | Not generic protocol-1/11 controls | Three date words and three time words | Protocol 3–6 clock uses 696–701 |

Protocol 2 also defines signed CT power at 235–236 and PV energy at 443–445.
Its schema does not decode reserved register 316 as the classic optional dry
contact field. Its enum tables replace the applicable mode sets instead of
merging in unsupported classic values. Known OP2 model maps remain separate.

## Detection and write authority

Exact model descriptors win over protocol fallbacks. Their tested flags,
extra registers and existing profiles do not change when a generic protocol
profile is added. An unknown device is named **SMG Protocol N (Unverified
Variant)** rather than assigned a commercial identity from a similar device.

The catalog's `when_layout_codes` condition uses the existing identity probe;
the selected schema then checks readable output voltage and frequency. This
change adds no transport negotiation or extra protocol-discovery probes.
Protocol 2 does have its own documented runtime read ranges.

All generic capabilities are `tested=false`, `doc_backed`, and conditional
unless explicitly blocked. `doc_backed` describes the command map, not proof
that an unknown inverter implements every command. Auto remains monitoring-only;
Full Control is an explicit opt-in. Existing entity defaults still apply:
advanced entities require individual activation, and user-disabled entities
stay disabled after reload. Merely detecting a protocol, selecting Full Control
or loading entities sends no writes.

Protocol 2 keeps warning-mask changes, grid-feed limit, anti-islanding changes,
forced equalization, energy/record clears and factory reset blocked on an
unverified model. Device-specific policy is required to expose these operations.
Readback confirmation does not convert a capability to tested automatically.

When a model needs additional controls, keep them in an evidence-backed exact
model or local learned overlay. Do not broaden the generic branch solely
because one inverter implements an extra register.

## Regression coverage

`test_smg_compatible_protocols.py` covers generic 1/2/11 policy, the issue-41
replay, protocol-2 address/enum isolation, normal polling after HHMM and clock
writes, exact-model precedence, and rejection of undocumented protocol numbers.
All simulated writes stay inside the fixture transport.

`test_ha_smg_protocol_controls.py` exercises the real Home Assistant platforms,
Auto/Full Control exposure, explicit advanced-entity activation and preservation
of user-disabled entities across reloads, including an upgrade from the old
read-only family snapshot. The affected-test selector also includes the protocol
replay tests for SMG profile, schema, runtime-catalog and driver changes.
The existing classic and protocol-3–6
regression suites protect model-specific behavior and tested-capability counts.
