# SRNE Modbus map boundaries

The current `srne_modbus` driver identifies an SRNE-compatible **family** from
product information, not a commercial model or battery voltage. Its built-in
surface remains read-only. The generic map contains 39 fields; unsupported
blocks remain absent rather than becoming zero measurements.

## Common AC current fields

Review of the [SMX-II fork](https://github.com/tac2sc/ha-eybond-local/tree/92f2f7f945722121d4b2e2a018f46fb88350943c)
identified two fields already contained in the normal `528/18` live read:

| Register | Runtime key | Meaning | Wire format |
| --- | --- | --- | --- |
| `0x0214` (532) | `grid_current` | Phase-A grid current | Unsigned word, 0.1 A |
| `0x0217` (535) | `inverter_current` | Phase-A inverter-inductor current | Unsigned word, 0.1 A |

Both match the P02 AC-data table in SRNE Modbus V2.07 and
[jsayol's SMX-II implementation](https://github.com/jsayol/easun-modbus/blob/33c0f4cb75af8eb2ed27ad91ce3267512a3e6f3f/src/index.ts).
The unsigned interpretation comes from those references, not the fork's signed
specification. The inductor-current entity is diagnostic; it is not load current
and does not replace the existing `output_current`.

The five normal read windows, bounded illegal-address fallback, identity rules,
existing entity keys and control policy are unchanged. No additional requests
are needed. Neither current establishes import/export direction or active power:
do not compute grid power as voltage times current or sum the inductor and load
currents. This change adds no such derivation.

Validation covers synthetic wire replay, support-export replay and Home Assistant
entity lifecycle. It is not a fresh hardware confirmation for SMX-II.

## Why the entire SMX-II map is not a generic SRNE map

The fork's 24 V schema has 103 fields and 36 controls, but some details require
a qualified model-specific surface:

- `0x0104–0x0106` mean controller output voltage/current/power in the fork;
  SRNE V2.07 assigns battery SOH/rated capacity/remaining capacity to them.
  Reading words successfully does not resolve their meaning.
- Battery settings in the fork use a 24 V scaling factor. Runtime battery
  voltage and an `SR-` product prefix do not establish that settings scale.
- A single owner's product/serial string is not a reusable model identifier.
- A password-authorization write after a rejected setting is an additional
  operation, not an ordinary transport retry. It needs explicit, qualified
  authentication behavior and must not be imported as a generic fallback.
- Identity, settings and energy counters should not turn into a 30-request
  sweep on every telemetry update.

Before adding the full model profile, obtain matching identity, firmware and
raw-register evidence; establish a stable fingerprint or a deliberate validated
profile-selection path; separate slow settings from live telemetry; and reuse
the shared write/readback machinery. Preserve untested control status until
matching write evidence exists. The generic SRNE family must stay read-only.
