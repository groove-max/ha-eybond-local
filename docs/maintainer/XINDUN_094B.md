# Xindun 094B evidence

Status on 2026-12-06: **explicit-selection-only**, **read-only** telemetry for a
Xindun LS-T low-frequency off-grid inverter with built-in solar charger. The
commercial record is `experimental`. The pack runs on the generic
`modbus_catalog` driver and binds `xindun_094b/base.json` (14 measurements).
There is no new transport, payload code or write profile.

## Sources

- **Vendor map.** EyeBond's public `downloadAgreement` endpoint returns a base64
  protocol XML for devcode 2379. Its protocol name is `094B` and its vendor is
  `GDXTDY` (Guangdong Xindun Power Technology), described as "Inverter Control
  All-in-One Communication V1.1". The decoded XML has SHA256
  `d13b729160fa1b7d0b5af0baba85f3b059bd8da4d1a0751dd790bc347f15f4b9`.
- **Live read.** One contributor unit behind the stock EyeBond Wi-Fi Plug II
  (collector info reports `094B`). The collector
  was pointed at a LAN listener by local DNS. The listener sent only FF01 time
  sync, FF02 collector-info reads and FC03/FC04 reads to slave 1 through the
  FF04 tunnel. No write function codes were sent.

## Observed address space

| Function | Range | Result |
| --- | --- | --- |
| FC04 | `0x3000`-`0x3015` (22 words) | Answers, in one request or word by word |
| FC03 | `0x4000`-`0x401A` (27 words) | Answers (settings; not used by this pack) |
| FC03/FC04 | 0, 100, 200, 256, 512, 4096, 8192, `0x3100`-`0x3F00`, `0x4100`-`0xF000` | Exception 02 |
| FC04 | `0x3016`, `0x3017` | Exception 02 |

A request that runs past the end of a block returns exception 02 for the whole
request, even when its first words exist. Reading `0x3010` with count 16 fails,
while count 6 succeeds. The pack therefore reads exactly 22 words from `0x3000`.

## Retained runtime subset

Field order and scaling come from the XML's FC04 segment. The live column is the
committed fixture (night, no mains connected).

| Register | XML field | Key | Decode | Live |
| --- | --- | --- | --- | --- |
| `0x3000` | Input voltage | `grid_voltage` | 0.1 V | 1.0 V |
| `0x3001` | Output voltage | `output_voltage` | 0.1 V | 110.1 V |
| `0x3002` | Battery voltage | `battery_voltage` | 0.1 V | 52.4 V |
| `0x3003` | Load current | `output_current` | 0.1 A | 0.1 A |
| `0x3004` | Load percentage | `load_percent` | % | 0 % |
| `0x3005` | Load power | `output_power` | W | 11 W |
| `0x3008` | Input frequency | `grid_frequency` | 0.1 Hz | 0.0 Hz |
| `0x3009` | Temperature | `inverter_temperature` | °C | 27 °C |
| `0x300A` | Working state | `inverter_operation_mode` | 0 standby, 1 mains, 2 inverter, 3 off | 2 |
| `0x300F` | PV2 voltage | `pv2_input_voltage` | 0.1 V | 0.0 V |
| `0x3010` | PV1 charging current | `pv1_input_current` | 0.1 A | 0.2 A |
| `0x3011` | PV2 charging current | `pv2_input_current` | 0.1 A | 0.0 A |
| `0x3012` | PV1 voltage | `pv1_input_voltage` | 0.1 V | 1.9 V |
| `0x3013` | Total solar power generation | `pv_generation_sum` | kWh | 347 kWh |

Load power and load current agree with the output voltage (11 W at 110.1 V is
0.1 A). Input voltage and frequency near zero match the absence of mains, and
working state 2 (inverter) matches the inverter running from the battery.
PV2 entities are disabled by default because the tested unit has one PV input.

## Not exposed

- `0x3006` (unlabelled "current", no unit), `0x3007` (peak arm current),
  `0x300B`-`0x300D` (charge duty cycle, output voltage modulation, peak output
  voltage): internal values without a qualified unit.
- `0x300E` MPPT battery voltage, `0x3014` MPPT discharge current and `0x3015`
  controller maximum charging current: documented, left for a follow-up once
  compared with the LCD.
- The XML's PV power is computed by the cloud from a struct with no register;
  the pack does not derive it.
- FC02 fault bits at `0x5000`-`0x501C` and the FC06/FC16 settings in
  `0x4001`-`0x401B`.

## Identity boundary

The map has no model, serial or protocol-version register. The live block holds
measurements and the `0x4000` block holds user-settable values. Working state
(one of 0-3) and battery voltage (9.0-70.0 V) are bound only as plausibility
guards. The entry is `explicit_selection_only` and `provisional_identity`:
automatic detection never binds it, and an explicit selection resolves as a
provisional family match.

## Still to verify

- Compare each value with the inverter LCD, including a daytime reading with PV
  charging.
- Behaviour of the 16-bit `pv_generation_sum` at 65535 kWh.
- The exact LS-T rating of the tested unit (110 V output, 48 V bank).
