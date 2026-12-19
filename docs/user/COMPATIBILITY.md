# SmartESS, SmartValue and EyeBond inverter compatibility

[Українська](COMPATIBILITY.uk.md)

EyeBond Local connects to an **EyeBond-compatible collector** and identifies
the inverter protocol behind it. Using SmartESS, SmartValue or DESSMonitor is a
useful clue, not proof that every device in that app is supported.

## Check these three things

1. **Collector:** model/firmware and whether it supports a local connection.
2. **Inverter:** commercial model, rated power/voltage and firmware, not just brand.
3. **Confirmed capabilities:** readings and controls are separate; a working
   sensor does not prove that a similarly named setting can be written.

The [inverter model catalog](../generated/INVERTER_MODEL_CATALOG.generated.md)
records evidence, limitations and known variants. It includes Anenji, PowMr,
Sandisolar, MUST, Victor, Kevolt and other devices at different support levels.
Generic protocol support also exists where an exact commercial model is unknown.

## What the support levels mean

| Evidence | What it means for you |
|---|---|
| Confirmed readings | Valid local telemetry has been observed for that recorded variant. |
| Confirmed controls | Controls have supporting evidence; read the notes for the tested subset. |
| Partial / experimental | Some readings or settings are missing, unverified or require opt-in. |
| Research / unknown | Do not assume that a working driver or local controls exist yet. |

Not every unit sold under one model name has the same firmware or register map.
Likewise `VMII-NXPW5KW` is a shared PI30 firmware identity, not a unique brand
or a reliable power rating. The collector and inverter are different devices.

<a id="maps"></a>
## Auto, a manual driver or an experimental map?

Start with **Auto**. A full scan compares supported automatic candidates, not every model in the catalog. **Configure → Choose inverter protocol** appears if several protocols matched. This is different from choosing an experimental map.

| Hardware or symptom | What to select |
|---|---|
| A compatible family is detected and values look right | Keep the working driver. A different retail name alone is not a reason to switch. |
| Anenji 4200, single-output Protocol 1 (`0x3501`) | [Review automations for programs 08/09](INSTALLATION.md#anenji-08-09). |
| Anenji ANJ-4.2KW-24V-WIFI, Protocol 11 (`30721` / `0x7801`) | Keep the shared SMG 4200 profile. Only the buzzer, LCD backlight and LCD auto-return have confirmed write/readback on this model. It is not the dual-output model below. |
| Anenji ANJ-4200W-24V-W, Protocol 11 (`30724`) | [Check separate Output 1 and Output 2 readings](#anenji-30724). Do not select a different 4200 W profile by wattage alone. |
| 099E/VPHB or a Q1-only device | Choose the matching manual read-only driver under **Polling and inverter detection** only after checking the protocol. |
| LVYUAN TY-SIC-6.5KBE-W1 or Xindun LS-T (094B) | Use **Configure → Choose experimental inverter map** for the exact variant. These maps are read-only. Return the map selector to automatic to remove the choice. |
| GOOTU GT-H4865M27P9PL, protocol 46531 (`B5C3`) | [Experimental manual map](#gootu-b5c3). Seven optional settings in Full Control only. The stock Wi-Fi logger is unverified. |
| Anern FGI-S5000 (5KU, 24 V) without a factory logger | See the [tested ESP32-C3 collector example](https://github.com/groove-max/esp-eybond-collector/blob/main/docs/integrations/anern-fgi-s5000/README.md). Do not copy the wiring to another model based on the socket shape. |

**VS10048AMN with a 48 V lead-acid bank (24 × 2 V):** if the manual Q1
driver already shows the five basic readings, open **Configure → Choose
experimental inverter map → VS10048AMN (Q1, 48 V / 24 × 2 V)** to add battery
voltage from the same poll. The generic Q1 driver does not infer cell count.
Do not select this map for another model just because it answers Q1.

<a id="gootu-b5c3"></a>
## GOOTU GT-H4865M27P9PL: experimental B5C3 map

This is **not** the JSY-H4862E120-D. A wired installation was reported to
work, but that does not confirm that the original Wi-Fi logger forwards the
same requests. Brief AC interruptions were reported during earlier diagnostics;
the cause is unknown. **Do not run active tests with loads connected.**

The map is under **Configure → Choose experimental inverter map**. At startup,
including after a reload, HA checks the public 6.5 kW variant and battery
voltage. A saved choice can restore the entities, but telemetry polling starts
only if both checks pass. To remove the selection,
return the map selector to automatic.

The 21 default measurements cover the grid, load, battery voltage, PV1 and
daily and lifetime energy counters for import, feed-in, load and PV. Normal
polls read five fixed blocks and at most one extra block. A full rotation
takes fifteen polls. Enabling diagnostic entities does not add requests.

**PV1 Power** uses voltage × current from the same reply. The owner reports
that register `0x0098` can also include battery discharge. It is available
separately for comparison, never as a fallback. Do not add it to PV1 Power.
The existing entity ID stays the same; old history is not recalculated.

The 12 optional diagnostics are disabled by default:

- The original power register and three battery readings. Inverter SOC
  (`0x0084`) is a raw number, **not a percentage**. Signed currents and
  power retain the device's sign.
- BMS connection status and seven pack readings: voltage, current, SOC,
  temperature, constant voltage target, rated capacity and remaining capacity.
  Only **Normal** qualifies the next read. A failed status or data read, a
  search or a lock clears previous readings. BMS SOC (`0x008A`) is a
  percentage, separate from inverter SOC. Negative temperatures are not
  shown because the reference maps disagree on the sign.

**Experimental settings.** Auto and Read Only do not expose controls. In
**Full Control**, enable individual entities on the inverter's device page.
All seven are disabled by default:

- **Output Priority** (`0x4102`): GPB, PGB, PBG, MKS. Switching sources can
  interrupt power to the load.
- **Charging Priority** (`0x4104`): PNG, OPV, PVF. This selects charging
  sources, not a current limit.
- **Power Saving** (`0x412A`): On enables low-power operation.
- **Buzzer Muted** (`0x4130`): On means muted, not audible.
- **Low SOC Shutdown** (`0x4120`): 5–10% in steps of 1%, then 15–50% in
  steps of 5%.
- **Transfer to Grid SOC** (`0x4122`): 10–90%.
- **Secondary Output Cutoff SOC** (`0x414B`): 5–90%. Applies only to
  the second output. Changing it does not enable that output.

For the three SOC settings, **Disabled** turns off that threshold on the
inverter. This is different from disabling an entity in HA. The wire code
is `0xFFF1` (65521), not `0xFFFF`. These lists describe the protocol, not
which combinations a particular firmware or battery setup will accept.

The owner reported changes over a wired connection, not through this
integration. If a setting is missing or unfamiliar, its control is
unavailable. Both switches require the entire word to be 0 or 1.
Before writing, HA reads the target again (FC03), sends one
word (FC16) only for a recognized setting and checks the result with FC03.
If the acknowledgement is lost, check the inverter before trying again.
A matching register is not proof of a physical transfer.

<a id="anenji-30724"></a>
## Anenji ANJ-4200W-24V-W: both outputs

RC2 recognizes **Protocol 11, model 30724 (`0x7804`), 4200 W**. The similarly
named model 30721 uses a different map. If RC1 showed **SMG Protocol 11
(Unverified Variant)**, keep the entry and driver, restart HA after updating
and let detection finish. No learning or test write is required.

Open the **inverter** device. **Output 1** and **Output 2** each have voltage
(V), current (A), active power (W), apparent power (VA) and load (%).
Output 1 voltage reuses the existing voltage sensor. The four totals
(A, W, VA, %) retain their IDs and come directly from the inverter. The
outputs are not necessarily different AC phases.

If a reading is missing, check the detected model and disabled entities
before [creating a support archive](HELP.md). The new readings do not enable
writes in **Auto**. OP2 output permission is not exposed on this model.
If you enabled settings on the generic profile, [check your control automations](INSTALLATION.md#anenji-08-09).

## If your model is not listed

Try normal discovery and check the identified driver and live readings. Do not
select an unrelated profile just because its brand is similar. Create a
[Support Archive](SUPPORT_ARCHIVE.md) if detection fails or data is implausible.
For missing cloud settings on an otherwise working inverter,
[Write Controls learning](LEARNING.md) may provide locally confirmed additions.

## No factory collector?

[ESP EyeBond Collector](https://github.com/groove-max/esp-eybond-collector) is a
community ESP8266/ESP32 bridge for supported wired inverter protocols. Check
its own electrical/interface requirements. It does not turn an arbitrary
inverter into an EyeBond device or add vendor-cloud access.

## Scope of the website

The website reflects reviewed records on `main`. [Check the installed version](INSTALLATION.md) before relying on a feature. The 0.3 series does not include Cloud Bridge or continuous BLE polling.
