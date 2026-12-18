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
| GOOTU GT-H4865M27P9PL, protocol 46531 (`B5C3`) | [Experimental, read-only map](#gootu-b5c3). Not selected by Auto. The stock Wi-Fi logger is unverified. |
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
only if both checks pass. There are no controls. To remove the selection,
return the map selector to automatic.

The 21 default measurements cover the grid, load, battery voltage, PV1 and
daily and lifetime energy counters for import, feed-in, load and PV. Normal
polls read five fixed blocks and one rotating block. Allow eight successful
polls for all counters to appear.

Three optional battery diagnostics are disabled by default. Current and
power retain the sign sent by the device; the charge direction is unconfirmed.
The SOC register is a raw number, **not a percentage**: the two reference
maps disagree on its scale. Do not use it as a charge threshold.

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
