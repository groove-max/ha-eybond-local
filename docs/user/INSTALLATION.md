# Install and update EyeBond Local

[Українська](INSTALLATION.uk.md)

EyeBond Local is a **custom integration** for Home Assistant (HA), not an app or add-on. Choose one installation method. **Already have a device?** [Update the existing entry](#upgrade) instead of adding it again.

## Choose the version first

- **Normal use:** use the [latest published release](https://github.com/groove-max/ha-eybond-local/releases/latest). Check the version before installing. A version marked **RC** is still a release candidate, even when offered without the pre-release switch.
- **Testing a fix:** use [the exact build requested by the maintainer](#testing-main). The website follows `main`; a catalog entry or a menu described here may be newer than your installed version.
- **Returning to an older build:** use a specific [published tag](https://github.com/groove-max/ha-eybond-local/releases) and your matching backup. Cloud Bridge and regular Bluetooth polling are outside the 0.3 series.

<a id="upgrade"></a>
## Updating and going back

1. Note **Integration build** at the top of **Configure**. If your version has no build label, check the installed version in Marketplace or HACS. Record the operating mode and a few entity IDs used by automations. Keep a current HA backup. If a capture or learning run is active, finish it and check the recovery status first.
2. Install the chosen version **over the existing installation** through Marketplace or HACS, or replace the complete component directory manually. Do not delete the integration entry or its storage files.
3. **Restart Home Assistant**, not just the integration. Open **Configure** again and verify the version. If available, keep the commit and short `sha256:` source ID. They identify the integration, not the collector firmware.
4. Confirm fresh values on the existing entities and check that the intended controls, polling interval and mode are still selected. If you use the vendor cloud, check the time of a **new** reading there separately.

### Moving from RC4 to RC5

Update in place and restart HA. Refresh your browser to pick up the updated
documentation link in the bundled card. No dashboard or collector changes are needed.

### Moving from RC3 to RC4 or later

Keep your entries and restart HA. Only administrators can call EyeBond Local
actions directly. **Read only** now also rejects diagnostic writes and arbitrary
ASCII or binary commands, even with confirmation. Download support archives
from **Configure → Diagnostics and service tools**, not from an entity or
a shared notification. Remove references to the two old download URL sensors.

<a id="card"></a>
### EyeBond Local Card

Since RC4, the integration includes [the dashboard card](https://github.com/groove-max/ha-eybond-local-card#configure).
With HA-managed dashboard resources the module registers automatically.
Refresh your browser, edit a dashboard, select **Add card → EyeBond Local Card**
and choose the inverter. Your dashboards are not edited automatically.

- **Already installed via HACS or manually?** Your existing resource takes
  precedence. Do not add a second copy. To switch to the bundled version,
  remove the separate card installation and its resource (not your dashboard
  cards), restart HA, then refresh the browser. The type remains
  `custom:eybond-local-card`.
- **YAML-managed resources:** add one module under `lovelace.resources`
  with `url: /eybond_local/eybond-local-card.js` and `type: module`.
  Replace the old resource rather than listing both. HA configuration files
  are never edited by the integration.

### Moving from RC2 to RC3

Keep the existing entry, polling mode and driver. RC3 does not change the
connection or add controls. For a MANYI with an 86-byte VPHB reply, select
**EyeBond 099E / VPHB** manually only if you want to use that read-only map.
The factory collector UART options on `main` are not part of RC3.

### Moving from RC1 to RC2

- Keep the existing collector, driver and settings. An update does not require re-pairing, learning or a test write. If the collector arrives late, let detection finish before checking for new sensors.
- After a sustained loss of inverter readings, stale values now become **unavailable** even if the collector heartbeat continues. [Check which link failed](TROUBLESHOOTING.md).
- **Anenji 4200:** [review any automations for output voltage and frequency](#anenji-08-09) on the two profiles below.
- **Anenji ANJ-4200W-24V-W, Protocol 11 (30724):** [check the two outputs](COMPATIBILITY.md#anenji-30724). No changes to monitoring automations are needed.
- The default support ZIP now uses saved data. If asked for a fresh interrogation, enable live device diagnostics explicitly. [Archive options](HELP.md).
- An old learning recovery request is **not** an instruction to run learning again. Follow the [connection recovery steps](LEARNING.md#recovery).

<a id="anenji-08-09"></a>
### Anenji 4200: nominal output voltage and frequency

Only review these steps if you used the old **controls**, not the measurement sensors. Check the detected profile, not just the wattage:

- **Protocol 1**, single output (`0x3501` / `13569`, listed as ANJ-4000W-24V): programs 08/09 now use selectors. Editing requires **Standby**, not Bypass.
- **Protocol 11**, ANJ-4200W-24V-W (`0x7804` / `30724`): the same two settings also become selectors if you enabled them under **Full control** on the generic profile. The new map does not offer the generic power-saving switch or changes to output topology. Review any references to those controls. This does not apply to model 30721.

1. Open the inverter device in HA. Find the new `select` entities for nominal output voltage and frequency. Copy their actual IDs, not the IDs of the measurement sensors.
2. Replace the old `number` entities on dashboards. In automations change `number.set_value` to `select.select_option`, target the new ID and replace `value` with `option`.
3. Use the exact option text, including the unit. For example, `'230 V'` and `'50 Hz'` illustrate the format, not recommended settings. Review state triggers, conditions and templates that expect a number.

You can review these references without changing mode or sending a test command.

### If the update fails

Keep the log and build ID, check for duplicate folders, then reinstall the previously working version and restart. Restore the matching backup if needed. Replacing files does not undo changes to a physical collector endpoint or settle a pending recovery.

## Install with Marketplace (HA 2026.11 or newer)

1. [Open EyeBond Local](https://my.home-assistant.io/redirect/hacs_repository/?owner=groove-max&repository=ha-eybond-local&category=integration) in your HA as an administrator. Alternatively, go to **Settings → Marketplace → Add from link** and enter `https://github.com/groove-max/ha-eybond-local`.
2. If asked, connect GitHub and confirm adding the custom repository. Choose **Integration** if prompted for the type. GitHub is for downloading and updating the custom repository, not for communicating with the inverter.
3. Check the version and select **Install**. Restart HA if prompted. If setup does not open, go to **Settings → Devices & Services → Add Integration → EyeBond Local**. Continue to [first connection](GETTING_STARTED.md).

Already installed through HACS? [Marketplace carries over existing installations](https://www.home-assistant.io/integrations/marketplace/#coming-from-hacs). Do not add the collector again.

## Install with HACS

For HA versions before 2026.11 with HACS installed:

1. Open HACS and choose **Custom repositories**. Add `https://github.com/groove-max/ha-eybond-local` with category **Integration**. [Open repository in HACS](https://my.home-assistant.io/redirect/hacs_repository/?owner=groove-max&repository=ha-eybond-local&category=integration).
2. Find **EyeBond Local**, check the version and download it. Restart HA.
3. For a new installation only, open **Settings → Devices & Services → Add Integration → EyeBond Local**. Continue to [first connection](GETTING_STARTED.md).

## Manual installation

Download the ZIP for your chosen release. Extract only `custom_components/eybond_local/` into the HA configuration directory, so the manifest is at `<config>/custom_components/eybond_local/manifest.json`. Replace the old folder as a unit; do not merge files. Restart HA.

Keep backups **outside** `custom_components`. Even a renamed folder there can still contain a discoverable manifest. If this is a new installation, [add the collector](GETTING_STARTED.md).

## Testing main

Prefer the exact commit ZIP from your issue. The [main ZIP](https://github.com/groove-max/ha-eybond-local/archive/refs/heads/main.zip) changes whenever a commit lands. Follow the manual replacement and restart steps, then report the build from **Configure**, the startup log or a Support Archive.

The version number may be unchanged across many commits. If a raw file copy or fallback download has no embedded commit, use the source ID. Local edits can change the source ID even when the embedded commit is unchanged. A manually installed snapshot does not follow future commits automatically.
