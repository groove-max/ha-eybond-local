# Install and update EyeBond Local

[Українська](INSTALLATION.uk.md)

EyeBond Local is a **custom integration** for Home Assistant (HA), not an app or add-on. Choose one installation method. **Already have a device?** [Update the existing entry](#upgrade) instead of adding it again.

## Choose the version first

- **Normal use:** use the [latest published release](https://github.com/groove-max/ha-eybond-local/releases/latest). Check the tag in HACS before downloading. A version marked **RC** is still a release candidate, even when offered without the beta switch.
- **Testing a fix:** use [the exact build requested by the maintainer](#testing-main). The website follows `main`; a catalog entry or a menu described here may be newer than your installed version.
- **Returning to an older build:** use a specific [published tag](https://github.com/groove-max/ha-eybond-local/releases) and your matching backup. Cloud Bridge and regular Bluetooth polling are outside the 0.3 series.

<a id="upgrade"></a>
## Updating and going back

1. Note the **Integration build** shown at the top of **Configure**, your operating mode and a few entity IDs used by automations. Keep a current HA backup. If a capture or learning run is active, finish it and check the recovery status first.
2. Install the chosen version **over the existing installation** through HACS, or replace the complete component directory manually. Do not delete the integration entry or its storage files.
3. **Restart Home Assistant**, not just the integration. Open **Configure** again and verify the version. If available, keep the commit and short `sha256:` source ID. They identify the integration, not the collector firmware.
4. Confirm fresh values on the existing entities and check that the intended controls, polling interval and mode are still selected. If you use the vendor cloud, check the time of a **new** reading there separately.

### Moving from RC1 to RC2

- Keep the existing collector, driver and settings. An update does not require re-pairing, learning or a test write. If the collector arrives late, let detection finish before checking for new sensors.
- After a sustained loss of inverter readings, stale values now become **unavailable** even if the collector heartbeat continues. [Check which link failed](TROUBLESHOOTING.md).
- **Anenji 4200, single output, Protocol 1 (0x3501):** output voltage and frequency (08/09) are now selectors. Update dashboards and automations that used numeric entities or `number.set_value` to use the new `select` entities and their options. Editing requires Standby, not Bypass.
- The default support ZIP now uses saved data. If asked for a fresh interrogation, enable live device diagnostics explicitly. [Archive options](HELP.md).
- An old learning recovery request is **not** an instruction to run learning again. Follow the [connection recovery steps](LEARNING.md#recovery).

If an update fails, keep the log and build ID, check for duplicate folders, then reinstall the previously working version and restart. Restore the matching backup if needed. Replacing files does not undo changes to a physical collector endpoint or settle a pending recovery.

## Install with HACS

1. Open HACS and choose **Custom repositories**. Add `https://github.com/groove-max/ha-eybond-local` with category **Integration**. [Open repository in HACS](https://my.home-assistant.io/redirect/hacs_repository/?owner=groove-max&repository=ha-eybond-local&category=integration).
2. Find **EyeBond Local**, check the version and download it. Restart HA.
3. For a new installation only, open **Settings → Devices & Services → Add Integration → EyeBond Local**. Continue to [first connection](GETTING_STARTED.md).

## Manual installation

Download the ZIP for your chosen release. Extract only `custom_components/eybond_local/` into the HA configuration directory, so the manifest is at `<config>/custom_components/eybond_local/manifest.json`. Replace the old folder as a unit; do not merge files. Restart HA.

Keep backups **outside** `custom_components`. Even a renamed folder there can still contain a discoverable manifest. If this is a new installation, [add the collector](GETTING_STARTED.md).

## Testing main

Prefer the exact commit ZIP from your issue. The [main ZIP](https://github.com/groove-max/ha-eybond-local/archive/refs/heads/main.zip) changes whenever a commit lands. Follow the manual replacement and restart steps, then report the build from **Configure**, the startup log or a Support Archive.

The version number may be unchanged across many commits. If a raw file copy or fallback download has no embedded commit, use the source ID. Local edits can change the source ID even when the embedded commit is unchanged. A manually installed snapshot does not follow future commits automatically.
