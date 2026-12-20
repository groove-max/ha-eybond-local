# Support Archive

A Support Archive is the best way to report a device that does not work correctly with EyeBond Local.

It creates one ZIP file with the information needed to understand the problem without asking you to copy many separate screenshots or logs.

## When to create one

If setup failed before creating an entry, there is no archive to download.
Report the step, exact message, time and time zone, and any existing redacted
log instead. Do not add a second entry to obtain an archive.

From an existing entry, create a Support Archive when:

- HA cannot verify the collector identity or recovery path;
- the collector was added but runtime detection did not identify the inverter;
- sensors are missing or unavailable;
- controls are missing;
- a control is rejected by the inverter;
- a developer asks for diagnostics in a GitHub issue;
- you ran device learning and want to share the result.

If the inverter or connected loads lost power, do not repeat the event for support. Use existing logs; do not enable live diagnostics. Earlier releases, including 0.3.0 RC1, actively polled the device when creating an archive.

## How to create it

1. Open **Settings → Devices & Services**.
2. Open **EyeBond Local**.
3. Click **Configure**.
4. Open **Diagnostics and service tools**.

<p align="center"><img src="../images/diagnostics-service-tools.png" alt="Diagnostics and service tools menu" width="480"></p>

5. Choose **Create support archive**.

   By default the archive uses the last Home Assistant snapshot and saved evidence. Export does not start a poll, reconnect, run protocol detection or contact the cloud. Background polling continues independently. The **Create Support Archive** device button always uses this passive mode.

   Only if fresh device data is needed, explicitly enable **Run live device diagnostics for this archive** in the configuration form. This can reconnect to the collector and repeat inverter detection. Refreshing cloud evidence is a separate choice. In passive mode, `raw_capture.json` reports `not_requested`; that is not a failed read.

<p align="center"><img src="../images/support-archive-create.png" alt="Create support archive form" width="480"></p>

6. Download the generated ZIP from the signed link shown by Home Assistant. The
   link is short-lived and scoped to this archive; it is not a public `/local`
   file.
7. [Review the contents](#privacy-expectations) before sharing the ZIP. Attach
   the reviewed file to your issue, not the signed download link.

If the link has expired or returns you to the Home Assistant dashboard, create
the archive again and use the new link. The ZIP is not exposed as a permanent
public file.

## What to include in the issue

Along with the ZIP, write a short description:

- inverter commercial model name, if known;
- what you expected to happen;
- what actually happened;
- whether the vendor app still works, if you use one;
- whether controls were enabled, missing, or rejected;
- what action you tried right before creating the archive.

This short context is often as important as the archive itself.

## What the archive contains

If support asks for a Bluetooth metadata check, first run
[Inspect collector over Bluetooth](DIAGNOSTIC_COMMANDS.md#collector-information-over-bluetooth)
in the diagnostic tools, then create the archive. A matching result uses the
same bounded, identity-scoped latest-diagnostic cache as command scenarios;
creating the archive never reconnects over Bluetooth or repeats the queries.
A PN mismatch or a changed device identity prevents attachment to the wrong
entry. Save separate downloads if you need to keep several diagnostic attempts.

Depending on what is available for this entry, one archive can include:

- integration version and build information;
- collector, session, runtime, polling, and inverter-detection diagnostics;
- the current Home Assistant device and entity layout;
- recent raw protocol evidence used for diagnosis;
- an anonymized replay fixture when one can be built safely;
- device-learning or cloud evidence that already belongs to this entry.

If you ran **Diagnostic commands** on a build with saved diagnostic evidence,
the archive can also include `evidence/diagnostic_run.json` and
`evidence/protocol_candidates.json`. These are the last matching saved attempt,
not a new diagnostic run. They retain their own capture time, route and build
identity; a failed attempt replaces the preceding successful one. Inclusion
requires the same entry and collector PN, the same known inverter/route, and
a capture no more than seven days old. If the inverter was unidentified, the
manifest explicitly says `collector_only`: this is not proof of the inverter
behind it. A later identified or replaced inverter will not inherit that
capture. Older unbound diagnostics are not automatically imported.

The manifest records why an attachment was omitted (for example, identity
mismatch, expired capture or unavailable cache). Protocol candidates are
structural research hints, not confirmation of device support or decoded
telemetry. Including these saved files adds no device queries. See
[Diagnostic commands](DIAGNOSTIC_COMMANDS.md#results-and-downloads) for limits.

In RC2, **Integration build** at the top of **Configure** and the
archive include the source fingerprint and, for archive installations, the Git
commit. The manifest version alone can be identical across several `main`
builds. A commit is declared provenance, not proof that no files were edited;
the separate fingerprint identifies the component's runtime sources. It is
captured at startup and does not replace the required restart after an update.

If the **Retry restoring the collector connection** action is missing after failed
learning, create a fresh archive without starting another learning session. The
export checks whether a recovery record is present, readable and belongs to this
entry, and compares it with the cached state. This check does not change the
collector's address or clear recovery. An absent record alone does not confirm
that restoration succeeded; older learning traces can still be included as history.

For a **retained learning-protection hold**, the archive also includes a read-only
inventory of the original session and retained retries, when their local records
and traces can be validated. It uses the same inspection as the maintainer CLI:
no Terminal add-on, Python installation, cloud credentials or new learning run is
needed. Choose the existing/saved cloud-data option when creating the archive.
Find the result in `support_bundle.json` under
`runtime.metadata.cloud_learning_protection_review_inventory`.

This inventory contains timestamps, counts and SHA-256 digests, not collector
identifiers, endpoints, private paths or raw commands. Active, incomplete,
unreadable or oversized history is reported as unavailable without blocking the
archive; inspection reads at most 32 MiB of traces across the retained runs.
Neither `review_required` nor `no_hold` confirms that cloud service is restored.
This check does not approve recovery, clear protection or change the endpoint;
maintainer review and the normal connection recovery are separate.

If traffic capture fails while reading the collector's server address, create
the archive just after that attempt. It includes the last collector-management
result and, when available, which read failed and whether the connection changed
during it. A later collector-settings action can replace that result. There is
no need to change the endpoint manually to collect this information.

For **SMG/Anenji** devices, the runtime probe log also records which existing
register read prevented detection after the model was recognized, when that
failure is available. It distinguishes a timeout, a disconnected transport,
an explicit Modbus exception and another read error, without copying raw
exception text. This diagnostic does not add reads or retries, change the
selected map, or bypass validation. A model recognized from its identity words
alone is not proof that the rest of the device can be read successfully.

### Unexpected inverter clock rollover

If **Inverter Time** jumps backwards within a minute (for example,
`07:22:53 → 07:22:00 → 07:23:09`), let one more normal poll finish.
Use **Create Support Archive** without live checks or a cloud refresh.
In `support_bundle.json`, look for `runtime.metadata.smg_clock_rollover`.
For a clock report you can share just this section.

On SMG profiles with consecutive hour, minute and second registers
(699–701 on ANENJI 0x8401), it contains the last complete example:
the three raw words before the jump, during it and on the following poll.
`elapsed_ms` is relative to the first poll's start. Each sample says whether
the words arrived together (`block`) or in separate replies after the device
rejected a block read (`individual`). It does not identify the cause.

This uses only existing reads. It does not change the clock or filter the sensor.
The example is held in memory. Export before reloading the entry, reconnecting
the collector or syncing the clock. An absent section means no complete
example was retained, not that the clock is correct.

### Optional live device checks

Only **Run live device diagnostics for this archive** requests fresh device
data in RC2. The default ZIP does not initiate the checks below. Which checks
run depends on the detected profile and earlier responses. A zero reading,
an unanswered request and a check that did not run mean different things.

For the **EyeBond Short-ASCII family**, a live check requests the basic `MP/Q1/MD` replies and optional `F/RB` replies. It keeps
the returned bytes, including malformed responses, and records failed requests.
It does not enable PV polling or inverter controls. This is a new diagnostic
snapshot, not a continuous recording: if a reading jumps, also report when it
happened and which sensor was affected. A later archive may no longer contain
the response that caused that jump.

For **SRNE** devices, a live check can try smaller battery
and solar-data groups if the inverter rejects the combined register block.
This adds at most 15 seconds of read-only diagnostics and stops early if
communication fails. The archive keeps both the original failure and the extra
results. It does not change normal polling or automatically add missing sensors.

For **Hopewind String (Protocol 0237)**, the live check tests whether two
documented power-control setting groups can be read. For **MUST PV3300**, if all
three AC current registers in the combined block are zero, it reads them
individually for comparison. Each check has a six-second total limit and stops
on communication errors. Neither check changes inverter settings or enables
controls. The archive retains the original readings and the extra observations
separately, so a later response does not overwrite the evidence from the first.

For **MUST PV3300**, the archive also tries one read of the documented optional
BMS block (registers 109–113), including SOC. This adds
at most three seconds and is skipped if the preceding current comparison lost
communication. Raw words and read failures are retained separately. This check
does not assume a BMS is connected or change the runtime retry state. Supported PV3300
devices now also read this block during normal polling; missing or invalid
runtime BMS readings stay unavailable.

The archive helps answer questions such as:

- Which collector and inverter path was detected?
- Did Home Assistant receive live data?
- Which support tier was selected?
- Which sensors and controls were available?
- Did device learning produce useful evidence?
- Did the inverter reject a setting?
- Is this a known model, a known family fallback, or a new variant?

## Optional cloud evidence

The archive form can offer up to three choices:

- **Use saved cloud evidence** — include the latest matching result already
  stored for this entry.
- **Fetch or refresh cloud evidence now** — sign in once, obtain a fresh result,
  and include it in the same ZIP.
- **Create the archive without cloud evidence** — collect local diagnostics
  only.

Only choices that are valid for the current collector and saved evidence are
shown. Cloud data is optional; a normal Support Archive does not require a
cloud account.

## Privacy expectations

The archive is intended for sharing with the maintainer in a GitHub issue.

Structured credential and cloud-account fields (including session tokens,
secrets, usernames and account IDs) are removed at the final ZIP export boundary,
including from previously saved cloud evidence. Full collector identifiers and
long serial-like identifiers are masked. This does not modify saved source
files, active sessions, or previously created ZIPs: create a new archive after
updating to get the current export protections.

Arbitrary wire bytes and free-form text cannot be guaranteed anonymous. The
archive can still contain private network addresses, device behavior, live readings, and other
technical context needed to reproduce the problem. Review it before posting it
publicly, and do not add extra screenshots or files containing passwords or
vendor-account details.

If the case contains sensitive information, say so in the issue and share only the minimum needed publicly.

## Cloud credentials

Creating a normal Support Archive does not require your cloud/app password.

The **Fetch or refresh cloud evidence now** choice may ask you to choose a
supported API such as SmartESS, DESSMonitor, or ValueCloud. The available source
depends on the collector's confirmed cloud family. Credentials are used only
for that live request and are not saved by the integration.

## Support Archive vs proxy capture

Use **Support Archive** first.

Use **Proxy Capture** only when a developer asks for it. Proxy capture records one temporary collector session and is more advanced. It does not replace the normal Support Archive.

## Support Archive after device learning

If you ran **Device learning**, create a Support Archive afterward.

That gives the maintainer the learning result and enough context to decide whether the discovered sensors or controls can be added to the built-in model catalog.

## Other diagnostics menu items

- **Run diagnostic commands** executes a developer-provided scenario. Read the
  [Diagnostic Commands](DIAGNOSTIC_COMMANDS.md) guide before using it.
- **Reload local metadata** appears when a local experimental profile or schema
  needs to be reloaded after a developer-directed change.
- **Rollback local metadata** removes active local overrides and returns the
  entry to built-in metadata. Saved evidence and inactive drafts are retained.
- **Collector traffic capture** is a separate advanced workflow. Use it only
  when support asks for it; see [Collector Proxy Capture](PROXY_CAPTURE.md).
