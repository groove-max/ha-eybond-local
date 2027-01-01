# Diagnostic Commands

Diagnostic commands are an advanced support tool for running a short,
developer-provided scenario through the collector connection that already
belongs to an EyeBond Local entry.

Most users never need this tool. Start with a [Support Archive](SUPPORT_ARCHIVE.md)
and use diagnostic commands only when a developer asks for a specific scenario.

## Safety boundary

### Collector information over Bluetooth

**Diagnostics and service tools → Inspect collector over Bluetooth**
is a separate, query-only tool. It does not require a working TCP callback.
It uses Home Assistant's connectable Bluetooth discovery: either a local
adapter or an ESPHome Bluetooth Proxy with active connections enabled must
be within radio range of the collector. Merely reaching HA over the internet
does not provide Bluetooth access to a remote collector.

Close the vendor app's Bluetooth connection first. Select the collector
explicitly, keep **No line ending** unless support asks for CRLF, and choose
**Read collector information**. Refreshing the list or reopening the result does not
send queries. The tool attempts only `AT+DTUPN?`, `AT+FWVER?`, `AT+ATVER?` and
`AT+CLDSRVHOST1?`. If the first PN query was sent but timed out and all three
other metadata queries succeeded, it rechecks PN **once**, on the same connection.
Both attempts remain in the result. The recheck requires a notification response,
not a cached GATT read, and never overrides an invalid or mismatching identity.
There are at most five queries, each with the same four-second timeout; no
reconnection or retry loop. It never provisions Wi-Fi, changes an endpoint,
restarts a device or writes inverter settings. No automatic alternate command
or line-ending search is performed. Only the vendor GATT layout is supported.

An incomplete result is useful evidence, not a successful connection test.
The PN returned by the collector must match the entry; a mismatch stops further
queries. Missing firmware, port or protocol values are not filled with defaults.
Reading an endpoint does **not** verify TCP callback or endpoint restoration.
Closing the dialog cancels the attempt and completes connection cleanup.

In RC2, the JSON records connection readiness and per-query
transport evidence: whether the GATT write returned, notification counts/byte
counts, candidate reply lengths, GATT read results/errors, the response source,
and elapsed time. Ignored fragments are counted by category (placeholder,
query echo, binary/control bytes, unmatched text), separately for notifications
and reads; these categories do not identify the source of unsolicited traffic.
This distinguishes a write-stage timeout from silence,
unrelated traffic or an incomplete reply. A completed GATT write does not prove
that firmware processed the command; received bytes do not prove identity or
freshness. Raw payloads and backend exception messages are not added to this
evidence. A late response to the first PN query cannot be distinguished from a
response to the recheck; this read-only identity evidence is not proof of a
fresh response to a settings change or of a working TCP callback.

Discarded binary fragments also have payload-free shape counters
(`binary_notify_shapes` / `binary_read_shapes`). A complete Modbus FC03/04
read reply with matching length and CRC is distinguished from an AT marker
mixed with control bytes or other unknown data. The known eight-byte vendor
envelope is checked separately. No register values, raw bytes or fingerprints
are retained. These counters do not accept the fragment as an AT response,
identify its sender, change the protocol or trigger more queries. A split,
coalesced or unrecognized fragment can remain unclassified; this does not
rule out that protocol. Older exports cannot be reclassified from byte counts.

Optionally request a short-lived JSON download. The redacted result is also
saved as the latest diagnostic attempt for a matching, unchanged device identity
and can be included in a subsequent Support Archive. It replaces the previous
command/Bluetooth diagnostic attempt; download older evidence first if needed.
Unknown reply text is not exported. Bluetooth addresses are omitted from the
shareable copy; collector identifiers use the existing masking. Private raw
result files remain local. An export error is shown separately from query results.
If PN could not be confirmed, the result is not attached to that collector's
Support Archive. The separate `.share.json` still remains under
`/config/eybond_local/diagnostic_runs/` after a successful export. Download or
attach that shareable copy when requested, not the raw `.json` or `.txt`.

### Free-form diagnostic commands

- Only administrators can call the integration's HA actions. A trusted HA automation
  can still run without a user context; the entry's control mode always applies.
- **Read only** rejects an entire scenario containing a write, free-form ASCII
  or a binary payload before sending any command, even with confirmation.
  The runner cannot reliably distinguish a read from a write in arbitrary bytes.
- `read`, `read_input`, and `sleep` do not write inverter settings.
- `write`, `write_single`, `write_bit`, free-form `ascii`, and `payload_hex`
  commands can change the device.
- Commands that can change settings and `reconnect_tcp` (which interrupts
  the connection) require **Confirm changes or connection interruption**.
- The scenario can temporarily override the command codec, addresses and wire
  format for that run. It does not rewrite the config entry or select a new
  permanent inverter profile.
- Only one diagnostic scenario runs for an entry at a time, using its current
  owned collector session.

On **main** after RC2, the form shows whether HA has a channel for inverter
commands when the form opens and after a run. This is a snapshot, not a live
monitor. Opening the form does not contact the collector. SmartESS can show
the collector online even when no local channel is open.

In **Cloud + Home Assistant** with callback on demand, a validated scenario
containing only `read` or `read_input` commands and optional pauses can request
the normal callback before it starts. HA checks the connection again after
any current poll finishes. It does not change the cloud endpoint, retry a
failed scenario or request a callback for writes, ASCII or opaque payloads.
In **Home Assistant Only**, wait for the collector to connect on its own.
RC2 requires an existing connection for **all** diagnostic commands.

Do not invent a write scenario or copy one intended for a different model.
Only run the exact commands supplied for your device by a developer you trust.

## How to run a scenario

1. Open **Settings → Devices & Services → EyeBond Local → Configure**.
2. Open **Diagnostics and service tools**.
3. Choose **Run diagnostic commands**.
4. Paste the complete multiline scenario.
5. Leave **Stop after the first error** enabled unless the developer says
   otherwise.
6. Enable confirmation only for a deliberate write, ASCII or binary payload
   command, or a deliberate TCP disconnection (`reconnect_tcp`).
7. Submit the form and wait for the result.

The same runner is available as the
`eybond_local.run_diagnostic_commands` action under **Developer Tools →
Actions**.

## Scenario format

Optional directives must appear before the first command:

| Directive | Meaning |
|---|---|
| `driver <key>` | Command codec: `modbus`, `modbus_smg`, `pi30`, `pi18`, `eybond_g_ascii`, or diagnostic-only `raw`. |
| `wire <auto\|fc4\|raw_modbus\|raw_pi30>` | Use normal routing (default), EyeBond FC4, bare Modbus RTU, or CRC-protected PI30 on the existing TCP stream. |
| `devcode <number>` | Override the run-scoped inverter device code. |
| `collector_addr <number>` | Override the collector-side address. |
| `device_addr <number>` | Override the inverter address. |
| `stop_on_error <true\|false>` | Stop or continue after a failed command. |
| `operation_timeout <seconds>` | Set the per-operation timeout for this run. |

Supported commands are:

| Command | Meaning |
|---|---|
| `read <register> [count]` | Read Modbus holding registers (FC03). |
| `read_input <register> [count]` | Read Modbus input registers (FC04). |
| `write <register> <value> [value ...]` | Write holding registers using FC16, even for one value. |
| `write_single <register> <value>` | Write exactly one holding register using FC06. |
| `write_bit <register> <bit> <0\|1>` | Change one bit in a register. |
| `ascii <command>` | Send one driver-supported ASCII command. |
| `payload_hex <hex bytes>` | Send exact binary payload bytes with `driver raw` and explicit `wire fc4`. |
| `sleep <milliseconds>` | Pause between commands. |
| `reconnect_tcp` | Close only this collector's TCP session and wait up to 30 seconds for a new one (main after RC2). |

A read-only example for an already configured Modbus diagnostic target is:

```text
read 171 1
```

Driver and address overrides are intentionally not shown in a generic example;
they must match the exact collector and inverter protocol.

## Testing a new TCP session

On **main after RC2**, use this when the collector is online but the inverter
has stopped answering. This test interrupts local polling. **The collector
may stay offline.** Run it only if you can tolerate that interruption.

To test just the connection, enter `reconnect_tcp` on its own, with no
directives, and enable confirmation (`confirm_write: true` in Actions).
HA closes only an idle socket owned by the selected entry and verified by
the full collector PN. A shared IP address is never sufficient. If the
socket is busy, has changed or cannot be identified unambiguously, HA does
not disconnect it.

HA waits up to 30 seconds for a new connection from the same collector.
It does not send a callback trigger, change the server address or restart
the collector. The normal connection policy resumes after the scenario.
`operation_timeout` applies to subsequent reads, not to the 30-second wait.

To check the inverter before regular polling resumes, put `reconnect_tcp`
first after the directives, followed only by `wire fc4` reads: Modbus
`read` / `read_input`, or `driver pi30` with `ascii QPI`, `ascii QMOD`,
`ascii QPIGS` or `ascii QPIWS`. For example, **only for a confirmed PI30
target using the current FC4 addresses**:

```text
driver pi30
wire fc4
operation_timeout 5
stop_on_error false
reconnect_tcp
ascii QMOD
ascii QPI
ascii QPIGS
```

- `reconnected` / `new_session_verified: true` proves only that HA verified
  a new TCP connection. A collector can retry a previous callback even if
  its saved server is elsewhere. This is not proof of a permanent route.
- Check each read separately. For example, `empty_payload` means the
  collector replied to FC4 but returned no PI30 bytes. A successful TCP
  reconnection does not by itself mean telemetry recovered.
- Without a verified replacement (for example, `reconnect_timeout`), HA
  skips every read even with `stop_on_error false`. It never retries these
  reads on a different socket.

## Choosing the wire format

The command codec and the wire format are separate. `driver modbus` is a
model-independent diagnostic codec, **not** a new device profile. It can read
or write registers absent from the selected model's map. `modbus_smg` remains
an accepted compatibility name. Modbus register addresses are zero-based;
decimal and `0x` hexadecimal notation are accepted.

- `wire auto` preserves the existing transport's routing and negotiation.
- `wire fc4` explicitly wraps the payload in EyeBond FC4, including on an
  AT-primary connection that supports mixed frames. Both Modbus and the listed
  ASCII codecs are supported; this is not Modbus function code 4.
- `wire raw_modbus` sends bare Modbus RTU through the current collector socket.
  It requires `driver modbus` or `modbus_smg`, and a `device_addr` from 1 to 247.
  EyeBond `devcode` and `collector_addr` are unused and may be omitted.
  Broadcast writes are not supported.
- `wire raw_pi30` requires `driver pi30` and sends CRC-protected PI30 directly
  on that socket, without FC4 or AT bootstrap. EyeBond addresses are unused and
  may be omitted. Replies require `(`, printable ASCII, valid PI30 CRC and CR,
  with a 1 KiB frame limit. A CRC-valid `NAK` is a received negative reply, not
  a timeout or a successful setting change. Bare unframed `NAK` text is not
  accepted as a CRC-protected PI30 reply.

Explicit overrides are available on the shared framed/AT collector transports;
an unsupported transport is rejected before sending anything. They **do not**
change the collector endpoint, UART settings, callback setup or learned wire
mode, and do not run a bootstrap command. A collector can therefore refuse the
requested format even if its cloud connection uses that format successfully.

The whole scenario is validated before its first request. An explicit override
is pinned to one physical connection: it cannot continue on a replacement
connection after a reconnect. Each explicit-wire exchange is attempted once,
with no implicit retry or fallback. Its default command timeout is 10 seconds,
with a maximum of 120 seconds. Normal `auto` read retry behavior is unchanged.

For bare RTU or PI30, a timeout, cancellation, invalid CRC, mismatched write echo or an
ambiguous frame closes that diagnostic socket. This prevents a late reply from
being attributed to a later command; wait for normal reconnection before a new
run. It does not restore or change an endpoint because none was changed. Short
RTU replies are matched by the explicitly selected slave, function, length and
CRC; this is an operator-selected protocol, not automatic detection.

### Bounded PI30 transport comparison

Use only when a maintainer requests it. This works over an already connected
collector, including a routed/NAT callback; network rediscovery is unnecessary.
Keep the configured inverter profile. Run each scenario separately and download
its shareable JSON. The two queries below are reads, but the tool still requires
the existing confirmation checkbox because arbitrary `ascii` commands can write.

```text
driver pi30
wire raw_pi30
operation_timeout 5
stop_on_error true
ascii QPI
ascii QMOD
```

For the FC4 comparison, replace `wire raw_pi30` with `wire fc4` and specify the
**maintainer-confirmed** `devcode`, `collector_addr` and `device_addr`; do not
borrow another inverter's route. CRCs are added automatically in either case.
`wire auto` is not an independent transport test: it retains normal routing.

A timeout may briefly disconnect HA while the collector reconnects. Wait for
normal recovery before another run; if it does not recover, stop and share the
first JSON instead of repeatedly sending commands. Do not switch modes, change
UART or reset the collector during a scenario. An agreed HA-only/Cloud+HA
comparison requires separate runs with the mode recorded for each; the exported
`connection_context_before/after` reports configured connection strategy and
endpoint policy, not proof of actual cloud telemetry. Normal automatic local
polling is serialized with the scenario; independent cloud activity is not.

These protocols have no raw transaction ID. A valid reply is evidence for the
tested session and format, not proof of a model, cloud compatibility or support
on every connection. A silent attempt is inconclusive. A full protocol scan
does not independently sweep all wire formats or initialize raw passthrough.

Writes still require confirmation regardless of the selected format. A valid
write acknowledgement is **not** proof of the final setting: include a known
readback command when the device map provides one. This tool does not discover
valid value ranges or make an unknown write safe.

## Exact binary payloads

`payload_hex` is for developer-supplied protocols that cannot be expressed by
one of the supported codecs. Hex bytes may be contiguous or separated by spaces;
each byte must have two hexadecimal digits, without `0x` prefixes or escape
sequences. The payload must contain 1–512 bytes.

This requires explicit `driver raw`, `wire fc4`, `devcode`, `collector_addr` and
`device_addr` directives. No address is inherited from the active profile.
`device_addr` is recorded as context but is **not inserted into the payload**;
if the protocol needs an address, CRC or line ending, the supplied bytes must
already contain it. The collector FC4 envelope is added by the transport.

The entire payload is sent unchanged, once per command. There is no protocol
guessing, automatic decoding or fallback to a different wire. `raw` is only a
diagnostic codec, not a new inverter profile. It cannot be combined with
`read`, `write` or `ascii` commands in the same scenario.

Even a developer-provided read query needs write confirmation: EyeBond Local
cannot determine what arbitrary bytes do. A completed transport exchange is
not an inverter acknowledgement. Check `reply_status` (`payload_received` or
`empty_reply`) and `response_size`; `decode_status: not_attempted` means that
no telemetry, checksum or setting acknowledgement was validated.

## Results and downloads

The form shows the output from the latest run. On main after RC2, it also
shows the path to the redacted copy. If the link has expired or opens the
dashboard, you do not need to repeat the command. Look in
`/config/eybond_local/diagnostic_runs/` for the matching
`diagnostic_<entry>_<UTC timestamp>.share.json`. On RC2 the form shows
the private path: use the same filename with `.share.json` instead of
`.json`. Do not post the private JSON, the text file or a signed URL.

The JSON result also includes the requested wire format and a bounded payload
trace: command line, route, request/reply bytes, sizes, timing and errors. The
trace stores at most 128 exchanges and 512 bytes per direction per exchange;
truncation and omitted exchanges are reported. These are payload bytes, not a
packet capture (the complete EyeBond header is not included). For `auto`, the requested
mode alone does not prove which wire format the transport ultimately used.

Explicit `fc4` and `raw_modbus` exchanges also include `transport_progress`:
the last local transport phase, whether `writer.write()` started/returned,
whether `drain()` completed on the owned connection, and whether a correlated
response was returned to the diagnostic operation.
FC4 includes its transaction ID (`tid`) once allocated, for comparison with
debug logs. This distinguishes a timeout waiting for a request/write lock from
a request written to the local socket while awaiting a response. Each exchange
has its own snapshot; cancellation and errors retain the last observed phase.

These fields are **not** a device-execution acknowledgement: `write_returned`
and `drain_completed` do not prove delivery to the collector or inverter.
`response_received` can be true for an empty or malformed FC4 payload; the
command's result still reports the decoding failure. A reply with an old TID
does not complete a newer request. These fields do not count unrelated or
buffered inbound traffic. Missing progress in an older export or an
unsupported transport is unknown, not proof that no bytes were sent.

If **Create shareable download link** is enabled, EyeBond Local creates a
redacted copy and a short-lived signed download URL. The URL is scoped to the
current entry and result. The unredacted local result is not exposed through
that download route or copied into `/config/www`.

Download the shareable result promptly and attach it to the relevant issue. A
normal Support Archive may still be requested because it contains the wider
runtime and device context.
Known identity ranges and recognizable identifiers are masked in the shareable
copy, including the new payload trace. Review the file before public sharing:
unknown register maps and opaque binary protocols can contain identifiers that
cannot be recognized reliably.

The latest completed diagnostic attempt (including a failed attempt) is also
saved as a redacted support attachment. A subsequent Support Archive includes
it when it is no more than seven days old and matches the same entry, collector
PN and known inverter identity/route. It survives a Home Assistant restart.
The archive records the capture's own timestamp and integration build; it does
not rerun the scenario. Results created before this feature do not have this
identity binding and are not automatically imported. The optional cache is
limited to 1 MiB per entry; an oversized or unbound newer attempt prevents an
older successful result from being presented as the latest capture.

For explicit FC4 diagnostics, the exported JSON also has a passive
`protocol_candidates` report. Initial descriptors cover vendor variants
`099E_06` and `09D5_01`, derived from static analysis of SmartClient 3.48.11.0.
They check the exact request, response length and additive checksum on the
original bytes, **before redaction**. The `099E` 72-byte length is a nominal
layout, not a vendor-enforced length check. A second, explicit 84-byte layout
matches the reply captured in [issue #82](https://github.com/groove-max/ha-eybond-local/issues/82#issuecomment-6686294107),
including its observed `VPHB` + `4F` prefix and checksum over the entire 78-byte
body. The 86-byte reply from [issue #121](https://github.com/groove-max/ha-eybond-local/issues/121)
must start with `VPHB` + `51` (hex) and pass the checksum over all 80 body
bytes. The report distinguishes the vendor parser's 66-byte body from the
12- or 14-byte extension; it does not truncate the reply or accept arbitrary lengths.
These are structural leads only: field meanings and general physical-device
compatibility remain unverified, and the extension has no decoded meaning yet.
No match does not rule out another firmware variant, and multiple matches
remain ambiguous. Redaction may prevent recomputing the checksum from the
shareable bytes. The report sends no requests, selects no driver and enables
no sensors or controls. A vendor protocol ID is not an FC4 envelope address.

### Checking saved Proxy Capture traffic for upgrade activity

If you already have an HA Proxy Capture ZIP or its JSONL, run
`python tools/inspect_collector_upgrade.py path/to/capture.zip` locally.
It prints counts, frame sizes and classifications, not payloads or identifiers.
It does not start a capture, change an endpoint or request an update.
An FC33 request toward the collector is distinct from FC34 (the attached
device). Transfer blocks alone do not identify the target. Framing errors,
partial captures and unknown formats limit coverage. Neither a cloud request
nor an empty report establishes whether a local installation is possible.
The `dialogue` section distinguishes collector and inverter information
requests. It pairs only adjacent decoded requests and replies with matching
connection, transaction, route, function and expected frame sizes. Block
sizes exclude framing, sequence and checksum. The separate
`readdressed_collector_info` counters cover the Plug Pro-05 reply shape
with a changed route: failure, saved digest or malformed digest. A saved
digest does not confirm an installation or identify the running image.
The summary does not expose the digest or validate file contents. Keep
the source capture private.

If available, `dialogue.collector_start` separates replies to FC33 from
the header counts. `block_mode_ack` means the collector acknowledged a
block-mode start, not that it received the file. `adjacent_block_acks`
counts starts immediately followed by a matching full-size FC38 request
and a positive response with the same block number. Missing, redacted
or interleaved traffic can leave that count at zero. Neither counter
proves that an image was installed. **Do not send FC33 as a diagnostic**:
the Plug Pro-05 can erase staging data before replying, even on failure.

When present, `dialogue.completion` counts adjacent pairs independently:

- **FC39**: the receipt bitmap covers all requested blocks, has gaps or
  is unavailable. It is not a checksum. An inconsistent or redacted bitmap
  is not counted as complete.
- **FC40**: the peer reports a file check result. The inspector does not
  recalculate the checksum or extract firmware.
- **FC41**: the peer acknowledged a **report** of success, failure or
  cancellation. The same acknowledgment can follow all three reports.

These counts include the known changed route as well as exact matches.
They can come from different transfers. They do not identify the target,
prove a new version booted or establish a rollback path.

### Previewing PI30 and SRNE responses

For a **known PI30** inverter, an explicitly requested `ascii QPIGS2` can
show a PV2 sample (A, V, W) in the 0991 / 1901 layout. This is a single
diagnostic, not a new periodic query. It still needs the ordinary ASCII
confirmation, is not allowed after `reconnect_tcp` and does not bypass
Read only mode. The checksum includes any final space. An unsupported or
unrecognised reply stays in the report without invented measurements;
three zeros do not establish that a second tracker is fitted.

For the 26-field 097C/0991/1901 examples, `ascii QDI` reports **factory
defaults**, not the active settings or the range of a control. The
`defaults_sample` preview distinguishes the AC charge current from the
total charge current, and shows output voltage and frequency, battery
undervoltage, float, bulk and recharge voltages, and the AC input range
code. Only the first nine fields have matching labels. A longer MAX
layout stays raw. Do not use this reply to choose a charging limit.

To compare replies from a known PI30, keep three questions separate:

| Question | Explicit diagnostic | AC current in the 0991/1901 examples |
|---|---|---|
| What is the default? | `ascii QDI` | 30 A |
| What is configured now? | `ascii QPIRI` | 10 A |
| What choices does the device report? | `ascii QMUCHGCR` | 10 and 20 A |

`ascii QMCHGCR` lists **total** charge choices, not the AC-only list.
For these two list commands the report shows `total_charge_choices_a`
and `ac_charge_choices_a` separately. Values are discrete: a reply of
`002 010 020` means 2, 10 and 20 A, not every value from 2 to 20 A.
Only valid replies to the explicit query get a preview. This does not
add controls, change write limits or issue any additional commands.

These are separate XML examples, not one physical inverter. Even a
default may be absent from the list. Read the actual device's replies;
the table is neither a suggested setting nor a Modbus register map.

For an explicit `ascii QPIRI` matching the 28-field 48 V MAX example,
`max_settings_sample` shows the configured AC and total charge limits,
constant-voltage time limit, operation logic code and discharge limit.
In this layout `000` means **automatic** for the timer and **disabled**
for the discharge limit (both are `null` in the preview). The preview
does not identify a model. Other 28-field responses, such as those ending
in `46.0 10 44.0`, stay raw in diagnostics: do not infer a 44 A limit.

For the 0991/1901 PI30 layouts, `ascii QBEQI` **reads** the equalization
settings and status. The diagnostic report shows enable and active flags,
duration, period, maximum current, voltage, timeout and elapsed hours only
for the exact ten-field response with a valid checksum. Fields 5 and 7
remain uninterpreted. The maximum current here is for equalization, **not**
the inverter's general charge limit. The same ASCII restrictions apply;
this query does not start equalization or add any controls.

An explicit `ascii QLED` on a PI30 MAX can show the LED enable flag and
one to three packed RGB values. Speed, effect, brightness and the fifth
field stay numeric: MAX documentation and the 0991/1901 maps disagree on
some labels and even on whether field five is a count. This is a preview,
not a capability probe. Unknown layouts remain raw.

For a detected **PI30 MAX**, the eight-digit energy replies in the
[MAX protocol, §§2.23–2.30](https://jblance.github.io/powermon/protocol_docs/pi30max/)
are in Wh. HA displays them in kWh (for example, `00012345` means
12.345 kWh). `QET` and the dated `QE` counters are solar production;
`QLT` and the dated `QL` counters measure output load, not grid import.
For compatibility the latter keep their original `ac_in_generation_*`
identifiers. If previously enabled, check historical statistics for
incorrectly scaled readings. No historical samples are rewritten.
If totals update but dated counters do not, check the date in `ascii QT`.
An invalid date (for example, `00000000`) skips day, month and year
queries without suppressing the totals. HA does not set the inverter clock.

For **SRNE / Shuori three-phase 09F4 v1.7**, an offline tool can preview a
saved diagnostic. Use only with the verified Modbus target and route for
that inverter. It expects one run with exactly these FC03 reads:

```text
read 256 18
read 516 25
read 542 26
```

Optionally append `read 61485 29` to the same run for 12 daily and lifetime
charge, discharge and energy counters (Ah and kWh). Two-register counters
use the low word first. If this block is unsupported, use the three reads
above on their own: the tool rejects incomplete or corrupt captures.

Run `python tools/decode_srne_09f4.py path/to/diagnostic_share.json` from
the repository root. The tool reads the actual RTU request/response pairs
and checks their CRCs, unit and lengths. Register 541 is outside both AC
windows. Register 267 is reserved here; 269 and 270 remain raw because the
unit and multiplier are unclear. Never use this preview to identify a model
or select settings. It does not change the SRNE or SMX-II driver.

### Experimental Manyi / 099E polling

For the investigated VPHB variant, the driver selector now offers
**EyeBond 099E / VPHB (experimental; read-only)**. Select it explicitly when
directed by support; Auto does not probe this protocol. An existing collector
connection is still required. Selecting this driver does not change the
endpoint, cloud protocol ID or UART settings. If the collector is online but
the inverter returns empty replies, check the
[collector's UART speed](COLLECTOR_MANAGEMENT.md#change-inverter-uart-speed).

The experimental profile reads grid/output voltage and frequency, battery
voltage and state of charge, load percentage, inverter/controller temperatures
and PV voltage. It also reports solar controller charging current, operating
mode, charging/connection flags and fault summaries. Individual alarm bits
are available as disabled diagnostic entities. Controller charging current
is not net battery current or PV input current. If a status reply is not 78,
84 or 86 bytes long, normal polling repeats the read once on the same connection.
The log shows the received length in bytes. A support capture keeps the original
reply without retrying. There are no inverter write
controls, even in Full control mode, and no inferred PV power or energy totals.
The model is displayed as a protocol family, not an automatically identified
Manyi model. Values need comparison with the device display or corresponding
cloud sample; zero PV in the initial capture does not validate daytime PV.

**System Running Time** shows the inverter's own counter in hours, not the
time since Home Assistant started. On the MANYI 8 kW it advances by 0.1 h
every six minutes. Whether it survives a power cycle is not yet confirmed.

Support Archives retain the raw status reply and unknown extension for further
analysis. As with other opaque captures, review the archive before sharing it.
This is experimental read support, not a complete or hardware-certified map.

## If a scenario fails

If the only result is `collector_not_connected` with no steps, no inverter
command was sent. This is not a Modbus timeout. Report the message; do not
switch wire formats or run the command repeatedly to catch a connection.

The JSON's `started_at` / `finished_at` describe scenario execution, not time
spent waiting for a running poll. `context.coordinator_timing` separately
records `runtime_lock_wait_ms` and `scenario_ms`. Debug logs also record the
wait for result export (which cannot be timed inside that same exported file).
Cloud-tool cleanup logs its wait for runtime ownership, including on unload.
These timings help distinguish a slow device from a busy polling channel or
slow storage; they do not cancel a poll or retry a command automatically.

Check that:

- the EyeBond Local entry is loaded;
- the collector is connected;
- inverter entities are not in the middle of a reconnect or protocol scan;
- the scenario was copied completely, with directives before commands;
- write confirmation was enabled only when required.

If the same developer-provided scenario still fails, report the visible error
and the shareable command result first. Create a Support Archive only if asked:
RC2 uses saved evidence by default. Leave live diagnostics and cloud refresh
off unless specifically requested. RC1 can initiate device reads during export.
