# Shadow Learning: add missing inverter controls

[Українська](LEARNING.uk.md)

If local readings work but a setting is missing, **Write Controls** learning can
help identify the commands used by the cloud app and create locally confirmed
controls for this device. Availability depends on the profile, transport and
cloud provider. It is not required for ordinary local monitoring.

## Choose the right task

| Task | Result |
|---|---|
| Read-only / Analyze device data (diagnostics) | Cloud metadata and evidence for diagnosis. Does not automatically add entities or controls. |
| Write Controls / Verify additional local controls | Protected active verification; eligible, locally confirmed items can be applied to the device. |

For a missing cloud setting, choose active verification when offered; read-only
analysis is not a required preliminary step. A captured command is not proof
of every possible value, all settings or compatibility with another inverter.

## Before active learning

- Confirm stable local readings and sufficient HA memory. The active
  workflow requires 400 MiB of available RAM, not merely total installed RAM.
- Close the vendor app and avoid concurrent changes from another integration.
- Accept the endpoint change and possible interruption of cloud access.
- Keep a way to check the inverter and recover its connection if needed.
- Do not run the test while interruption would put critical loads at risk.

The intended test writes are intercepted by the protected workflow rather than
forwarded as ordinary cloud control. Do not bypass its readiness checks or
assume that every failure is safe to retry immediately.

## Run and review

Open **Configure → Expand device support → Analyze cloud data and device capabilities**. For settings, choose **Verify additional local controls (advanced)**. If the wizard shows a recovery request, [restore the connection first](#recovery). A local-only ESP collector has no vendor-cloud learning menu.

Choose the offered cloud source, read the notices and sign in for this session. The password is not
saved. Some accounts work through both SmartESS and DESSMonitor; use only a
source the wizard offers and confirms for the device.

Review the result before applying additions. Learned controls are local to this
HA device until their evidence is reviewed for the built-in catalog.

## If the cloud uses another protocol

Some inverters respond to PI30 locally while the cloud uses Modbus. A confirmed
compatibility check may offer another profile, for example 0925. It does not
switch automatically, translate arbitrary commands, or prove that all writes
work. Compare the candidate readings before choosing it; stay on the existing
profile if no compatible map is confirmed. Learning must be supported by the
chosen profile separately from telemetry.

<a id="recovery"></a>
## Recovery and protected retry

After active learning, HA stops sending test commands and attempts to restore the collector's previous endpoint. If a reply is missing or delivery is unclear, HA keeps filtering briefly (normally 30 seconds; at most 60 seconds of observation if more writes arrive). The command is not retried or marked as confirmed. After an HA restart, recovery uses the saved endpoint without restarting learning.

If an earlier return failed but no cloud command was possible and there is
no protection hold, HA starts without waiting for the collector. When the
same collector reconnects, HA checks its address. Only a verified temporary
learning address is eligible for automatic restoration. HA leaves a different
destination alone.

If you changed the address yourself and it is correct, choose **Forget the
pending restore…** and confirm. This only cancels the pending recovery. It
does not change the collector or prove that the cloud is online. This option
is not available while protection is active.

Open **Configure → Expand device support**. If recovery is pending, you
may see the result directly instead of the usual learning menu.

- **Retry restoring the collector connection** checks the saved destination
  and tries to restore it. Use this when the collector is reachable again.
  You do not need to repeat learning.
- **Repeat learning with protection kept on** starts another filtered test.
  Choose this only if you actually want another test and the wizard offers it.

A verified destination confirms the collector's settings, not a cloud update.
If the previous destination was the vendor cloud, check for a **new** reading
in the app separately. If recovery is unavailable or fails, save the status
and a [Support Archive](HELP.md). Do not delete recovery files, force an
endpoint or repeatedly restart HA.

The [detailed learning reference](DEVICE_LEARNING.md) covers provider/transport
limitations and the exact recovery states.
