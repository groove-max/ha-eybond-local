"""Diagnostic command execution lifecycle for the runtime coordinator."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from functools import partial
import logging
from pathlib import Path
from time import monotonic

from ...connection.entry import resolve_driver_hint
from ...const import CONF_COLLECTOR_PN, CONNECTION_STRATEGY_CALLBACK_ON_DEMAND, CONTROL_MODE_READ_ONLY
from ...support.diagnostic_evidence import DiagnosticEvidenceScope, diagnostic_evidence_scope
from ...support.diagnostic_export import export_diagnostic_run
from ...support.diagnostic_projection import build_configured_connection_debug, build_runtime_transport_debug
from ...support.diagnostic_runner import DiagnosticRuntimeContext, run_scenario
from ...support.download import sign_diagnostic_run_download_url


logger = logging.getLogger(__name__)
_READ_CALLBACK_TIMEOUT = 5.0
_TCP_RECONNECT_TIMEOUT = 30.0


class CoordinatorDiagnosticsMixin:
    """Serialize diagnostics against the coordinator runtime lock."""

    async def async_check_cloud_modbus_profile(self, evidence: dict) -> dict:
        """Check an alternate profile after learning rollback, without switching."""
        from ..protocol_check import check_protocol_profiles, protocol_evidence

        read = protocol_evidence(evidence)
        if read is None:
            raise ValueError("invalid_cloud_modbus_read")

        async def _check() -> dict:
            async with self._runtime_operation_lock:
                blocker = await self.async_shadow_learning_start_blocker()
                inverter = self.identified_inverter
                transport = self._diagnostic_link_transport()
                if (blocker or self._shutdown_complete
                        or self._cloud_tool_preparation_task is not None
                        or self._shadow_learning_process_running()
                        or self._proxy_capture_process_running()
                        or inverter is None
                        or transport is None or not transport.connected):
                    raise RuntimeError("protocol_check_unavailable")
                result = await check_protocol_profiles(transport, read, self.data.runtime_values())
                if not transport.connected or self.identified_inverter is not inverter:
                    raise RuntimeError("protocol_check_connection_changed")
                return result

        return await self._diagnostic_flight.run(
            _check, on_start=self._mark_diagnostic_active, on_finish=self._mark_diagnostic_idle,
        )

    async def _async_cancel_diagnostic_run(self) -> None:
        """Cancel any in-flight diagnostic command run (called on unload)."""

        await self._diagnostic_flight.cancel()

    async def async_run_diagnostic_commands(
        self,
        *,
        commands: str,
        stop_on_error: bool = True,
        operation_timeout: float | None = None,
        integration_version: str = "",
        confirm_write: bool = False,
        publish_download_copy: bool = False,
    ) -> dict:
        """Run one diagnostic command scenario against the shared collector link.

        Only one scenario runs per config entry at a time; normal polling is
        quiesced while the run holds the transport. Permanent config-entry
        settings (driver hint, probe target, detection snapshot) are never
        modified. Scenarios that write to the device require ``confirm_write``.
        """

        # Capture before waiting for the poll lock. Never close a successor
        # that happened to replace the user's session while the run was queued.
        tcp_session = None
        if confirm_write and "reconnect_tcp" in commands:
            current = getattr(self._runtime, "diagnostic_tcp_session", None)
            if callable(current):
                tcp_session = current()

        async def _factory() -> dict:
            device_scope = self._diagnostic_evidence_scope()
            build_context = partial(
                self._build_diagnostic_context,
                stop_on_error=stop_on_error,
                operation_timeout=operation_timeout,
                integration_version=integration_version,
                confirm_write=confirm_write,
                tcp_session=tcp_session,
            )
            return await self._async_execute_diagnostic(
                commands,
                build_context,
                publish_download_copy=publish_download_copy,
                device_scope=device_scope,
            )

        return await self._diagnostic_flight.run(
            _factory,
            on_start=self._mark_diagnostic_active,
            on_finish=self._mark_diagnostic_idle,
        )

    def _mark_diagnostic_active(self) -> None:
        self._diagnostic_active = True

    def _mark_diagnostic_idle(self) -> None:
        self._diagnostic_active = False

    @property
    def support_package_export_running(self) -> bool:
        """Return whether this entry is currently building a support archive."""

        return self._support_package_active or self._support_package_flight.running

    def _mark_support_package_active(self) -> None:
        self._support_package_active = True
        self._publish_tooling_values(
            support_package_export_running=True,
            support_package_export_status="running",
            local_metadata_status="Support archive export running",
        )

    def _mark_support_package_idle(self) -> None:
        self._support_package_active = False
        self._publish_tooling_values(
            support_package_export_running=False,
            support_package_export_status="idle",
        )

    def _build_diagnostic_context(
        self,
        *,
        stop_on_error: bool,
        operation_timeout: float | None,
        integration_version: str,
        confirm_write: bool = False,
        tcp_session: tuple[str, int] | None = None,
    ) -> DiagnosticRuntimeContext:
        snapshot = self.data
        inverter = snapshot.inverter if snapshot is not None else None
        transport = self._diagnostic_link_transport()
        driver_hint = resolve_driver_hint(
            self.config_entry.data,
            self.config_entry.options,
        )

        def _is_connected() -> bool:
            return bool(transport is not None and getattr(transport, "connected", False))

        return DiagnosticRuntimeContext(
            transport=transport,
            active_driver_key=inverter.driver_key if inverter is not None else None,
            active_probe_target=inverter.probe_target if inverter is not None else None,
            configured_driver_hint=driver_hint,
            driver_default_probe_target=self._diagnostic_default_probe_target,
            is_connected=_is_connected,
            entry_id=self.config_entry.entry_id,
            integration_version=integration_version,
            catalog_detection=self._diagnostic_catalog_detection(),
            runtime_debug=build_runtime_transport_debug(transport),
            default_stop_on_error=stop_on_error,
            default_operation_timeout=operation_timeout,
            confirm_write=confirm_write,
            is_read_only=lambda: self.control_mode == CONTROL_MODE_READ_ONLY,
            acquire_read_transport=self._async_acquire_diagnostic_read_transport,
            reconnect_tcp=partial(self._async_reconnect_diagnostic_tcp, tcp_session),
        )

    async def _async_reconnect_diagnostic_tcp(
        self, expected_session: tuple[str, int] | None,
    ) -> tuple[str, object | None]:
        """Exercise TCP recovery under the same exclusions as other route operations."""
        from ...connection.collector_endpoint_operation import OPERATION_COLLECTOR_SYSTEM_ACTION

        reconnect = getattr(self._runtime, "async_diagnostic_reconnect_tcp", None)
        if not callable(reconnect) or not expected_session or not expected_session[0]:
            return "session_unavailable", None
        try:
            async with self._collector_endpoint_operation(OPERATION_COLLECTOR_SYSTEM_ACTION):
                if (
                    self._shutdown_complete or self._cloud_tool_preparation_task is not None
                    or self._shadow_learning_process_running() or self._proxy_capture_process_running()
                    or self.shadow_learning_restore_pending
                ):
                    return "session_busy", None
                status = await reconnect(
                    expected_session=expected_session, timeout=_TCP_RECONNECT_TIMEOUT,
                )
                if status == "reconnected":
                    return status, self._diagnostic_link_transport()
                return status, None
        except (OSError, RuntimeError) as exc:
            logger.debug("TCP session diagnostic blocked or failed: %s", type(exc).__name__)
            return "reconnect_blocked_or_failed", None

    def _diagnostic_link_transport(self):
        accessor = getattr(self._runtime, "diagnostic_link_transport", None)
        if callable(accessor):
            return accessor()
        return None

    @property
    def diagnostic_transport_connected(self) -> bool:
        """Report a usable payload channel, not cached telemetry or a bare TCP socket."""
        return bool(getattr(self._diagnostic_link_transport(), "connected", False))

    async def _async_acquire_diagnostic_read_transport(self):
        """Use the entry's normal ownership/identity checks, never a separate trigger."""
        if (
            self.connection_strategy != CONNECTION_STRATEGY_CALLBACK_ON_DEMAND
            or self._shutdown_complete
            or self._cloud_tool_preparation_task is not None
            or self._shadow_learning_process_running()
            or self._proxy_capture_process_running()
            or self.shadow_learning_restore_pending
            or await self._async_cloud_learning_hold_reason()
        ):
            return None
        # The link manager budgets lease acquisition and UDP separately. Do
        # not charge those waits against the TCP arrival and identity window.
        try:
            ready = await self._runtime.async_ensure_collector_management_session(
                timeout=_READ_CALLBACK_TIMEOUT,
            )
        except (OSError, RuntimeError) as exc:
            logger.debug("Diagnostic callback unavailable: %s", type(exc).__name__)
            return None
        # Activation can replace the transport facade, or establish a socket
        # without confirming a forwarding route. The runner checks the new link.
        return self._diagnostic_link_transport() if ready is True else None

    def _diagnostic_evidence_scope(self) -> DiagnosticEvidenceScope | None:
        snapshot = getattr(self, "data", None)
        entry = self.config_entry
        return diagnostic_evidence_scope(
            entry.entry_id,
            configured_pn=getattr(entry, "data", {}).get(CONF_COLLECTOR_PN, ""),
            collector=getattr(snapshot, "collector", None),
            inverter=getattr(snapshot, "inverter", None),
        )

    @staticmethod
    def _diagnostic_default_probe_target(driver_key: str):
        try:
            from ...drivers.registry import get_driver

            driver = get_driver(driver_key)
        except KeyError:
            return None
        targets = getattr(driver, "probe_targets", ())
        return targets[0] if targets else None

    def _diagnostic_catalog_detection(self) -> dict:
        try:
            snapshot = self.effective_metadata_snapshot
            if snapshot is None:
                return {}
            return {
                "candidate_keys": list(getattr(snapshot, "candidate_keys", ()) or ()),
                "surface_key": getattr(snapshot, "surface_key", "") or "",
                "evidence_fingerprint": getattr(snapshot, "evidence_fingerprint", "")
                or "",
            }
        except Exception:  # noqa: BLE001 - diagnostic context must never block a run
            return {}

    async def _async_execute_diagnostic(
        self,
        commands: str,
        build_context: Callable[[], DiagnosticRuntimeContext],
        *,
        publish_download_copy: bool = False,
        device_scope: DiagnosticEvidenceScope | None = None,
    ) -> dict:
        queued_at = monotonic()
        phase = "runtime_lock_wait"
        entry_id = self.config_entry.entry_id
        logger.debug("Diagnostic entry=%s waiting for runtime ownership", entry_id)
        try:
            async with self._runtime_operation_lock:
                acquired_at = monotonic()
                phase = "scenario"
                wait_ms = max(0, round((acquired_at - queued_at) * 1000))
                logger.debug(
                    "Diagnostic entry=%s acquired runtime ownership wait_ms=%s",
                    entry_id, wait_ms,
                )
                # A poll may have replaced the payload facade while we waited.
                # Follow a new session, but never retarget a queued command to
                # a different device or newly selected inverter profile.
                if device_scope != self._diagnostic_evidence_scope():
                    raise RuntimeError("diagnostic_identity_changed")
                context = build_context()
                connection_before = build_configured_connection_debug(
                    getattr(self, "connection_strategy", ""),
                    getattr(self, "endpoint_control_policy", ""),
                )
                result = await run_scenario(commands, context)
                result.context["runtime_debug_after"] = build_runtime_transport_debug(
                    self._diagnostic_link_transport()
                )
                result.context["connection_context_before"] = connection_before
                result.context["connection_context_after"] = build_configured_connection_debug(
                    getattr(self, "connection_strategy", ""),
                    getattr(self, "endpoint_control_policy", ""),
                )
                if device_scope != self._diagnostic_evidence_scope():
                    device_scope = None
                result.context["coordinator_timing"] = {
                    "runtime_lock_wait_ms": wait_ms,
                    "scenario_ms": max(0, round((monotonic() - acquired_at) * 1000)),
                }
        except asyncio.CancelledError:
            logger.debug(
                "Diagnostic entry=%s cancelled phase=%s elapsed_ms=%s",
                entry_id, phase, max(0, round((monotonic() - queued_at) * 1000)),
            )
            raise
        config_dir = Path(self.hass.config.config_dir)
        export_started = monotonic()
        export_completed = False
        try:
            export = await self.hass.async_add_executor_job(
                lambda: export_diagnostic_run(
                    config_dir=config_dir,
                    entry_id=entry_id,
                    result=result,
                    publish_download_copy=publish_download_copy,
                    device_scope=device_scope,
                )
            )
            export_completed = True
        finally:
            # Export duration cannot be written into the file being exported.
            # Log it separately, including failure/cancellation of this waiter;
            # cancellation does not claim the executor worker has stopped.
            logger.debug(
                "Diagnostic entry=%s export wait finished completed=%s "
                "export_wait_ms=%s total_wait_ms=%s",
                entry_id, export_completed,
                max(0, round((monotonic() - export_started) * 1000)),
                max(0, round((monotonic() - queued_at) * 1000)),
            )
        download_url = (
            sign_diagnostic_run_download_url(
                self.hass,
                entry_id,
                export.shareable_path.name,
            )
            if publish_download_copy
            else None
        )
        return {
            "success": result.success,
            "output": result.output,
            "results": result.results,
            "context": result.context,
            "started_at": result.started_at,
            "finished_at": result.finished_at,
            "result_path": str(export.result_path),
            "shareable_path": str(export.shareable_path),
            "download_url": download_url,
        }



__all__ = ["CoordinatorDiagnosticsMixin"]
