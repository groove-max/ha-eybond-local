"""Persist evidence of a second tracker, never its last measurement."""

from __future__ import annotations

from hashlib import sha256

from ..const import CONF_COLLECTOR_PN


_KEY = "must_pv2_binding"
_SCHEMA = "must_pv_ph18/pv3900.json"


def _binding(data, target):
    # The 3900 has no stable inverter serial. Scope the hint to the collector
    # and the actual route, then require a fresh revision match in the driver.
    pn = str(data.get(CONF_COLLECTOR_PN) or "").strip()
    if not pn or target is None:
        return ""
    scope = f"{pn}:{target.devcode}:{target.collector_addr}:{target.device_addr}"
    return sha256(scope.encode()).hexdigest()


def remember_pv2(data, snapshot):
    """Run as part of the existing identity update, without another HA write."""
    inverter = snapshot.inverter
    if getattr(inverter, "register_schema_name", "") != _SCHEMA:
        data.pop(_KEY, None)
        return
    binding = _binding(data, getattr(inverter, "probe_target", None))
    status = snapshot.values.get("must_battery_direction_status")
    if not binding or data.get(_KEY) != binding or status == "different_revision":
        data.pop(_KEY, None)
    voltage = snapshot.runtime_value("pv2_input_voltage")
    if (binding and snapshot.connected and status == "matched"
            and snapshot.values.get("must_pv2_status") == "ok"
            and type(voltage) in (float, int) and voltage > 0):
        data[_KEY] = binding
    # The transport/poll cache can be replaced without a new probe. Keep
    # the active binding in sync too, including revocation on a mismatch.
    if _KEY in data:
        inverter.details["must_pv2_confirmed"] = True
    else:
        inverter.details.pop("must_pv2_confirmed", None)


def restored_pv2(data, schema_name, target):
    """A remembered route isn't itself proof of a second input."""
    if schema_name == _SCHEMA and data.get(_KEY) and data[_KEY] == _binding(data, target):
        return {"must_pv2_confirmed": True}
    return {}
