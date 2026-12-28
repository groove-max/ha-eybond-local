"""Read-only second data path on the VMII 79.04 PI30 MAX binding (#120)."""

from __future__ import annotations

import asyncio

from ..link_models import EybondLinkRoute
from ..link_transport import PayloadLinkTransport, select_payload_route
from ..models import DetectedInverter, ProbeTarget
from ..payload.modbus import ModbusError, ModbusSession


SCHEMA = "pi30_ascii/models/vmii_10200_79_04.json"
BLOCKS = (("PV1", 4501, 14), ("PV2", 4563, 2))
OUTPUT_KEYS = frozenset({
    "pv1_input_voltage", "pv1_input_power", "pv2_input_voltage",
    "pv2_input_power", "pv_mppt_combined_power",
})
_ROUTE = EybondLinkRoute(devcode=0x0001, collector_addr=255)
_TIMEOUT = 2.0


def mppt_session(
    transport: PayloadLinkTransport, inverter: DetectedInverter,
) -> ModbusSession | None:
    """Only the observed FC4 route. Never negotiate a new AT/raw data plane."""
    if (
        inverter.probe_target != ProbeTarget(0x0102, 255, 0)
        or not inverter.details.get("catalog_detection")
        or not getattr(transport, "connected", False)
        or select_payload_route(transport, _ROUTE, payload_family="modbus_rtu") != _ROUTE
    ):
        return None
    return ModbusSession(transport, route=_ROUTE, slave_id=5, retry_reads=False)


async def read_mppt_block(
    session: ModbusSession, address: int, count: int,
) -> dict[str, int | float]:
    """Decode the two observed windows, not the untested gap between them."""
    async with asyncio.timeout(_TIMEOUT):
        words = await session.read_holding(address, count)
    # RTU framing, byte count and CRC are verified by ModbusSession. Only
    # these data words use little-endian bytes, not the RTU address fields.
    data = [(word >> 8) | ((word & 0xFF) << 8) for word in words]
    if address == 4501:
        # Check the 0925-style layout before trying the second window.
        # Input/output can be off, and a missing battery can report zero.
        if not (
            any(data) and data[1] <= 3000 and data[5] <= 700 and data[6] <= 100
            and data[9] <= 3000 and (data[10] == 0 or 450 <= data[10] <= 650)
        ):
            raise ModbusError("mppt_layout")
        voltage, power = data[3:5]
        channel = "pv1"
    else:
        voltage, power = data
        channel = "pv2"
    # Reject sentinels and impossible samples, not legitimate night zeros.
    if voltage > 6000 or power > 12000 or (not voltage and power):
        raise ModbusError("mppt_range")
    return {f"{channel}_input_voltage": voltage / 10, f"{channel}_input_power": power}
