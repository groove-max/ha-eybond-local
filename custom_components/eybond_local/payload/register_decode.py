"""Shared register decoding for schema-driven Modbus drivers.

The SRNE and MUST drivers (and future catalog-driven Modbus device packs)
decode register blocks the same way: a block of words is read, then each
``RegisterValueSpec`` extracts one logical value.  The only historical
difference between the driver-local copies was the ASCII character policy,
kept here as an explicit ``ascii_style`` argument:

* ``"printable"`` — any printable character (SRNE product strings).
* ``"model"`` — alphanumerics plus ``" -_/."`` (MUST model prefixes, which
  otherwise pick up stray punctuation from uninitialised registers).
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from ..models import RegisterValueSpec, decimals_for_divisor
from .modbus import ModbusError, to_signed_16

AsciiStyle = Literal["printable", "model"]


def decode_ascii_word(value: int, *, style: AsciiStyle = "printable") -> str:
    """Decode one register word as up to two ASCII characters."""

    chars: list[str] = []
    for byte in ((int(value) >> 8) & 0xFF, int(value) & 0xFF):
        if byte in (0x00, 0xFF):
            continue
        char = chr(byte)
        if style == "model":
            if char.isalnum() or char in " -_/.":
                chars.append(char)
        elif char.isprintable():
            chars.append(char)
    return "".join(chars).strip()


def decode_ascii_low_bytes(words: list[int]) -> str:
    """Decode a word list where only the low byte of each word is a character."""

    chars: list[str] = []
    for word in words:
        byte = int(word) & 0xFF
        if byte in (0x00, 0xFF):
            continue
        char = chr(byte)
        if char.isprintable():
            chars.append(char)
    return "".join(chars).strip()


def decode_raw_value(
    registers: dict[int, int],
    spec: RegisterValueSpec,
    *,
    ascii_style: AsciiStyle = "printable",
) -> int | str | None:
    """Extract the raw (unscaled) value for one spec from decoded registers."""

    if spec.word_range is not None:
        low, high = spec.word_range
        for address in range(spec.register, spec.register + spec.word_count):
            if address not in registers or not low <= registers[address] <= high:
                return None
    if spec.combine == "u16_product":
        # Both operands must belong to this reply, even when one is zero.
        if spec.register not in registers or spec.register + 1 not in registers:
            return None
        return registers[spec.register] * registers[spec.register + 1]
    if spec.combine == "ascii_low_byte":
        return decode_ascii_low_bytes(
            [registers.get(spec.register + offset, 0) for offset in range(spec.word_count)]
        )
    if spec.combine == "ascii":
        chars: list[str] = []
        for offset in range(spec.word_count):
            chars.append(
                decode_ascii_word(registers.get(spec.register + offset, 0), style=ascii_style)
            )
        return "".join(chars).strip()
    if spec.combine == "srne_datetime_unavailable":
        # Exact SMX-II firmware: byte positions are documented but year epoch
        # and month convention lack independently correlated hardware evidence.
        # Preserve raw words/bytes via separate exact-model schema specs.
        if spec.word_count != 3:
            raise ValueError(f"srne_datetime_word_count:{spec.key}:{spec.word_count}")
        return None
    if spec.combine == "srne_datetime":
        words = [registers.get(spec.register + offset, 0) for offset in range(spec.word_count)]
        if len(words) != 3:
            raise ValueError(f"srne_datetime_word_count:{spec.key}:{len(words)}")
        octets = [byte for word in words for byte in ((word >> 8) & 0xFF, word & 0xFF)]
        year, month_zero_based, day, hour, minute, second = octets
        try:
            parsed = datetime(1970 + year, month_zero_based + 1, day, hour, minute, second)
        except ValueError:
            return "Unknown (" + "".join(f"{word:04X}" for word in words) + ")"
        return parsed.isoformat(sep=" ")
    if spec.word_count >= 2:
        high = registers.get(spec.register, 0)
        low = registers.get(spec.register + 1, 0)
        if spec.combine == "u32_low_first":
            raw = (low << 16) | high
        else:
            raw = (high << 16) | low
        if spec.signed and spec.word_count == 2:
            return raw - 0x1_0000_0000 if raw >= 0x8000_0000 else raw
        return raw
    raw = registers.get(spec.register, 0)
    if spec.signed:
        return to_signed_16(raw)
    return raw


def is_all_ones_unavailable(raw: object, spec: RegisterValueSpec) -> bool:
    """Return whether ``raw`` is the Modbus all-ones "not available" marker.

    An all-ones UNSIGNED register is the conventional "value not populated"
    sentinel: a variant that does not implement the register reads 0xFFFF
    (or 0xFFFFFFFF combined). Signed specs are excluded — there 0xFFFF is a
    legitimate -1.
    """

    if spec.signed or not isinstance(raw, int):
        return False
    if spec.word_count >= 2:
        return raw == 0xFFFF_FFFF
    return raw == 0xFFFF


def decode_block(
    start_register: int,
    words: list[int],
    specs: tuple[RegisterValueSpec, ...],
    *,
    ascii_style: AsciiStyle = "printable",
    all_ones_unavailable: bool = False,
) -> dict[str, Any]:
    """Decode one register block into logical values keyed by spec key.

    ``all_ones_unavailable`` opts into the SMG-style sentinel: unsigned
    all-ones raw values decode to ``None`` instead of a bogus 65535/6553.5.
    """

    registers = {start_register + index: int(value) for index, value in enumerate(words)}
    decoded: dict[str, Any] = {}
    for spec in specs:
        if spec.validity_register is not None and registers.get(spec.validity_register) not in spec.validity_values:
            decoded[spec.key] = None
            continue
        raw = decode_raw_value(registers, spec, ascii_style=ascii_style)
        if raw is None or raw in spec.unavailable_values:
            decoded[spec.key] = None
            continue
        if spec.bitmask is not None and isinstance(raw, int):
            shift = (spec.bitmask & -spec.bitmask).bit_length() - 1
            raw = (raw & spec.bitmask) >> shift
        if spec.combine == "hhmm" and isinstance(raw, int):
            hour, minute = divmod(raw, 100)
            if not (0 <= hour <= 23 and 0 <= minute <= 59):
                continue
            decoded[spec.key] = f"{hour:02d}:{minute:02d}"
            continue
        if spec.enum_map is not None:
            decoded[spec.key] = spec.enum_map.get(raw, f"Unknown ({raw})")
            continue
        if all_ones_unavailable and is_all_ones_unavailable(raw, spec):
            decoded[spec.key] = None
            continue
        # The offset applies to the WIRE value, so it must come after the
        # all-ones sentinel check: shifting 0xFFFF first would unmask it.
        if spec.offset and isinstance(raw, (int, float)):
            raw = raw + spec.offset
        if spec.multiplier is not None and isinstance(raw, (int, float)):
            decoded[spec.key] = round(raw * spec.multiplier, spec.decimals or 0)
        elif spec.divisor and isinstance(raw, (int, float)):
            # Without explicit decimals the divisor implies the precision
            # (divisor 10 -> 1 decimal): rounding a scaled reading to an
            # integer would silently truncate real telemetry.  An explicit
            # decimals — including 0 — always wins over the implied value.
            precision = (
                spec.decimals
                if spec.decimals is not None
                else decimals_for_divisor(spec.divisor)
            )
            decoded[spec.key] = round(raw / spec.divisor, precision)
        else:
            decoded[spec.key] = raw
    return decoded


async def read_spec_set_values(
    session,
    schema,
    *,
    spec_set: str = "runtime",
    ascii_style: AsciiStyle = "printable",
    illegal_address_fallbacks: dict[
        tuple[int, int, int], tuple[tuple[int, int], ...]
    ] | None = None,
) -> dict[str, Any]:
    """Read every schema block and decode the specs it covers.

    Unsupported or temporarily failing blocks do not suppress successful
    reads. A completely failed sweep is an error, however, not a successful
    empty snapshot. A disconnected transport aborts immediately.
    """

    values: dict[str, Any] = {}
    successful_reads = 0
    last_read_error: Exception | None = None
    specs = schema.spec_set(spec_set)
    for block in schema.blocks:
        block_function = getattr(block, "function", 3)
        block_specs = tuple(
            spec
            for spec in specs
            if getattr(spec, "function", 3) == block_function
            and block.start <= spec.register
            and spec.register + spec.word_count <= block.start + block.count
        )
        # A schema may carry slow/on-demand settings blocks beside its fast
        # runtime set. Never send a wire read for a block that contributes no
        # values to the requested spec set.
        if not block_specs:
            continue
        try:
            words = await session.read_registers(
                block.start,
                block.count,
                function=block_function,
            )
        except ConnectionError:
            # Positive transport failure cannot be repaired by reading every
            # remaining register block on the same disconnected session.
            raise
        except Exception as exc:  # pylint: disable=broad-except
            last_read_error = exc
            # Only an explicit unsupported address authorizes a driver-declared
            # split. Timeouts, malformed replies and other Modbus exceptions do
            # not trigger more probing. No recursive or guessed register reads.
            ranges = (illegal_address_fallbacks or {}).get(
                (block_function, block.start, block.count), ()
            ) if isinstance(exc, ModbusError) and str(exc) == "exception_code:2" else ()
            for start, count in ranges:
                if not (block.start <= start and 0 < count and start + count <= block.start + block.count):
                    raise ValueError("register_fallback_outside_parent")
                sub_specs = tuple(
                    spec for spec in block_specs
                    if start <= spec.register and spec.register + spec.word_count <= start + count
                )
                if not sub_specs:
                    continue
                try:
                    words = await session.read_registers(start, count, function=block_function)
                except ConnectionError:
                    raise
                except Exception as sub_exc:
                    last_read_error = sub_exc
                    if isinstance(sub_exc, ModbusError) and str(sub_exc) == "exception_code:2":
                        continue
                    # A transport/integrity failure stops this optional sequence.
                    break
                successful_reads += 1
                values.update(decode_block(start, words, sub_specs, ascii_style=ascii_style))
            continue
        successful_reads += 1
        values.update(decode_block(block.start, words, block_specs, ascii_style=ascii_style))
    if successful_reads == 0 and last_read_error is not None:
        # Preserve the actual error (timeout, unsupported map, etc.) so the
        # runtime recovery policy can distinguish inverter and link failures.
        raise last_read_error
    return values
