"""Read local ValueCloud descriptors. No requests or device code execution."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET


SECTIONS = {"mixed": ("mixed",), "rw": ("cfg", "dat"), "urtu": ("urtu",)}
# Known computed fields. A zero length in an opaque text protocol is *not*
# sufficient to declare it virtual or infer what follows on the wire.
VIRTUAL = frozenset("""
    power_1910 outputpower_ureghost bt_power total_power outputpower_pv1001
    outputpower_0921 grid_active_power_1909_1 outputpower_1916 sn_mustsolar_02C1
    sn_0989 sn_0989view 1932_pv_power 1932_string_hex outputpower_sreg
    outputpower_ureg outputpower_x outputpower_094B 0E03_power ureg_next
    ureg_pvpower 09DC_pv_power 09DC_total_output_voltage_02 09DC_bc_total_active_02
    battery_energy_today_discharge_09F4 battery_energy_today_charge_09F4
    battery_energy_total_charge_09F4_01 battery_energy_total_discharge_09F4_01
    battery_power
""".split())
# Independent status payload sizes from SmartESS 3.44 and SmartClient 3.48.11.
# Neither case is a register span, even though one descriptor says FC03.
STATUS_BYTES = {
    ("com.eybond.dev.urtu.DevUrtu09A1Modbus_01", 1, 3, 15, 17): 3,
    ("com.eybond.dev.urtu.DevUrtu1206_east_02", 0, 2, 0, 15): 31,
}
# Decoder-specific *payload* lengths, excluding the frame header/trailer.
# These are independent of the length sums in the XML (see payload/vphb.py,
# payload/urtu09c1.py and payload/q1.py). No HA decoder for the fault inquiry.
PAYLOAD_BYTES = {
    ("099E", "com.eybond.dev.urtu.DevUrtu099E_06", 0): 66,
    ("09C1", "com.eybond.dev.urtu.DevUrtu09C1_01", 0): 4,
    ("09C1", "com.eybond.dev.urtu.DevUrtu09C1_01", 1): 45,
    ("09C1", "com.eybond.dev.urtu.DevUrtu09C1_01", 2): 17,
    ("09C1", "com.eybond.dev.urtu.DevUrtu09C1_01", 4): 20,
}


@dataclass
class Agreement:
    code: str
    digest: str
    family: str
    vendor: str
    decoder: str
    integrity: str
    segments: list[dict] = field(default_factory=list)
    windows: set[tuple[int, int, int]] = field(default_factory=set)
    reads: list[tuple[int, int, int, ET.Element]] = field(default_factory=list)
    writes: list[tuple[int, int, int, ET.Element]] = field(default_factory=list)
    computed: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)


def number(value: str) -> int:
    if not re.fullmatch(r"(?:0[xX]0?[0-9a-fA-F]{1,4}|[0-9]{1,5})", value):
        raise ValueError("invalid number")
    n = int(value, 16 if value.lower().startswith("0x") else 10)
    if n > 65535:
        raise ValueError("invalid number")
    return n


def label(node):
    name = node.find("i18n/lang[@key='en_US']")
    return node.get("optional") or (name.get("val") if name is not None else "") or node.get("struct", "")


def reserved(node):
    english = node.find("i18n/lang[@key='en_US']")
    names = (label(node), english.get("val", "") if english is not None else "")
    return any(name.strip().lower() in ("reserved", "reserve", "reserved field", "invalid data", "预留")
               for name in names)


def _implicit_width(kind, packed):
    # Older app copies omit every offset. Accept only fixed types also
    # observed in explicit exports, and only if the whole segment balances.
    if packed or kind in VIRTUAL:
        return 0
    if match := re.fullmatch(r"string\(([0-9]{1,3})\)", kind):
        return int(match[1])
    if kind == "uchar":
        return 1
    if kind in ("ureg", "sreg", "enum"):
        return 2
    if kind in ("uintlh", "uinthl", "sintlh", "sinthl", "string_hex_double"):
        return 4
    raise ValueError("unknown implicit width")


def _layout(segment, expected_bytes):
    """Return byte-relative bit spans only for a fully accounted payload."""
    cursor = used = 0
    spans = []
    nodes = segment.findall("field")
    implicit = all("offset" not in node.attrib for node in nodes)
    for node in nodes:
        kind = node.get("struct", "")
        packed = re.fullmatch(r"(?:enum_)?bit\((\d+),(\d+)\)", kind)
        size = _implicit_width(kind, packed) if implicit else number(node.get("offset", ""))
        if packed:
            bits, shift = map(int, packed.groups())
            if not 1 <= bits <= 8 or bits + shift > 8 or size not in ((0, 1) if bits == 8 else (0,)):
                raise ValueError("invalid bit range")
            mask = ((1 << bits) - 1) << shift
            if used & mask:
                raise ValueError("overlapping bits")
            spans.append((cursor * 8 + shift, bits))
            used |= mask
            if used == 255:
                used = 0
                cursor += 1
            continue
        if used or (size == 0) != (kind in VIRTUAL):
            raise ValueError("incomplete byte or unknown width")
        spans.append((cursor * 8, size * 8))
        cursor += size
    if used or not cursor or (expected_bytes is not None and cursor != expected_bytes):
        raise ValueError("inconsistent segment width")
    return spans


def _field(node):
    item = {"name": label(node), "type": node.get("struct", "")}
    english = node.find("i18n/lang[@key='en_US']")
    if english is not None and english.get("val") and english.get("val") != item["name"]:
        item["title"] = english.get("val")
    for key in ("unit", "standunit", "multiply", "rw"):
        if key in node.attrib:
            item[key] = node.get(key)
    if node.findall("option"):
        item["codes"] = sorted(opt.get("val", "") for opt in node.findall("option"))
    return item


def _unaddressed(result, row, segment):
    """Keep text/token positions separate from known-width binary/ASCII layouts."""
    row["status"] = "opaque"
    size = None
    if row["section"] == "urtu":
        size = PAYLOAD_BYTES.get((result.code, result.decoder, row["index"]))
    nodes = segment.findall("field")
    for node, field in zip(nodes, row["fields"], strict=True):
        if "offset" in node.attrib:
            field["declared_offset"] = node.get("offset")
    # No implicit widths for unaddressed text. A vendor can use offset=0
    # throughout, e.g. for delimiter-separated fields.
    if not size and not all("offset" in node.attrib for node in nodes):
        return
    try:
        spans = _layout(segment, size)
    except ValueError:
        if size:
            raise
        return
    row.update(status="byte_layout" if size else "declared_only",
               payload_bytes=max(bit + width for bit, width in spans) // 8)
    for item, (bit, width) in zip(row["fields"], spans, strict=True):
        item.update(bit_offset=bit, bits=width)


def _segment(result, section, index, segment):
    write = section == "writeonly"
    prefix = "w" if write else "r"
    nodes = segment.findall("field")
    row = {"section": section, "index": index, "fields": [_field(n) for n in nodes]}
    result.segments.append(row)
    if result.family == "urtu" and not any(segment.get(prefix + k) for k in ("func", "start", "end")):
        _unaddressed(result, row, segment)
        return
    fc, start, end = (number(segment.get(prefix + k, "")) for k in ("func", "start", "end"))
    count = end - start + 1
    if not 1 <= count <= 125:
        raise ValueError("invalid window")
    row.update(fc=fc, start=start, count=count)
    size = STATUS_BYTES.get((result.decoder, index, fc, start, end)) if section == "urtu" else None
    if not size and fc not in ((6, 16) if write else (3, 4)):
        row["status"] = "unsupported_function"
        return
    layout = _layout(segment, size or count * 2)
    if size:
        if size == 3 and any(bits != 1 for _, bits in layout):
            raise ValueError("not a bit array")
        if size == 31 and any(not n.get("struct", "").startswith("enum_bit(")
                              and n.get("struct") not in ("uchar", "ureg") for n in nodes):
            raise ValueError("not a status payload")
        row.update(status="byte_layout", payload_bytes=size)
    elif result.family == "urtu":
        row["status"] = "width_only"
    else:
        row["status"] = "addressed"
    # A writable field may use a different base from its read window.
    write_start = number(segment.get("wstart", str(start)))
    if segment.get("wend") and number(segment.get("wend")) - write_start + 1 != count:
        raise ValueError("inconsistent write span")
    if write_start + count > 65536:
        raise ValueError("invalid write span")
    wf = number(segment.get("wfunc", "0"))
    more = segment.get("wmfunc")
    multi = number(more) if more not in (None, "", "null") else wf
    if wf:
        row.update(write_start=write_start, write_fc=wf, multi_fc=multi)
    if row["status"] == "addressed" and not write:
        result.windows.add((fc, start, count))
    for node, item, (bit, bits) in zip(nodes, row["fields"], layout, strict=True):
        if not bits:
            item["virtual"] = True
            result.computed.append(label(node))
            continue
        item.update(bit_offset=bit, bits=bits)
        if row["status"] != "addressed" or bit % 16 or bits % 16:
            continue
        offset, width = bit // 16, bits // 16
        if not write:
            result.reads.append((fc, start + offset, width, node))
        if write or node.get("rw") == "true":
            function = wf if width == 1 else multi
            if function in (6, 16) and not (function == 6 and width > 1):
                result.writes.append((function, write_start + offset, width, node))
            else:
                item["unresolved_write"] = True


def file_code(path: Path) -> str:
    if match := re.fullmatch(r"catalog-([0-9]{1,5})\.xml", path.name):
        return f"{number(match[1]):04X}"
    name = path.stem.split(".")[0].upper()
    return name if re.fullmatch("[A-F0-9]{4}", name) else "unknown"


def _bounded(path, limit):
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("oversized input")
    return data


def parse(path: Path) -> Agreement:
    data = _bounded(path, 2_097_152)
    text = data.decode("utf-8-sig")
    if "<!DOCTYPE" in text.upper() or "<!ENTITY" in text.upper() or "\0" in text:
        raise ValueError("unsafe XML")
    root = ET.fromstring(text)
    family = root.get("protype")
    if root.tag != "device" or family not in SECTIONS:
        raise ValueError("unsupported device descriptor")
    code, digest = file_code(path), sha256(data).hexdigest()
    integrity = "unverified"
    if path.name.endswith(".vendor.xml"):
        sidecar = path.with_name(path.name.removesuffix(".vendor.xml") + ".info.json")
        if sidecar.exists():
            info = json.loads(_bounded(sidecar, 65536))
            if (not isinstance(info, dict) or info.get("sha256") != digest
                    or info.get("bytes", len(data)) != len(data)
                    or str(info.get("name", code)).upper() != code):
                raise ValueError("sidecar mismatch")
            integrity = "matched"
    decoder = root.find("urtu").get("dev", "") if family == "urtu" and root.find("urtu") is not None else ""
    result = Agreement(code, digest, family, root.find("vendor").get("name", "").strip()
                       if root.find("vendor") is not None else "", decoder, integrity)
    for section in (*SECTIONS[family], "writeonly"):
        if len(root.findall(section)) > 1:
            raise ValueError("ambiguous section")
        for index, segment in enumerate(root.findall(section + "/segment")):
            try:
                _segment(result, section, index, segment)
            except ValueError:
                result.segments[-1]["status"] = "invalid"
                result.skipped.append(f"{section}:{index}")
    return result


def scale(node, unit):
    """Compare in the HA unit. A W -> kW display conversion is not /1000 in HA."""
    try:
        factor = Decimal(node.get("multiply", "1"))
    except InvalidOperation:
        return None
    if not factor.is_finite() or abs(factor.adjusted()) > 12:
        return None
    display = node.get("standunit")
    if display and display != unit:
        if (display, unit) in (("kW", "W"), ("kVA", "VA"), ("kWh", "Wh"), ("kvar", "var")):
            return factor * 1000
        return None
    return factor


def differences(spec, node, width, unit, *, write=False):
    """Comparison hints, not a reason to copy the vendor's sign or write policy."""
    issues = []
    if spec.word_count != width:
        return ["width"]
    kind = node.get("struct")
    variant = {"sreg_set": "sreg", "ureghost": "ureg", "enum_ureghost": "enum"}
    if kind in variant:
        issues.append("review_encoding")
        kind = variant[kind]
    if spec.bitmask is not None or kind not in ("sreg", "ureg", "enum", "uinthl", "uintlh", "sinthl", "sintlh"):
        return ["review_encoding"]
    if not write and kind != "enum" and spec.signed != kind.startswith("s"):
        issues.append("signedness")
    if kind in ("uinthl", "uintlh", "sinthl", "sintlh") and kind.endswith("lh") != (spec.combine == "u32_low_first"):
        issues.append("word_order")
    if unit and node.get("unit") and unit not in (node.get("unit"), node.get("standunit")):
        issues.append("unit")
    elif kind != "enum" and (spec.enum_map or (write and spec.choices)):
        issues.append("numeric_as_enum")
    elif kind != "enum":
        factor = scale(node, unit or node.get("unit"))
        local = (Decimal(str(spec.multiplier)) if spec.multiplier is not None
                 else Decimal(1) / (spec.divisor or 1))
        if factor is None:
            issues.append("review_unit")
        elif abs(factor) != abs(local):
            issues.append(f"scale:xml={factor},ha={local}")
        # 1916 defines export/discharge-positive power. HA uses the opposite.
        if not write and node.get("optional") in {"grid_active_sell_power", "battery_active_discharging_power"}:
            if local > 0 and spec.key in ("grid_power", "battery_power"):
                issues.append("review_direction")
        elif local < 0:
            issues.append("normalized_direction")
    if kind == "enum" and node.findall("option"):
        try:
            codes = {number(opt.get("val", "")) for opt in node.findall("option")}
        except ValueError:
            issues.append("review_enum")
        else:
            local_codes = set(spec.enum_map or {})
            if write:
                local_codes.update(choice.value for choice in spec.choices)
                if spec.value_kind == "bool":
                    local_codes.update((0, 1))
            if local_codes != codes:
                issues.append("enum_codes")
    return issues
