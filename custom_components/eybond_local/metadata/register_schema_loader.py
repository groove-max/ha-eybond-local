"""Load declarative register schemas from JSON files."""

from __future__ import annotations

from collections.abc import Mapping
from functools import lru_cache
import json
from pathlib import Path
from typing import Any

from .reload_cache import cached_metadata
from ..models import (
    BinarySensorDescription,
    MeasurementDescription,
    RegisterValueSpec,
    decimals_for_divisor,
)
from .register_schema_models import RegisterBlockLayout, RegisterSchemaMetadata, SupportReadPlan
from ..const import BUILTIN_SCHEMA_PREFIX

PROTOCOL_CATALOGS_DIR = Path(__file__).resolve().parents[1] / "protocol_catalogs"
REGISTER_SCHEMAS_DIR = PROTOCOL_CATALOGS_DIR / "register_schemas"
COMMAND_SCHEMAS_DIR = PROTOCOL_CATALOGS_DIR / "command_schemas"
_EXTERNAL_REGISTER_SCHEMA_ROOTS: tuple[Path, ...] = ()


@cached_metadata
def load_register_schema(schema_name: str) -> RegisterSchemaMetadata:
    """Load one declarative register schema from the register_schemas directory."""

    schema_path = _resolve_schema_path(schema_name)
    raw = _load_raw_schema(schema_path)

    enum_tables = {
        key: {_parse_enum_key(enum_key): str(label) for enum_key, label in value.items()}
        for key, value in raw.get("enum_tables", {}).items()
    }
    bit_labels = {
        key: {int(bit_key): str(label) for bit_key, label in value.items()}
        for key, value in raw.get("bit_labels", {}).items()
    }
    spec_sets = {
        key: tuple(_parse_spec(item, enum_tables) for item in value)
        for key, value in raw.get("spec_sets", {}).items()
    }
    measurement_precisions = _build_measurement_display_precisions(spec_sets)
    measurement_description_items = _description_items(
        raw,
        list_key="measurement_descriptions",
        source_key="measurement_descriptions_from_command_schema",
    )
    binary_sensor_description_items = _description_items(
        raw,
        list_key="binary_sensor_descriptions",
        source_key="binary_sensor_descriptions_from_command_schema",
    )

    schema = RegisterSchemaMetadata(
        key=str(raw.get("schema_key", schema_path.stem)),
        title=str(raw.get("title", schema_path.stem)),
        driver_key=str(raw.get("driver_key", schema_path.stem)),
        protocol_family=str(raw.get("protocol_family", schema_path.stem)),
        source_name=str(schema_name),
        source_path=str(schema_path),
        source_scope=_register_schema_source_scope(schema_path),
        blocks=tuple(_parse_block(item) for item in raw.get("blocks", [])),
        spec_sets=spec_sets,
        enum_tables=enum_tables,
        bit_labels=bit_labels,
        scalar_registers={
            key: int(value) for key, value in raw.get("scalar_registers", {}).items()
        },
        measurement_descriptions=tuple(
            _parse_measurement_description(item, measurement_precisions)
            for item in measurement_description_items
        ),
        binary_sensor_descriptions=tuple(
            _parse_binary_sensor_description(item)
            for item in binary_sensor_description_items
        ),
        support_read_plan=_parse_support_read_plan(raw.get("support_read_plan")),
    )
    _validate_schema(schema)
    return schema


@cached_metadata
def _load_raw_schema(schema_path: Path) -> dict[str, Any]:
    raw = json.loads(schema_path.read_text(encoding="utf-8"))
    parent_ref = raw.pop("extends", None)
    if not parent_ref:
        return raw

    parent_ref_str = str(parent_ref)
    if parent_ref_str.startswith(("./", "../")):
        parent_path = _resolve_relative_parent_schema_path(schema_path, parent_ref_str)
    else:
        parent_path = _resolve_schema_path(parent_ref_str)
    parent_raw = _load_raw_schema(parent_path)
    return _merge_raw_schema(parent_raw, raw)


def _description_items(
    raw: Mapping[str, Any],
    *,
    list_key: str,
    source_key: str,
) -> list[dict[str, Any]]:
    source_ref = str(raw.get(source_key) or "").strip()
    linked_items: list[dict[str, Any]] = []
    if source_ref:
        linked_items = _load_command_schema_description_items(source_ref, list_key=list_key)
    local_items = [
        dict(item)
        for item in raw.get(list_key, [])
        if isinstance(item, Mapping)
    ]
    if linked_items and local_items:
        return _merge_keyed_list(linked_items, local_items, key_field="key")
    if linked_items:
        return linked_items
    return local_items


@lru_cache(maxsize=None)
def _load_command_schema_description_items(
    schema_name: str,
    *,
    list_key: str,
) -> list[dict[str, Any]]:
    schema_path = (COMMAND_SCHEMAS_DIR / schema_name).resolve()
    if not _is_within_root(schema_path, COMMAND_SCHEMAS_DIR):
        raise ValueError(f"command schema path escapes catalog root: {schema_name}")
    raw = json.loads(schema_path.read_text(encoding="utf-8"))
    return [
        dict(item)
        for item in raw.get(list_key, [])
        if isinstance(item, Mapping)
    ]


def set_external_register_schema_roots(roots: tuple[Path, ...] | list[Path]) -> None:
    """Configure additional search roots for declarative register schemas."""

    global _EXTERNAL_REGISTER_SCHEMA_ROOTS
    normalized = tuple(Path(root).resolve() for root in roots if root)
    if normalized == _EXTERNAL_REGISTER_SCHEMA_ROOTS:
        return
    _EXTERNAL_REGISTER_SCHEMA_ROOTS = normalized
    load_register_schema.cache_clear()
    _load_raw_schema.cache_clear()
    builtin_base_schema_name.cache_clear()


def clear_register_schema_loader_cache() -> None:
    """Clear cached declarative register schemas."""

    load_register_schema.cache_clear()
    _load_raw_schema.cache_clear()
    builtin_base_schema_name.cache_clear()


def _register_schema_search_dirs() -> tuple[Path, ...]:
    return (*_EXTERNAL_REGISTER_SCHEMA_ROOTS, REGISTER_SCHEMAS_DIR)


def _resolve_schema_path(schema_name: str) -> Path:
    schema_path = Path(schema_name)
    if schema_path.is_absolute():
        return schema_path

    if schema_name.startswith(BUILTIN_SCHEMA_PREFIX):
        return builtin_register_schema_path(schema_name.removeprefix(BUILTIN_SCHEMA_PREFIX))

    for root in _register_schema_search_dirs():
        candidate = (root / schema_name).resolve()
        if not _is_within_root(candidate, root):
            continue
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(f"register_schema_not_found:{schema_name}")


def builtin_register_schema_path(schema_name: str) -> Path:
    """Return the built-in register schema path, bypassing external overrides."""

    return (REGISTER_SCHEMAS_DIR / schema_name).resolve()


def load_register_schema_raw(schema_name: str) -> dict[str, Any]:
    """Return the literal (un-merged) JSON mapping for one register schema name.

    Unlike :func:`load_register_schema`, parent ``extends`` references are left
    intact so callers can walk an overlay back to its built-in base.
    """

    schema_path = _resolve_schema_path(schema_name)
    return json.loads(schema_path.read_text(encoding="utf-8"))


@cached_metadata
def builtin_base_schema_name(schema_name: str) -> str:
    """Return the built-in base schema name underlying ``schema_name``.

    Local overlays (e.g. activated shadow-learning drafts) live in an external
    root and ``extends`` a built-in schema. Discovery and draft tooling must
    extend that built-in base, not the overlay itself -- re-wrapping an overlay
    name in ``builtin:`` resolves to a non-existent install-dir path. Walk the
    ``extends`` chain until the name resolves to a built-in (or absolute) schema.

    Cached: an overlay name always resolves to the same base (overlay names
    carry a session token, so a new overlay is a new key). This is reached from
    metadata resolution on every coordinator refresh, so it must not stat +
    json-load the extends chain in the event loop each time. The cache is
    cleared whenever the external roots change.
    """

    current = str(schema_name or "").strip()
    if current.startswith(BUILTIN_SCHEMA_PREFIX):
        return current.removeprefix(BUILTIN_SCHEMA_PREFIX)
    seen: set[str] = set()
    while current and current not in seen:
        seen.add(current)
        try:
            schema_path = _resolve_schema_path(current)
        except FileNotFoundError:
            break
        if _register_schema_source_scope(schema_path) != "external":
            return current
        raw = json.loads(schema_path.read_text(encoding="utf-8"))
        parent = str(raw.get("extends") or "").strip().removeprefix(BUILTIN_SCHEMA_PREFIX)
        if not parent:
            break
        current = parent
    return current


def _resolve_relative_parent_schema_path(schema_path: Path, parent_ref: str) -> Path:
    candidate = (schema_path.parent / parent_ref).resolve()
    if candidate.is_file():
        return candidate

    resolved_schema_path = schema_path.resolve()
    for root in _EXTERNAL_REGISTER_SCHEMA_ROOTS:
        resolved_root = root.resolve()
        if not _is_within_root(resolved_schema_path, resolved_root):
            continue
        relative_schema_path = resolved_schema_path.relative_to(resolved_root)
        builtin_schema_path = (REGISTER_SCHEMAS_DIR / relative_schema_path).resolve()
        if not _is_within_root(builtin_schema_path, REGISTER_SCHEMAS_DIR):
            continue
        builtin_candidate = (builtin_schema_path.parent / parent_ref).resolve()
        if _is_within_root(builtin_candidate, REGISTER_SCHEMAS_DIR) and builtin_candidate.is_file():
            return builtin_candidate

    return candidate


def _register_schema_source_scope(schema_path: Path) -> str:
    resolved = schema_path.resolve()
    if _is_within_root(resolved, REGISTER_SCHEMAS_DIR):
        return "builtin"
    for root in _EXTERNAL_REGISTER_SCHEMA_ROOTS:
        if _is_within_root(resolved, root):
            return "external"
    return "absolute"


def _parse_block(raw: Mapping[str, Any]) -> RegisterBlockLayout:
    function = int(raw.get("function", 3))
    if function not in (3, 4):
        raise ValueError(f"unsupported_block_function:{function}")
    prime_controls = raw.get("prime_controls", False)
    if type(prime_controls) is not bool or (prime_controls and not str(raw["key"]).startswith("control_")):
        raise ValueError(f"invalid_control_priming:{raw['key']}")
    clear_on_error = raw.get("clear_on_error", False)
    if type(clear_on_error) is not bool or (clear_on_error and not str(raw["key"]).startswith("control_")):
        raise ValueError(f"invalid_control_page_expiry:{raw['key']}")
    gate = raw.get("read_when")
    if gate is not None and (
        not isinstance(gate, Mapping)
        or set(gate) != {"key", "equals"}
        or not all(isinstance(v, str) and v.strip() for v in gate.values())
        or not str(raw["key"]).startswith("control_")
        or prime_controls
    ):
        raise ValueError(f"invalid_control_read_condition:{raw['key']}")
    fills = raw.get("unavailable_fills", [])
    if (
        not isinstance(fills, list)
        or any(type(v) is not int or not 0 <= v <= 65535 for v in fills)
        or (fills and not str(raw["key"]).startswith("control_"))
    ):
        raise ValueError(f"invalid_control_page_fill:{raw['key']}")
    return RegisterBlockLayout(
        key=str(raw["key"]),
        start=int(raw["start"]),
        count=int(raw["count"]),
        function=function,
        prime_controls=prime_controls,
        read_when=(gate["key"], gate["equals"]) if gate is not None else None,
        unavailable_fills=tuple(fills),
        clear_on_error=clear_on_error,
    )


def _parse_support_read_plan(raw: Mapping[str, Any] | None) -> SupportReadPlan | None:
    """Never turn optional evidence addresses into runtime or writable fields."""

    if raw is None:
        return None
    plan = SupportReadPlan(
        source=str(raw["source"]).strip(),
        purpose=str(raw["purpose"]).strip(),
        timeout_seconds=float(raw["timeout_seconds"]),
        blocks=tuple(_parse_block(item) for item in raw["blocks"]),
    )
    if (
        not plan.source or not plan.purpose
        or not 0 < plan.timeout_seconds <= 15
        or not 1 <= len(plan.blocks) <= 8
        or sum(block.count for block in plan.blocks) > 64
        or any(
            block.function != 3 or not block.key or block.read_when or block.unavailable_fills or block.clear_on_error
            or not 0 <= block.start <= 65535
            or not 1 <= block.count <= 16
            or block.start + block.count > 65536
            for block in plan.blocks
        )
    ):
        raise ValueError("invalid_support_read_plan")
    return plan


def _parse_spec(
    raw: Mapping[str, Any],
    enum_tables: Mapping[str, dict[int | str, str]],
) -> RegisterValueSpec:
    enum_map = None
    enum_table = raw.get("enum_table")
    if enum_table is not None:
        enum_map = enum_tables[str(enum_table)]
    elif isinstance(raw.get("enum_map"), Mapping):
        enum_map = {_parse_enum_key(key): str(value) for key, value in raw["enum_map"].items()}

    validity = raw.get("valid_when")
    if validity is not None and (
        not isinstance(validity, Mapping)
        or type(validity.get("register")) is not int
        or not 0 <= validity["register"] <= 65535
        or not isinstance(validity.get("values"), list)
        or not validity["values"]
        or any(type(v) is not int or not 0 <= v <= 65535 for v in validity["values"])
    ):
        raise ValueError(f"invalid_register_validity_condition:{raw['key']}")
    bounds = raw.get("word_range")
    if bounds is not None and (
        not isinstance(bounds, list) or len(bounds) != 2
        or any(type(v) is not int for v in bounds)
        or not 0 <= bounds[0] <= bounds[1] <= 65535
    ):
        raise ValueError(f"invalid_register_word_range:{raw['key']}")
    if raw.get("combine") == "u16_product" and (
        type(raw.get("word_count")) is not int or raw["word_count"] != 2
        or raw.get("signed") or bounds is None
    ):
        raise ValueError(f"invalid_register_product:{raw['key']}")
    return RegisterValueSpec(
        key=str(raw["key"]),
        register=int(raw["register"]),
        word_count=int(raw.get("word_count", 1)),
        signed=bool(raw.get("signed", False)),
        combine=str(raw.get("combine", "u16")),
        divisor=_optional_int(raw.get("divisor")),
        multiplier=_optional_float(raw.get("multiplier")),
        decimals=_optional_int(raw.get("decimals")),
        offset=_optional_int(raw.get("offset")),
        bitmask=_optional_bitmask(raw.get("bitmask"), spec_key=str(raw["key"])),
        enum_map=enum_map,
        function=_parse_read_function(raw.get("function", 3)),
        unavailable_values=tuple(int(v) for v in raw.get("unavailable_values", ())),
        validity_register=validity["register"] if validity is not None else None,
        validity_values=tuple(validity["values"]) if validity is not None else (),
        word_range=tuple(bounds) if bounds is not None else None,
    )


def _parse_read_function(value: Any) -> int:
    function = int(value)
    if function not in (3, 4):
        raise ValueError(f"unsupported_spec_function:{function}")
    return function


def _optional_bitmask(value: Any, *, spec_key: str) -> int | None:
    """Parse one exact non-zero 16-bit register field mask."""

    if value is None or value == "":
        return None
    if type(value) is int:
        parsed = value
    elif type(value) is str and value == value.strip():
        try:
            parsed = int(value, 0)
        except ValueError as exc:
            raise ValueError(f"invalid_register_spec_bitmask:{spec_key}:{value}") from exc
    else:
        raise ValueError(f"invalid_register_spec_bitmask:{spec_key}:{value}")
    if not 1 <= parsed <= 0xFFFF:
        raise ValueError(f"invalid_register_spec_bitmask:{spec_key}:{value}")
    normalized = parsed >> ((parsed & -parsed).bit_length() - 1)
    if normalized & (normalized + 1):
        raise ValueError(f"register_spec_bitmask_not_contiguous:{spec_key}:{value}")
    return parsed


def _optional_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    return float(value)


def _optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    return int(value)


def _parse_enum_key(value: Any) -> int | str:
    text = str(value)
    if text.isdigit() or (text.startswith("-") and text[1:].isdigit()):
        return int(text)
    return text


def _build_measurement_display_precisions(
    spec_sets: Mapping[str, tuple[RegisterValueSpec, ...]],
) -> dict[str, int]:
    precisions: dict[str, int] = {}
    for specs in spec_sets.values():
        for spec in specs:
            precision = _measurement_display_precision(spec)
            if precision is None:
                continue
            current = precisions.get(spec.key)
            if current is None or precision > current:
                precisions[spec.key] = precision
    return precisions


def _measurement_display_precision(spec: RegisterValueSpec) -> int | None:
    if spec.decimals is not None:
        return max(spec.decimals, 0)
    if spec.divisor is None:
        return None
    precision = decimals_for_divisor(spec.divisor)
    if 10**precision != spec.divisor:
        return None
    return precision


def _parse_measurement_description(
    raw: Mapping[str, Any],
    inferred_precisions: Mapping[str, int] | None = None,
) -> MeasurementDescription:
    key = str(raw["key"])
    suggested_display_precision = _optional_int(raw.get("suggested_display_precision"))
    if suggested_display_precision is None and inferred_precisions is not None:
        suggested_display_precision = inferred_precisions.get(key)

    return MeasurementDescription(
        key=key,
        name=str(raw["name"]),
        unit=_optional_str(raw.get("unit")),
        device_class=_optional_str(raw.get("device_class")),
        state_class=_optional_str(raw.get("state_class")),
        icon=_optional_str(raw.get("icon")),
        diagnostic=bool(raw.get("diagnostic", False)),
        enabled_default=bool(raw.get("enabled_default", True)),
        live=bool(raw.get("live", True)),
        suggested_display_precision=suggested_display_precision,
    )


def _parse_binary_sensor_description(raw: Mapping[str, Any]) -> BinarySensorDescription:
    return BinarySensorDescription(
        key=str(raw["key"]),
        name=str(raw["name"]),
        device_class=_optional_str(raw.get("device_class")),
        icon=_optional_str(raw.get("icon")),
        diagnostic=bool(raw.get("diagnostic", False)),
        enabled_default=bool(raw.get("enabled_default", True)),
        live=bool(raw.get("live", True)),
    )


def _optional_str(value: Any) -> str | None:
    if value is None or value == "":
        return None
    return str(value)


def _is_within_root(path: Path, root: Path) -> bool:
    return path.resolve().is_relative_to(root.resolve())


def _merge_raw_schema(
    base: Mapping[str, Any],
    overlay: Mapping[str, Any],
) -> dict[str, Any]:
    merged = dict(base)
    merged["blocks"] = _merge_keyed_list(
        base.get("blocks", []),
        overlay.get("blocks", []),
        key_field="key",
    )
    merged["measurement_descriptions"] = _merge_keyed_list(
        base.get("measurement_descriptions", []),
        overlay.get("measurement_descriptions", []),
        key_field="key",
    )
    merged["binary_sensor_descriptions"] = _merge_keyed_list(
        base.get("binary_sensor_descriptions", []),
        overlay.get("binary_sensor_descriptions", []),
        key_field="key",
    )
    merged["spec_sets"] = _merge_spec_sets(
        base.get("spec_sets", {}),
        overlay.get("spec_sets", {}),
    )
    merged["enum_tables"] = _merge_nested_maps(
        base.get("enum_tables", {}),
        overlay.get("enum_tables", {}),
    )
    merged["bit_labels"] = _merge_nested_maps(
        base.get("bit_labels", {}),
        overlay.get("bit_labels", {}),
    )
    merged["scalar_registers"] = {
        **base.get("scalar_registers", {}),
        **overlay.get("scalar_registers", {}),
    }
    merged["spec_sets"] = _remove_spec_set_items(
        merged["spec_sets"],
        overlay.get("spec_set_removals", {}),
    )
    merged["measurement_descriptions"] = _remove_keyed_items(
        merged["measurement_descriptions"],
        overlay.get("measurement_description_removals", []),
        key_field="key",
    )

    for key, value in overlay.items():
        if key in {
            "blocks",
            "measurement_descriptions",
            "binary_sensor_descriptions",
            "spec_sets",
            "enum_tables",
            "bit_labels",
            "scalar_registers",
            "spec_set_removals",
            "measurement_description_removals",
        }:
            continue
        merged[key] = value
    return merged


def _merge_spec_sets(
    base: Mapping[str, list[dict[str, Any]]],
    overlay: Mapping[str, list[dict[str, Any]]],
) -> dict[str, list[dict[str, Any]]]:
    merged = {
        key: [dict(item) for item in value]
        for key, value in base.items()
    }
    for set_key, overlay_items in overlay.items():
        base_items = merged.get(set_key, [])
        merged[set_key] = _merge_keyed_list(base_items, overlay_items, key_field="key")
    return merged


def _merge_nested_maps(
    base: Mapping[str, Mapping[str, Any]],
    overlay: Mapping[str, Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    merged = {key: dict(value) for key, value in base.items()}
    for key, value in overlay.items():
        merged[key] = {**merged.get(key, {}), **value}
    return merged


def _remove_spec_set_items(
    spec_sets: Mapping[str, list[dict[str, Any]]],
    removals: Any,
) -> dict[str, list[dict[str, Any]]]:
    """Remove inherited specs explicitly named by a declarative overlay."""

    merged = {key: [dict(item) for item in value] for key, value in spec_sets.items()}
    if not isinstance(removals, Mapping):
        raise ValueError("register_schema:spec_set_removals_must_be_mapping")
    for set_key, removed_keys in removals.items():
        if not isinstance(removed_keys, list) or any(
            type(item) is not str or not item or item != item.strip()
            for item in removed_keys
        ):
            raise ValueError(f"register_schema:invalid_spec_set_removals:{set_key}")
        removed = set(removed_keys)
        merged[str(set_key)] = [
            item for item in merged.get(str(set_key), []) if item.get("key") not in removed
        ]
    return merged


def _remove_keyed_items(
    items: list[Mapping[str, Any]],
    removed_keys: Any,
    *,
    key_field: str,
) -> list[dict[str, Any]]:
    """Remove inherited keyed records explicitly named by an overlay."""

    if not isinstance(removed_keys, list) or any(
        type(item) is not str or not item or item != item.strip()
        for item in removed_keys
    ):
        raise ValueError(f"register_schema:invalid_{key_field}_removals")
    removed = set(removed_keys)
    return [dict(item) for item in items if item.get(key_field) not in removed]


def _merge_keyed_list(
    base: list[Mapping[str, Any]],
    overlay: list[Mapping[str, Any]],
    *,
    key_field: str,
) -> list[dict[str, Any]]:
    result = [dict(item) for item in base]
    positions = {
        str(item[key_field]): index
        for index, item in enumerate(result)
        if key_field in item
    }
    for item in overlay:
        item_key = str(item[key_field])
        if item_key in positions:
            index = positions[item_key]
            result[index] = {**result[index], **item}
            continue
        positions[item_key] = len(result)
        result.append(dict(item))
    return result


def _validate_schema(schema: RegisterSchemaMetadata) -> None:
    block_keys = _unique_or_raise(
        items=(block.key for block in schema.blocks),
        kind="block",
        schema_key=schema.key,
    )
    _unique_or_raise(
        items=(key for key in schema.spec_sets),
        kind="spec_set",
        schema_key=schema.key,
    )
    _unique_or_raise(
        items=(key for key in schema.enum_tables),
        kind="enum_table",
        schema_key=schema.key,
    )
    _unique_or_raise(
        items=(key for key in schema.bit_labels),
        kind="bit_labels",
        schema_key=schema.key,
    )
    _unique_or_raise(
        items=(key for key in schema.scalar_registers),
        kind="scalar_register",
        schema_key=schema.key,
    )
    _unique_or_raise(
        items=(item.key for item in schema.measurement_descriptions),
        kind="measurement_description",
        schema_key=schema.key,
    )
    _unique_or_raise(
        items=(item.key for item in schema.binary_sensor_descriptions),
        kind="binary_sensor_description",
        schema_key=schema.key,
    )

    # The classic driver schemas share a fixed block naming convention that
    # driver code addresses by name (schema.block("serial") etc.).  Catalog
    # device packs are consumed generically — every block is read as-is — so
    # they only need the block keys to be unique.
    if schema.driver_key != "modbus_catalog":
        if any(b.read_when or b.unavailable_fills or b.clear_on_error for b in schema.blocks):
            raise ValueError(f"unsupported_control_page_policy:{schema.key}")
        required_blocks = {"status", "serial", "live", "config"}
        missing_blocks = sorted(required_blocks - block_keys)
        if missing_blocks:
            raise ValueError(
                f"register_schema:{schema.key}:missing_blocks:{','.join(missing_blocks)}"
            )
    else:
        previous = None
        for block in schema.blocks:
            if not block.key.startswith("control_"):
                continue
            if block.read_when:
                key, label = block.read_when
                if previous is None or previous.read_when or previous.prime_controls or not any(
                    spec.key == key and spec.enum_map and label in spec.enum_map.values()
                    and spec.function == previous.function
                    and previous.start <= spec.register
                    and spec.register + spec.word_count <= previous.start + previous.count
                    for spec in schema.spec_sets.get("controls", ())
                ):
                    raise ValueError(f"invalid_control_read_source:{block.key}:{key}")
            previous = block
        # Catalog packs are read exclusively through the generic block loop:
        # a spec no block covers (same function, containing range) would be
        # silent dead data, so fail at load time instead.
        for spec_set_key, specs in schema.spec_sets.items():
            for spec in specs:
                covered = any(
                    block.function == spec.function
                    and block.start <= spec.register
                    and spec.register + spec.word_count <= block.start + block.count
                    for block in schema.blocks
                )
                if not covered:
                    raise ValueError(
                        f"register_schema:{schema.key}:uncovered_spec:"
                        f"{spec_set_key}:{spec.key}:fc{spec.function}@{spec.register}"
                    )


def _unique_or_raise(*, items, kind: str, schema_key: str) -> set[str]:
    seen: set[str] = set()
    for item in items:
        if item in seen:
            raise ValueError(f"register_schema:{schema_key}:duplicate_{kind}:{item}")
        seen.add(item)
    return seen
