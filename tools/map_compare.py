"""Compare only local, built-in HA register schemas with physical XML fields."""

from collections import Counter, defaultdict
from functools import lru_cache

from custom_components.eybond_local.drivers.marsrock import MarsRockDriver
from custom_components.eybond_local.drivers.must_optional import ENERGY_TOTALS, optional_blocks
from custom_components.eybond_local.metadata.compiled_detection_catalog import load_compiled_detection_catalog
from custom_components.eybond_local.metadata.profile_loader import load_driver_profile
from custom_components.eybond_local.metadata.register_schema_loader import load_register_schema
from custom_components.eybond_local.metadata.smartess_protocol_catalog_loader import load_smartess_protocol_catalog
from tools.map_agreement import differences, label, reserved


@lru_cache(maxsize=1)
def bindings():
    """Do not resolve arbitrary user/ZIP paths through the schema loader."""
    choices = defaultdict(set)
    for surface in load_compiled_detection_catalog().surfaces.values():
        if surface.register_schema_name:
            choices[surface.register_schema_name].add(surface.profile_name)
    # In particular the runtime compatibility surface of 0925 may say PI30;
    # the *raw* schema is the one with the actual 4501 register layout.
    for entry in load_smartess_protocol_catalog().protocols.values():
        if entry.raw_register_schema_name:
            choices[entry.raw_register_schema_name].add(entry.raw_profile_name)
    choices[MarsRockDriver.register_schema_name].add("")
    # Supplementary schemas selected downstream of family detection.
    for suffix, profile in (("11_dual_output", "11"), ("3_10", "3_10")):
        prefix = "modbus_smg/protocols/communication_protocol_"
        choices[prefix + suffix + ".json"].add(prefix + profile + ".json")
    return {name: tuple(sorted(profiles)) for name, profiles in sorted(choices.items())
            if load_register_schema(name).spec_sets}


def resolve(name):
    profiles = bindings().get(name)
    if profiles is None:
        raise ValueError("not a built-in register schema")
    profile_name = profiles[0] if len(profiles) == 1 else None
    profile = load_driver_profile(profile_name) if profile_name else None
    return load_register_schema(name), profile_name, profile


def local_words(schema):
    local = {(s.function, reg) for group in schema.spec_sets.values() for s in group
             for reg in range(s.register, s.register + s.word_count)}
    local.update((3, reg) for reg in schema.scalar_registers.values() if reg)
    if schema.driver_key == "must_pv_ph18":
        local.update(addresses((b.function, b.start, b.count) for b in optional_blocks(schema)
                               if b.key == "energy_counters"))
    return local


def compare(agreement, schema, profile, observed):
    specs = defaultdict(list)
    for group in schema.spec_sets.values():
        for spec in group:
            specs[spec.function, spec.register].append(spec)
    descriptions = {m.key: m.unit for m in schema.measurement_descriptions}
    controls = defaultdict(list)
    if profile:
        for capability in profile.capabilities:
            controls[capability.register].append(capability)
    counters = (schema.driver_key == "must_pv_ph18"
                and any(b.key == "energy_counters" for b in optional_blocks(schema)))
    rows = []
    for fc, address, width, node in agreement.reads:
        name = label(node)
        row = {"fc": fc, "register": address, "words": width, "xml": name,
               "captured": all((fc, i) in observed for i in range(address, address + width))}
        matched = specs.get((fc, address), ())
        if reserved(node):
            for spec in matched:
                rows.append(dict(row, ha=spec.key, flags=["reserved_in_xml"]))
            continue
        if (schema.driver_key == "must_pv_ph18" and (fc, address, width) == (3, 15217, 2)
                and node.get("struct") == "energy_mustsolar" and matched):
            rows.append(dict(row, ha="pv_energy_total", flags=["driver_pair"]))
            continue
        if not matched and fc == 3 and address and address in schema.scalar_registers.values():
            scalar = next(key for key, reg in schema.scalar_registers.items() if address == reg)
            rows.append(dict(row, ha=scalar, flags=["driver_scalar"]))
            continue
        if not matched:
            if (counters and fc == 3 and node.get("struct") == "energy_mustsolar"
                    and width == 2 and address in range(25245, 25261, 2)):
                rows.append(dict(row, ha=ENERGY_TOTALS[(address-25245)//2], flags=["driver_pair"]))
            else:
                rows.append(dict(row, flags=["no_read_spec"]))
        for spec in matched:
            flags = differences(spec, node, width, descriptions.get(spec.key))
            rows.append(dict(row, ha=spec.key, flags=flags))
    for fc, address, width, node in agreement.writes:
        row = {"fc": fc, "register": address, "words": width, "xml": label(node)}
        if not controls.get(address):
            rows.append(dict(row, flags=["no_control" if profile else "profile_not_compared"]))
        for control in controls.get(address, ()):
            flags = differences(control, node, width, control.unit, write=True)
            default_fc = 6 if schema.driver_key == "smartess_local" else 16
            if (control.write_function or default_fc) != fc:
                flags.append("write_function")
            rows.append(dict(row, ha=control.key, flags=flags))
    read_words = addresses(agreement.windows)
    unmatched = sorted({spec.key for group in schema.spec_sets.values() for spec in group
                        if not all((spec.function, reg) in read_words
                                   for reg in range(spec.register, spec.register + spec.word_count))})
    write_starts = {address for _, address, _, _ in agreement.writes}
    missing_writes = sorted({cap.key for address, caps in controls.items() if address not in write_starts
                             for cap in caps})
    return {"code": agreement.code, "sha256": agreement.digest, "ha_outside_xml": unmatched,
            "controls_outside_xml": missing_writes if profile else None,
            "computed": agreement.computed, "skipped_segments": agreement.skipped,
            "summary": dict(Counter(flag for row in rows for flag in row["flags"])),
            "fields": rows}


def addresses(windows):
    return {(fc, i) for fc, start, count in windows for i in range(start, start + count)}
