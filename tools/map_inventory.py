"""Offline corpus inventory. Similar addresses are not an identity resolver."""
from __future__ import annotations

from collections import Counter, defaultdict
from hashlib import sha256
from itertools import zip_longest
import json
import re

from tools.map_agreement import parse
from tools.map_compare import addresses, bindings, compare, local_words, resolve


# Review targets, NOT runtime driver assignments. Equal codes, matching
# vendors and intersecting addresses are all insufficient to identify hardware.
_SM = "modbus_smg/protocols/communication_protocol_"
_M = "modbus_smg/models/"
_H = "hopewind_0237/base"
_N = "smartess_local/models/0925"
REVIEW = {
    # Include sibling and negative examples: even equal Hopewind read
    # windows may refer to different reserved fields and write groups.
    **{code: (_H,) for code in (
        "0231", "0237", "0239", "023A", "023B", "023C", "023D",
        "023E", "023F", "0246", "0247", "0257", "0288",
    )},
    "02BB": ("must_pv_ph18/base",), "02C1": ("must_pv_ph18/base",),
    "02C5": ("srne_modbus/base",),
    "090D": ("srne_modbus/base", "srne_modbus/smx_ii_24v"),
    "0912": ("smartess_local/models/0912",), "0921": ("smartess_local/models/0921",),
    "0925": (_N,), "09AD": (_N,), "1910": (_N,),
    "0948": (_M + "smg_6200", _SM + "1"),
    "094B": ("xindun_094b/base",),
    "09C4": ("must_pv_ph18/pv18",), "09CB": (_SM + "2",),
    "1909": ("sumry_ges_7530/base",),
    "1916": ("must_pv_ph18/pv3300", "must_pv_ph18/pv3900"),
    "1919": ("aohai_fsa/base",),
    "1972": (_SM + "11", _SM + "11_dual_output", _M + "anenji_anj_4200w_24v_w"),
    "1973": (_SM + "3", _M + "anenji_hhs_11kw_wifi_no_parallel"),
    "1990": (_SM + "4", _SM + "4_outputs", _M + "anenji_anj_11kw_48v_wifi_p",
             _M + "sandisolar_sd_11kp48v_wifi"),
    "B5C3": ("gootu_b5c3/base", "fgi_5ku/base"),
}


def load_maps(source):
    paths = sorted(source.glob("*.vendor.xml")) if source.is_dir() else [source]
    if not paths:
        raise ValueError("empty XML collection")
    agreements = {}
    for path in paths:
        a = parse(path)
        if a.code in agreements or (source.is_dir() and a.code == "unknown"):
            raise ValueError("ambiguous primary code")
        agreements[a.code] = a
    return agreements


def _fingerprint(segments):
    # Compare ordered field descriptors independently of whitespace and
    # translated help text. This is not a proof of protocol equivalence.
    return sha256(json.dumps(segments, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _plan(a):
    return [(s["fc"], s["start"], s["count"]) for s in a.segments
            if s["section"] != "writeonly" and s["status"] == "addressed"]


def _versions(maps, extras):
    rows = []
    for path in extras:
        other = parse(path)
        current = maps.get(other.code)
        if not current:
            raise ValueError("no primary XML for this revision")
        changed = []
        for a, b in zip_longest(current.segments, other.segments, fillvalue={}):
            if a == b:
                continue
            row = a or b
            keys = {k for k in a.keys() | b.keys() if k != "fields" and a.get(k) != b.get(k)}
            for x, y in zip_longest(a.get("fields", []), b.get("fields", []), fillvalue={}):
                keys.update(k for k in x.keys() | y.keys() if x.get(k) != y.get(k))
            changed.append({"section": row["section"], "index": row["index"],
                            "start": row.get("start"), "attributes": sorted(keys)})
        if current.digest == other.digest:
            change = "identical"
        elif (other.family, other.decoder) != (current.family, current.decoder):
            change = "decoder_changed"
        elif current.skipped != other.skipped:
            change = "unresolved_layout"
        elif _plan(current) != _plan(other):
            change = "windows_changed"
        elif changed and all(set(s["attributes"]) <= {"title", "name"} for s in changed):
            change = "labels_changed"
        elif changed:
            change = "fields_changed"
        else:
            change = "same_compared_layout"
        rows.append({"code": current.code, "alternate_sha256": other.digest, "result": change,
                     "changed_segments": changed})
    return sorted(rows, key=lambda r: (r["code"], r["alternate_sha256"]))


def _comparison(a, name):
    schema, profile_name, profile = resolve(name)
    detail = compare(a, schema, profile, set())
    words = addresses(a.windows)
    local = local_words(schema)
    controls = {cap.register for cap in profile.capabilities} if profile else set()
    writes = {address for _, address, _, _ in a.writes}
    return {
        "schema": name, "profile": profile_name, "profile_choices": bindings()[name],
        "shared_words": len(words & local), "ha_words": len(local),
        "xml_write_starts": len(writes), "shared_write_starts": len(writes & controls) if profile else None,
        "flags": detail["summary"], "ha_outside_xml": detail["ha_outside_xml"],
        "controls_outside_xml": detail["controls_outside_xml"],
        "review_fields": [{k: v for k, v in row.items() if k != "captured"}
                          for row in detail["fields"] if row["flags"]],
    }


def inventory(source, *, extras=(), maps=None):
    if maps is None:
        maps = load_maps(source)
    targets = {name: local_words(resolve(name)[0]) for name in bindings()}
    digests, plans = defaultdict(list), defaultdict(list)
    stats = {"read": Counter(), "writeonly": Counter()}
    fields = {"read": Counter(), "writeonly": Counter()}
    rows = []
    for code, a in maps.items():
        digests[a.digest].append(code)
        words = addresses(a.windows)
        layout = Counter()
        for s in a.segments:
            kind = "writeonly" if s["section"] == "writeonly" else "read"
            stats[kind][s["status"]] += 1
            fields[kind][s["status"]] += len(s["fields"])
            if kind == "read":
                layout[s["status"]] += 1
        if words and set(layout) == {"addressed"}:
            plans[tuple(_plan(a))].append(code)
        # Show all overlaps as counts, never pick a "winning" binding.
        overlaps = {name: len(words & local) for name, local in targets.items() if not words.isdisjoint(local)}
        rows.append({
            "code": code, "vendor": a.vendor, "family": a.family, "decoder": a.decoder,
            "sha256": a.digest, "sidecar": a.integrity, "layout_sha256": _fingerprint(a.segments),
            "read_segments": dict(layout), "read_words": len(words), "computed": a.computed,
            "read_fields": sum(len(s["fields"]) for s in a.segments if s["section"] != "writeonly"),
            "writeonly_fields": sum(len(s["fields"]) for s in a.segments if s["section"] == "writeonly"),
            "invalid": a.skipped, "segments": a.segments,
            "address_overlap_only": overlaps,
            "reviews": [_comparison(a, n + ".json") for n in REVIEW.get(code, ()) if words],
        })
    return {
        "codes": len(rows), "distinct_xml": len(digests), "schemas": len(targets),
        "families": dict(Counter(a.family for a in maps.values())),
        "no_comparable_windows": [r["code"] for r in rows if not r["read_words"]],
        "no_schema_overlap": [r["code"] for r in rows if r["read_words"] and not r["address_overlap_only"]],
        "sidecars_matched": sum(a.integrity == "matched" for a in maps.values()),
        "segment_counts": {k: dict(v) for k, v in stats.items()},
        "field_counts": {k: dict(v) for k, v in fields.items()},
        "duplicates": [codes for codes in digests.values() if len(codes) > 1],
        "same_complete_read_plan": [codes for codes in plans.values() if len(codes) > 1],
        "revisions": _versions(maps, extras), "maps": rows,
    }


def safe_text(value):
    return re.sub(r"[^\w°%./: -]", "?", value)[:80]


def markdown(report):
    """Compact local review sheet. Full field metadata is in the JSON view."""
    lines = [
        "# Offline XML map audit", "",
        f"{report['codes']} codes, {report['distinct_xml']} distinct XMLs, "
        f"{report['sidecars_matched']} matching metadata files, {report['schemas']} HA schemas.",
        "", "Counts refer to descriptions, not tested devices or verified controls.",
        "URTU positions and unsupported functions are not counted as register addresses.",
        "A byte_layout matches a known payload size; declared_only uses XML widths alone.", "",
        "No comparable read windows: " + (", ".join(report["no_comparable_windows"]) or "none") + ".",
        "FC03/04 windows but no shared address with any schema: "
        + (", ".join(report["no_schema_overlap"]) or "none") + ".", "",
        "## Inventory", "",
        "| Code | Vendor | Format | Read segments | Fields read / write-only | FC03/04 words | SHA-256 prefix |",
        "| --- | --- | --- | --- | ---: | ---: | --- |",
    ]
    for row in report["maps"]:
        statuses = ", ".join(f"{v} {k}" for k, v in row["read_segments"].items())
        lines.append(f"| {row['code']} | {safe_text(row['vendor'])} | {row['family']} | {statuses} | "
                     f"{row['read_fields']} / {row['writeonly_fields']} | {row['read_words']} | "
                     f"{row['sha256'][:12]} |")
    decoders = [row for row in report["maps"] if row["family"] == "urtu"]
    if decoders:
        lines.extend(["", "## URTU payloads (not Modbus addresses)", "",
                      "| Code | Decoder | Known lengths: segment index = bytes |",
                      "| --- | --- | --- |"])
        for row in decoders:
            sizes = ", ".join(f"{s['index']} = {s['payload_bytes']}" for s in row["segments"]
                              if s["section"] == "urtu" and s["status"] == "byte_layout")
            lines.append(f"| {row['code']} | {safe_text(row['decoder'])} | {sizes or '-'} |")
    for key, heading in (("duplicates", "Identical XML"), ("same_complete_read_plan", "Identical ordered read windows")):
        lines.extend(["", "## " + heading, ""])
        lines.extend("- " + ", ".join(codes) for codes in report[key])
    if report["revisions"]:
        lines.extend(["", "## Alternate files", ""])
        copies = Counter((rev["code"], rev["alternate_sha256"]) for rev in report["revisions"])
        for rev in report["revisions"]:
            n = copies.pop((rev["code"], rev["alternate_sha256"]), 0)
            if not n:
                continue
            suffix = f", {n} copies" if n > 1 else ""
            changes = "; ".join(f"{s['section']}[{s['index']}]: {', '.join(s['attributes'])}"
                                for s in rev["changed_segments"])
            lines.append(f"- {rev['code']} ({rev['alternate_sha256'][:12]}{suffix}): {rev['result']} {changes}".rstrip())
    lines.extend([
        "", "## Explicit comparisons (hypotheses only)", "",
        "Read: common / XML / HA distinct words. Write: common / XML start addresses, "
        "not command compatibility. A dash means the HA profile was not unique or unavailable.", "",
        "| Code | HA schema | Read | Write | Representation differences to review |",
        "| --- | --- | ---: | ---: | --- |",
    ])
    for row in report["maps"]:
        for rev in row["reviews"]:
            flags = Counter()
            for key, count in rev["flags"].items():
                if key not in ("no_read_spec", "no_control", "driver_pair", "driver_scalar", "profile_not_compared"):
                    flags[key.split(":")[0]] += count
            issues = ", ".join(f"{k}: {v}" for k, v in sorted(flags.items()))
            writes = "-" if rev["shared_write_starts"] is None else str(rev["shared_write_starts"])
            lines.append(f"| {row['code']} | {rev['schema']} | {rev['shared_words']} / {row['read_words']} / "
                         f"{rev['ha_words']} | {writes} / {rev['xml_write_starts']} | {issues} |")
    return "\n".join(lines)
