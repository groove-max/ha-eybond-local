"""Aggregate replay and coverage across explicitly selected local support ZIPs."""
from __future__ import annotations

from collections import Counter, defaultdict
from hashlib import sha256
import json
from zipfile import BadZipFile

from tools.map_agreement import label, reserved
from tools.map_capture import DRIVERS, decode, members, replay
from tools.map_compare import addresses, local_words, resolve
from tools.map_inventory import safe_text


def _candidates(agreement, local):
    """Unambiguous one-word fields outside the selected HA schema."""
    fields = {}
    counts = Counter((fc, reg) for fc, reg, _, _ in agreement.reads)
    for fc, reg, width, node in agreement.reads:
        key = (fc, reg)
        if width != 1 or counts[key] != 1 or key in local or reserved(node):
            continue
        titles = {lang.get("key"): lang.get("val") for lang in node.findall("i18n/lang")}
        fields[key] = {
            "name": titles.get("en_US") or node.get("optional") or titles.get("zh_CN") or label(node),
            "display_unit": node.get("standunit") or node.get("unit"),
            "multiply": node.get("multiply"),
            "type": node.get("struct"),
        }
    return fields


async def batch(paths, maps):
    """Count distinct raw captures, not people, devices or cloud samples."""
    statuses, totals = defaultdict(Counter), Counter()
    pairs, incomplete = Counter(), Counter()
    candidates, pending, seen = {}, {}, {}
    conflicts = set()
    checked = 0
    for path in paths:
        checked += 1
        try:
            raw, cloud = members(path)
            if raw.get("capture_kind") not in DRIVERS:
                totals["not_typed_modbus"] += 1
                continue
            # Never publish even a fingerprint of a customer's capture.
            digest = sha256(json.dumps(raw, sort_keys=True).encode()).digest()
            sample = decode(raw, cloud)
            if digest in seen:
                totals["duplicates"] += 1
                if seen[digest] != sample.cloud_code:
                    conflicts.add(digest)
                continue
            result = await replay(sample)
        except (BadZipFile, OSError, ValueError, TypeError, KeyError, AttributeError, RuntimeError, OverflowError):
            totals["rejected"] += 1
            continue
        seen[digest] = sample.cloud_code
        statuses[sample.driver][result["status"]] += 1
        if result["status"] == "incomplete":
            incomplete[sample.driver, result.get("missing_register")] += 1
            continue
        name = result["schema"]
        if not name or sample.cloud_code is None:
            continue
        code = sample.cloud_code
        if (code, name) not in candidates:
            local = local_words(resolve(name)[0])
            candidates[code, name] = _candidates(maps[code], local) if code in maps else {}
        signals = {k: sample.words[k] for k in candidates[code, name]
                   if sample.words.get(k) not in (None, 0, 65535)}
        pending[digest] = (code, name, signals)
    # A conflicting or missing hint in a duplicate must not make the result
    # depend on ZIP order. Still count the replay, never assign it to a map.
    values = defaultdict(set)
    observations = Counter()
    for digest, (code, name, signals) in pending.items():
        if digest in conflicts:
            continue
        pairs[code, name] += 1
        for key, word in signals.items():
            values[code, name, key].add(word)
            observations[code, name, key] += 1
    reviewed = []
    for (code, name), count in sorted(pairs.items()):
        variable = [{"fc": key[0], "register": key[1], **fields,
                     "observations": observations[code, name, key]}
                    for key, fields in sorted(candidates[code, name].items())
                    if len(values.get((code, name, key), ())) > 1]
        words = addresses(maps[code].windows) if code in maps else set()
        reviewed.append({"cloud_hint": code, "schema": name, "captures": count,
                         "overlap": len(words & local_words(resolve(name)[0])),
                         "variable_unmapped": variable})
    return {"files": checked, "distinct_captures": len(seen), "excluded": dict(totals),
            "conflicting_hints": len(conflicts),
            "incomplete": [{"driver": k, "missing_register": reg, "captures": n}
                           for (k, reg), n in sorted(incomplete.items(), key=lambda i: (i[0][0], i[0][1] or 0))],
            "drivers": {k: dict(v) for k, v in sorted(statuses.items())}, "pairs": reviewed}


def markdown(report):
    lines = ["## Offline capture replay", "",
             f"{report['files']} files, {report['distinct_captures']} distinct typed captures.",
             "Excluded: " + (", ".join(f"{k}: {v}" for k, v in sorted(report["excluded"].items())) or "none"),
             f"Captures excluded from pairing due to conflicting hints: {report['conflicting_hints']}.",
             "", "| HA driver | Replayed | Incomplete | Unresolved |", "| --- | ---: | ---: | ---: |"]
    for driver, counts in report["drivers"].items():
        lines.append(f"| {driver} | {counts.get('replayed', 0)} | {counts.get('incomplete', 0)} | "
                     f"{counts.get('unresolved', 0)} |")
    for reason in report["incomplete"]:
        reg = reason["missing_register"]
        if reg is not None:
            lines.extend(["", f"{reason['driver']}: first missing word {reg} in {reason['captures']} captures."])
    lines.extend(["", "Only explicit saved cloud codes paired with a locally replayed HA schema are listed.",
                  "Unmapped = one-word XML fields with multiple distinct non-zero, non-FFFF samples",
                  "outside HA specs. Explicitly reserved fields are excluded. These are not validated sensors.",
                  "", "| Hint | HA schema | Captures | Common words | Unmapped |", "| --- | --- | ---: | ---: | --- |"])
    for item in report["pairs"]:
        holes = ", ".join(f"{i['fc']:02d}:{i['register']}" for i in item["variable_unmapped"])
        lines.append(f"| {item['cloud_hint']} | {item['schema']} | {item['captures']} | {item['overlap']} | {holes} |")
    details = {}
    for item in report["pairs"]:
        for field in item["variable_unmapped"]:
            details[item["cloud_hint"], field["fc"], field["register"]] = field
    if details:
        lines.extend(["", "## Candidate fields (vendor display units, not HA conversions)", "",
                      "| Code | FC:register | XML label | Display unit | Type |",
                      "| --- | --- | --- | --- | --- |"])
    for (code, fc, reg), field in sorted(details.items()):
        lines.append(f"| {code} | {fc:02d}:{reg} | {safe_text(field['name'])} | "
                     f"{safe_text(field['display_unit'] or '-')} | {safe_text(field['type'] or '-')} |")
    return "\n".join(lines)
