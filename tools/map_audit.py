#!/usr/bin/env python3
"""Audit saved inverter XMLs against built-in HA schemas and offline support captures."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import sys
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.map_capture import capture, replay
from tools import map_batch
from tools.map_compare import addresses, compare, local_words, resolve
from tools.map_inventory import inventory, load_maps, markdown


def audit(xml, *, archive=None, schema_name=None, code=None, capture_index=None):
    windows, observed, cloud_code, playback = set(), set(), None, None
    if archive:
        sample = capture(archive, capture_index=capture_index)
        windows, observed, cloud_code = sample.windows, set(sample.words), sample.cloud_code
        playback = asyncio.run(replay(sample))
        schema_name = schema_name or playback["schema"]
    elif (not schema_name and not code and xml.is_dir()) or capture_index is not None:
        raise ValueError("specify a schema or capture")
    schema, profile_name, profile = resolve(schema_name) if schema_name else (None, None, None)
    local = local_words(schema) if schema else set()
    maps = load_maps(xml)
    if not xml.is_dir() and not code:
        code = next(iter(maps))
    if code and code not in maps:
        raise ValueError("missing map")
    candidates, detail, skipped = [], None, []
    for agreement in maps.values():
        words = addresses(agreement.windows)
        if not words:
            skipped.append(agreement.code)
        covered, overlap = len(observed & words), len(local & words)
        if words and (overlap or covered or agreement.code in (code, cloud_code)):
            candidates.append({"code": agreement.code, "captured_words": covered,
                               "xml_words": len(words), "exact_windows": len(windows & agreement.windows),
                               "schema_words": overlap, "cloud_hint": agreement.code == cloud_code})
        if code == agreement.code:
            if schema and words:
                detail = compare(agreement, schema, profile, observed)
            else:
                detail = {"code": code, "sha256": agreement.digest, "computed": agreement.computed,
                          "skipped_segments": agreement.skipped, "fields": [], "summary": {},
                          "ha_outside_xml": None, "controls_outside_xml": None,
                          "reason": "no_comparable_windows" if not words else "no_resolved_schema"}
            detail.update(family=agreement.family, decoder=agreement.decoder, segments=agreement.segments)
    candidates.sort(key=lambda c: (-c["captured_words"], -c["exact_windows"], -c["schema_words"], c["code"]))
    return {"schema": schema_name, "profile": profile_name, "cloud_hint": cloud_code,
            "capture_words": len(observed), "schema_words": len(local), "replay": playback,
            "skipped_files": len(skipped), "without_comparable_windows": skipped,
            "candidates": candidates, "comparison": detail}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("xml", type=Path, help="one XML or directory of HHHH.vendor.xml files")
    parser.add_argument("--inventory", action="store_true", help="review all maps and HA bindings offline")
    parser.add_argument("--extra", type=Path, action="append", help="alternate XML for a known code (repeatable)")
    parser.add_argument("--batch", type=Path, nargs="+", help="add aggregate replay of selected ZIPs to --inventory")
    parser.add_argument("--archive", type=Path, help="live Modbus support ZIP")
    parser.add_argument("--capture-index", type=int, help="zero-based candidate in a generic probe dump")
    parser.add_argument("--schema", dest="schema_name", help="built-in register schema (defaults to replay)")
    parser.add_argument("--code", type=str.upper, help="explicit four-digit hex XML for detailed comparison")
    parser.add_argument("--json", action="store_true")
    args = vars(parser.parse_args(argv))
    machine = args.pop("json")
    corpus = args.pop("inventory")
    extras = args.pop("extra")
    batch = args.pop("batch")
    if corpus and any(v is not None for k, v in args.items() if k != "xml"):
        parser.error("--inventory takes only the XML source, --extra, --batch and --json")
    if (extras or batch) and not corpus:
        parser.error("--extra and --batch require --inventory")
    try:
        if corpus:
            maps = load_maps(args["xml"])
            report = inventory(args["xml"], extras=extras or (), maps=maps)
            if batch:
                report["batch"] = asyncio.run(map_batch.batch(batch, maps))
        else:
            report = audit(**args)
    except (BadZipFile, OSError, KeyError, TypeError, AttributeError, ValueError, ParseError, RuntimeError):
        parser.error("Check local XML/sidecar integrity, schema/code and live Modbus ZIP. "
                     "Generic dumps require --capture-index; passive exports have no register data.")
    if machine:
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return
    if corpus:
        print(markdown(report))
        if batch:
            print()
            print(map_batch.markdown(report["batch"]))
        return
    print("Schema:", report["schema"], "Cloud hint:", report["cloud_hint"],
          "Maps without comparable windows:", report["skipped_files"])
    if report["replay"]:
        print("Offline replay:", report["replay"])
    print("Candidates by overlap only; no identity or write confirmation:")
    for place, item in enumerate(report["candidates"]):
        if place >= 10 and not item["cloud_hint"] and item["code"] != args["code"]:
            continue
        captured = f"{item['captured_words']}/{report['capture_words']}" if report["capture_words"] else "n/a"
        overlap = f"{item['schema_words']}/{report['schema_words']}" if report['schema_words'] else "n/a"
        print(f"{item['code']}  captured {captured}  exact windows {item['exact_windows']}  HA {overlap}")
    if detail := report["comparison"]:
        if "reason" in detail:
            print(detail["code"], detail["family"], detail["reason"], "— use --json for field metadata.")
            return
        print(detail["code"], detail["summary"], "Computed:", detail["computed"], "Skipped:", detail["skipped_segments"])
        print("HA keys outside parsed XML windows:", detail["ha_outside_xml"])
        print("HA controls without XML write addresses:", detail["controls_outside_xml"])
        for row in detail["fields"]:
            if row["flags"]:
                print(f"FC{row['fc']:02d} {row['register']} {row['xml']!r} -> {row.get('ha')}: "
                      + ", ".join(row["flags"]))


if __name__ == "__main__":
    main()
