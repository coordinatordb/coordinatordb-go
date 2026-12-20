#!/usr/bin/env python3
"""
Generate or verify machine-readable CoordinatorDB client contract registries
(error_codes.json and formats.json) directly from the CoordinatorDB Rust engine
source files.

Usage:
    # Regenerate spec/error_codes.json and spec/formats.json:
    python3 spec/generate.py

    # CI drift check (exits non-zero if committed JSON files are stale):
    python3 spec/generate.py --check

    # Specify a custom database repository path:
    python3 spec/generate.py --database-dir /path/to/coordinatordb/database --check
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys

RETRYABLE_ERROR_CODES = {
    1091,  # TOO_MANY_PARTS
    1108,  # CONCURRENT_DDL
    1110,  # TRANSACTION_CONFLICT
    5009,  # NO_METASTORE_QUORUM
    5010,  # NOT_METASTORE_LEADER
    5011,  # SHARD_FAILOVER_IN_PROGRESS
    6003,  # TOO_MANY_QUERIES
    6004,  # TOO_MANY_CONNECTIONS
    6005,  # TIMEOUT_EXCEEDED
}

CATEGORY_BY_THOUSANDS = {
    1: "sql",
    2: "format",
    3: "io",
    4: "constraint",
    5: "server",
    6: "resource_limit",
}


def extract_error_codes(error_code_rs: pathlib.Path) -> dict:
    src = error_code_rs.read_text(encoding="utf-8")
    codes = []
    for match in re.finditer(r'(\w+)\s*=\s*(\d+),\s*"([A-Z0-9_]+)";', src):
        num = int(match.group(2))
        name = match.group(3)
        codes.append(
            {
                "code": num,
                "name": name,
                "category": CATEGORY_BY_THOUSANDS[num // 1000],
                "retryable": num in RETRYABLE_ERROR_CODES,
            }
        )
    if not codes:
        raise RuntimeError(f"No error codes found in {error_code_rs}")
    return {
        "schema_version": 1,
        "source": "database/crates/coordinator-types/src/error_code.rs",
        "codes": codes,
    }


def extract_formats(format_rs: pathlib.Path) -> dict:
    src = format_rs.read_text(encoding="utf-8")

    # Parse every `pub static <IDENT>: FormatInfo = ...;` declaration.
    entries: dict[str, dict] = {}
    for m in re.finditer(
        r"pub static (\w+): FormatInfo = (.*?);\n\n", src, flags=re.DOTALL
    ):
        body = m.group(2)
        name_m = re.search(r'(?:name:\s*|"?)([a-z0-9_]+)"', body)
        if not name_m:
            continue

        if body.startswith("FormatInfo {"):
            name = re.search(r'name:\s*"([^"]+)"', body).group(1)
            is_input = "input: Some(" in body
            is_output = "is_output: true" in body
            ct_m = re.search(r'content_type:\s*"([^"]*)"', body)
            content_type = ct_m.group(1) if ct_m else ""
            has_header = (
                "HeaderMode::Names" in body
                or "header=present" in content_type
            )
        elif body.startswith("FormatInfo::input("):
            name = re.search(r'FormatInfo::input\(\s*"([^"]+)"', body).group(1)
            is_input = True
            out_m = re.search(
                r'\.(?:with_output|with_non_tty_output)\(\s*"([^"]+)"', body
            )
            is_output = out_m is not None
            content_type = out_m.group(1) if out_m else ""
            has_header = (
                "HeaderMode::Names" in body
                or "header=present" in content_type
            )
        elif body.startswith("FormatInfo::output("):
            args_m = re.search(
                r'FormatInfo::output\(\s*"([^"]+)",\s*"([^"]*)"', body
            )
            name = args_m.group(1)
            is_input = False
            is_output = True
            content_type = args_m.group(2)
            has_header = "header=present" in content_type
        else:
            continue

        entries[name] = {
            "name": name,
            "is_input": is_input,
            "is_output": is_output,
            "content_type": content_type,
            "has_header": has_header,
        }

    # Verify ordering matches the canonical FORMATS list in format.rs tests.
    block = src.split(
        "FORMATS.iter().map(|info| info.name).collect::<Vec<_>>(),"
    )[1].split("]")[0]
    canonical_names = re.findall(r'"([a-z0-9_]+)"', block)
    if not canonical_names:
        raise RuntimeError(f"Could not find canonical FORMATS list in {format_rs}")
    missing = [n for n in canonical_names if n not in entries]
    if missing:
        raise RuntimeError(f"Missing parsed formats: {missing}")

    ordered = [entries[n] for n in canonical_names]
    return {
        "schema_version": 1,
        "source": "database/crates/coordinator-fileformat/src/format.rs",
        "formats": ordered,
    }


def write_or_check(path: pathlib.Path, payload: dict, check_only: bool) -> bool:
    rendered = json.dumps(payload, indent=2) + "\n"
    if check_only:
        if not path.exists():
            print(f"MISSING: {path}", file=sys.stderr)
            return False
        current = path.read_text(encoding="utf-8")
        if current != rendered:
            print(f"OUT OF SYNC: {path} (run python3 spec/generate.py)", file=sys.stderr)
            return False
        print(f"OK: {path} ({len(next(v for k, v in payload.items() if isinstance(v, list)))} entries)")
        return True
    path.write_text(rendered, encoding="utf-8")
    print(f"WROTE: {path}")
    return True


def main() -> int:
    spec_dir = pathlib.Path(__file__).resolve().parent
    default_db = spec_dir.parent.parent / "database"

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database-dir",
        type=pathlib.Path,
        default=default_db,
        help="Path to the CoordinatorDB database repository",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Check that committed JSON specs match the engine without writing",
    )
    args = parser.parse_args()

    error_code_rs = args.database_dir / "crates" / "coordinator-types" / "src" / "error_code.rs"
    format_rs = args.database_dir / "crates" / "coordinator-fileformat" / "src" / "format.rs"

    error_codes = extract_error_codes(error_code_rs)
    formats = extract_formats(format_rs)

    ok1 = write_or_check(spec_dir / "error_codes.json", error_codes, args.check)
    ok2 = write_or_check(spec_dir / "formats.json", formats, args.check)
    return 0 if (ok1 and ok2) else 1


if __name__ == "__main__":
    raise SystemExit(main())
