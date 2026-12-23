#!/usr/bin/env python3
"""
Generate, verify, or sync machine-readable CoordinatorDB client contract
registries (error_codes.json and formats.json) directly from the CoordinatorDB
Rust engine source files.

Usage:
    # Regenerate spec/error_codes.json and spec/formats.json:
    python3 spec/generate.py

    # CI drift check against database/ (exits non-zero if committed JSON is stale):
    python3 spec/generate.py --check

    # Sync canonical spec files into sibling SDK repos (coordinatordb-js, coordinatordb-jdbc, coordinatordb-rs, coordinatordb-php, coordinatordb-py):
    python3 spec/generate.py --sync-sdks

    # Verify sibling SDK repos match canonical spec byte-for-byte:
    python3 spec/generate.py --check-sync
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys

SPEC_VERSION = "2.0.0"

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

STATUS_CODE_VALUES = {
    "BAD_REQUEST": 400,
    "UNAUTHORIZED": 401,
    "FORBIDDEN": 403,
    "CONFLICT": 409,
    "INTERNAL_SERVER_ERROR": 500,
    "SERVICE_UNAVAILABLE": 503,
    "GATEWAY_TIMEOUT": 504,
}


def find_balanced_end(src: str, start: int, open_ch: str, close_ch: str) -> int:
    """Return index of matching close_ch starting at open_ch, skipping Rust strings & comments."""
    depth = 0
    i = start
    n = len(src)
    while i < n:
        c = src[i]
        if c == '"':
            i += 1
            while i < n:
                if src[i] == "\\":
                    i += 2
                    continue
                if src[i] == '"':
                    i += 1
                    break
                i += 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "/":
            nl = src.find("\n", i)
            i = n if nl < 0 else nl + 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "*":
            end = src.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        if c == open_ch:
            depth += 1
        elif c == close_ch:
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise RuntimeError(f"Unbalanced {open_ch}...{close_ch} starting at offset {start}")


def find_statement_end(src: str, start: int) -> int:
    """Find the top-level ';' terminating a Rust static item starting at start."""
    depth = 0
    i = start
    n = len(src)
    while i < n:
        c = src[i]
        if c == '"':
            i += 1
            while i < n:
                if src[i] == "\\":
                    i += 2
                    continue
                if src[i] == '"':
                    i += 1
                    break
                i += 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "/":
            nl = src.find("\n", i)
            i = n if nl < 0 else nl + 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "*":
            end = src.find("*/", i + 2)
            i = n if end < 0 else end + 2
            continue
        if c in "({[":
            depth += 1
        elif c in ")}]":
            depth -= 1
        elif c == ";" and depth == 0:
            return i
        i += 1
    raise RuntimeError(f"Missing ';' for static declaration starting at offset {start}")


def extract_http_status_map(http_rs: pathlib.Path) -> dict[str, int]:
    """Parse coordinator-cli/src/http.rs::error_status() + authenticate() -> Variant -> HTTP status."""
    mapping: dict[str, int] = {
        "AuthenticationRequired": 401,
        "AuthenticationFailed": 401,
    }
    if not http_rs.exists():
        return mapping
    src = http_rs.read_text(encoding="utf-8")
    m = re.search(r"fn\s+error_status\s*\([^)]*\)\s*->\s*StatusCode\s*\{", src)
    if not m:
        raise RuntimeError(f"Could not find fn error_status in {http_rs}")
    brace_start = m.end() - 1
    brace_end = find_balanced_end(src, brace_start, "{", "}")
    body = src[brace_start : brace_end + 1]
    for arm in re.finditer(
        r"((?:ErrorCode::\w+\s*\|\s*)*ErrorCode::\w+)\s*=>\s*\{?\s*StatusCode::([A-Z_]+)\s*\}?",
        body,
    ):
        status_name = arm.group(2)
        if status_name not in STATUS_CODE_VALUES:
            raise RuntimeError(f"Unknown StatusCode::{status_name} in {http_rs}")
        status_num = STATUS_CODE_VALUES[status_name]
        for variant in re.findall(r"ErrorCode::(\w+)", arm.group(1)):
            mapping[variant] = status_num
    return mapping


def extract_error_codes(error_code_rs: pathlib.Path, http_rs: pathlib.Path) -> dict:
    src = error_code_rs.read_text(encoding="utf-8")
    macro_m = re.search(r"^(?:define_)?error_codes!\s*\{", src, re.MULTILINE)
    if macro_m:
        brace_start = macro_m.end() - 1
        brace_end = find_balanced_end(src, brace_start, "{", "}")
        scope = src[brace_start : brace_end + 1]
    else:
        scope = src

    status_map = extract_http_status_map(http_rs)
    codes = []
    seen_nums: set[int] = set()
    for match in re.finditer(r'(\w+)\s*=\s*(\d+),\s*"([A-Z0-9_]+)";', scope):
        variant = match.group(1)
        num = int(match.group(2))
        name = match.group(3)
        if num in seen_nums:
            raise RuntimeError(f"Duplicate error code {num} ({name})")
        seen_nums.add(num)
        codes.append(
            {
                "code": num,
                "name": name,
                "category": CATEGORY_BY_THOUSANDS[num // 1000],
                "http_status": status_map.get(variant, 400),
                "retryable": num in RETRYABLE_ERROR_CODES,
            }
        )
    if not codes:
        raise RuntimeError(f"No error codes found in {error_code_rs}")
    return {
        "schema_version": 1,
        "spec_version": SPEC_VERSION,
        "source": "database/crates/coordinator-types/src/error_code.rs",
        "codes": codes,
    }


def extract_formats(format_rs: pathlib.Path) -> dict:
    src = format_rs.read_text(encoding="utf-8")

    # Parse every `pub static <IDENT>: FormatInfo = ...;` using balanced delimiter scanning.
    by_ident: dict[str, dict] = {}
    for m in re.finditer(r"pub\s+static\s+(\w+)\s*:\s*FormatInfo\s*=\s*", src):
        ident = m.group(1)
        body_start = m.end()
        body_end = find_statement_end(src, body_start)
        body = src[body_start:body_end].strip()

        header_mode = "none"
        if "HeaderMode::NamesAndTypes" in body:
            header_mode = "names_and_types"
        elif "HeaderMode::Names" in body:
            header_mode = "names"

        if body.startswith("FormatInfo {"):
            name_m = re.search(r'name:\s*"([^"]+)"', body)
            if not name_m:
                raise RuntimeError(f"Missing name in FormatInfo {ident}")
            name = name_m.group(1)
            is_input = "input: Some(" in body
            is_output = "is_output: true" in body
            ct_m = re.search(r'content_type:\s*"([^"]*)"', body)
            content_type = ct_m.group(1) if ct_m else ""
            supports_random_access = "supports_random_access: true" in body
            has_external_schema = "has_external_schema: true" in body
        elif body.startswith("FormatInfo::input("):
            name_m = re.search(r'FormatInfo::input\(\s*"([^"]+)"', body)
            if not name_m:
                raise RuntimeError(f"Missing name in FormatInfo::input {ident}")
            name = name_m.group(1)
            is_input = True
            out_m = re.search(
                r'\.(?:with_output|with_non_tty_output)\(\s*"([^"]+)"', body
            )
            is_output = out_m is not None
            content_type = out_m.group(1) if out_m else ""
            supports_random_access = False
            has_external_schema = False
        elif body.startswith("FormatInfo::output("):
            args_m = re.search(
                r'FormatInfo::output\(\s*"([^"]+)",\s*"([^"]*)"', body
            )
            if not args_m:
                raise RuntimeError(f"Missing args in FormatInfo::output {ident}")
            name = args_m.group(1)
            is_input = False
            is_output = True
            content_type = args_m.group(2)
            supports_random_access = False
            has_external_schema = False
        else:
            raise RuntimeError(f"Unrecognized FormatInfo initializer for {ident}")

        has_header = header_mode != "none" or "header=present" in content_type
        by_ident[ident] = {
            "name": name,
            "is_input": is_input,
            "is_output": is_output,
            "content_type": content_type,
            "header_mode": header_mode,
            "has_header": has_header,
            "supports_random_access": supports_random_access,
            "has_external_schema": has_external_schema,
        }

    # Read canonical format ordering directly from `pub static FORMATS: &[&FormatInfo] = &[ ... ];`.
    fmts_m = re.search(r"pub\s+static\s+FORMATS\s*:\s*&\[&FormatInfo\]\s*=\s*&\[", src)
    if not fmts_m:
        raise RuntimeError(f"Could not find pub static FORMATS in {format_rs}")
    arr_start = fmts_m.end() - 1
    arr_end = find_balanced_end(src, arr_start, "[", "]")
    arr_body = src[arr_start : arr_end + 1]
    canonical_idents = re.findall(r"&(\w+)", arr_body)
    if not canonical_idents:
        raise RuntimeError(f"Empty pub static FORMATS in {format_rs}")
    missing = [ident for ident in canonical_idents if ident not in by_ident]
    if missing:
        raise RuntimeError(f"Missing FormatInfo definitions for: {missing}")

    ordered = [by_ident[ident] for ident in canonical_idents]
    return {
        "schema_version": 1,
        "spec_version": SPEC_VERSION,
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
        count = len(next(v for v in payload.values() if isinstance(v, list)))
        print(f"OK: {path} ({count} entries)")
        return True
    path.write_text(rendered, encoding="utf-8")
    print(f"WROTE: {path}")
    return True


def sync_or_check_sdks(spec_dir: pathlib.Path, check_only: bool) -> bool:
    workspace = spec_dir.parent.parent
    targets = [
        (
            workspace / "coordinatordb-js" / "spec",
            ["CLIENT_CONTRACT.md", "error_codes.json", "formats.json", "conformance.json"],
        ),
        (
            workspace / "coordinatordb-jdbc" / "src" / "test" / "resources" / "spec",
            ["error_codes.json", "formats.json", "conformance.json"],
        ),
        (
            workspace / "coordinatordb-rs" / "spec",
            ["CLIENT_CONTRACT.md", "error_codes.json", "formats.json", "conformance.json"],
        ),
        (
            workspace / "coordinatordb-php" / "spec",
            ["CLIENT_CONTRACT.md", "error_codes.json", "formats.json", "conformance.json"],
        ),
        (
            workspace / "coordinatordb-py" / "spec",
            ["CLIENT_CONTRACT.md", "error_codes.json", "formats.json", "conformance.json"],
        ),
    ]
    all_ok = True
    for target_dir, files in targets:
        if not target_dir.parent.exists():
            continue
        if not check_only:
            target_dir.mkdir(parents=True, exist_ok=True)
        for fname in files:
            src_bytes = (spec_dir / fname).read_text(encoding="utf-8")
            dst = target_dir / fname
            if check_only:
                if not dst.exists() or dst.read_text(encoding="utf-8") != src_bytes:
                    print(f"SDK DRIFT: {dst} != {spec_dir / fname}", file=sys.stderr)
                    all_ok = False
                else:
                    print(f"SYNC OK: {dst}")
            else:
                dst.write_text(src_bytes, encoding="utf-8")
                print(f"SYNCED: {dst}")
    return all_ok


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
    parser.add_argument(
        "--sync-sdks",
        action="store_true",
        help="Copy canonical spec files into sibling SDK repositories",
    )
    parser.add_argument(
        "--check-sync",
        action="store_true",
        help="Verify sibling SDK spec copies match canonical spec byte-for-byte",
    )
    args = parser.parse_args()

    if args.sync_sdks:
        return 0 if sync_or_check_sdks(spec_dir, check_only=False) else 1
    if args.check_sync:
        return 0 if sync_or_check_sdks(spec_dir, check_only=True) else 1

    error_code_rs = args.database_dir / "crates" / "coordinator-types" / "src" / "error_code.rs"
    http_rs = args.database_dir / "crates" / "coordinator-cli" / "src" / "http.rs"
    format_rs = args.database_dir / "crates" / "coordinator-fileformat" / "src" / "format.rs"

    error_codes = extract_error_codes(error_code_rs, http_rs)
    formats = extract_formats(format_rs)

    ok1 = write_or_check(spec_dir / "error_codes.json", error_codes, args.check)
    ok2 = write_or_check(spec_dir / "formats.json", formats, args.check)
    return 0 if (ok1 and ok2) else 1


if __name__ == "__main__":
    raise SystemExit(main())
