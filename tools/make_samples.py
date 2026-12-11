#!/usr/bin/env python3
"""Generate the bundled nested + malformed BSON 1.1 samples.

Run from the repository root::

    python3 -I tools/make_samples.py

The generator uses the project's own codec, so ``samples/MANIFEST.json``
records the *actual* error code / byte offset the server will return for
each malformed file (and the document layout of the valid ones).
"""

from __future__ import annotations

import hashlib
import json
import os
import struct
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from bsonarchive.bson import (  # noqa: E402
    BSONError, Binary, Int32, Int64, encode_document, validate_stream,
)
from bsonarchive.opmsg import (  # noqa: E402
    OPCODE_OP_MSG, build_opmsg_frame, delete_descriptor, parse_opmsg_file,
)
from bsonarchive import config  # noqa: E402

SAMPLES = REPO_ROOT / "samples"
MAL = SAMPLES / "malformed"
OPMSG = SAMPLES / "opmsg"
OPMSG_BAD = OPMSG / "malformed"


def raw_doc(body: bytes) -> bytes:
    """Wrap element-body (including the trailing 0x00) in a BSON length prefix."""
    return struct.pack("<i", 4 + len(body)) + body


def write_file(rel: str, data: bytes) -> Path:
    path = SAMPLES / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def build_nested_valid() -> bytes:
    doc1 = encode_document([
        ("_id", "root-001"),
        ("name", "嵌套归档示例"),
        ("description", "BSON 1.1 原始字节归档：保留 int32/int64 位宽、"
                        "二进制子类型、键序与原字节"),
        ("count_i32", Int32(1_234_567_890)),
        ("big_i64", Int64(9_000_000_000)),
        ("small_width64", Int64(42)),
        ("zero_i32", Int32(0)),
        ("active", True),
        ("inactive", False),
        ("payload", Binary(bytes(range(256)), 0x00)),
        ("uuid", Binary(bytes.fromhex("0102030405060708090a0b0c0d0e0f10"),
                        0x04)),
        ("md5", Binary(hashlib.md5(b"bson-archive").digest(), 0x05)),
        ("meta", [
            ("source", "bson-1.1-backup"),
            ("exported_by", "make_samples.py"),
            ("level1", [
                ("tag", "deep-nesting"),
                ("level2", [
                    ("value", Int64(-7)),
                    ("level3", [
                        ("ok", True),
                        ("note", "最深层子文档"),
                        ("ratio", Int32(-1)),
                    ]),
                ]),
            ]),
        ]),
        ("unicode", "你好，世界！🎉 éèê"),
    ])

    rng = uuid.UUID("12345678-1234-5678-1234-567812345678")
    doc2 = encode_document([
        ("_id", "root-002"),
        ("blob", Binary(bytes((i * 7 + 3) & 0xFF for i in range(512)),
                        0x80)),
        ("uuid2", Binary(rng.bytes, 0x04)),
        ("meta", [
            ("a", Int32(-1)),
            ("b", Int64(-9_000_000_000)),
            ("flag", False),
            ("nested", [("k", "v"), ("n", Int64(10**18))]),
        ]),
        ("checksum", Binary(hashlib.sha256(b"root-002").digest(), 0x05)),
    ])

    doc3 = encode_document([
        ("_id", "root-003"),
        ("note", "第三篇：仅字符串、布尔与 32 位整数"),
        ("ready", True),
        ("attempts", Int32(3)),
    ])
    return doc1 + doc2 + doc3


def deep_chain(wraps: int, with_id: bool = True) -> bytes:
    """Build a document with ``wraps`` levels of nested ``n`` documents.

    The outermost document is the stream top level (depth 0); the leaf
    ends up at depth ``wraps``.  An ordered non-empty string ``_id`` is
    prepended to the outermost document when requested.
    """
    chain = encode_document([("x", Int32(1)), ("leaf", "end")])
    for _ in range(wraps):
        body = b"\x03n\x00" + chain + b"\x00"
        chain = raw_doc(body)
    if with_id:
        id_value = b"deep-chain\x00"
        id_elem = (b"\x02_id\x00" + struct.pack("<i", len(id_value))
                   + id_value)
        elements = chain[4:-1]  # strip length prefix and final 0x00
        chain = raw_doc(id_elem + elements + b"\x00")
    return chain


def build_malformed() -> dict[str, bytes]:
    files: dict[str, bytes] = {}

    files["empty.bson"] = b""

    # Unsupported type 0x01 double.
    files["bad_type_double.bson"] = raw_doc(
        b"\x01x\x00" + struct.pack("<d", 1.5) + b"\x00")

    # Boolean byte outside {0x00, 0x01}.
    files["bad_bool_value.bson"] = raw_doc(
        b"\x08ok\x00\x02" + b"\x00")

    # Invalid UTF-8 inside a string value (0xFF 0xFE).
    files["bad_utf8_string.bson"] = raw_doc(
        b"\x02s\x00" + struct.pack("<i", 3) + b"\xff\xfe\x00" + b"\x00")

    # Invalid UTF-8 in a field key.
    files["bad_utf8_key.bson"] = raw_doc(
        b"\x02" + b"\xff\xfe\x00"
        + struct.pack("<i", 2) + b"a\x00" + b"\x00")

    # Length prefix declares a 5-byte empty document, but the file ends
    # after the 4-byte prefix: the 0x00 terminator is missing.
    files["missing_terminator.bson"] = struct.pack("<i", 5)

    # Duplicate key at the same (top) level.
    files["duplicate_key.bson"] = encode_document([
        ("a", "first"), ("b", Int32(1)), ("a", "second"),
    ])

    # No top-level _id at all.
    files["missing_id.bson"] = encode_document([
        ("x", Int32(1)), ("y", "no-id"), ("z", True),
    ])

    # _id is an empty string.
    files["empty_id.bson"] = encode_document([("_id", ""), ("x", Int32(1))])

    # _id has a non-string type (int32).
    files["bad_id_type.bson"] = encode_document([("_id", Int32(42))])

    # Declared length 30; string header claims 10 bytes but only 3 arrive.
    files["truncated_value.bson"] = (
        struct.pack("<i", 30)
        + b"\x02s\x00" + struct.pack("<i", 10) + b"abc"
    )

    # Declared length far above the configured single-document limit,
    # with no body at all -> rejected at the length prefix offset (0).
    files["document_too_large.bson"] = struct.pack(
        "<i", config.MAX_DOC_BYTES + 1)

    # Document length below the 5-byte minimum.
    files["bad_length.bson"] = struct.pack("<i", 3) + b"\x00\x00\x00"

    # Nesting beyond the configured depth limit.
    files["too_deep.bson"] = deep_chain(config.MAX_DEPTH + 1)

    # Stream whose second document is malformed (offset is stream-relative).
    good_first = encode_document([("_id", "first-doc"), ("v", Int32(1))])
    dup_second = encode_document([("k", "1"), ("k", "2")])
    files["second_doc_bad.bson"] = good_first + dup_second

    return files


# ---------------------------------------------------------------------------
# MongoDB OP_MSG (opcode 2013) frames for /opmsg
# ---------------------------------------------------------------------------

def _patch_u32(frame: bytes, offset: int, value: int) -> bytes:
    return frame[:offset] + struct.pack("<I", value) + frame[offset + 4:]


def build_opmsg_good() -> dict[str, bytes]:
    """Valid concatenated OP_MSG fixtures (CRC and no-CRC flag variants)."""
    files: dict[str, bytes] = {}

    docs_crc = [
        encode_document([
            ("_id", "opmsg-001"),
            ("name", "OP_MSG 抓包回放"),
            ("count", Int32(42)),
            ("big", Int64(9_000_000_000)),
            ("active", True),
            ("payload", Binary(bytes(range(64)), 0x00)),
            ("meta", [("source", "capture"), ("depth", [("ok", True)])]),
            ("unicode", "同步 ✓"),
        ]),
        encode_document([
            ("_id", "opmsg-002"),
            ("tag", "replica-sync"),
            ("seq", Int64(7)),
            ("blob", Binary(b"\xde\xad\xbe\xef", 0x80)),
        ]),
        encode_document([("_id", "opmsg-003"), ("v", Int32(1)),
                         ("ready", False)]),
    ]
    files["good_insert_crc.opmsg"] = build_opmsg_frame(
        "insert", "documents", docs_crc, request_id=1001, checksum=True)

    docs_nocrc = [
        encode_document([("_id", "opmsg-b1"), ("note", "no checksum flag"),
                         ("n", Int32(1))]),
        encode_document([("_id", "opmsg-b2"), ("ok", True)]),
    ]
    files["good_insert_nocrc.opmsg"] = build_opmsg_frame(
        "insert", "documents", docs_nocrc, request_id=1002, checksum=False)

    files["good_delete_crc.opmsg"] = build_opmsg_frame(
        "delete", "deletes",
        [delete_descriptor("opmsg-001"), delete_descriptor("opmsg-002")],
        request_id=1003, checksum=True)

    # Real-capture shaped delete descriptor: {q: {_id: ...}, limit: 1}.
    q_desc = encode_document([
        ("q", {"_id": "opmsg-003"}),
        ("limit", Int32(1)),
    ])
    files["good_delete_qshape_crc.opmsg"] = build_opmsg_frame(
        "delete", "deletes", [q_desc], request_id=1004, checksum=True)

    # Concatenation of three frames with mixed flags and cross-frame order:
    # insert mix-1/mix-2 (no CRC), delete mix-1 (CRC), insert mix-3 (CRC).
    f0 = build_opmsg_frame(
        "insert", "documents",
        [encode_document([("_id", "mix-1"), ("stage", "first")]),
         encode_document([("_id", "mix-2"), ("stage", "keep")])],
        request_id=2001, checksum=False)
    f1 = build_opmsg_frame(
        "delete", "deletes", [delete_descriptor("mix-1")],
        request_id=2002, checksum=True)
    f2 = build_opmsg_frame(
        "insert", "documents",
        [encode_document([("_id", "mix-3"), ("stage", "last")])],
        request_id=2003, checksum=True)
    files["good_mixed_concat.opmsg"] = f0 + f1 + f2

    return files


def build_opmsg_bad() -> dict[str, bytes]:
    """Malformed OP_MSG fixtures; expected code/frame/offset are recorded
    by actually running the project parser over each file."""
    files: dict[str, bytes] = {}

    files["empty.opmsg"] = b""
    files["truncated_header.opmsg"] = b"\x00\x00"

    # Wrong opcode (patch the opcode field at header offset 12 in a
    # checksum-free frame so the CRC path is not involved).
    good_nocrc = build_opmsg_frame(
        "insert", "documents",
        [encode_document([("_id", "x"), ("v", Int32(1))])],
        request_id=1, checksum=False)
    files["bad_opcode.opmsg"] = _patch_u32(good_nocrc, 12, 9999)

    # Flag bit other than bit 0 set (flags live at header offset 16).
    files["bad_flags.opmsg"] = _patch_u32(good_nocrc, 16, 0x00000002)

    # Valid CRC frame with one checksum trailer byte corrupted.
    crc_frame = build_opmsg_frame(
        "insert", "documents",
        [encode_document([("_id", "crc-x"), ("v", Int32(1))])],
        request_id=2, checksum=True)
    files["bad_checksum.opmsg"] = crc_frame[:-1] + bytes([crc_frame[-1] ^ 0xFF])

    # messageLength smaller than the 20-byte header+flags prefix.
    files["bad_length_small.opmsg"] = struct.pack(
        "<IIII", 19, 1, 0, OPCODE_OP_MSG)

    # Declared length far beyond the body: must fail at the length field
    # without allocating according to the declaration.
    files["bad_length_exceeds.opmsg"] = (
        struct.pack("<IIII", 0x7FFFFFFF, 1, 0, OPCODE_OP_MSG)
        + struct.pack("<I", 0))

    # Unknown section payloadType 9 right after flags.
    sec = b"\x09" + b"unknown-section-bytes"
    files["bad_section_type.opmsg"] = (
        struct.pack("<IIII", 16 + 4 + len(sec), 1, 0, OPCODE_OP_MSG)
        + struct.pack("<I", 0) + sec)

    # Type-1 sequence whose size prefix runs past the frame.
    ident = b"documents\x00"
    seq_body = struct.pack("<i", 9999) + ident + encode_document(
        [("_id", "seq-x")])
    seq_section = b"\x01" + seq_body
    files["bad_sequence_size.opmsg"] = (
        struct.pack("<IIII", 16 + 4 + len(seq_section), 1, 0,
                    OPCODE_OP_MSG)
        + struct.pack("<I", 0) + seq_section)

    # Type-1 deletes sequence with a correct size but zero documents.
    empty_ident = b"deletes\x00"
    empty_seq = struct.pack("<i", 4 + len(empty_ident)) + empty_ident
    empty_seq_section = b"\x01" + empty_seq
    files["empty_sequence.opmsg"] = (
        struct.pack("<IIII", 16 + 4 + len(empty_seq_section), 1, 0,
                    OPCODE_OP_MSG)
        + struct.pack("<I", 0) + empty_seq_section)

    # A frame with only a type-1 sequence and no type-0 command section.
    only_seq = b"\x01" + build_sequence_for_sample(
        "documents", [encode_document([("_id", "no-cmd")])])
    files["missing_command.opmsg"] = (
        struct.pack("<IIII", 16 + 4 + len(only_seq), 1, 0, OPCODE_OP_MSG)
        + struct.pack("<I", 0) + only_seq)

    # insert command paired with a misnamed sequence identifier.
    cmd = encode_document([("insert", "archive")])
    wrong_seq = b"\x01" + build_sequence_for_sample(
        "docs", [encode_document([("_id", "wrong-id")])])
    body_sections = b"\x00" + cmd + wrong_seq
    files["wrong_identifier.opmsg"] = (
        struct.pack("<IIII", 16 + 4 + len(body_sections), 1, 0,
                    OPCODE_OP_MSG)
        + struct.pack("<I", 0) + body_sections)

    # Inner BSON violation inside a documents sequence (double type 0x01).
    bad_double = raw_doc(
        b"\x01d\x00" + struct.pack("<d", 1.5) + b"\x00")
    files["inner_unsupported_type.opmsg"] = build_opmsg_frame(
        "insert", "documents", [bad_double], request_id=3, checksum=True)

    # Inner BSON violation: invalid UTF-8 in a document key.
    bad_key = raw_doc(b"\x02" + b"\xff\xfe\x00"
                      + struct.pack("<i", 2) + b"a\x00" + b"\x00")
    files["inner_bad_utf8.opmsg"] = build_opmsg_frame(
        "insert", "documents", [bad_key], request_id=4, checksum=True)

    # Delete descriptor without any _id / q._id.
    no_id_desc = encode_document([("foo", "bar")])
    files["delete_missing_id.opmsg"] = build_opmsg_frame(
        "delete", "deletes", [no_id_desc], request_id=5, checksum=True)

    # Delete descriptor with an empty-string top-level _id.
    empty_id_desc = encode_document([("_id", "")])
    files["delete_empty_id.opmsg"] = build_opmsg_frame(
        "delete", "deletes", [empty_id_desc], request_id=6, checksum=True)

    # Good frame followed by a frame carrying a bad flag: the error must
    # report frame index 1 and the absolute offset of the second header.
    first = build_opmsg_frame(
        "insert", "documents",
        [encode_document([("_id", "second-0")])],
        request_id=7, checksum=True)
    second = build_opmsg_frame(
        "insert", "documents",
        [encode_document([("_id", "second-1")])],
        request_id=8, checksum=False)
    second_bad = _patch_u32(second, 16, 0x00000002)
    files["second_frame_bad_flags.opmsg"] = first + second_bad

    return files


def build_sequence_for_sample(identifier: str, docs: list[bytes]) -> bytes:
    """Local copy of the OP_MSG document-sequence wire packing."""
    ident = identifier.encode("utf-8") + b"\x00"
    body = ident + b"".join(docs)
    return struct.pack("<i", 4 + len(body)) + body


def opmsg_actual(path: Path) -> dict[str, Any]:
    """Run the project OP_MSG parser and summarize its verdict."""
    try:
        frames = parse_opmsg_file(
            str(path), max_doc_bytes=config.MAX_DOC_BYTES,
            max_depth=config.MAX_DEPTH)
    except BSONError as exc:
        return {"ok": False, "code": exc.code,
                "frame": getattr(exc, "frame_index", 0),
                "offset": exc.offset, "reason": exc.reason}
    return {
        "ok": True,
        "frames": [
            {
                "index": f.index, "length": f.length, "flags": f.flags,
                "checksum": f.has_checksum, "command": f.command,
                "collection": f.collection,
                "write_ids": [d.id for d in f.writes],
                "delete_ids": list(f.delete_ids),
            }
            for f in frames
        ],
    }


def main() -> int:
    SAMPLES.mkdir(parents=True, exist_ok=True)
    MAL.mkdir(parents=True, exist_ok=True)

    manifest: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"),
        "bson_spec": config.BSON_SPEC,
        "generator": "tools/make_samples.py",
        "limits": {
            "max_doc_bytes": config.MAX_DOC_BYTES,
            "max_depth": config.MAX_DEPTH,
        },
        "allowed_types": ["string(0x02)", "document(0x03)", "binary(0x05)",
                           "boolean(0x08)", "int32(0x10)", "int64(0x12)"],
        "opmsg": {
            "opcode": OPCODE_OP_MSG,
            "flags_accepted": "0x00000000 (no checksum) or 0x00000001 "
                              "(CRC-32C over all bytes except trailer)",
            "good": [],
            "malformed": [],
        },
        "valid": [],
        "malformed": [],
    }

    nested = build_nested_valid()
    p = write_file("nested_valid.bson", nested)
    records = validate_stream(str(p),
                               max_doc_bytes=config.MAX_DOC_BYTES,
                               max_depth=config.MAX_DEPTH)
    manifest["valid"].append({
        "file": "nested_valid.bson",
        "bytes": len(nested),
        "documents": len(records),
        "ids": [r.id for r in records],
        "offsets": [r.offset for r in records],
    })
    print(f"wrote {p.relative_to(REPO_ROOT)}: {len(nested)} bytes, "
          f"{len(records)} docs -> {[r.id for r in records]}")

    deep_ok = deep_chain(config.MAX_DEPTH)
    p = write_file("deep_at_limit.bson", deep_ok)
    records = validate_stream(str(p),
                               max_doc_bytes=config.MAX_DOC_BYTES,
                               max_depth=config.MAX_DEPTH)
    manifest["valid"].append({
        "file": "deep_at_limit.bson",
        "bytes": len(deep_ok),
        "documents": len(records),
        "ids": [r.id for r in records],
        "note": f"nesting at exactly max_depth={config.MAX_DEPTH} accepted",
    })
    print(f"wrote {p.relative_to(REPO_ROOT)}: {len(deep_ok)} bytes")

    for rel, data in sorted(build_malformed().items()):
        path = write_file(f"malformed/{rel}", data)
        entry: dict[str, Any] = {
            "file": f"malformed/{rel}", "bytes": len(data),
        }
        try:
            recs = validate_stream(str(path),
                                   max_doc_bytes=config.MAX_DOC_BYTES,
                                   max_depth=config.MAX_DEPTH)
            entry["actual"] = {"ok": True, "documents": len(recs),
                               "ids": [r.id for r in recs]}
            print(f"  {rel}: UNEXPECTEDLY VALID ({len(recs)} docs)")
        except BSONError as exc:
            entry["actual"] = {
                "ok": False, "code": exc.code, "reason": exc.reason,
                "offset": exc.offset,
            }
            entry["expected_code"] = exc.code
            print(f"  {rel}: {exc.code} offset={exc.offset} "
                  f"-- {exc.reason[:80]}")
        manifest["malformed"].append(entry)

    # ---- OP_MSG (2013) good + bad frames -----------------------------
    OPMSG.mkdir(parents=True, exist_ok=True)
    OPMSG_BAD.mkdir(parents=True, exist_ok=True)
    for rel, data in sorted(build_opmsg_good().items()):
        path = write_file(f"opmsg/{rel}", data)
        actual = opmsg_actual(path)
        if not actual.get("ok"):
            raise RuntimeError(
                f"good OP_MSG sample {rel} failed validation: "
                f"{actual.get('code')} @ {actual.get('offset')}: "
                f"{actual.get('reason')}")
        manifest["opmsg"]["good"].append({
            "file": f"opmsg/{rel}", "bytes": len(data), "actual": actual,
        })
        print(f"  opmsg/{rel}: {len(data)} bytes -> "
              f"{[f['command'] + ':' + str(f['write_ids'] or f['delete_ids']) for f in actual.get('frames', [])]}")

    for rel, data in sorted(build_opmsg_bad().items()):
        path = write_file(f"opmsg/malformed/{rel}", data)
        actual = opmsg_actual(path)
        entry = {"file": f"opmsg/malformed/{rel}", "bytes": len(data),
                 "actual": actual}
        manifest["opmsg"]["malformed"].append(entry)
        if actual.get("ok"):
            print(f"  opmsg/malformed/{rel}: UNEXPECTEDLY VALID")
        else:
            print(f"  opmsg/malformed/{rel}: {actual['code']} "
                  f"frame={actual['frame']} offset={actual['offset']} "
                  f"-- {actual['reason'][:70]}")

    manifest_path = SAMPLES / "MANIFEST.json"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8")
    print(f"wrote {manifest_path.relative_to(REPO_ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
