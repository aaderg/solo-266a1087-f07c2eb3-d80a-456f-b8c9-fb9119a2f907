"""MongoDB OP_MSG (opcode 2013) frame codec for the ``/opmsg`` endpoint.

The replay / replica-sync dialect implemented here is deliberately small
and strict (the task contract):

* A POST body is a **concatenation of OP_MSG frames** ("拼接帧"), walked
  back-to-back using each frame's ``messageLength``.
* ``flagBits`` may use only bit 0 (``checksumPresent``).  When it is set,
  the frame ends with a little-endian CRC-32C (Castagnoli) over **every
  preceding byte of the frame** -- the exact convention of the MongoDB
  wire protocol ("a checksum that covers all bytes in the message except
  for the checksum itself").
* Each frame has exactly one payload-type-0 section (the command document)
  and at least one non-empty payload-type-1 document sequence.
* ``insert`` paired with a sequence identified by ``documents`` archives
  the BSON documents with the same last-write-wins / ``_id`` overwrite
  semantics as ``POST /api/v1/bson``.
* ``delete`` paired with a sequence identified by ``deletes`` performs
  whole-document deletion.  Each descriptor resolves to one non-empty
  string ``_id`` either directly (``{"_id": "x"}``) or wrapped in a query
  (``{"q": {"_id": "x"}, "limit": 1}``); optional fields such as
  ``limit`` are tolerated.

The parser is streaming over a spool file: it never allocates according to
a declared frame/sequence/document length and never holds a whole request
body in memory.  Every rejection raises :class:`OpmsgError` carrying the
zero-based frame index and a body-absolute zero-based byte offset.
"""

from __future__ import annotations

import os
import struct
from dataclasses import dataclass, field
from typing import BinaryIO, Iterator

from .bson import (
    BSONError,
    T_BINARY,
    T_BOOLEAN,
    T_DOCUMENT,
    T_INT32,
    T_INT64,
    T_STRING,
    Reader,
    _decode_utf8,
    _read_cstring,
    encode_document,
    parse_document,
)

OPCODE_OP_MSG = 2013
HEADER_LEN = 16
FLAG_CHECKSUM_PRESENT = 0x00000001
#: Only the checksum bit (bit 0) is accepted by this endpoint's dialect.
ALLOWED_FLAGS_MASK = 0x00000001

PAYLOAD_TYPE_BODY = 0
PAYLOAD_TYPE_SEQUENCE = 1

SEQUENCE_DOCUMENTS = "documents"
SEQUENCE_DELETES = "deletes"

COMMAND_INSERT = "insert"
COMMAND_DELETE = "delete"
DEFAULT_COLLECTION = "archive"

# Error codes (stable contract).  Inner BSON violations reuse the shared
# codec codes (unsupported_type / bad_utf8 / ...).
ERR_EMPTY_OPMSG = "empty_opmsg_stream"
ERR_BAD_HEADER = "opmsg_bad_header"
ERR_BAD_OPCODE = "opmsg_bad_opcode"
ERR_BAD_FLAGS = "opmsg_bad_flags"
ERR_BAD_LENGTH = "opmsg_bad_length"
ERR_BAD_CHECKSUM = "opmsg_bad_checksum"
ERR_BAD_SECTION_TYPE = "opmsg_bad_section_type"
ERR_BAD_SEQUENCE = "opmsg_bad_sequence"
ERR_EMPTY_SEQUENCE = "opmsg_empty_sequence"
ERR_MISSING_COMMAND = "opmsg_missing_command_section"
ERR_MULTIPLE_COMMAND = "opmsg_multiple_command_sections"
ERR_SECTION_MISMATCH = "opmsg_section_mismatch"
ERR_UNSUPPORTED_COMMAND = "opmsg_unsupported_command"
ERR_BAD_DELETE_TARGET = "opmsg_bad_delete_target"
ERR_FRAME_TRAILING = "opmsg_length_mismatch"


class OpmsgError(BSONError):
    """An OP_MSG framing / dialect violation.

    ``frame`` is the zero-based index of the offending frame inside the
    concatenated request body; ``offset`` is a zero-based body-absolute
    byte offset (when the precise error position is known).
    """

    def __init__(self, reason: str, *, code: str = ERR_BAD_HEADER,
                 frame: int = 0, offset: int | None = None,
                 **extra: object) -> None:
        super().__init__(reason, offset=offset, code=code,
                         frame=frame, **extra)
        self.frame_index = frame


# ---------------------------------------------------------------------------
# CRC-32C (Castagnoli), standard-library only
# ---------------------------------------------------------------------------

def _build_crc32c_table() -> list[int]:
    table = [0] * 256
    poly = 0x82F63B78  # reflected CRC-32C polynomial
    for i in range(256):
        crc = i
        for _ in range(8):
            crc = (crc >> 1) ^ poly if (crc & 1) else (crc >> 1)
        table[i] = crc & 0xFFFFFFFF
    return table


CRC32C_TABLE = _build_crc32c_table()


class Crc32c:
    """Incremental CRC-32C register (init/final-xor match the ``crc32c``
    reference library and the MongoDB checksum convention)."""

    __slots__ = ("_crc",)

    def __init__(self) -> None:
        self._crc = 0xFFFFFFFF

    def update(self, data: bytes) -> "Crc32c":
        crc = self._crc
        table = CRC32C_TABLE
        for b in data:
            crc = table[(crc ^ b) & 0xFF] ^ (crc >> 8)
        self._crc = crc & 0xFFFFFFFF
        return self

    def digest(self) -> int:
        return self._crc ^ 0xFFFFFFFF


def crc32c(data: bytes) -> int:
    return Crc32c().update(data).digest()


def crc32c_hex(data: bytes) -> str:
    return f"{crc32c(data):08x}"


# ---------------------------------------------------------------------------
# Parsed model
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class OpmsgDoc:
    """One archived BSON document inside a ``documents`` sequence."""

    id: str
    offset: int  # body-absolute offset of the BSON document length prefix
    length: int


@dataclass
class OpmsgFrame:
    index: int
    start: int          # body-absolute frame start (MsgHeader)
    length: int         # messageLength (includes the 16-byte header)
    request_id: int
    response_to: int
    flags: int
    has_checksum: bool
    command: str
    collection: str
    writes: list[OpmsgDoc] = field(default_factory=list)
    delete_ids: list[str] = field(default_factory=list)

    @property
    def end(self) -> int:
        return self.start + self.length


# ---------------------------------------------------------------------------
# Minimal tolerant BSON walking for command / delete-descriptor documents
# (these are control structures, not archived payloads; structural bounds
# are still enforced so truncated/malformed inner bytes are rejected).
# ---------------------------------------------------------------------------

def _skip_value(doc: bytes, pos: int, end: int, t: int) -> int:
    """Return the offset just past the BSON value of type ``t`` at ``pos``."""
    if t in (T_BOOLEAN,):
        return pos + 1
    if t == T_INT32:
        return pos + 4
    if t in (T_INT64, 0x01, 0x09, 0x11):  # int64 / double / datetime / timestamp
        return pos + 8
    if t == 0x13:  # decimal128
        return pos + 16
    if t == 0x07:  # ObjectId
        return pos + 12
    if t in (0x0A, 0x06, 0x7F, 0xFF):  # null / undefined / minKey / maxKey
        return pos
    if t == T_STRING or t in (0x0D, 0x0E, 0x0C):
        # string / javascript / symbol / dbPointer (dbPointer has a 12-byte
        # ObjectId after its string, handled below).
        if pos + 4 > end:
            raise BSONError("truncated length-prefixed BSON value",
                            offset=pos, code="truncated")
        slen = struct.unpack_from("<i", doc, pos)[0]
        if slen < 1 or pos + 4 + slen > end:
            raise BSONError("invalid length-prefixed BSON value length",
                            offset=pos, code="bad_string_length")
        after = pos + 4 + slen
        if t == 0x0C:  # dbPointer: string + ObjectId
            after += 12
        return after
    if t == T_BINARY:
        if pos + 5 > end:
            raise BSONError("truncated binary header", offset=pos,
                            code="truncated")
        blen = struct.unpack_from("<i", doc, pos)[0]
        if blen < 0 or pos + 5 + blen > end:
            raise BSONError("invalid binary length", offset=pos,
                            code="bad_length")
        return pos + 5 + blen
    if t in (T_DOCUMENT, 0x04, 0x0F):  # document / array / JS with scope
        if pos + 4 > end:
            raise BSONError("truncated document length", offset=pos,
                            code="truncated")
        dlen = struct.unpack_from("<i", doc, pos)[0]
        if dlen < 5 or pos + dlen > end:
            raise BSONError("invalid embedded document length", offset=pos,
                            code="bad_document_length")
        return pos + dlen
    if t == 0x0B:  # regex: two CStrings
        nul = doc.index(0, pos, end)
        pos = nul + 1
        nul = doc.index(0, pos, end)
        return nul + 1
    raise BSONError(f"cannot skip BSON type 0x{t:02x} in control document",
                    offset=pos, code="unsupported_type", type_code=t)


def _top_level_elements(doc: bytes) -> Iterator[tuple[str, int, int, int]]:
    """Yield ``(key, type_code, value_start, value_end)`` for a BSON doc."""
    if len(doc) < 5:
        raise BSONError("control document shorter than 5 bytes", offset=0,
                        code="bad_document_length")
    dlen = struct.unpack_from("<i", doc, 0)[0]
    if dlen != len(doc) or dlen < 5:
        raise BSONError(
            f"control document length {dlen} does not match {len(doc)}",
            offset=0, code="bad_document_length")
    end = dlen
    pos = 4
    while pos < end:
        type_pos = pos
        t = doc[pos]
        pos += 1
        if t == 0x00:
            if pos != end:
                raise BSONError("bytes after control document terminator",
                                offset=end, code="length_mismatch")
            return
        try:
            nul = doc.index(0, pos, end)
        except ValueError as exc:
            raise BSONError("unterminated control-document key", offset=pos,
                            code="missing_terminator") from exc
        key = doc[pos:nul].decode("utf-8", errors="strict")
        pos = nul + 1
        value_start = pos
        value_end = _skip_value(doc, pos, end, t)
        yield key, t, value_start, value_end
        pos = value_end
    raise BSONError("missing control document terminator", offset=end - 1,
                    code="missing_terminator")


def _string_at(doc: bytes, value_start: int) -> str:
    slen = struct.unpack_from("<i", doc, value_start)[0]
    raw = doc[value_start + 4:value_start + 4 + slen - 1]
    return raw.decode("utf-8", errors="strict")


def _extract_command(doc: bytes, frame: int, offset: int) -> tuple[str, str]:
    """Return ``(command_name, collection)`` from the type-0 command doc."""
    found: list[tuple[str, str]] = []
    for key, t, vs, _ve in _top_level_elements(doc):
        if key in (COMMAND_INSERT, COMMAND_DELETE) and t == T_STRING:
            try:
                coll = _string_at(doc, vs)
            except (UnicodeDecodeError, struct.error) as exc:
                raise OpmsgError(
                    f"command {key!r} collection name is not valid UTF-8: {exc}",
                    code=ERR_BAD_HEADER, frame=frame, offset=vs) from exc
            found.append((key, coll))
    if not found:
        raise OpmsgError(
            "OP_MSG command section must contain an 'insert' or 'delete' "
            "string key", code=ERR_UNSUPPORTED_COMMAND, frame=frame,
            offset=offset)
    if len(found) > 1:
        raise OpmsgError(
            f"command document contains both insert and delete keys",
            code=ERR_SECTION_MISMATCH, frame=frame, offset=offset)
    return found[0]


def _extract_delete_id(desc: bytes, *, frame: int,
                       doc_offset: int) -> str:
    """Resolve the whole-document ``_id`` of one ``deletes`` descriptor."""
    top_id: str | None = None
    top_id_type: int | None = None
    q_doc: bytes | None = None
    for key, t, vs, ve in _top_level_elements(desc):
        if key == "_id":
            top_id_type = t
            if t == T_STRING:
                try:
                    top_id = _string_at(desc, vs)
                except UnicodeDecodeError as exc:
                    raise OpmsgError(
                        f"delete descriptor _id is not valid UTF-8: {exc}",
                        code=ERR_BAD_DELETE_TARGET, frame=frame,
                        offset=doc_offset) from exc
        elif key == "q" and t == T_DOCUMENT:
            q_doc = desc[vs:ve]

    if top_id_type is not None:
        if top_id is None:
            raise OpmsgError(
                "delete descriptor top-level _id must be a BSON string",
                code=ERR_BAD_DELETE_TARGET, frame=frame, offset=doc_offset)
        if top_id == "":
            raise OpmsgError(
                "delete descriptor _id must be a non-empty string",
                code=ERR_BAD_DELETE_TARGET, frame=frame, offset=doc_offset)
        return top_id

    if q_doc is not None:
        q_id: str | None = None
        q_id_type: int | None = None
        for qkey, qt, qvs, _qve in _top_level_elements(q_doc):
            if qkey == "_id":
                q_id_type = qt
                if qt == T_STRING:
                    q_id = _string_at(q_doc, qvs)
        if q_id_type != T_STRING or q_id is None or q_id == "":
            raise OpmsgError(
                "delete descriptor q._id must be a non-empty BSON string "
                "(other query predicates are not supported by this archive)",
                code=ERR_BAD_DELETE_TARGET, frame=frame, offset=doc_offset)
        return q_id

    raise OpmsgError(
        "delete descriptor must carry a non-empty string _id either at "
        "top level or inside q", code=ERR_BAD_DELETE_TARGET,
        frame=frame, offset=doc_offset)


# ---------------------------------------------------------------------------
# Streaming concatenated-frame parser (body lives in a spool file)
# ---------------------------------------------------------------------------

def _crc_file_range(path: str, start: int, end_exclusive: int) -> int:
    crc = Crc32c()
    with open(path, "rb") as fh:
        fh.seek(start)
        remaining = end_exclusive - start
        while remaining > 0:
            block = fh.read(min(65536, remaining))
            if not block:
                break
            crc.update(block)
            remaining -= len(block)
    return crc.digest()


def _read_trailer_u32(path: str, offset: int) -> int:
    with open(path, "rb") as fh:
        fh.seek(offset)
        raw = fh.read(4)
    if len(raw) != 4:
        raise OpmsgError("truncated CRC-32C trailer", code=ERR_BAD_CHECKSUM,
                         frame=0, offset=offset)
    return struct.unpack("<I", raw)[0]


def parse_opmsg_file(path: str, *, max_doc_bytes: int,
                    max_depth: int) -> list[OpmsgFrame]:
    """Parse and fully validate a concatenated OP_MSG spool file.

    Returns one :class:`OpmsgFrame` per wire frame.  Raises
    :class:`OpmsgError` (HTTP 400 carrier) on the first problem; the
    caller guarantees the store is untouched until parsing succeeds.
    """
    frames: list[OpmsgFrame] = []
    with open(path, "rb") as fh, open(path, "rb") as probe:
        body_size = os.fstat(fh.fileno()).st_size
        r = Reader(fh)
        frame_index = 0
        while r.pos < body_size:
            frame_start = r.pos
            header = r.read(HEADER_LEN)
            if len(header) < HEADER_LEN:
                raise OpmsgError(
                    f"truncated OP_MSG header at body offset {frame_start}: "
                    f"need 16 bytes, got {len(header)}",
                    code=ERR_BAD_HEADER, frame=frame_index,
                    offset=frame_start)
            length, request_id, response_to, opcode = struct.unpack(
                "<IIII", header)
            if opcode != OPCODE_OP_MSG:
                raise OpmsgError(
                    f"opCode must be {OPCODE_OP_MSG} (OP_MSG), got {opcode}",
                    code=ERR_BAD_OPCODE, frame=frame_index,
                    offset=frame_start + 12, opcode=opcode)
            if length < HEADER_LEN + 4:
                raise OpmsgError(
                    f"messageLength {length} is smaller than the 20-byte "
                    "header+flags prefix", code=ERR_BAD_LENGTH,
                    frame=frame_index, offset=frame_start,
                    declared_length=length)
            if length > body_size - frame_start:
                raise OpmsgError(
                    f"messageLength {length} at offset {frame_start} exceeds "
                    f"the {body_size - frame_start} bytes remaining in the "
                    "concatenated body", code=ERR_BAD_LENGTH,
                    frame=frame_index, offset=frame_start,
                    declared_length=length, body_remaining=body_size - frame_start)
            frame_end = frame_start + length

            flags_raw = r.read(4)
            if len(flags_raw) < 4:
                raise OpmsgError(
                    "truncated flagBits after the MsgHeader",
                    code=ERR_BAD_HEADER, frame=frame_index,
                    offset=frame_start + HEADER_LEN)
            flags = struct.unpack("<I", flags_raw)[0]
            if flags & ~ALLOWED_FLAGS_MASK:
                raise OpmsgError(
                    f"unsupported OP_MSG flag bits 0x{flags:08x}: this "
                    "endpoint accepts only checksumPresent (bit 0); "
                    "moreToCome/exhaust/unknown bits are not allowed",
                    code=ERR_BAD_FLAGS, frame=frame_index,
                    offset=frame_start + HEADER_LEN, flags=flags)
            has_checksum = bool(flags & FLAG_CHECKSUM_PRESENT)

            section_end = frame_end - (4 if has_checksum else 0)
            if section_end < r.pos:
                raise OpmsgError(
                    "checksum trailer leaves no room for sections",
                    code=ERR_BAD_LENGTH, frame=frame_index,
                    offset=frame_end - 4)

            if has_checksum:
                actual_crc = _crc_file_range(path, frame_start, frame_end - 4)
                expected_crc = _read_trailer_u32(path, frame_end - 4)
                if actual_crc != expected_crc:
                    raise OpmsgError(
                        f"CRC-32C mismatch in frame {frame_index}: computed "
                        f"0x{actual_crc:08x}, trailer 0x{expected_crc:08x}",
                        code=ERR_BAD_CHECKSUM, frame=frame_index,
                        offset=frame_end - 4,
                        crc_computed=f"{actual_crc:08x}",
                        crc_expected=f"{expected_crc:08x}")

            # ---- sections -------------------------------------------------
            command_doc: bytes | None = None
            command_doc_start = -1
            sequences: list[tuple[str, list[OpmsgDoc], int]] = []
            type0_count = 0

            while r.pos < section_end:
                type_pos = r.pos
                ptype_byte = r.read(1)
                if not ptype_byte:
                    raise OpmsgError(
                        "unexpected end while reading section payloadType",
                        code=ERR_BAD_SECTION_TYPE, frame=frame_index,
                        offset=type_pos)
                ptype = ptype_byte[0]

                if ptype == PAYLOAD_TYPE_BODY:
                    type0_count += 1
                    if type0_count > 1:
                        raise OpmsgError(
                            "OP_MSG frame must contain exactly one "
                            "payload-type-0 command section",
                            code=ERR_MULTIPLE_COMMAND, frame=frame_index,
                            offset=type_pos)
                    cmd_start = r.pos
                    try:
                        parse_document(
                            r, depth=0, max_doc_bytes=max_doc_bytes,
                            max_depth=max_depth, is_top=True)
                    except BSONError as exc:
                        raise _wrap_inner(exc, frame_index) from exc
                    cmd_len_pos = cmd_start
                    cmd_len = struct.unpack_from(
                        "<i", _peek_at(probe, cmd_start, 4), 0)[0]
                    command_doc_start = cmd_start
                    command_doc = _read_at(probe, cmd_start, cmd_len)
                    if r.pos != cmd_start + cmd_len:
                        raise OpmsgError(
                            "command document length does not match parsed "
                            "consumption", code=ERR_FRAME_TRAILING,
                            frame=frame_index, offset=r.pos)

                elif ptype == PAYLOAD_TYPE_SEQUENCE:
                    seq_size_pos = r.pos
                    size_raw = r.read(4)
                    if len(size_raw) < 4:
                        raise OpmsgError(
                            "truncated document-sequence size",
                            code=ERR_BAD_SEQUENCE, frame=frame_index,
                            offset=seq_size_pos)
                    seq_size = struct.unpack("<i", size_raw)[0]
                    # size includes the 4-byte size field itself.
                    if seq_size < 5:
                        raise OpmsgError(
                            f"document-sequence size {seq_size} too small "
                            "(must include the size prefix and identifier)",
                            code=ERR_BAD_SEQUENCE, frame=frame_index,
                            offset=seq_size_pos, sequence_size=seq_size)
                    seq_end = seq_size_pos + seq_size
                    if seq_end > section_end:
                        raise OpmsgError(
                            f"document-sequence size {seq_size} at offset "
                            f"{seq_size_pos} runs past the frame sections",
                            code=ERR_BAD_SEQUENCE, frame=frame_index,
                            offset=seq_size_pos, sequence_size=seq_size,
                            section_end=section_end)
                    try:
                        ident_raw = _read_cstring(
                            r, seq_end, context="sequence identifier")
                    except BSONError as exc:
                        raise _wrap_inner(exc, frame_index) from exc
                    try:
                        identifier = _decode_utf8(
                            ident_raw, r.pos - len(ident_raw) - 1,
                            "sequence identifier")
                    except BSONError as exc:
                        raise _wrap_inner(exc, frame_index) from exc

                    docs: list[OpmsgDoc] = []
                    while r.pos < seq_end:
                        doc_start = r.pos
                        try:
                            top_id = parse_document(
                                r, depth=0, max_doc_bytes=max_doc_bytes,
                                max_depth=max_depth, parent_end=seq_end,
                                is_top=True)
                        except BSONError as exc:
                            raise _wrap_inner(exc, frame_index) from exc
                        doc_len = struct.unpack_from(
                            "<i", _peek_at(probe, doc_start, 4), 0)[0]
                        if r.pos != doc_start + doc_len:
                            raise OpmsgError(
                                "sequence document length does not match "
                                "parsed consumption",
                                code=ERR_BAD_SEQUENCE, frame=frame_index,
                                offset=doc_start)
                        docs.append(OpmsgDoc(
                            id=top_id or "", offset=doc_start,
                            length=doc_len))
                    if r.pos != seq_end:
                        raise OpmsgError(
                            "document-sequence size does not match its "
                            "identifier and documents",
                            code=ERR_BAD_SEQUENCE, frame=frame_index,
                            offset=seq_end)
                    if not docs:
                        raise OpmsgError(
                            f"payload-type-1 sequence {identifier!r} is "
                            "empty: each /opmsg frame must carry at least "
                            "one document", code=ERR_EMPTY_SEQUENCE,
                            frame=frame_index, offset=seq_size_pos,
                            identifier=identifier)
                    sequences.append((identifier, docs, seq_size_pos))

                else:
                    raise OpmsgError(
                        f"unsupported OP_MSG section payloadType 0x{ptype:02x} "
                        "(only 0 body and 1 document sequence are accepted)",
                        code=ERR_BAD_SECTION_TYPE, frame=frame_index,
                        offset=type_pos, payload_type=ptype)

            if r.pos != section_end:
                raise OpmsgError(
                    f"section bytes end at {r.pos} but the frame declares "
                    f"sections through {section_end}",
                    code=ERR_FRAME_TRAILING, frame=frame_index,
                    offset=r.pos)

            if type0_count == 0 or command_doc is None:
                raise OpmsgError(
                    "frame has no payload-type-0 command section",
                    code=ERR_MISSING_COMMAND, frame=frame_index,
                    offset=frame_start)
            if not sequences:
                raise OpmsgError(
                    "frame must pair the command section with a non-empty "
                    "payload-type-1 document sequence",
                    code=ERR_MISSING_COMMAND, frame=frame_index,
                    offset=frame_start)

            command, collection = _extract_command(
                command_doc, frame_index, command_doc_start)

            frame = OpmsgFrame(
                index=frame_index, start=frame_start, length=length,
                request_id=request_id, response_to=response_to,
                flags=flags, has_checksum=has_checksum,
                command=command, collection=collection)

            if command == COMMAND_INSERT:
                for identifier, docs, seq_pos in sequences:
                    if identifier != SEQUENCE_DOCUMENTS:
                        raise OpmsgError(
                            f"insert command must be paired with a "
                            f"{SEQUENCE_DOCUMENTS!r} sequence, got "
                            f"{identifier!r} at offset {seq_pos}",
                            code=ERR_SECTION_MISMATCH, frame=frame_index,
                            offset=seq_pos, identifier=identifier,
                            expected=SEQUENCE_DOCUMENTS)
                    for doc in docs:
                        if not doc.id:
                            raise OpmsgError(
                                "insert document is missing a top-level "
                                "non-empty string _id",
                                code="missing_id", frame=frame_index,
                                offset=doc.offset)
                        frame.writes.append(doc)
            elif command == COMMAND_DELETE:
                for identifier, docs, seq_pos in sequences:
                    if identifier != SEQUENCE_DELETES:
                        raise OpmsgError(
                            f"delete command must be paired with a "
                            f"{SEQUENCE_DELETES!r} sequence, got "
                            f"{identifier!r} at offset {seq_pos}",
                            code=ERR_SECTION_MISMATCH, frame=frame_index,
                            offset=seq_pos, identifier=identifier,
                            expected=SEQUENCE_DELETES)
                    for doc in docs:
                        desc = _read_at(probe, doc.offset, doc.length)
                        target = _extract_delete_id(
                            desc, frame=frame_index, doc_offset=doc.offset)
                        frame.delete_ids.append(target)
            else:  # pragma: no cover - _extract_command already restricts
                raise OpmsgError(
                    f"unsupported OP_MSG command {command!r}; only insert "
                    "and delete are accepted",
                    code=ERR_UNSUPPORTED_COMMAND, frame=frame_index,
                    offset=command_doc_start, command=command)

            frames.append(frame)

            # Consume the optional CRC trailer through the main reader so
            # the next frame header starts at the right position.
            if has_checksum:
                trailer = r.read(4)
                if len(trailer) != 4:
                    raise OpmsgError("truncated CRC trailer while advancing",
                                     code=ERR_BAD_CHECKSUM,
                                     frame=frame_index, offset=frame_end - 4)
            if r.pos != frame_end:
                raise OpmsgError(
                    f"frame {frame_index} consumed to offset {r.pos} but "
                    f"messageLength ends at {frame_end}",
                    code=ERR_BAD_LENGTH, frame=frame_index, offset=r.pos)
            frame_index += 1

    if not frames:
        raise OpmsgError(
            "empty OP_MSG stream: expected at least one 2013 frame",
            code=ERR_EMPTY_OPMSG, frame=0, offset=0)
    return frames


def _wrap_inner(exc: BSONError, frame: int) -> OpmsgError:
    return OpmsgError(
        exc.reason, code=exc.code, frame=frame, offset=exc.offset,
        **{k: v for k, v in exc.extra.items()})


def _read_at(fh: BinaryIO, offset: int, length: int) -> bytes:
    fh.seek(offset)
    data = fh.read(length)
    if len(data) != length:
        raise OpmsgError(
            f"could not read {length} bytes at offset {offset}",
            code="truncated", frame=0, offset=offset)
    return data


def _peek_at(fh: BinaryIO, offset: int, length: int) -> bytes:
    return _read_at(fh, offset, length)


# ---------------------------------------------------------------------------
# Frame builders (samples and GET export)
# ---------------------------------------------------------------------------

def build_command_doc(command: str,
                      collection: str = DEFAULT_COLLECTION) -> bytes:
    return encode_document([(command, collection)])


def build_sequence(identifier: str, documents: list[bytes]) -> bytes:
    ident = identifier.encode("utf-8") + b"\x00"
    body = ident + b"".join(documents)
    seq_size = 4 + len(body)  # includes the 4-byte size prefix
    return struct.pack("<i", seq_size) + body


def frame_wire_length(command: str, sequence_id: str,
                      document_lengths: list[int], *,
                      checksum: bool = True,
                      collection: str = DEFAULT_COLLECTION) -> int:
    cmd_len = len(build_command_doc(command, collection))
    ident_len = len(sequence_id.encode("utf-8")) + 1
    seq_size = 4 + ident_len + sum(document_lengths)
    return (HEADER_LEN + 4
            + (1 + cmd_len)          # payloadType 0 + command doc
            + (1 + seq_size)         # payloadType 1 + sequence
            + (4 if checksum else 0))


def build_opmsg_frame(command: str, sequence_id: str,
                      documents: list[bytes], *,
                      request_id: int = 1, response_to: int = 0,
                      checksum: bool = True,
                      collection: str = DEFAULT_COLLECTION) -> bytes:
    """Build one complete OP_MSG frame (used by the sample generator)."""
    cmd = build_command_doc(command, collection)
    seq = build_sequence(sequence_id, documents)
    flags = FLAG_CHECKSUM_PRESENT if checksum else 0
    sections = b"\x00" + cmd + b"\x01" + seq
    length = HEADER_LEN + 4 + len(sections) + (4 if checksum else 0)
    frame = bytearray()
    frame += struct.pack("<IIII", length, request_id & 0xFFFFFFFF,
                         response_to & 0xFFFFFFFF, OPCODE_OP_MSG)
    frame += struct.pack("<I", flags)
    frame += sections
    if checksum:
        frame += struct.pack("<I", crc32c(bytes(frame)))
    return bytes(frame)


class FrameEmitter:
    """Streaming frame builder that pushes bytes to ``sink``.

    Document bytes are fed incrementally via :meth:`emit_raw` (typically
    straight from :meth:`Store.stream_loc`), so exporting a huge repository
    never materializes the frame or the documents in memory.
    """

    def __init__(self, sink, *, command: str, sequence_id: str,
                 document_lengths: list[int], request_id: int = 1,
                 checksum: bool = True,
                 collection: str = DEFAULT_COLLECTION) -> None:
        self._sink = sink
        self._crc = Crc32c()
        self.checksum = checksum
        self.length = frame_wire_length(
            command, sequence_id, document_lengths, checksum=checksum,
            collection=collection)
        cmd = build_command_doc(command, collection)
        ident = sequence_id.encode("utf-8") + b"\x00"
        seq_size = 4 + len(ident) + sum(document_lengths)
        self._emit(struct.pack(
            "<IIII", self.length, request_id & 0xFFFFFFFF, 0,
            OPCODE_OP_MSG))
        self._emit(struct.pack(
            "<I", FLAG_CHECKSUM_PRESENT if checksum else 0))
        self._emit(b"\x00" + cmd)
        self._emit(b"\x01" + struct.pack("<i", seq_size) + ident)

    def _emit(self, data: bytes) -> None:
        self._crc.update(data)
        self._sink(data)

    def emit_raw(self, data: bytes) -> None:
        """Feed one chunk of a sequence document's raw BSON bytes."""
        self._emit(data)

    def finish(self) -> None:
        if self.checksum:
            # The checksum itself is excluded from the CRC region.
            self._sink(struct.pack("<I", self._crc.digest()))


def delete_descriptor(doc_id: str) -> bytes:
    """Canonical ``deletes`` sequence entry: ``{"_id": "<id>"}``."""
    return encode_document([("_id", doc_id)])


__all__ = [
    "OPCODE_OP_MSG", "HEADER_LEN", "FLAG_CHECKSUM_PRESENT",
    "PAYLOAD_TYPE_BODY", "PAYLOAD_TYPE_SEQUENCE",
    "SEQUENCE_DOCUMENTS", "SEQUENCE_DELETES",
    "COMMAND_INSERT", "COMMAND_DELETE", "DEFAULT_COLLECTION",
    "OpmsgError", "OpmsgDoc", "OpmsgFrame", "Crc32c", "crc32c",
    "parse_opmsg_file", "build_opmsg_frame", "build_sequence",
    "build_command_doc", "frame_wire_length", "FrameEmitter",
    "delete_descriptor",
]
