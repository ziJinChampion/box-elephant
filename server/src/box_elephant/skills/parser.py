import hashlib
import io
import json
import re
import zipfile
import zlib
from dataclasses import dataclass
from typing import Any

import yaml

from box_elephant.errors import Invalid, TooLarge, json_has_nul

MAX_ZIP_BYTES = 5 * 1024 * 1024
MAX_UNPACKED_BYTES = 5 * 1024 * 1024
MAX_ENTRIES = 200
_CHUNK = 64 * 1024
_NAME = re.compile(r"[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?")
_NOT_A_ZIP = "not a valid zip file"
_ZIP_ERRORS = (
    zipfile.BadZipFile,
    zlib.error,
    EOFError,
    NotImplementedError,  # unsupported compression method
    RuntimeError,  # encrypted entry
    OSError,
    ValueError,
)


@dataclass(frozen=True)
class ParsedSkill:
    name: str
    description: str
    instructions: str  # SKILL.md without its frontmatter
    frontmatter: dict[str, Any]
    files: dict[str, bytes]  # normalised relative path -> content, includes SKILL.md
    content_hash: str
    size_bytes: int


def _check_path(raw: str) -> None:
    if (
        not raw
        or "\\" in raw
        or "\0" in raw
        or raw.startswith("/")
        or any(seg in ("", ".", "..") for seg in raw.split("/"))
    ):
        raise Invalid(f"invalid path: {raw}")


def _unpack(zf: zipfile.ZipFile) -> dict[str, bytes]:
    infos = zf.infolist()
    if len(infos) > MAX_ENTRIES:
        raise Invalid("too many files")
    files: dict[str, bytes] = {}
    total = 0
    for info in infos:
        # ZipInfo.filename is cut at a NUL byte; orig_filename is what the archive holds.
        raw = info.orig_filename
        if (info.external_attr >> 16) & 0o170000 == 0o120000:
            raise Invalid(f"invalid path: {raw}")
        if raw.endswith("/"):
            _check_path(raw.rstrip("/"))
            continue
        _check_path(raw)
        # bzip2/lzma readers do not bound their output per read(), so a bomb would expand
        # by gigabytes before the byte count could stop it.
        if info.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
            raise Invalid(_NOT_A_ZIP)
        if raw in files:
            raise Invalid(f"invalid path: {raw}")
        # Count real decompressed bytes; the size declared in the header is not trusted.
        buf = bytearray()
        with zf.open(info) as f:
            while chunk := f.read(_CHUNK):
                total += len(chunk)
                if total > MAX_UNPACKED_BYTES:
                    raise TooLarge("skill is too large")
                buf += chunk
        files[raw] = bytes(buf)
    tops = {p.split("/", 1)[0] for p in files}
    if len(tops) == 1 and all("/" in p for p in files):
        files = {p.split("/", 1)[1]: c for p, c in files.items()}
    return files


def _split_frontmatter(text: str) -> tuple[dict[str, Any], str]:
    lines = text.split("\n")
    if lines[0].rstrip("\r") != "---":
        raise Invalid("invalid frontmatter")
    end = next((i for i, ln in enumerate(lines[1:], 1) if ln.rstrip("\r") == "---"), None)
    if end is None:
        raise Invalid("invalid frontmatter")
    raw = "\n".join(lines[1:end])
    try:
        # Aliases allow exponential expansion from a tiny document; frontmatter needs none.
        if any(isinstance(e, yaml.AliasEvent) for e in yaml.parse(raw)):
            raise Invalid("invalid frontmatter")
        # Make it storable as JSONB: dates become strings, NaN/Infinity are rejected.
        dumped = json.dumps(yaml.safe_load(raw), default=str, allow_nan=False)
        data = json.loads(dumped)
    except (yaml.YAMLError, TypeError, ValueError, RecursionError):
        raise Invalid("invalid frontmatter") from None
    if json_has_nul(dumped):  # e.g. a "\0" YAML escape; Postgres JSONB rejects \u0000
        raise Invalid("invalid frontmatter")
    if not isinstance(data, dict):
        raise Invalid("invalid frontmatter")
    return data, "\n".join(lines[end + 1 :])


def _content_hash(files: dict[str, bytes]) -> str:
    h = hashlib.sha256()
    for path in sorted(files):
        h.update(f"{path}\0{hashlib.sha256(files[path]).hexdigest()}\n".encode())
    return h.hexdigest()


def parse_skill_zip(data: bytes) -> ParsedSkill:
    if len(data) > MAX_ZIP_BYTES:
        raise TooLarge("skill is too large")
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            files = _unpack(zf)
    except _ZIP_ERRORS:
        raise Invalid(_NOT_A_ZIP) from None
    if "SKILL.md" not in files:
        raise Invalid("SKILL.md not found")
    try:
        text = files["SKILL.md"].decode("utf-8")
    except UnicodeDecodeError:
        raise Invalid("SKILL.md is not valid UTF-8") from None
    if "\x00" in text:  # Postgres TEXT cannot hold NUL
        raise Invalid("invalid SKILL.md")
    frontmatter, instructions = _split_frontmatter(text)
    name = frontmatter.get("name")
    if not isinstance(name, str) or not _NAME.fullmatch(name):
        raise Invalid("invalid skill name")
    description = frontmatter.get("description")
    if not isinstance(description, str) or not 1 <= len(description) <= 1024:
        raise Invalid("invalid skill description")
    return ParsedSkill(
        name=name,
        description=description,
        instructions=instructions,
        frontmatter=frontmatter,
        files=files,
        content_hash=_content_hash(files),
        size_bytes=sum(len(c) for c in files.values()),
    )
