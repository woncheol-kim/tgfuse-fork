#!/usr/bin/env python3
"""cpjson.py — mountless tgfuse-style uploader (standalone, single file).

Copies a directory tree into a Telegram channel without any FUSE mount,
writing the same `tgfuse:v1:` caption metadata tgfuse-fork uses, so a
later tgfuse mount of the channel sees the uploaded structure as-is.

The file list and directory structure come from an rclone `lsjson -R`
JSON file (e.g. the TIMF_<year>.json files generated earlier).  File
contents are fetched from SOURCE, which may be an rclone remote path
("TIMFBK2:/Archive/2017") or a local directory ("/srv/archive/2017").

Behaviour
---------
* Before uploading, the channel is scanned (bot-mode message-ID chunks)
  and existing directory markers / files are indexed.  A file whose
  name+size already exists under the same directory is skipped.
  The scan result is cached in STATE_FILE with a message-ID watermark,
  so reruns only fetch newer messages (--rescan forces a full scan).
* Directory structure follows the markers already in the channel.
  On any mismatch (missing marker, marker with unexpected parent/name,
  same path under a different directory id, orphan directory) the run
  pauses and asks what to do: create/repair, use existing, skip the
  subtree, or quit.
* While a file is transferring, pressing `s` pauses and asks whether
  to skip the current file manually, skip its whole subdirectory,
  continue it, or quit.
* Progress is shown in real time on two lines (upload above, download
  below): current file and part, download/upload percentage, speed
  and ETA.
* Files larger than 2000 MiB are split into 1,992,294,400-byte parts
  named `filename.ext.part.001`, `.part.002`, ...  The whole file is
  downloaded first and the split decision uses its actual size.
  Zero-byte files are skipped (Telegram cannot store them).
* Nothing is ever deleted from the channel.  Interrupting and
  rerunning resumes from STATE_FILE + the channel scan.

Requirements
------------
* Python 3.11+, pyrofork:  pip install pyrofork   (or: uv run --with pyrofork)
* rclone on PATH if SOURCE is an rclone remote.
* Environment: TG_ID, TG_HASH, TG_TOKEN (bot must be a channel admin).
  HTTPS_PROXY is honoured for the MTProto connection if set.

Configuration lives in cpjson.conf (KEY = value lines; see
load_config for the search order).  The variables below are the
defaults for keys the conf file omits.  Then run:  ./cpjson.py
Use --dry-run to print the plan from the JSON without touching Telegram.
"""
from __future__ import annotations

import argparse
import ast
import asyncio
import base64
import contextlib
import hashlib
import json
import math
import os
import queue as queue_module
import re
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
from pathlib import Path

# --------------------------------------------------------------------------
# Configuration: edit these variables.
# --------------------------------------------------------------------------
LISTING_JSON = "TIMF_2017.json"          # rclone lsjson -R output file
LISTING_PREFIX = ""                      # if the JSON was made from a parent
                                         # of SOURCE, set the subdir to copy,
                                         # e.g. "video" for lsjson of /dn
                                         # with SOURCE=...:/dn/video
SOURCE = "TIMFBK2:/Archive/2017"         # rclone remote path or local dir
TARGET_DIR = "2017"                      # destination folder in channel root
CHAT_ID = -1005869529300                 # Telegram channel id (TIMF)
STATE_FILE = "cpjson_2017.state.json"  # resume state + channel scan cache
STAGING_DIR = "cpjson_staging"         # whole-file downloads land here
SPLIT_TMP_DIR = ""                     # split-part temp files; "" = STAGING_DIR,
                                       # e.g. "/tmp" if that is tmpfs
SESSION_DIR = "cpjson_session"         # Pyrogram bot session
RCLONE = "rclone"
INTERVAL = 3.0                           # min seconds between TG messages
PREFETCH = 2                             # files downloaded ahead of upload
STAGING_BUDGET_GB = 130.0                # pause downloads beyond this
RETRIES = 3
RETRY_WAIT = 10.0
UPLOAD_WORKERS = 4                       # parallel MTProto upload parts
MIN_FILE_SIZE_BYTES = 0                  # e.g. 20971521 for >20MiB only
MAX_FILE_SIZE_BYTES = 0                  # e.g. 20971520 for <=20MiB only
DEFER_IMAGES = False                     # skip image files for now

CONFIG_KEYS = (
    "LISTING_JSON", "LISTING_PREFIX", "SOURCE", "TARGET_DIR", "CHAT_ID",
    "STATE_FILE", "STAGING_DIR", "SPLIT_TMP_DIR", "SESSION_DIR", "RCLONE",
    "INTERVAL",
    "PREFETCH", "STAGING_BUDGET_GB", "RETRIES", "RETRY_WAIT",
    "UPLOAD_WORKERS", "MIN_FILE_SIZE_BYTES", "MAX_FILE_SIZE_BYTES",
    "DEFER_IMAGES", "PART_BYTES", "SPLIT_THRESHOLD_BYTES",
)


def _strip_config_comment(value: str) -> str:
    """Drop a trailing # comment, but keep # inside quotes (paths)."""
    quote = None
    escaped = False
    for i, ch in enumerate(value):
        if escaped:
            escaped = False
        elif ch == "\\" and quote:
            escaped = True
        elif quote:
            if ch == quote:
                quote = None
        elif ch in ("'", '"'):
            quote = ch
        elif ch == "#" and (i == 0 or value[i - 1].isspace()):
            return value[:i].strip()
    return value.strip()


def _parse_config_value(key: str, raw: str):
    """Parse one conf value leniently: Python literals, true/false,
    unquoted strings for string keys, and numeric strings for numeric
    keys (CHAT_ID = "-100..." works).  Coerced to the default's type
    so a wrong type fails here with the line, not mid-transfer."""
    default = globals()[key]
    text = _strip_config_comment(raw)
    lowered = text.lower()
    if lowered in ("true", "false"):
        parsed = lowered == "true"
    elif lowered in ("none", "null"):
        parsed = None
    else:
        try:
            parsed = ast.literal_eval(text)
        except (ValueError, SyntaxError):
            if isinstance(default, str):
                parsed = text          # unquoted string, e.g. a path
            else:
                raise
    if isinstance(default, bool):
        if isinstance(parsed, str) and parsed.lower() in (
                "true", "false", "yes", "no", "1", "0"):
            return parsed.lower() in ("true", "yes", "1")
        if isinstance(parsed, (bool, int)):
            return bool(parsed)
    elif isinstance(default, int):
        if isinstance(parsed, str):
            parsed = int(parsed.replace("_", "").replace(",", ""), 10)
        if isinstance(parsed, float) and parsed.is_integer():
            parsed = int(parsed)
        if isinstance(parsed, int) and not isinstance(parsed, bool):
            return parsed
    elif isinstance(default, float):
        if isinstance(parsed, (int, float)) \
                and not isinstance(parsed, bool):
            return float(parsed)
        if isinstance(parsed, str):
            return float(parsed.replace("_", ""))
    elif isinstance(default, str):
        if isinstance(parsed, str):
            return parsed
        if isinstance(parsed, (int, float)):
            return str(parsed)
    raise ValueError(f"expected {type(default).__name__}, got {text!r}")


def _validate_config(path) -> None:
    def bad(msg):
        raise RuntimeError(f"{path}: {msg}")
    if not TARGET_DIR or "/" in TARGET_DIR or "\\" in TARGET_DIR \
            or TARGET_DIR in (".", ".."):
        bad(f"TARGET_DIR must be a single folder name, got {TARGET_DIR!r}")
    if ".." in LISTING_PREFIX.strip("/").split("/"):
        bad(f"LISTING_PREFIX must not contain '..': {LISTING_PREFIX!r}")
    if CHAT_ID >= -1_000_000_000_000:
        bad(f"CHAT_ID must be a channel id like -1005869529300, "
            f"got {CHAT_ID}")
    for key in ("PREFETCH", "RETRIES", "UPLOAD_WORKERS"):
        if globals()[key] < 1:
            bad(f"{key} must be >= 1, got {globals()[key]}")
    if INTERVAL < 0 or RETRY_WAIT < 0 or STAGING_BUDGET_GB < 0:
        bad("INTERVAL, RETRY_WAIT and STAGING_BUDGET_GB must be >= 0")
    if MIN_FILE_SIZE_BYTES < 0 or MAX_FILE_SIZE_BYTES < 0 or (
            MIN_FILE_SIZE_BYTES and MAX_FILE_SIZE_BYTES
            and MIN_FILE_SIZE_BYTES > MAX_FILE_SIZE_BYTES):
        bad("MIN_FILE_SIZE_BYTES / MAX_FILE_SIZE_BYTES are inconsistent")
    limit = 2000 * 1024 * 1024
    if not 0 < PART_BYTES <= limit:
        bad(f"PART_BYTES must be within 1..{limit}, got {PART_BYTES}")
    if not 0 < SPLIT_THRESHOLD_BYTES <= limit:
        bad(f"SPLIT_THRESHOLD_BYTES must be within 1..{limit}, "
            f"got {SPLIT_THRESHOLD_BYTES}")


def load_config(explicit: str | None) -> str | None:
    """Override the defaults above from cpjson.conf (KEY = value
    lines).  Search order: --config, $CPJSON_CONF, ./cpjson.conf,
    cpjson.conf next to this script.  Unknown keys warn and are
    ignored; known keys are type-checked."""
    candidates = []
    if explicit:
        candidates.append(Path(explicit))
    elif os.environ.get("CPJSON_CONF"):
        candidates.append(Path(os.environ["CPJSON_CONF"]))
    else:
        candidates.append(Path.cwd() / "cpjson.conf")
        candidates.append(Path(__file__).resolve().parent / "cpjson.conf")
    for path in candidates:
        if not path.is_file():
            if explicit or os.environ.get("CPJSON_CONF"):
                raise RuntimeError(f"config file not found: {path}")
            continue
        for lineno, line in enumerate(
                path.read_text(encoding="utf-8-sig").splitlines(), 1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            key, sep, value = line.partition("=")
            key = key.strip()
            if not sep:
                raise RuntimeError(
                    f"{path}:{lineno}: expected KEY = value, "
                    f"got: {line!r}")
            if key not in CONFIG_KEYS:
                print(f"warning: {path}:{lineno}: ignoring unknown "
                      f"key {key!r}", file=sys.stderr)
                continue
            try:
                globals()[key] = _parse_config_value(key, value)
            except (ValueError, SyntaxError) as exc:
                raise RuntimeError(
                    f"{path}:{lineno}: bad value for {key}: {exc}")
        _validate_config(path)
        return str(path)
    return None


PART_BYTES = 1_992_294_400               # 1900 MiB
SPLIT_THRESHOLD_BYTES = 2000 * 1024 * 1024
ROOT_DIRECTORY_ID = "root"
DIRECTORY_MARKER_NAME = ".tgfuse-directory"
CAPTION_PREFIX = "tgfuse:v1:"

# --------------------------------------------------------------------------
# tgfuse caption metadata (compatible with tgfuse-fork tgfuse/funcs/media.py)
# --------------------------------------------------------------------------

def _encode_name(name: bytes) -> str:
    return base64.urlsafe_b64encode(name).decode("ascii").rstrip("=")


def _decode_name(value) -> bytes | None:
    if not isinstance(value, str):
        return None
    try:
        name = base64.b64decode(value + "=" * (-len(value) % 4),
                                 altchars=b"-_", validate=True)
    except (ValueError, TypeError):
        return None
    if not name or len(name) > 255 or b"/" in name or b"\0" in name:
        return None
    return name


def _valid_directory_id(value) -> bool:
    return value == ROOT_DIRECTORY_ID or (
        isinstance(value, str) and len(value) == 32
        and all(c in "0123456789abcdef" for c in value))


def build_file_caption(parent_id: str) -> str:
    return CAPTION_PREFIX + json.dumps(
        {"type": "file", "parent": parent_id},
        separators=(",", ":"), sort_keys=True)


def build_directory_caption(directory_id: str, parent_id: str,
                            name: bytes) -> str:
    return CAPTION_PREFIX + json.dumps(
        {"id": directory_id, "name": _encode_name(name),
         "parent": parent_id, "type": "directory"},
        separators=(",", ":"), sort_keys=True)


def parse_caption(caption) -> dict | None:
    if not isinstance(caption, str) or not caption.startswith(CAPTION_PREFIX):
        return None
    try:
        value = json.loads(caption[len(CAPTION_PREFIX):])
    except (json.JSONDecodeError, TypeError):
        return None
    if not isinstance(value, dict) or not _valid_directory_id(value.get("parent")):
        return None
    if value.get("type") == "file":
        return {"kind": "file", "parent_id": value["parent"]}
    if value.get("type") != "directory" or value.get("id") == ROOT_DIRECTORY_ID:
        return None
    if not _valid_directory_id(value.get("id")):
        return None
    name = _decode_name(value.get("name"))
    if name is None:
        return None
    return {"kind": "directory", "directory_id": value["id"],
            "parent_id": value["parent"], "name": name}


def directory_id(target: str, rel: str) -> str:
    """Deterministic directory id: md5 of the full destination path."""
    key = target if not rel else f"{target}/{rel}"
    return hashlib.md5(key.encode("utf-8")).hexdigest()

# --------------------------------------------------------------------------
# Listing / names / parts
# --------------------------------------------------------------------------

def load_listing(path: str,
                 prefix: str = "") -> tuple[list[str], list[tuple[str, int]]]:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    items = raw["items"] if isinstance(raw, dict) else raw
    prefix = prefix.strip("/")
    dirs: set[str] = set()
    files: list[tuple[str, int]] = []
    for it in items:
        rel = it.get("Path") or it.get("Name")
        if not rel or rel.startswith("/") or ".." in rel.split("/") \
                or "" in rel.split("/"):
            continue
        if prefix:
            if rel == prefix:
                continue               # the prefix dir itself = SOURCE root
            if not rel.startswith(prefix + "/"):
                continue               # outside the subtree to copy
            rel = rel[len(prefix) + 1:]
        if it.get("IsDir"):
            dirs.add(rel)
        else:
            size = int(it.get("Size", -1))
            if size < 0:
                print(f"- {rel}: size unknown, skipped", file=sys.stderr)
                continue
            files.append((rel, size))
            parent = os.path.dirname(rel)
            while parent:
                dirs.add(parent)
                parent = os.path.dirname(parent)
    return (sorted(dirs, key=lambda p: (p.count("/"), p)),
            sorted(files))


def part_ranges(size: int) -> list[tuple[int, int, int]]:
    if size <= SPLIT_THRESHOLD_BYTES:
        return [(1, 0, size)]
    count = -(-size // PART_BYTES)
    return [(i + 1, i * PART_BYTES, min(PART_BYTES, size - i * PART_BYTES))
            for i in range(count)]


def legacy_part_set(existing, base: str, size: int):
    """Recognise a file uploaded by the older unconditional splitter
    (e.g. 1800 MiB chunks named ``name.part001`` with no dot), which
    the normal whole-file / .part.001 checks miss, causing duplicate
    uploads.  ``existing`` is a name->size dict or a list of
    (name, size) pairs (the list form keeps same-name duplicates).
    Returns (status, part_size):
      ("complete", P)  contiguous parts summing to size -> skip file
      ("partial", P)   contiguous prefix; resume with same P/naming
      ("broken", None) parts exist but gaps/non-uniform -> ask user
      (None, None)     no legacy parts
    """
    parts = {}
    pattern = re.compile(re.escape(base) + r"\.part(\d{3})$")
    # Telegram/tgfuse may have normalised punctuation in the stored
    # name; compare normalised forms too ("name.mp4.part001" ->
    # "name_mp4_part001").
    norm_pattern = re.compile(
        re.escape(norm_name(base)) + r"_part(\d{3})$")
    # Telegram also truncates long document names, so a long base may
    # be stored as a truncated stem + ".part001" (or the normalised
    # "_part001").  Accept a long stem that is a prefix of the base;
    # the contiguous/sum checks below still decide skip vs ask.
    trunc_pattern = re.compile(r"^(.*)\.part(\d{3})$")
    trunc_norm_pattern = re.compile(r"^(.*)_part(\d{3})$")
    norm_base = norm_name(base)
    items = existing.items() if isinstance(existing, dict) else existing
    for name, sz in items:
        m = pattern.match(name) or norm_pattern.match(norm_name(name))
        index = int(m.group(1)) if m else None
        if index is None:
            tm = trunc_pattern.match(name)
            stem = norm_name(tm.group(1)) if tm else None
            if tm and len(stem) >= 32 and norm_base.startswith(stem):
                index = int(tm.group(2))
            else:
                tm = trunc_norm_pattern.match(norm_name(name))
                if tm and len(tm.group(1)) >= 32 \
                        and norm_base.startswith(tm.group(1)):
                    index = int(tm.group(2))
        if index is not None:
            if index in parts and parts[index] != sz:
                return "broken", None
            parts[index] = sz
    if not parts:
        return None, None
    indices = sorted(parts)
    if indices != list(range(1, len(indices) + 1)):
        return "broken", None
    total = sum(parts.values())
    if total == size:
        return "complete", parts[1]
    if total > size:
        return "broken", None
    part_size = parts[1]
    # every present part except possibly... all present parts must be
    # full-size chunks, since more of the file remains
    if any(parts[i] != part_size for i in indices):
        return "broken", None
    return "partial", part_size


def legacy_ranges(size: int, part_size: int):
    ranges, offset, index = [], 0, 1
    while offset < size:
        count = min(part_size, size - offset)
        ranges.append((index, offset, count))
        offset += count
        index += 1
    return ranges


def upload_names(name: str, size: int) -> list[str]:
    if size <= SPLIT_THRESHOLD_BYTES:
        return [name]
    return [f"{name}.part.{i:03d}" for i, _, _ in part_ranges(size)]


def norm_name(name: str) -> str:
    return re.sub(r"[\W_]+", "_",
                  unicodedata.normalize("NFC", name).casefold()).strip("_")


def _alnum(text: str) -> str:
    """Letters/digits only, case-folded: spaces and punctuation dropped."""
    return "".join(ch for ch in unicodedata.normalize("NFC", text).casefold()
                   if ch.isalnum())


def name_matches(actual: str, wanted: str,
                 strong_only: bool = False) -> bool:
    """True if a channel file name corresponds to the wanted name.

    Telegram rewrites document names (spaces/punctuation become
    underscores, some characters drop) and truncates long ones
    (observed at ~69 chars, keeping the extension).  So names match
    when the extension is the same and the alphanumeric-only stems are
    equal, one is a long prefix of the other (truncation), or they are
    broadly similar.  Callers always compare size (and parent) as
    well, so a similar name alone cannot skip a file.

    ``strong_only`` drops the broad-similarity step, keeping only the
    equal/prefix forms.  It is for checks that do not also compare
    size (the planning-stage size-mismatch prompt): there, similarity
    alone would match sibling files such as ``Track 01``/``Track 02``
    and prompt on every one of them.  The similarity step also
    requires the same digit sequences, so numbered siblings never
    match each other even at the same size; a truncated name still
    matches through the prefix step above.
    """
    if norm_name(actual) == norm_name(wanted):
        return True
    actual_stem, actual_ext = os.path.splitext(actual)
    wanted_stem, wanted_ext = os.path.splitext(wanted)
    if _alnum(actual_ext) != _alnum(wanted_ext):
        return False
    actual_stem, wanted_stem = _alnum(actual_stem), _alnum(wanted_stem)
    if not actual_stem or not wanted_stem:
        return False
    if actual_stem == wanted_stem:
        return True
    shorter, longer = sorted((actual_stem, wanted_stem), key=len)
    if len(shorter) >= 20 and longer.startswith(shorter):
        return True
    if strong_only:
        return False
    if re.findall(r"\d+", actual_stem) != re.findall(r"\d+", wanted_stem):
        return False
    import difflib
    return difflib.SequenceMatcher(
        None, actual_stem, wanted_stem).ratio() >= 0.8


def fit_name(name: str, max_bytes: int = 230) -> str:
    b = name.encode("utf-8")
    if len(b) > max_bytes:
        stem, ext = os.path.splitext(name)
        ext_b = ext.encode("utf-8")[:16].decode(
            "utf-8", "ignore").encode()
        tag = b"_" + hashlib.sha1(b).hexdigest()[:8].encode()
        room = max_bytes - len(ext_b) - len(tag)
        b = stem.encode("utf-8")[:room].decode("utf-8", "ignore").encode() \
            + tag + ext_b
    if b.startswith(b".#") or b.startswith(b".goutputstream-"):
        b = b"_" + b[1:]
    if b.endswith((b"~", b".swp", b".swx")) or b == b"4913":
        b += b"_"
    return b.decode("utf-8")


def is_local_source(source: str) -> bool:
    return os.path.isdir(source)


def src_join(source: str, rel: str) -> str:
    return source + rel if source.endswith(("/", ":")) else source + "/" + rel

# --------------------------------------------------------------------------
# Console: progress line, prompts, `s` key watcher
# --------------------------------------------------------------------------

class Console:
    """Two progress lines (upload above, download below) redrawn in
    place, throttled; one key-reader thread dispatching either to the
    [s] skip watcher or to an open prompt, never both."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.lines: dict[str, str] = {}
        self._drawn = 0                    # progress lines on screen
        self._last_draw = 0.0
        self.skip_requested = threading.Event()
        self.paused = threading.Event()      # set while a prompt is open
        self._stop_keys = threading.Event()
        self._key_thread: threading.Thread | None = None
        self._old_termios = None
        self._ask_queue: queue_module.Queue | None = None
        self.upload_active = False
        self.upload_subdir: str | None = None
        self.download_subdir: str | None = None
        self.skipped_dirs: set[str] = set()

    def _erase_locked(self) -> None:
        if self._drawn:
            sys.stdout.write("\r\x1b[K")
            if self._drawn > 1:
                sys.stdout.write("\x1b[1B\r\x1b[K\x1b[1A\r")
            self._drawn = 0

    def _draw_locked(self) -> None:
        self._erase_locked()
        shown = [self.lines[k] for k in ("upload", "download", "scan")
                 if self.lines.get(k)]
        if shown:
            sys.stdout.write("\r" + shown[0])
            if len(shown) > 1:
                sys.stdout.write("\n\r" + shown[1] + "\x1b[1A\r")
            self._drawn = min(len(shown), 2)
        sys.stdout.flush()
        self._last_draw = time.monotonic()

    def log(self, msg: str = "") -> None:
        with self.lock:
            self._erase_locked()
            sys.stdout.write(msg + "\n")
            self._draw_locked()

    def progress(self, line: str, kind: str = "upload") -> None:
        with self.lock:
            if line:
                self.lines[kind] = line[:200]
            else:
                self.lines.pop(kind, None)
            if time.monotonic() - self._last_draw >= 0.2 or not line:
                self._draw_locked()

    def clear_progress(self, kind: str | None = None) -> None:
        with self.lock:
            if kind is None:
                self.lines.clear()
            else:
                self.lines.pop(kind, None)
            self._draw_locked()

    # -- single-key watcher -------------------------------------------------
    def start_keys(self) -> None:
        if not sys.stdin.isatty():
            return
        try:
            import termios
            import tty
            fd = sys.stdin.fileno()
            self._old_termios = termios.tcgetattr(fd)
            tty.setcbreak(fd)
        except Exception:
            self._old_termios = None
            return

        def watch() -> None:
            # Sole reader of stdin: keys go to an open prompt if there
            # is one, otherwise [s] means manual skip.  (Two readers
            # raced before: the watcher ate the first prompt key.)
            while not self._stop_keys.is_set():
                try:
                    ch = os.read(sys.stdin.fileno(), 1)
                except OSError:
                    return
                if self._ask_queue is not None:
                    self._ask_queue.put(ch)
                elif ch in (b"s", b"S"):
                    self.skip_requested.set()
        self._key_thread = threading.Thread(target=watch, daemon=True)
        self._key_thread.start()

    def stop_keys(self) -> None:
        self._stop_keys.set()
        if self._old_termios is not None:
            import termios
            with contextlib.suppress(Exception):
                termios.tcsetattr(sys.stdin.fileno(),
                                  termios.TCSADRAIN, self._old_termios)
            self._old_termios = None

    def ask_skip(self, label: str) -> str:
        subdir = (self.upload_subdir if self.upload_active
                  else self.download_subdir)
        choices = [("s", "skip this file (recorded, not uploaded)")]
        if subdir:
            choices.append(
                ("d", f"skip the whole subdirectory /{subdir} "
                      f"(recorded)"))
        choices += [("c", "continue this file"),
                    ("q", "quit the whole run")]
        return self.ask(f"Manual skip? {label}", choices)

    # -- blocking choice prompt (pauses transfer) ---------------------------
    def ask(self, title: str, choices: list[tuple[str, str]]) -> str:
        """choices: [(key, description), ...]; returns the chosen key."""
        self.paused.set()
        try:
            self.clear_progress()
            print(f"\n=== {title}")
            for key, desc in choices:
                print(f"  [{key}] {desc}")
            valid = {k for k, _ in choices}
            if sys.stdin.isatty() and self._key_thread is not None:
                self._ask_queue = queue_module.Queue()
                try:
                    while True:
                        ch = self._ask_queue.get().decode(
                            errors="ignore").lower()
                        if ch in valid:
                            print(f"-> {ch}")
                            return ch
                        if ch == "\x03":
                            raise KeyboardInterrupt
                finally:
                    self._ask_queue = None
            else:
                while True:
                    answer = input("choice: ").strip().lower()
                    if answer in valid:
                        return answer
        finally:
            self.skip_requested.clear()
            self.paused.clear()


def fmt_bytes(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024 or unit == "TiB":
            return f"{n:.1f}{unit}" if unit != "B" else f"{int(n)}B"
        n /= 1024
    return f"{n:.1f}TiB"


def fmt_eta(seconds: float) -> str:
    if not math.isfinite(seconds) or seconds < 0:
        return "--:--"
    seconds = int(seconds)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"

# --------------------------------------------------------------------------
# State
# --------------------------------------------------------------------------

class State:
    def __init__(self, path: Path):
        self.path = path
        self.data = {"completed": {}, "directories": {},
                     "skipped_manual": {}, "skipped_dirs": [],
                     "scan": {"max_id": 0, "docs": []}}
        if path.exists():
            self.data.update(json.loads(path.read_text(encoding="utf-8")))

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, ensure_ascii=False),
                       encoding="utf-8")
        os.chmod(tmp, 0o600)
        tmp.replace(self.path)

# --------------------------------------------------------------------------
# Download (whole file, resumable staging)
# --------------------------------------------------------------------------

async def _check_download_skip(console: Console, label: str) -> None:
    while console.paused.is_set():
        await asyncio.sleep(0.2)   # a prompt is open; hold the download
    if console.skip_requested.is_set() and not console.upload_active:
        console.skip_requested.clear()
        choice = await asyncio.to_thread(console.ask_skip, label)
        if choice == "d" and console.download_subdir:
            console.skipped_dirs.add(console.download_subdir)
            raise SkipFile(label)
        if choice == "s":
            raise SkipFile(label)
        if choice == "q":
            raise KeyboardInterrupt

async def download_whole(rel: str, staged: Path, expected: int,
                         console: Console, label: str) -> int:
    staged.parent.mkdir(parents=True, exist_ok=True)
    if is_local_source(SOURCE):
        src_path = Path(SOURCE) / rel
        actual = src_path.stat().st_size
        if staged.exists() and staged.stat().st_size == actual:
            return actual
        done = 0
        started = time.monotonic()
        with open(src_path, "rb") as fin, open(staged, "wb") as out:
            while chunk := fin.read(1024 * 1024):
                out.write(chunk)
                done += len(chunk)
                elapsed = max(time.monotonic() - started, 1e-6)
                console.progress(
                    f"{label} download {done * 100 // max(actual, 1)}% "
                    f"{fmt_bytes(done)}/{fmt_bytes(actual)} "
                    f"{fmt_bytes(done / elapsed)}/s", "download")
                await _check_download_skip(console, label)
        os.chmod(staged, 0o600)
        return staged.stat().st_size

    offset = staged.stat().st_size if staged.exists() else 0
    if offset == expected and staged.exists():
        return offset          # already fully staged; avoid rclone 416
    if offset > expected:
        # Stale staging from a different/larger source file: appending
        # at this offset would upload garbage.  Start over.
        console.log(f"  ! staged {rel} is {offset} bytes, listing says "
                    f"{expected}; re-downloading from scratch")
        staged.unlink(missing_ok=True)
        offset = 0
    cmd = [RCLONE, "cat", "--offset", str(offset), src_join(SOURCE, rel)]
    err = tempfile.TemporaryFile()
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=err,
        stdin=asyncio.subprocess.DEVNULL, start_new_session=True)
    done = offset
    started = time.monotonic()
    try:
        with open(staged, "ab") as out:
            while True:
                chunk = await proc.stdout.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
                done += len(chunk)
                elapsed = max(time.monotonic() - started, 1e-6)
                speed = (done - offset) / elapsed
                pct = done * 100 // max(expected, 1)
                eta = (expected - done) / speed if speed > 0 else math.inf
                console.progress(
                    f"{label} download {pct}% {fmt_bytes(done)}/"
                    f"{fmt_bytes(expected)} {fmt_bytes(speed)}/s "
                    f"ETA {fmt_eta(eta)}", "download")
                await _check_download_skip(console, label)
        rc = await proc.wait()
        if rc != 0:
            err.seek(0)
            raise RuntimeError(
                f"rclone cat failed (exit {rc}): "
                f"{err.read().decode(errors='replace').strip()[-500:]}")
        os.chmod(staged, 0o600)
        return staged.stat().st_size
    except BaseException:
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, 9)
            with contextlib.suppress(Exception):
                await asyncio.wait_for(asyncio.shield(proc.wait()), 10)
        raise                  # partial staging kept for resume
    finally:
        err.close()


def slice_part(staged: Path, offset: int, count: int,
               tmp_dir: Path) -> tuple[Path, str]:
    fd, tmp = tempfile.mkstemp(prefix="tgfs-slice-", dir=tmp_dir)
    path = Path(tmp)
    h = hashlib.sha256()
    remaining = count
    try:
        with open(staged, "rb") as fin, os.fdopen(fd, "wb") as out:
            fin.seek(offset)
            while remaining > 0:
                chunk = fin.read(min(1024 * 1024, remaining))
                if not chunk:
                    raise RuntimeError("staged file shorter than part range")
                h.update(chunk)
                out.write(chunk)
                remaining -= len(chunk)
        os.chmod(path, 0o600)
        return path, h.hexdigest()
    except BaseException:
        path.unlink(missing_ok=True)
        raise

# --------------------------------------------------------------------------
# Telegram upload (parallel big-file parts, cancellable, with progress)
# --------------------------------------------------------------------------

class SkipFile(Exception):
    pass


async def flood_wait_retry(factory, console: Console, label: str,
                           check_skip=None):
    """Run factory(), riding out FloodWait and dropped connections.

    Connection errors (OSError / timeout, e.g. "Connection lost" from
    a dead MTProto socket) are retried with backoff for up to ~30
    minutes instead of aborting the whole run.  Callers that send a
    message must capture a fixed random_id in the factory so a retry
    after a lost response cannot create a duplicate message.
    """
    from pyrogram.errors import FloodWait
    conn_failures = 0
    while True:
        if check_skip is not None:
            await check_skip()
        try:
            return await factory()
        except FloodWait as exc:
            wait = int(getattr(exc, "value", 0) or 0) + 1
            console.log(f"  FloodWait {wait}s ({label})")
            for _ in range(wait):
                await asyncio.sleep(1)
                if check_skip is not None:
                    await check_skip()
        except (OSError, asyncio.TimeoutError) as exc:
            conn_failures += 1
            if conn_failures > 30:
                raise
            wait = min(10 * 2 ** (conn_failures - 1), 60)
            console.log(
                f"  connection lost ({label}): {exc!r}; "
                f"retry {conn_failures}/30 in {wait}s")
            for _ in range(wait):
                await asyncio.sleep(1)
                if check_skip is not None:
                    await check_skip()


async def send_document(app, chat_id: int, path: Path, name: str,
                        size: int, caption: str, console: Console,
                        label: str, allow_skip: bool = True):
    """Upload one document; raises SkipFile if the user pressed `s` and
    confirmed skipping.  Adapted from tgfuse-fork's fast upload.
    allow_skip=False for directory markers: an `s` press there must
    not offer (or crash on) skipping a stale previous file."""
    console.upload_active = True
    try:
        return await _send_document_inner(
            app, chat_id, path, name, size, caption, console, label,
            allow_skip)
    finally:
        console.upload_active = False


async def _send_document_inner(app, chat_id: int, path: Path, name: str,
                               size: int, caption: str,
                               console: Console, label: str,
                               allow_skip: bool = True):
    import pyrogram.session.session
    from pyrogram import raw, types
    from pyrogram.errors import FloodWait, RPCError

    async def check_skip() -> None:
        if allow_skip and console.skip_requested.is_set():
            console.skip_requested.clear()
            choice = await asyncio.to_thread(
                console.ask_skip, f"{label} {name}")
            if choice == "d" and console.upload_subdir:
                console.skipped_dirs.add(console.upload_subdir)
                raise SkipFile(name)
            if choice == "s":
                raise SkipFile(name)
            if choice == "q":
                raise KeyboardInterrupt

    for attempt in range(1, 4):
        if size >= 10 * 1024 * 1024:
            uploaded = await _save_big_file(
                app, path, name, size, console, label, check_skip)
        else:
            await check_skip()
            uploaded = await flood_wait_retry(
                lambda: app.save_file(str(path)), console, name,
                check_skip)
        await check_skip()
        media = raw.types.InputMediaUploadedDocument(
            mime_type=app.guess_mime_type(name) or "application/zip",
            file=uploaded, force_file=True,
            attributes=[raw.types.DocumentAttributeFilename(
                file_name=name)])
        try:
            peer = await app.resolve_peer(chat_id)
            # Fixed random_id across connection retries: if the first
            # SendMedia reached the server but the response was lost,
            # Telegram deduplicates the retry instead of posting the
            # file twice.
            random_id = app.rnd_id()
            result = await flood_wait_retry(
                lambda: app.invoke(raw.functions.messages.SendMedia(
                    peer=peer, media=media,
                    message=caption, random_id=random_id)),
                console, name, check_skip)
            break
        except RPCError as exc:
            if "FILE_PART" in str(exc) and "MISSING" in str(exc) \
                    and attempt < 3:
                console.log(f"  missing part for {name}; re-uploading "
                            f"(attempt {attempt + 1}/3)")
                continue
            raise
    for update in result.updates:
        if isinstance(update, (raw.types.UpdateNewMessage,
                               raw.types.UpdateNewChannelMessage,
                               raw.types.UpdateNewScheduledMessage,
                               raw.types.UpdateBotNewBusinessMessage)):
            return await types.Message._parse(
                app, update.message,
                {u.id: u for u in result.users},
                {c.id: c for c in result.chats},
                is_scheduled=isinstance(
                    update, raw.types.UpdateNewScheduledMessage))
    return None


async def _save_big_file(app, path: Path, name: str, size: int,
                         console: Console, label: str, check_skip):
    import pyrogram.session.session
    from pyrogram import raw
    from pyrogram.errors import FloodWait

    part_size = 512 * 1024
    premium = bool(getattr(getattr(app, "me", None), "is_premium", False))
    limit_mib = 4000 if premium else 2000
    if size > limit_mib * 1024 * 1024:
        raise ValueError(f"{name} exceeds {limit_mib} MiB upload limit")
    file_id = app.rnd_id()
    total_parts = math.ceil(size / part_size)
    queue: asyncio.Queue = asyncio.Queue(maxsize=16)
    cancel = asyncio.Event()
    uploaded = 0
    lock = asyncio.Lock()
    started = time.monotonic()

    async def producer() -> None:
        remaining = size
        index = 0
        try:
            with open(path, "rb") as fin:
                while remaining > 0:
                    if cancel.is_set():
                        raise asyncio.CancelledError
                    chunk = await asyncio.get_running_loop().run_in_executor(
                        None, fin.read, min(part_size, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    await queue.put((index, chunk))
                    index += 1
            for _ in range(UPLOAD_WORKERS):
                await queue.put(None)
        except BaseException:
            cancel.set()
            for _ in range(UPLOAD_WORKERS):
                with contextlib.suppress(asyncio.QueueFull):
                    queue.put_nowait(None)
            raise

    async def worker(session) -> None:
        nonlocal uploaded
        while True:
            item = await queue.get()
            try:
                if item is None:
                    return
                index, chunk = item
                failures = 0
                while console.paused.is_set():
                    await asyncio.sleep(0.2)
                while True:
                    try:
                        stored = await session.invoke(
                            raw.functions.upload.SaveBigFilePart(
                                file_id=file_id, file_part=index,
                                file_total_parts=total_parts, bytes=chunk))
                        reason = "server answered false"
                    except FloodWait as exc:
                        await asyncio.sleep(int(exc.value) + 1)
                        continue
                    except (OSError, asyncio.TimeoutError) as exc:
                        stored, reason = False, repr(exc)
                    if stored:
                        break
                    failures += 1
                    if failures >= 30:
                        raise RuntimeError(
                            f"part {index} of {name} not stored ({reason})")
                    await asyncio.sleep(min(2 ** failures, 30))
                async with lock:
                    uploaded += len(chunk)
                    elapsed = max(time.monotonic() - started, 1e-6)
                    speed = uploaded / elapsed
                    eta = (size - uploaded) / speed if speed > 0 else math.inf
                    console.progress(
                        f"{label} upload {uploaded * 100 // max(size, 1)}% "
                        f"{fmt_bytes(uploaded)}/{fmt_bytes(size)} "
                        f"{fmt_bytes(speed)}/s ETA {fmt_eta(eta)} "
                        f"[s]=skip")
                await check_skip()
            finally:
                queue.task_done()

    sessions = []
    tasks = []
    try:
        for _ in range(UPLOAD_WORKERS):
            session = pyrogram.session.session.Session(
                app, await app.storage.dc_id(), await app.storage.auth_key(),
                await app.storage.test_mode(), is_media=True)
            await session.start()
            sessions.append(session)
        tasks = [asyncio.create_task(producer())] + [
            asyncio.create_task(worker(s)) for s in sessions]
        done, pending = await asyncio.wait(
            tasks, return_when=asyncio.FIRST_EXCEPTION)
        for task in done:
            exc = task.exception()
            if exc is not None:
                cancel.set()
                for p in pending:
                    p.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                raise exc
        await queue.join()
        await asyncio.gather(*tasks[1:])
        return raw.types.input_file_big.InputFileBig(
            id=file_id, parts=total_parts, name=name)
    finally:
        cancel.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for session in sessions:
            with contextlib.suppress(Exception):
                await session.stop()

# --------------------------------------------------------------------------
# Channel scan (existing markers/files), cached with a watermark
# --------------------------------------------------------------------------

def _doc_from_message(msg) -> dict | None:
    if not msg or getattr(msg, "empty", False):
        return None
    media = None
    for field in ("document", "video", "audio", "animation"):
        candidate = getattr(msg, field, None)
        if candidate and getattr(candidate, "file_id", None):
            media = candidate
            break
    if media is None:
        return None
    metadata = parse_caption(getattr(msg, "caption", None))
    if metadata is None:
        return None
    doc = {"id": msg.id,
           "name": getattr(media, "file_name", None) or "",
           "size": getattr(media, "file_size", None) or 0,
           "kind": metadata["kind"],
           "parent_id": metadata["parent_id"]}
    if metadata["kind"] == "directory":
        doc["directory_id"] = metadata["directory_id"]
        doc["dir_name"] = metadata["name"].decode("utf-8", "replace")
    return doc


async def scan_channel(app, state: State, console: Console,
                       rescan: bool) -> list[dict]:
    scan = state.data.setdefault("scan", {"max_id": 0, "docs": []})
    if rescan:
        scan = {"max_id": 0, "docs": []}
        state.data["scan"] = scan
    docs = {d["id"]: d for d in scan["docs"]}
    current = scan["max_id"] + 1
    empty_chunks = 0
    empty_limit = 10 if scan["max_id"] == 0 else 2
    console.log(f"scanning channel from message id {current} "
                f"({len(docs)} cached documents)...")
    while empty_chunks < empty_limit:
        ids = list(range(current, current + 200))
        messages = await flood_wait_retry(
            lambda ids=ids: app.get_messages(CHAT_ID, ids),
            console, "channel scan")
        if not isinstance(messages, list):
            messages = [messages]
        found = False
        for msg in messages:
            if not msg or getattr(msg, "empty", False):
                continue
            found = True
            scan["max_id"] = max(scan["max_id"], msg.id)
            doc = _doc_from_message(msg)
            if doc:
                docs[doc["id"]] = doc
        empty_chunks = 0 if found else empty_chunks + 1
        current += 200
        console.progress(f"channel scan: up to id {current}, "
                         f"{len(docs)} tgfuse documents", "scan")
    scan["docs"] = sorted(docs.values(), key=lambda d: d["id"])
    state.save()
    console.clear_progress()
    console.log(f"channel scan done: {len(docs)} tgfuse documents, "
                f"max message id {scan['max_id']}")
    return scan["docs"]

# --------------------------------------------------------------------------
# Main run
# --------------------------------------------------------------------------

class Pacer:
    def __init__(self, interval: float):
        self.interval = max(0.0, interval)
        self.last = 0.0

    async def wait(self) -> None:
        delay = self.last + self.interval - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)

    def done(self) -> None:
        self.last = time.monotonic()


async def run(args) -> int:
    console = Console()
    config_path = load_config(getattr(args, "config", None))
    if config_path:
        console.log(f"config={config_path}")
    dirs, files = load_listing(LISTING_JSON, LISTING_PREFIX)
    total_bytes = sum(size for _, size in files)
    console.log(f"listing={LISTING_JSON} source={SOURCE} "
                f"destination=/{TARGET_DIR} chat_id={CHAT_ID}")
    console.log(f"directories={len(dirs) + 1} files={len(files)} "
                f"bytes={total_bytes} ({fmt_bytes(total_bytes)})")
    if args.dry_run:
        for rel, size in files:
            names = upload_names(fit_name(os.path.basename(rel)), size)
            console.log(f"  {size:12d}  {rel}"
                        + (f"  -> {len(names)} parts" if len(names) > 1
                           else ""))
        console.log("dry-run: nothing uploaded")
        return 0

    tg_id = os.environ.get("TG_ID", "")
    tg_hash = os.environ.get("TG_HASH", "")
    tg_token = os.environ.get("TG_TOKEN", "")
    if not tg_id or not tg_hash or not tg_token:
        raise RuntimeError(
            "TG_ID, TG_HASH and TG_TOKEN must be in the environment")

    # Older/plain pyrogram lacks raw types newer Telegram servers
    # reference in updates (e.g. UpdateBotNewBusinessMessage); the
    # attribute error then kills uploads mid-transfer.  Stub any
    # missing names so update parsing can ignore them.  Upgrading to
    # pyrofork is still the real fix.
    try:
        from pyrogram.raw import types as _raw_types
        for _name in ("UpdateBotNewBusinessMessage",
                      "UpdateBotEditBusinessMessage",
                      "UpdateBotDeleteBusinessMessages",
                      "UpdateBusinessBotCallbackQuery",
                      "UpdateBotSubscriptionExpire"):
            if not hasattr(_raw_types, _name):
                setattr(_raw_types, _name,
                        type(_name, (object,), {"ID": 0}))
    except Exception:
        pass

    from pyrogram.client import Client
    from pyrogram.enums import ChatType

    state = State(Path(STATE_FILE))
    staging = Path(STAGING_DIR)
    staging.mkdir(parents=True, exist_ok=True)
    split_tmp = Path(SPLIT_TMP_DIR) if SPLIT_TMP_DIR else staging
    split_tmp.mkdir(parents=True, exist_ok=True)
    session_dir = Path(SESSION_DIR)
    session_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(session_dir, 0o700)
    pacer = Pacer(INTERVAL)

    proxy = None
    proxy_url = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
    if proxy_url:
        from urllib.parse import unquote, urlparse
        parsed = urlparse(proxy_url)
        if parsed.hostname and parsed.port:
            proxy = {"scheme": "http", "hostname": parsed.hostname,
                     "port": parsed.port}
            if parsed.username:
                proxy["username"] = unquote(parsed.username)
            if parsed.password:
                proxy["password"] = unquote(parsed.password)

    console.start_keys()
    try:
        async with Client("cpjson", api_id=int(tg_id),
                          api_hash=tg_hash, bot_token=tg_token,
                          proxy=proxy, workdir=str(session_dir)) as app:
            # Prime the peer cache.  A fresh session does not know the
            # channel peer yet, and older pyrogram versions reject
            # channel ids above the old 32-bit range in get_peer_type
            # ("Peer id invalid: -1005869529300"), even though the bot
            # is a channel admin.  Fetching the channel directly with
            # access_hash=0 and storing the peer makes resolve_peer
            # hit the cache from then on.
            try:
                await app.resolve_peer(CHAT_ID)
            except Exception:
                from pyrogram import raw
                channel_id = -1000000000000 - CHAT_ID
                result = await flood_wait_retry(
                    lambda: app.invoke(
                        raw.functions.channels.GetChannels(id=[
                            raw.types.InputChannel(
                                channel_id=channel_id, access_hash=0)])),
                    console, "prime channel peer")
                await app.fetch_peers(result.chats)
                await app.resolve_peer(CHAT_ID)
            chat = await flood_wait_retry(
                lambda: app.get_chat(CHAT_ID), console, "get chat")
            if chat.type != ChatType.CHANNEL:
                raise RuntimeError(f"chat {CHAT_ID} is not a channel")

            docs = await scan_channel(app, state, console, args.rescan)

            # Existing tree from the channel scan.
            dir_meta: dict[str, dict] = {}
            # (name, size) pairs per parent, not a name->size dict:
            # two distinct long names can truncate to the same stored
            # name, and a dict would silently drop one of them.
            files_by_parent: dict[str, list[tuple[str, int]]] = {}
            for doc in docs:
                if doc["kind"] == "directory":
                    dir_meta[doc["directory_id"]] = doc  # newest wins
                else:
                    files_by_parent.setdefault(
                        doc["parent_id"], []).append(
                            (doc["name"], doc["size"]))
            path_by_id: dict[str, str] = {ROOT_DIRECTORY_ID: ""}
            pending = dict(dir_meta)
            while pending:
                progressed = False
                for did, meta in list(pending.items()):
                    parent_path = path_by_id.get(meta["parent_id"])
                    if parent_path is None:
                        continue
                    path_by_id[did] = (f"{parent_path}/{meta['dir_name']}"
                                       if parent_path else meta["dir_name"])
                    del pending[did]
                    progressed = True
                if not progressed:
                    break
            orphan_ids = set(pending)  # parent chain broken in channel
            id_by_path = {p: d for d, p in path_by_id.items() if p}

            skipped_subtrees: set[str] = set()
            resolved_dirs: dict[str, str | None] = {}
            adopted_dirs: set[str] = set()   # existing tree taken as-is

            async def send_marker(full: str, did: str, parent_id: str):
                while True:
                    await pacer.wait()
                    fd, marker = tempfile.mkstemp(prefix="tgfs-dir-",
                                                  dir=staging)
                    with os.fdopen(fd, "wb") as fh:
                        fh.write(b"\0")
                    try:
                        msg = await send_document(
                            app, CHAT_ID, Path(marker),
                            DIRECTORY_MARKER_NAME, 1,
                            build_directory_caption(
                                did, parent_id,
                                os.path.basename(full).encode("utf-8")),
                            console, f"mkdir /{full}",
                            allow_skip=False)
                    finally:
                        os.unlink(marker)
                    pacer.done()
                    # Verify the returned message really is this marker.
                    # With a concurrent same-bot uploader, SendMedia can
                    # return the other uploader's message update, which
                    # is how markers were lost/misrecorded before.
                    def _marker_matches(candidate) -> bool:
                        meta = parse_caption(
                            getattr(candidate, "caption", None))
                        return bool(
                            meta and meta["kind"] == "directory"
                            and meta["directory_id"] == did
                            and meta["parent_id"] == parent_id
                            and meta["name"] == os.path.basename(
                                full).encode("utf-8"))

                    msg_id = getattr(msg, "id", None)
                    verified = _marker_matches(msg)
                    if not verified and msg_id:
                        fetched = await flood_wait_retry(
                            lambda: app.get_messages(CHAT_ID, msg_id),
                            console, "marker verify")
                        verified = _marker_matches(fetched)
                    if verified:
                        break
                    choice = await asyncio.to_thread(
                        console.ask,
                        f"Marker verification failed for /{full}: "
                        f"returned message {msg_id} is not this marker "
                        f"(concurrent same-bot upload?)",
                        [("r", "re-send the marker"),
                         ("c", "continue anyway (marker may have landed; "
                               "check with --rescan later)"),
                         ("q", "quit")])
                    if choice == "c":
                        break
                    if choice == "q":
                        raise KeyboardInterrupt
                state.data["directories"][full] = {
                    "directory_id": did,
                    "message_id": getattr(msg, "id", None)}
                state.save()
                console.log(f"mkdir /{full}")
                return msg

            async def ensure_directory(rel: str) -> str | None:
                if rel in resolved_dirs:
                    return resolved_dirs[rel]
                result = await _ensure_directory(rel)
                resolved_dirs[rel] = result
                return result

            async def _ensure_directory(rel: str) -> str | None:
                """rel '' = TARGET_DIR root.  None = subtree skipped."""
                full = TARGET_DIR if not rel else f"{TARGET_DIR}/{rel}"
                if any(full == s or full.startswith(s + "/")
                       for s in skipped_subtrees):
                    return None
                expected_id = directory_id(TARGET_DIR, rel)
                parent_rel = os.path.dirname(rel)
                parent_id = (await ensure_directory(parent_rel) if rel
                             else ROOT_DIRECTORY_ID)
                if parent_id is None:
                    return None

                existing_id = id_by_path.get(full)
                meta = dir_meta.get(expected_id)
                if existing_id == expected_id and meta is not None \
                        and meta["parent_id"] == parent_id:
                    return expected_id
                parent_full = (TARGET_DIR if not os.path.dirname(rel)
                               else f"{TARGET_DIR}/{os.path.dirname(rel)}")
                if existing_id is not None and existing_id != expected_id \
                        and parent_full in adopted_dirs \
                        and dir_meta.get(existing_id, {}).get(
                            "parent_id") == parent_id:
                    # Part of an existing tree already adopted as-is:
                    # follow it silently instead of asking per directory.
                    adopted_dirs.add(full)
                    return existing_id
                if existing_id is not None and existing_id != expected_id:
                    choice = await asyncio.to_thread(
                        console.ask,
                        f"Directory mismatch: /{full} exists in channel "
                        f"with id {existing_id}, expected {expected_id}",
                        [("u", "use the existing directory as-is"),
                         ("r", "re-send marker with expected id (repair)"),
                         ("s", "skip this subtree"),
                         ("q", "quit")])
                    if choice == "u":
                        adopted_dirs.add(full)
                        return existing_id
                    if choice == "s":
                        skipped_subtrees.add(full)
                        return None
                    if choice == "q":
                        raise KeyboardInterrupt
                elif meta is not None and meta["parent_id"] != parent_id:
                    actual = path_by_id.get(expected_id, "<orphan>")
                    choice = await asyncio.to_thread(
                        console.ask,
                        f"Directory mismatch: marker for /{full} exists "
                        f"but under a different parent (channel path: "
                        f"/{actual})",
                        [("r", "re-send marker with correct parent "
                               "(repair)"),
                         ("u", "use it as-is"),
                         ("s", "skip this subtree"),
                         ("q", "quit")])
                    if choice == "u":
                        adopted_dirs.add(full)
                        id_by_path[full] = expected_id
                        return expected_id
                    if choice == "s":
                        skipped_subtrees.add(full)
                        return None
                    if choice == "q":
                        raise KeyboardInterrupt
                elif existing_id is None and rel:
                    # Missing marker: only ask when the parent exists in
                    # the channel but this directory does not and the
                    # listing expects it (first run creates everything;
                    # ask once per missing directory is noisy, so create
                    # silently unless orphan markers suggest breakage).
                    pass
                if expected_id in orphan_ids:
                    choice = await asyncio.to_thread(
                        console.ask,
                        f"Directory mismatch: /{full} marker is orphaned "
                        f"in the channel (parent marker missing)",
                        [("r", "re-send marker (repair)"),
                         ("s", "skip this subtree"),
                         ("q", "quit")])
                    if choice == "s":
                        skipped_subtrees.add(full)
                        return None
                    if choice == "q":
                        raise KeyboardInterrupt
                await send_marker(full, expected_id, parent_id)
                id_by_path[full] = expected_id
                path_by_id[expected_id] = full
                dir_meta[expected_id] = {
                    "kind": "directory", "directory_id": expected_id,
                    "parent_id": parent_id,
                    "dir_name": os.path.basename(full)}
                orphan_ids.discard(expected_id)
                files_by_parent.setdefault(expected_id, [])
                return expected_id

            console.skip_requested.clear()
            await ensure_directory("")
            for rel in dirs:
                await ensure_directory(rel)

            # Build the task list, skipping what the channel already has.
            tasks: list[dict] = []
            skipped_existing = skipped_zero = filtered_out = 0
            image_re = re.compile(
                r"\.(jpg|jpeg|png|gif|webp|bmp|tiff?|heic|heif|avif|raw|"
                r"cr2|cr3|nef|arw|dng)(\s|의|$)", re.IGNORECASE)
            for index, (rel, size) in enumerate(files, 1):
                if MIN_FILE_SIZE_BYTES and size < MIN_FILE_SIZE_BYTES:
                    filtered_out += 1
                    continue
                if MAX_FILE_SIZE_BYTES and size > MAX_FILE_SIZE_BYTES:
                    filtered_out += 1
                    continue
                if DEFER_IMAGES and image_re.search(rel):
                    filtered_out += 1
                    continue
                if size == 0:
                    skipped_zero += 1
                    console.log(f"  ! skipping zero-byte file {rel}")
                    continue
                if f"{TARGET_DIR}/{rel}" in state.data["skipped_manual"]:
                    continue
                if any(f"{TARGET_DIR}/{rel}".startswith(d + "/")
                       for d in state.data.get("skipped_dirs", [])):
                    continue
                parent_id = await ensure_directory(os.path.dirname(rel))
                if parent_id is None:
                    continue
                base = fit_name(os.path.basename(rel))
                ranges = part_ranges(size)
                names = upload_names(base, size)
                existing = files_by_parent.setdefault(parent_id, [])

                def locate(name: str, count: int,
                           existing=existing) -> tuple[str, int] | None:
                    # Exact name first, then a truncated/normalised/
                    # similar name with the right size, then a strong
                    # (equal/truncated) match at any size, for the
                    # size-mismatch prompt.  The last step must not
                    # use broad similarity: it has no size check, so
                    # a sibling like "Track 01" would prompt as a
                    # mismatch for "Track 02" on every file.
                    for actual, actual_size in existing:
                        if actual == name and actual_size == count:
                            return actual, actual_size
                    for actual, actual_size in existing:
                        if actual_size == count \
                                and name_matches(actual, name):
                            return actual, actual_size
                    for actual, actual_size in existing:
                        if actual == name or name_matches(
                                actual, name, strong_only=True):
                            return actual, actual_size
                    return None

                legacy_status, legacy_size = legacy_part_set(
                    existing, base, size)
                if legacy_status == "complete":
                    skipped_existing += 1
                    continue
                if legacy_status == "broken":
                    choice = await asyncio.to_thread(
                        console.ask,
                        f"Existing split parts for {rel} do not form a "
                        f"complete/contiguous set (older splitter); "
                        f"uploading normally would duplicate it",
                        [("s", "skip this file"),
                         ("u", "upload anyway (duplicate)"),
                         ("q", "quit")])
                    if choice == "s":
                        continue
                    if choice == "q":
                        raise KeyboardInterrupt
                    legacy_status = None
                if legacy_status == "partial":
                    ranges = legacy_ranges(size, legacy_size)
                    names = [f"{base}.part{i:03d}"
                             for i, _, _ in ranges]
                remaining = []
                for (part_index, offset, count), upload_name in \
                        zip(ranges, names):
                    done = state.data["completed"].get(
                        f"{TARGET_DIR}/{rel}#{part_index}")
                    if done and done.get("upload_name") == upload_name \
                            and done.get("size") == count:
                        continue
                    found = locate(upload_name, count)
                    if found is not None and found[1] == count:
                        continue
                    if found is not None:
                        choice = await asyncio.to_thread(
                            console.ask,
                            f"File mismatch: {rel} part {part_index} "
                            f"exists in channel as {found[0]} "
                            f"({found[1]} bytes), expected "
                            f"{count} bytes",
                            [("s", "skip this file"),
                             ("u", "upload anyway (duplicate name)"),
                             ("q", "quit")])
                        if choice == "s":
                            remaining = None
                            break
                        if choice == "q":
                            raise KeyboardInterrupt
                    remaining.append(part_index)
                if remaining is None:
                    continue
                if not remaining:
                    skipped_existing += 1
                    continue
                tasks.append({
                    "index": index, "rel": rel, "size": size, "base": base,
                    "parent_id": parent_id,
                    "legacy_part_size": (legacy_size
                                         if legacy_status == "partial"
                                         else None),
                    "staged": staging / ("dl-" + hashlib.md5(
                        f"{TARGET_DIR}/{rel}".encode()).hexdigest()
                        + ".bin")})
            console.log(
                f"plan: {len(tasks)} file(s) to upload, "
                f"{skipped_existing} already in channel, "
                f"{filtered_out} filtered out by size/image settings, "
                f"{skipped_zero} zero-byte skipped; "
                f"press [s] during transfer to skip a file manually")

            queue: asyncio.Queue = asyncio.Queue(maxsize=max(1, PREFETCH))
            budget = int(STAGING_BUDGET_GB * 1024 ** 3)

            def staged_bytes() -> int:
                # Count split-part slices too when they share the staging
                # directory: a part temp file sits next to the whole
                # staged file while it uploads, so ignoring it would let
                # prefetch push staging well past the budget.  With a
                # separate SPLIT_TMP_DIR (e.g. tmpfs) slices do not use
                # staging disk and are not counted.
                total = 0
                patterns = ["dl-*.bin"]
                if split_tmp.resolve() == staging.resolve():
                    patterns.append("tgfs-slice-*")
                for pattern in patterns:
                    for f in staging.glob(pattern):
                        with contextlib.suppress(OSError):
                            total += f.stat().st_size
                return total

            async def producer() -> None:
                for task in tasks:
                    if any(f"{TARGET_DIR}/{task['rel']}".startswith(
                            d + "/") for d in console.skipped_dirs):
                        continue
                    console.download_subdir = (
                        f"{TARGET_DIR}/{os.path.dirname(task['rel'])}"
                        if os.path.dirname(task["rel"]) else None)
                    while console.paused.is_set():
                        await asyncio.sleep(0.5)
                    while 0 < staged_bytes() \
                            and staged_bytes() + task["size"] > budget \
                            and not task["staged"].exists():
                        await asyncio.sleep(5)
                    label = (f"[{task['index']}/{len(files)}] "
                             f"{task['rel']}")
                    last_error = None
                    for attempt in range(1, RETRIES + 1):
                        try:
                            task["actual_size"] = await download_whole(
                                task["rel"], task["staged"], task["size"],
                                console, label)
                            last_error = None
                            break
                        except asyncio.CancelledError:
                            raise
                        except SkipFile:
                            for d in console.skipped_dirs:
                                if d not in state.data.setdefault(
                                        "skipped_dirs", []):
                                    state.data["skipped_dirs"].append(d)
                            state.data["skipped_manual"][
                                f"{TARGET_DIR}/{task['rel']}"] = True
                            state.save()
                            console.log(
                                f"  skipped manually: {task['rel']}")
                            last_error = "skipped"
                            break
                        except Exception as exc:
                            last_error = exc
                            console.log(
                                f"  ! download {task['rel']} attempt "
                                f"{attempt}/{RETRIES} failed: {exc}")
                            if attempt < RETRIES:
                                await asyncio.sleep(RETRY_WAIT)
                    if last_error == "skipped":
                        continue
                    if last_error is not None:
                        await queue.put(("error", task, last_error))
                        return
                    await queue.put(("file", task, None))
                await queue.put(("done", None, None))

            console.skip_requested.clear()
            producer_task = asyncio.create_task(producer())
            uploaded = skipped_manual = 0
            done_bytes = 0
            run_started = time.monotonic()
            try:
                while True:
                    kind, task, error = await queue.get()
                    if kind == "done":
                        break
                    if kind == "error":
                        raise error
                    actual = task["actual_size"]
                    label = f"[{task['index']}/{len(files)}] {task['rel']}"
                    console.upload_subdir = (
                        f"{TARGET_DIR}/{os.path.dirname(task['rel'])}"
                        if os.path.dirname(task["rel"]) else None)
                    if any(f"{TARGET_DIR}/{task['rel']}".startswith(
                            d + "/") for d in console.skipped_dirs):
                        console.log(f"  skipped (subdirectory): "
                                    f"{task['rel']}")
                        task["staged"].unlink(missing_ok=True)
                        continue
                    if actual == 0:
                        console.log(f"  ! skipping zero-byte download "
                                    f"{task['rel']}")
                        task["staged"].unlink(missing_ok=True)
                        continue
                    if task.get("legacy_part_size"):
                        ranges = legacy_ranges(
                            actual, task["legacy_part_size"])
                        names = [f"{task['base']}.part{i:03d}"
                                 for i, _, _ in ranges]
                    else:
                        ranges = part_ranges(actual)
                        names = upload_names(task["base"], actual)
                    existing = files_by_parent.setdefault(
                        task["parent_id"], [])
                    try:
                        for (part_index, offset, count), upload_name in \
                                zip(ranges, names):
                            done = state.data["completed"].get(
                                f"{TARGET_DIR}/{task['rel']}#{part_index}")
                            if done and done.get("size") == count \
                                    and done.get("upload_name") \
                                    == upload_name:
                                continue
                            if any(name_matches(actual, upload_name)
                                   and actual_size == count
                                   for actual, actual_size in existing):
                                continue
                            if len(ranges) == 1:
                                part_path = task["staged"]
                                h = hashlib.sha256()
                                with open(part_path, "rb") as fh:
                                    for chunk in iter(
                                            lambda: fh.read(1024 * 1024),
                                            b""):
                                        h.update(chunk)
                                digest = h.hexdigest()
                                cleanup = False
                            else:
                                part_path, digest = await asyncio.to_thread(
                                    slice_part, task["staged"], offset,
                                    count, split_tmp)
                                cleanup = True
                            try:
                                last_error = None
                                for attempt in range(1, RETRIES + 1):
                                    try:
                                        await pacer.wait()
                                        msg = await send_document(
                                            app, CHAT_ID, part_path,
                                            upload_name, count,
                                            build_file_caption(
                                                task["parent_id"]),
                                            console,
                                            f"{label} part "
                                            f"{part_index}/{len(ranges)}")
                                        pacer.done()
                                        # Verify the returned message
                                        # really is this file part; a
                                        # concurrent same-bot uploader
                                        # can make SendMedia return the
                                        # other uploader's update, and
                                        # recording completion then
                                        # would silently lose the file.
                                        def _matches(doc) -> bool:
                                            return bool(
                                                doc
                                                and doc["kind"] == "file"
                                                and doc["parent_id"]
                                                == task["parent_id"]
                                                and name_matches(
                                                    doc["name"],
                                                    upload_name)
                                                and doc["size"] == count)

                                        msg_id = getattr(msg, "id", None)
                                        # The returned message itself is
                                        # checked first; re-fetching it
                                        # can transiently return an
                                        # incomplete/empty message and
                                        # fail verification for a file
                                        # that did upload.
                                        doc = _doc_from_message(msg)
                                        verified = _matches(doc)
                                        if not verified and msg_id:
                                            fetched = \
                                                await flood_wait_retry(
                                                    lambda: app.get_messages(
                                                        CHAT_ID, msg_id),
                                                    console, "verify")
                                            doc = _doc_from_message(fetched)
                                            verified = _matches(doc)
                                        if not verified:
                                            detail = (
                                                f"fetched name="
                                                f"{doc['name']!r} size="
                                                f"{doc['size']} parent="
                                                f"{doc['parent_id']}"
                                                if doc else
                                                "fetched message has no "
                                                "recognised file caption")
                                            choice = await asyncio.to_thread(
                                                console.ask,
                                                f"Upload verification "
                                                f"failed for {upload_name} "
                                                f"(size {count}, parent "
                                                f"{task['parent_id']}): "
                                                f"returned message "
                                                f"{msg_id} does not match "
                                                f"[{detail}] (concurrent "
                                                f"same-bot upload?)",
                                                [("r", "re-upload this part"),
                                                 ("c", "continue and record "
                                                       "as uploaded"),
                                                 ("q", "quit")])
                                            if choice == "q":
                                                raise KeyboardInterrupt
                                            if choice == "r":
                                                raise RuntimeError(
                                                    "upload verification "
                                                    "failed; retrying")
                                        if (upload_name, count) \
                                                not in existing:
                                            existing.append(
                                                (upload_name, count))
                                        state.data["completed"][
                                            f"{TARGET_DIR}/{task['rel']}"
                                            f"#{part_index}"] = {
                                            "upload_name": upload_name,
                                            "size": count,
                                            "sha256": digest,
                                            "message_id":
                                                getattr(msg, "id", None)}
                                        state.save()
                                        uploaded += 1
                                        done_bytes += count
                                        elapsed = time.monotonic() \
                                            - run_started
                                        console.log(
                                            f"  [{task['index']}/"
                                            f"{len(files)}] part "
                                            f"{part_index}/{len(ranges)} "
                                            f"uploaded {upload_name} "
                                            f"(overall "
                                            f"{fmt_bytes(done_bytes)}, "
                                            f"elapsed {fmt_eta(elapsed)})")
                                        last_error = None
                                        break
                                    except SkipFile:
                                        raise
                                    except Exception as exc:
                                        last_error = exc
                                        console.log(
                                            f"  ! upload {upload_name} "
                                            f"attempt {attempt}/{RETRIES} "
                                            f"failed: {exc}")
                                        if attempt < RETRIES:
                                            await asyncio.sleep(RETRY_WAIT)
                                if last_error is not None:
                                    raise last_error
                            finally:
                                if cleanup:
                                    part_path.unlink(missing_ok=True)
                    except SkipFile:
                        skipped_manual += 1
                        for d in console.skipped_dirs:
                            if d not in state.data.setdefault(
                                    "skipped_dirs", []):
                                state.data["skipped_dirs"].append(d)
                                console.log(
                                    f"  subdirectory skipped: /{d}")
                        state.data["skipped_manual"][
                            f"{TARGET_DIR}/{task['rel']}"] = {
                            "size": actual, "at": int(time.time())}
                        state.save()
                        console.log(f"  skipped manually: {task['rel']}")
                    task["staged"].unlink(missing_ok=True)
            finally:
                if not producer_task.done():
                    producer_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await producer_task
            console.clear_progress()
            console.log(f"done uploaded_parts={uploaded} "
                        f"already_in_channel={skipped_existing} "
                        f"skipped_manual={skipped_manual} "
                        f"skipped_zero={skipped_zero}")
            return 0
    finally:
        console.stop_keys()


def main() -> int:
    import signal
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true",
                        help="print the plan from LISTING_JSON only")
    parser.add_argument("--config", default=None,
                        help="config file (default: ./cpjson.conf or "
                             "cpjson.conf next to the script)")
    parser.add_argument("--rescan", action="store_true",
                        help="ignore the cached channel scan")
    args = parser.parse_args()
    try:
        return asyncio.run(run(args))
    except KeyboardInterrupt:
        print("\ninterrupted; rerun to resume from state + channel scan",
              file=sys.stderr)
        return 130
    except Exception as exc:
        import traceback
        traceback.print_exc()
        print(f"ERROR: {type(exc).__name__}: {exc!r}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
