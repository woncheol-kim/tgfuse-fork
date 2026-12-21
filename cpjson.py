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
  to skip the current file manually, continue it, or quit.
* Progress is shown in real time on one line: overall files/bytes,
  current file and part, download/upload percentage, speed and ETA.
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

Edit the configuration variables below, then run:  ./cpjson.py
Use --dry-run to print the plan from the JSON without touching Telegram.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
import hashlib
import json
import math
import os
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
SOURCE = "TIMFBK2:/Archive/2017"         # rclone remote path or local dir
TARGET_DIR = "2017"                      # destination folder in channel root
CHAT_ID = -1005869529300                 # Telegram channel id (TIMF)
STATE_FILE = "cpjson_2017.state.json"  # resume state + channel scan cache
STAGING_DIR = "cpjson_staging"         # whole-file downloads land here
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

def load_listing(path: str) -> tuple[list[str], list[tuple[str, int]]]:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    items = raw["items"] if isinstance(raw, dict) else raw
    dirs: set[str] = set()
    files: list[tuple[str, int]] = []
    for it in items:
        rel = it.get("Path") or it.get("Name")
        if not rel or rel.startswith("/") or ".." in rel.split("/") \
                or "" in rel.split("/"):
            continue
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


def upload_names(name: str, size: int) -> list[str]:
    if size <= SPLIT_THRESHOLD_BYTES:
        return [name]
    return [f"{name}.part.{i:03d}" for i, _, _ in part_ranges(size)]


def norm_name(name: str) -> str:
    return re.sub(r"[\W_]+", "_",
                  unicodedata.normalize("NFC", name).casefold()).strip("_")


def fit_name(name: str, max_bytes: int = 230) -> str:
    b = name.encode("utf-8")
    if len(b) > max_bytes:
        stem, ext = os.path.splitext(name)
        ext_b = ext.encode("utf-8")[:16]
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
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.line = ""
        self.skip_requested = threading.Event()
        self.paused = threading.Event()      # set while a prompt is open
        self._stop_keys = threading.Event()
        self._key_thread: threading.Thread | None = None
        self._old_termios = None

    def log(self, msg: str = "") -> None:
        with self.lock:
            sys.stdout.write("\r\x1b[K" + msg + "\n")
            if self.line:
                sys.stdout.write("\r" + self.line)
            sys.stdout.flush()

    def progress(self, line: str) -> None:
        with self.lock:
            self.line = line[:200]
            sys.stdout.write("\r\x1b[K" + self.line)
            sys.stdout.flush()

    def clear_progress(self) -> None:
        with self.lock:
            self.line = ""
            sys.stdout.write("\r\x1b[K")
            sys.stdout.flush()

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
            while not self._stop_keys.is_set():
                try:
                    ch = os.read(sys.stdin.fileno(), 1)
                except OSError:
                    return
                if ch in (b"s", b"S") and not self.paused.is_set():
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
            if sys.stdin.isatty():
                while True:
                    ch = os.read(sys.stdin.fileno(), 1).decode(
                        errors="ignore").lower()
                    if ch in valid:
                        print(f"-> {ch}")
                        return ch
                    if ch == "\x03":
                        raise KeyboardInterrupt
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
                     "skipped_manual": {}, "scan": {"max_id": 0, "docs": []}}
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
                    f"{fmt_bytes(done / elapsed)}/s")
        os.chmod(staged, 0o600)
        return staged.stat().st_size

    offset = staged.stat().st_size if staged.exists() else 0
    if offset == expected and staged.exists():
        return offset          # already fully staged; avoid rclone 416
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
                    f"ETA {fmt_eta(eta)}")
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
               staging: Path) -> tuple[Path, str]:
    fd, tmp = tempfile.mkstemp(prefix="tgfs-slice-", dir=staging)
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


async def flood_wait_retry(factory, console: Console, label: str):
    from pyrogram.errors import FloodWait
    while True:
        try:
            return await factory()
        except FloodWait as exc:
            wait = int(getattr(exc, "value", 0) or 0) + 1
            console.log(f"  FloodWait {wait}s ({label})")
            await asyncio.sleep(wait)


async def send_document(app, chat_id: int, path: Path, name: str,
                        size: int, caption: str, console: Console,
                        label: str):
    """Upload one document; raises SkipFile if the user pressed `s` and
    confirmed skipping.  Adapted from tgfuse-fork's fast upload."""
    import pyrogram.session.session
    from pyrogram import raw, types
    from pyrogram.errors import FloodWait, RPCError

    async def check_skip() -> None:
        if console.skip_requested.is_set():
            choice = await asyncio.to_thread(
                console.ask,
                f"Manual skip? {label} {name}",
                [("s", "skip this file (recorded, not uploaded)"),
                 ("c", "continue this file"),
                 ("q", "quit the whole run")])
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
                lambda: app.save_file(str(path)), console, name)
        media = raw.types.InputMediaUploadedDocument(
            mime_type=app.guess_mime_type(name) or "application/zip",
            file=uploaded, force_file=True,
            attributes=[raw.types.DocumentAttributeFilename(
                file_name=name)])
        try:
            peer = await app.resolve_peer(chat_id)
            result = await flood_wait_retry(
                lambda: app.invoke(raw.functions.messages.SendMedia(
                    peer=peer, media=media,
                    message=caption, random_id=app.rnd_id())),
                console, name)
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
                    if failures >= 5:
                        raise RuntimeError(
                            f"part {index} of {name} not stored ({reason})")
                    await asyncio.sleep(min(2 ** failures, 15))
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
                         f"{len(docs)} tgfuse documents")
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
    dirs, files = load_listing(LISTING_JSON)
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

    from pyrogram.client import Client
    from pyrogram.enums import ChatType

    state = State(Path(STATE_FILE))
    staging = Path(STAGING_DIR)
    staging.mkdir(parents=True, exist_ok=True)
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
            chat = await flood_wait_retry(
                lambda: app.get_chat(CHAT_ID), console, "get chat")
            if chat.type != ChatType.CHANNEL:
                raise RuntimeError(f"chat {CHAT_ID} is not a channel")

            docs = await scan_channel(app, state, console, args.rescan)

            # Existing tree from the channel scan.
            dir_meta: dict[str, dict] = {}
            files_by_parent: dict[str, dict[str, int]] = {}
            for doc in docs:
                if doc["kind"] == "directory":
                    dir_meta[doc["directory_id"]] = doc  # newest wins
                else:
                    files_by_parent.setdefault(
                        doc["parent_id"], {})[doc["name"]] = doc["size"]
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
                            console, f"mkdir /{full}")
                    finally:
                        os.unlink(marker)
                    pacer.done()
                    # Verify the returned message really is this marker.
                    # With a concurrent same-bot uploader, SendMedia can
                    # return the other uploader's message update, which
                    # is how markers were lost/misrecorded before.
                    verified = False
                    msg_id = getattr(msg, "id", None)
                    if msg_id:
                        fetched = await flood_wait_retry(
                            lambda: app.get_messages(CHAT_ID, msg_id),
                            console, "marker verify")
                        meta = parse_caption(
                            getattr(fetched, "caption", None))
                        verified = bool(
                            meta and meta["kind"] == "directory"
                            and meta["directory_id"] == did
                            and meta["parent_id"] == parent_id
                            and meta["name"] == os.path.basename(
                                full).encode("utf-8"))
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
                files_by_parent.setdefault(expected_id, {})
                return expected_id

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
                parent_id = await ensure_directory(os.path.dirname(rel))
                if parent_id is None:
                    continue
                base = fit_name(os.path.basename(rel))
                ranges = part_ranges(size)
                names = upload_names(base, size)
                existing = files_by_parent.setdefault(parent_id, {})

                def locate(name: str, existing=existing) -> str | None:
                    if name in existing:
                        return name
                    wanted = norm_name(name)
                    for actual in existing:
                        if norm_name(actual) == wanted:
                            return actual
                    return None

                remaining = []
                for (part_index, offset, count), upload_name in \
                        zip(ranges, names):
                    done = state.data["completed"].get(
                        f"{TARGET_DIR}/{rel}#{part_index}")
                    if done and done.get("upload_name") == upload_name \
                            and done.get("size") == count:
                        continue
                    found = locate(upload_name)
                    if found is not None and existing[found] == count:
                        continue
                    if found is not None:
                        choice = await asyncio.to_thread(
                            console.ask,
                            f"File mismatch: {rel} part {part_index} "
                            f"exists in channel as {found} "
                            f"({existing[found]} bytes), expected "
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
                total = 0
                for f in staging.glob("dl-*.bin"):
                    with contextlib.suppress(OSError):
                        total += f.stat().st_size
                return total

            async def producer() -> None:
                for task in tasks:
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
                        except Exception as exc:
                            last_error = exc
                            console.log(
                                f"  ! download {task['rel']} attempt "
                                f"{attempt}/{RETRIES} failed: {exc}")
                            if attempt < RETRIES:
                                await asyncio.sleep(RETRY_WAIT)
                    if last_error is not None:
                        await queue.put(("error", task, last_error))
                        return
                    await queue.put(("file", task, None))
                await queue.put(("done", None, None))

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
                    if actual == 0:
                        console.log(f"  ! skipping zero-byte download "
                                    f"{task['rel']}")
                        task["staged"].unlink(missing_ok=True)
                        continue
                    ranges = part_ranges(actual)
                    names = upload_names(task["base"], actual)
                    existing = files_by_parent.setdefault(
                        task["parent_id"], {})
                    try:
                        for (part_index, offset, count), upload_name in \
                                zip(ranges, names):
                            done = state.data["completed"].get(
                                f"{TARGET_DIR}/{task['rel']}#{part_index}")
                            if done and done.get("size") == count \
                                    and done.get("upload_name") \
                                    == upload_name:
                                continue
                            if existing.get(upload_name) == count:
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
                                    count, staging)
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
                                        verified = False
                                        msg_id = getattr(msg, "id", None)
                                        if msg_id:
                                            fetched = \
                                                await flood_wait_retry(
                                                    lambda: app.get_messages(
                                                        CHAT_ID, msg_id),
                                                    console, "verify")
                                            doc = _doc_from_message(fetched)
                                            verified = bool(
                                                doc
                                                and doc["kind"] == "file"
                                                and doc["parent_id"]
                                                == task["parent_id"]
                                                and doc["name"]
                                                == upload_name
                                                and doc["size"] == count)
                                        if not verified:
                                            choice = await asyncio.to_thread(
                                                console.ask,
                                                f"Upload verification "
                                                f"failed for {upload_name}: "
                                                f"returned message "
                                                f"{msg_id} is not this "
                                                f"file (concurrent same-bot "
                                                f"upload?)",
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
                                        existing[upload_name] = count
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
