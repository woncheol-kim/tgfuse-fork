#!/usr/bin/env python3
"""Stream a .zip from stdin and extract it file-by-file into a tgfuse mount.

The archive is never stored locally. Each entry is decompressed on the fly and written
into DEST (the tgfuse `unmanaged` directory). close() on a tgfuse file blocks until the
upload finished and tgfuse deleted its spool copy, so after each file only the remote
copy exists.

    ssh HOST cat /path/big.zip | zip_to_tgfuse.py /tmp/tgfuse_btt/unmanaged

Stdlib only. Supported: stored, deflate, bzip2; zip64; data descriptors (streamed zips).
Not supported: encryption, LZMA/deflate64/etc. (skipped when their size is known).
"""
from __future__ import annotations

import argparse
import bz2
import errno
import hashlib
import os
import re
import shutil
import struct
import sys
import tempfile
import time
import zlib

MIB = 1 << 20
CHUNK = MIB
SIG_LOCAL = 0x04034B50
SIG_DESC = 0x08074B50
SIG_SPAN = 0x30304B50
# central directory, EOCD, zip64 EOCD, zip64 locator, digital signature
END_SIGS = {0x02014B50, 0x06054B50, 0x06064B50, 0x07064B50, 0x05054B50}


class ZipError(Exception):
    pass


class Truncated(ZipError):
    pass


class Unsupported(ZipError):
    pass


# --------------------------------------------------------------------------- stream
class Stream:
    def __init__(self, raw):
        self.raw = raw
        self.buf = bytearray()
        self.pos = 0  # bytes consumed by callers

    def read_some(self, n: int) -> bytes:
        if not self.buf:
            read1 = getattr(self.raw, "read1", self.raw.read)
            c = read1(CHUNK)
            if not c:
                return b""
            self.buf += c
        out = bytes(self.buf[:n])
        del self.buf[:n]
        self.pos += len(out)
        return out

    def read(self, n: int) -> bytes:
        parts, left = [], n
        while left > 0:
            c = self.read_some(left)
            if not c:
                break
            parts.append(c)
            left -= len(c)
        return b"".join(parts)

    def read_exact(self, n: int) -> bytes:
        out = self.read(n)
        if len(out) != n:
            raise Truncated("stream ended unexpectedly")
        return out

    def unread(self, data: bytes) -> None:
        self.buf[0:0] = data
        self.pos -= len(data)

    def discard(self, n: int) -> None:
        while n > 0:
            c = self.read_some(min(n, CHUNK))
            if not c:
                raise Truncated("stream ended unexpectedly")
            n -= len(c)


# ----------------------------------------------------------------------- decompressors
class _Inflate:
    def __init__(self):
        self.d = zlib.decompressobj(-15)

    @property
    def eof(self):
        return self.d.eof

    @property
    def unused(self):
        return self.d.unused_data

    def feed(self, data: bytes):
        while True:
            out = self.d.decompress(data, CHUNK)
            if out:
                yield out
            if self.d.eof:
                return
            data = self.d.unconsumed_tail
            if not data:
                return


class _Bunzip:
    def __init__(self):
        self.d = bz2.BZ2Decompressor()

    @property
    def eof(self):
        return self.d.eof

    @property
    def unused(self):
        return self.d.unused_data

    def feed(self, data: bytes):
        first = True
        while True:
            out = self.d.decompress(data if first else b"", CHUNK)
            first = False
            if out:
                yield out
            if self.d.eof or self.d.needs_input:
                return


# --------------------------------------------------------------------------- entries
def _iter_extra(extra: bytes):
    while len(extra) >= 4:
        eid, size = struct.unpack("<HH", extra[:4])
        yield eid, extra[4:4 + size]
        extra = extra[4 + size:]


def decode_name(raw: bytes, flags: int, legacy: str) -> str:
    if flags & 0x800:
        return raw.decode("utf-8", "replace")
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode(legacy, "replace")


class Entry:
    def __init__(self, stream, offset, flags, method, crc, csize, usize, name, zip64):
        self.s = stream
        self.offset = offset
        self.flags, self.method = flags, method
        self.crc, self.csize, self.usize = crc, csize, usize
        self.name, self.zip64 = name, zip64
        self.has_desc = bool(flags & 8)
        self.encrypted = bool(flags & 0x41)

    @property
    def known_size(self):
        return None if self.has_desc else self.usize

    @property
    def stored_len_known(self):
        # stored + data descriptor is only streamable when the header still carries the
        # length (or the entry is a directory, which is always empty)
        return self.csize > 0 or self.name.endswith("/")

    @property
    def supported(self):
        return not self.encrypted and self.method in (0, 8, 12) and not (
            self.method == 0 and self.has_desc and not self.stored_len_known)

    def _why_unsupported(self):
        if self.encrypted:
            return "encrypted entries are not supported"
        if self.method == 0 and self.has_desc:
            return ("stored (uncompressed) entry with a data descriptor: its end cannot "
                    "be found while streaming (needs the central directory)")
        return f"compression method {self.method} is not supported"

    def _read_descriptor(self):
        b = self.s.read_exact(4)
        if struct.unpack("<I", b)[0] == SIG_DESC:
            b = self.s.read_exact(4)
        crc = struct.unpack("<I", b)[0]
        fmt = "<QQ" if self.zip64 else "<II"
        csize, usize = struct.unpack(fmt, self.s.read_exact(struct.calcsize(fmt)))
        return crc, csize, usize

    def data(self):
        """Yield decompressed chunks; verifies CRC/size when exhausted (raises ZipError)."""
        if not self.supported:
            raise Unsupported(self._why_unsupported())
        s, crc, total, start = self.s, 0, 0, self.s.pos
        if self.method == 0:
            left = self.csize
            while left > 0:
                c = s.read_some(min(CHUNK, left))
                if not c:
                    raise Truncated("stream ended inside file data")
                left -= len(c)
                crc = zlib.crc32(c, crc)
                total += len(c)
                yield c
            if self.has_desc:
                exp_crc, comp, exp_usize = self._read_descriptor()
                if comp != total:
                    raise ZipError(f"stored size mismatch ({comp} != {total})")
            else:
                exp_crc, exp_usize = self.crc, self.usize
        else:
            dec = _Inflate() if self.method == 8 else _Bunzip()
            left = None if self.has_desc else self.csize
            while not dec.eof:
                if left is not None and left <= 0:
                    raise ZipError("compressed data ended without end-of-stream marker")
                c = s.read_some(CHUNK if left is None else min(CHUNK, left))
                if not c:
                    raise Truncated("stream ended inside file data")
                if left is not None:
                    left -= len(c)
                for out in dec.feed(c):
                    crc = zlib.crc32(out, crc)
                    total += len(out)
                    yield out
            if left is None:
                if dec.unused:
                    s.unread(dec.unused)
            elif left > 0:
                s.discard(left)
            if self.has_desc:
                consumed = s.pos - start
                exp_crc, comp, exp_usize = self._read_descriptor()
                if comp != consumed:
                    raise ZipError(f"compressed size mismatch ({comp} != {consumed})")
            else:
                exp_crc, exp_usize = self.crc, self.usize
        if crc != exp_crc:
            raise ZipError("CRC32 mismatch")
        if total != exp_usize:
            raise ZipError(f"size mismatch ({total} != {exp_usize})")

    def skip(self):
        if not self.has_desc:
            self.s.discard(self.csize)  # fast path: no decompression, no CRC check
        elif self.supported:
            for _ in self.data():
                pass
        else:
            raise Unsupported(f"{self._why_unsupported()}; cannot skip it either, "
                              f"because its size is unknown")


class ZipStream:
    def __init__(self, stream, base_offset=0, legacy="cp949"):
        self.s, self.base, self.legacy = stream, base_offset, legacy
        self.complete = False  # True once the central directory was reached

    def entries(self):
        first = True
        while True:
            offset = self.s.pos
            raw = self.s.read(4)
            if not raw:
                return
            if len(raw) < 4:
                raise Truncated("stream ended in a header")
            sig = struct.unpack("<I", raw)[0]
            if sig == SIG_SPAN and first:
                first = False
                continue
            first = False
            if sig in END_SIGS:
                self.complete = True
                return
            if sig != SIG_LOCAL:
                raise ZipError(f"unexpected signature {sig:#010x} at offset "
                               f"{self.base + offset}")
            (_ver, flags, method, _t, _d, crc, csize, usize, nlen,
             elen) = struct.unpack("<HHHHHIIIHH", self.s.read_exact(26))
            name_raw = self.s.read_exact(nlen)
            extra = self.s.read_exact(elen)
            zip64 = False
            for eid, d in _iter_extra(extra):
                if eid == 1:
                    zip64 = True
                    if len(d) >= 16:
                        u, c = struct.unpack("<QQ", d[:16])
                        usize = u if usize == 0xFFFFFFFF else usize
                        csize = c if csize == 0xFFFFFFFF else csize
            yield Entry(self.s, self.base + offset, flags, method, crc, csize, usize,
                        decode_name(name_raw, flags, self.legacy), zip64)


# ---------------------------------------------------------------------------- naming
def flatten(path: str, sep: str) -> str | None:
    parts = [p for p in path.replace("\\", "/").split("/") if p not in ("", ".", "..")]
    if not parts:
        return None
    return re.sub(r"[\x00-\x1f]", "_", sep.join(parts))


def fit_name(name: str, max_bytes: int = 230) -> bytes:
    b = name.encode("utf-8")
    if len(b) > max_bytes:
        stem, ext = os.path.splitext(name)
        ext_b = ext.encode("utf-8")[:16]
        tag = b"_" + hashlib.sha1(b).hexdigest()[:8].encode()
        room = max_bytes - len(ext_b) - len(tag)
        b = stem.encode("utf-8")[:room].decode("utf-8", "ignore").encode() + tag + ext_b
    # tgfuse keeps "temporary-looking" names local and never uploads them on close()
    if b.startswith(b".#") or b.startswith(b".goutputstream-"):
        b = b"_" + b[1:]
    if b.endswith((b"~", b".swp", b".swx")) or b == b"4913":
        b += b"_"
    return b


def part_name(base: bytes, idx: int, numbered: bool = False) -> bytes:
    """First part keeps the plain name unless `numbered` (then every part is .partNNN)."""
    return base if idx == 1 and not numbered else base + f".part{idx:03d}".encode()


# ---------------------------------------------------------------------------- pacing
class Pacer:
    """Token bucket for upload starts + optional byte-rate cap + adaptive back-off.

    tgfuse already sleeps out FloodWait errors itself; this keeps us from provoking them
    and slows down when they show up in tgfuse's log.
    """

    def __init__(self, interval, burst, max_bps, log_path, max_interval=60.0):
        self.base = self.interval = interval
        self.max_interval = max_interval
        self.cap = float(burst)
        self.tokens = float(burst)
        self.last = time.monotonic()
        self.max_bps = max_bps
        self.byte_next = 0.0
        self.calm = 0
        self.log_path = log_path
        self.log_pos = self._log_size()

    def _log_size(self):
        try:
            return os.path.getsize(self.log_path) if self.log_path else 0
        except OSError:
            return 0

    def acquire(self):
        now = time.monotonic()
        if self.interval > 0:
            self.tokens = min(self.cap, self.tokens + (now - self.last) / self.interval)
            if self.tokens < 1:
                time.sleep((1 - self.tokens) * self.interval)
                self.tokens = 1.0
            self.tokens -= 1
        self.last = time.monotonic()
        if self.max_bps and self.byte_next > self.last:
            time.sleep(self.byte_next - self.last)

    def after_commit(self, nbytes):
        now = time.monotonic()
        # The message is sent when close() returns, so measure the spacing from here.
        # (Measuring from acquire() would let a message follow a long upload immediately.)
        self.last = now
        if self.max_bps:
            self.byte_next = max(now, self.byte_next) + nbytes / self.max_bps
        waits = self._new_flood_waits()
        if waits:
            self.interval = min(self.max_interval, max(self.interval, 1.0) * 2)
            self.calm = 0
            print(f"  ! FloodWait seen in tgfuse log ({max(waits)}s); "
                  f"spacing uploads {self.interval:.1f}s apart", file=sys.stderr)
            time.sleep(self.interval)
        else:
            self.calm += 1
            if self.calm >= 10 and self.interval > self.base:
                self.interval = max(self.base, self.interval * 0.75)
                self.calm = 0

    def _new_flood_waits(self):
        if not self.log_path:
            return []
        try:
            size = os.path.getsize(self.log_path)
            if size < self.log_pos:
                self.log_pos = 0
            with open(self.log_path, "rb") as f:
                f.seek(self.log_pos)
                data = f.read()
            self.log_pos = size
        except OSError:
            return []
        return [int(x) for x in re.findall(
            rb"Telegram FloodWait[^\n]*?waiting (\d+) seconds", data)]


# ----------------------------------------------------------------------------- writer
class PartWriter:
    """Writes one zip entry as one or more files. Each part is committed (uploaded) by
    close(). The first part keeps the entry's name, later ones get .part002, .part003..."""

    def __init__(self, dest, base, a, pacer, stats, size_hint, numbered=False):
        self.dest, self.base, self.a, self.pacer, self.stats = dest, base, a, pacer, stats
        self.hint = size_hint
        self.numbered = numbered
        self.idx = 0
        self.fd = None
        self.path = None
        self.mode = None  # "write" | "skip"
        self.in_part = 0
        self.written = 0
        self.committed = []

    def write(self, chunk):
        mv = memoryview(chunk)
        while len(mv):
            if self.mode and self.in_part >= self.a.part_bytes:
                self._commit()
            if not self.mode:
                self._open()
            n = min(self.a.part_bytes - self.in_part, len(mv))
            if self.mode == "write":
                self._write_all(mv[:n])
            self.in_part += n
            self.written += n
            mv = mv[n:]

    def _write_all(self, mv):
        while len(mv):
            n = os.write(self.fd, mv)
            mv = mv[n:]

    def _open(self):
        self.idx += 1
        name = part_name(self.base, self.idx, self.numbered)
        self.path = os.path.join(self.dest, os.fsdecode(name))
        self.in_part = 0
        if os.path.lexists(self.path):
            self.mode = "skip"
            self.stats["parts_existing"] += 1
            return
        remaining = None if self.hint is None else self.hint - self.written
        part = self.a.part_bytes if remaining is None else min(self.a.part_bytes, remaining)
        check_space(self.a.spool_dir, 2 * part + self.a.reserve_bytes)
        self.fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        self.mode = "write"

    def _commit(self):
        mode, fd, size = self.mode, self.fd, self.in_part
        self.mode = self.fd = None
        if mode == "skip":
            have = os.stat(self.path).st_size
            if have != size:
                hint = (" 0 bytes = a ghost entry that tgfuse keeps read-only after a failed "
                        "upload (it was never uploaded); it disappears when tgfuse is "
                        "remounted, or apply tgfuse-drop-failed-new-file.patch."
                        if have == 0 else "")
                raise OSError(errno.EEXIST,
                              f"{os.path.basename(self.path)} exists with {have} bytes but this "
                              f"run expected {size}: different --part-mib than before, or a "
                              f"leftover of a failed upload. Not touching it.{hint}")
            return
        self.pacer.acquire()
        free_before = shutil.disk_usage(self.a.spool_dir).free
        t0 = time.monotonic()
        try:
            os.close(fd)  # blocks until tgfuse uploaded the file and dropped its spool copy
        except OSError:
            self._discard_failed()
            raise
        took = time.monotonic() - t0
        got = os.stat(self.path).st_size
        if got != size:
            raise OSError(errno.EIO, f"size after commit is {got}, expected {size}")
        if self.a.spool_check and size >= 64 * MIB:
            freed = shutil.disk_usage(self.a.spool_dir).free - free_before
            if freed < size // 2:
                print(f"  ! only {freed // MIB} MiB of spool space was released after "
                      f"{os.path.basename(self.path)}; it may not have been uploaded",
                      file=sys.stderr)
        self.committed.append(os.path.basename(self.path))
        self.stats["files"] += 1
        self.stats["bytes"] += size
        print(f"  uploaded {os.path.basename(self.path)} ({size / MIB:.1f} MiB, "
              f"{took:.1f}s)", file=sys.stderr)
        self.pacer.after_commit(size)

    def _discard_failed(self):
        """close() failed, so the upload did not happen - but tgfuse keeps a local
        placeholder under this name. Remove it; otherwise a retry would see the name,
        assume the part was uploaded, and skip it (silent data loss)."""
        try:
            os.unlink(self.path)
        except OSError:
            pass
        if os.path.lexists(self.path):
            print(f"  ! '{os.path.basename(self.path)}' is still listed after the failed "
                  f"upload. Unmount and remount tgfuse (a fresh sync lists only what really "
                  f"exists in Telegram) before retrying.", file=sys.stderr)

    def finish(self):
        if self.mode:
            self._commit()

    def abort(self):
        """Discard the current uncommitted part so it is never uploaded."""
        if self.mode == "write" and self.fd is not None:
            fd, path = self.fd, self.path
            self.mode = self.fd = None
            for step in (lambda: os.ftruncate(fd, 0), lambda: os.close(fd),
                         lambda: os.unlink(path)):
                try:
                    step()
                except OSError:
                    pass
        self.mode = None


# ------------------------------------------------------------------------------ misc
def check_space(spool_dir, needed):
    free = shutil.disk_usage(spool_dir).free
    if free < needed:
        raise OSError(errno.ENOSPC,
                      f"{spool_dir}: need ~{needed // MIB} MiB free for tgfuse's spool "
                      f"(it keeps 2 copies while uploading), have {free // MIB} MiB; "
                      f"lower --part-mib")


def is_fuse_mount(path):
    path, best, fstype = os.path.realpath(path), "", ""
    try:
        with open("/proc/self/mounts") as f:
            for line in f:
                p = line.split()
                mp = p[1].replace("\\040", " ")
                if (path == mp or path.startswith(mp.rstrip("/") + "/")) and len(mp) >= len(best):
                    best, fstype = mp, p[2]
    except OSError:
        return True  # cannot tell; do not block
    return fstype.startswith("fuse")


def write_state(path, offset):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(f"{offset}\n")
    os.replace(tmp, path)


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("dest", help="tgfuse directory to write into (…/unmanaged)")
    p.add_argument("--premium", action="store_true", help="account is Telegram Premium (4 GB files)")
    p.add_argument("--part-mib", type=float, default=None,
                   help="max size of one uploaded file; larger entries are split "
                        "(default 1900, or 3900 with --premium)")
    p.add_argument("--spool-dir", default=tempfile.gettempdir(),
                   help="filesystem holding tgfuse's spool (default: %(default)s)")
    p.add_argument("--reserve-mib", type=float, default=256, help="free space to keep spare")
    p.add_argument("--interval", type=float, default=3.0,
                   help="min seconds between one upload finishing (= its message being "
                        "sent) and the next one starting (default: %(default)s)")
    p.add_argument("--burst", type=int, default=1,
                   help="uploads allowed back-to-back; keep 1 to guarantee the interval "
                        "(default: %(default)s)")
    p.add_argument("--max-rate-mibps", type=float, default=0, help="average upload cap, 0 = off")
    p.add_argument("--tgfuse-log", default="/tmp/tgfuse.log",
                   help="tgfuse log, scanned for FloodWait ('' disables)")
    p.add_argument("--sep", default="__", help="joins directory parts into one file name")
    p.add_argument("--legacy-encoding", default="cp949",
                   help="file name encoding when the zip has no UTF-8 flag")
    p.add_argument("--state", help="file that records the offset of the next unprocessed entry")
    p.add_argument("--base-offset", type=int, default=0,
                   help="byte offset of this stream within the zip (for resumed runs)")
    p.add_argument("--dry-run", action="store_true", help="parse and list, write nothing")
    p.add_argument("--allow-non-fuse", action="store_true", help="skip the FUSE-mount safety check")
    p.add_argument("--no-spool-check", dest="spool_check", action="store_false")
    a = p.parse_args(argv)
    limit = 3900 if a.premium else 1900
    a.part_bytes = int((a.part_mib if a.part_mib else limit) * MIB)
    if a.part_bytes > (4000 if a.premium else 2000) * MIB:
        p.error("--part-mib exceeds Telegram's per-file limit (2000 MiB, 4000 MiB Premium)")
    if a.part_bytes < 1:
        p.error("--part-mib too small")
    a.reserve_bytes = int(a.reserve_mib * MIB)
    return a


# ------------------------------------------------------------------------------ main
def process(entry, a, pacer, stats, used, dest):
    flat = None if entry.name.endswith("/") else flatten(entry.name, a.sep)
    if flat is None:
        entry.skip()
        stats["dirs"] += 1
        return
    base = fit_name(flat)
    n = 1
    while base in used:
        n += 1
        base = fit_name(flat, 230 - len(f"_{n}")) + f"_{n}".encode()
    used.add(base)
    shown = os.fsdecode(base)

    size = entry.known_size
    if size == 0:
        entry.skip()
        stats["empty"] += 1
        print(f"- {shown}: empty file (tgfuse cannot store 0-byte files), skipped",
              file=sys.stderr)
        return
    if not entry.supported:
        entry.skip()  # raises Unsupported if the size is unknown
        stats["unsupported"] += 1
        print(f"- {shown}: unsupported (method {entry.method}, "
              f"encrypted={entry.encrypted}), skipped", file=sys.stderr)
        return
    if size is not None:
        parts = -(-size // a.part_bytes)

        def has_part(i):  # i is 1-based; the last part holds the remainder
            want = a.part_bytes if i < parts else size - (parts - 1) * a.part_bytes
            try:
                return os.stat(os.path.join(dest, os.fsdecode(part_name(base, i)))).st_size == want
            except OSError:
                return False

        if all(has_part(i) for i in range(1, parts + 1)):
            entry.skip()
            stats["existing"] += 1
            print(f"- {shown}: already present, skipped", file=sys.stderr)
            return

    print(f"> {shown}" + (f" ({size / MIB:.1f} MiB)" if size is not None else ""),
          file=sys.stderr)
    if a.dry_run:
        total = sum(len(c) for c in entry.data())
        stats["files"] += 1
        stats["bytes"] += total
        return
    w = PartWriter(dest, base, a, pacer, stats, size)
    try:
        for chunk in entry.data():  # CRC/size are verified when this loop ends
            w.write(chunk)
    except BaseException:
        w.abort()
        if w.committed:
            print(f"  ! earlier parts of this entry were already uploaded: "
                  f"{', '.join(w.committed)}", file=sys.stderr)
        raise
    if w.written == 0:
        stats["empty"] += 1
        return
    w.finish()


def main(argv=None, stdin=None):
    a = parse_args(argv)
    dest = a.dest
    if not os.path.isdir(dest):
        sys.exit(f"{dest}: not a directory")
    if not a.dry_run and not a.allow_non_fuse and not is_fuse_mount(dest):
        sys.exit(f"{dest} is not on a FUSE mount - refusing to write extracted files to "
                 f"local disk (use --allow-non-fuse to override)")
    if not a.dry_run:
        try:
            check_space(a.spool_dir, 2 * a.part_bytes + a.reserve_bytes)
        except OSError as exc:
            print(f"ERROR: {exc.strerror or exc}", file=sys.stderr)
            return 1
    pacer = Pacer(a.interval, a.burst, int(a.max_rate_mibps * MIB), a.tgfuse_log or None)
    stream = Stream(stdin or sys.stdin.buffer)
    zs = ZipStream(stream, a.base_offset, a.legacy_encoding)
    stats = {k: 0 for k in ("files", "bytes", "existing", "empty", "dirs", "unsupported",
                            "parts_existing")}
    used, current = set(), None
    rc = 0
    try:
        for entry in zs.entries():
            current = entry
            process(entry, a, pacer, stats, used, dest)
            if a.state:
                write_state(a.state, a.base_offset + stream.pos)
            current = None
    except (ZipError, OSError, KeyboardInterrupt) as exc:
        rc = 1
        where = f" while processing '{current.name}'" if current else ""
        print(f"\nERROR{where}: {exc if str(exc) else type(exc).__name__}", file=sys.stderr)
        if current:
            print(f"Resume from this entry: restart the stream at byte offset "
                  f"{current.offset} (ssh HOST \"tail -c +{current.offset + 1} FILE\" | "
                  f"... --base-offset {current.offset}).\nExisting files are skipped "
                  f"automatically.", file=sys.stderr)
    if rc == 0 and not zs.complete:
        rc = 3
        print("\nWARNING: stream ended without a zip central directory - the transfer "
              "may have been cut short.", file=sys.stderr)
    print(f"\n{'DRY RUN: ' if a.dry_run else ''}files={stats['files']} "
          f"data={stats['bytes'] / MIB:.1f} MiB already-present={stats['existing']} "
          f"empty-skipped={stats['empty']} unsupported-skipped={stats['unsupported']} "
          f"dirs={stats['dirs']}", file=sys.stderr)
    return rc


if __name__ == "__main__":
    sys.exit(main())
