#!/usr/bin/env python3
"""Copy the files that `rclone copy --max-size=...` skips (too big for Telegram) into a
tgfuse mount, split into parts, reading each part from rclone with its own
`rclone cat --offset/--count` (nothing is stored locally except tgfuse's spool).

    SRC=TIMFBK2p:/dn/Boyoung
    DST=/home/ubuntu/dn/tgfuse_video/Boyoung
    rclone copy "$SRC" "$DST" --transfers=1 --max-size=2000M --progress
    TMPDIR=<tgfuse's TMPDIR> python3 tg_rclone_big.py "$SRC" "$DST" --max-size 2000M

Each big file `dir/movie.mkv` becomes `dir/movie.mkv.part001`, `.part002`, ... and every
part gets `dir/movie.mkv.part001.sha256`. Restore and verify with:

    sha256sum -c movie.mkv.part*.sha256
    cat movie.mkv.part[0-9][0-9][0-9] > movie.mkv

Existing files: a file whose name matches an existing one exactly (or apart from
punctuation / Unicode form) and has the right size is skipped silently. If a file in the same
directory has a SIMILAR name (and the same size) you are asked on the terminal whether to
upload anyway (y) or skip (s); both names are shown one above the other with the differing
characters marked. See --similar, --similar-any-size and --on-similar.

Why one rclone per part: while a part is uploaded (minutes), the source connection would
sit idle and rclone's --timeout (5 min) would kill it. Here the part is fully read and
rclone has exited before the upload starts.

Needs zip_to_tgfuse.py in the same directory (shares its pacing and safety checks).
"""
from __future__ import annotations

import argparse
import contextlib
import difflib
import errno
import hashlib
import json
import os
import re
import shlex
import subprocess
import sys
import time
import unicodedata
from collections import Counter

import zip_to_tgfuse as z

_NEEDED = ("Pacer", "fit_name", "check_space", "is_fuse_mount", "MIB", "CHUNK")
if not all(hasattr(z, n) for n in _NEEDED):
    sys.exit("ERROR: the zip_to_tgfuse.py next to this script is too old. Copy the latest "
             "zip_to_tgfuse.py over it and retry.")

MIB = z.MIB
CHUNK = z.CHUNK


def parse_size(text: str) -> int:
    """rclone-style size: bare number = KiB; b/B bytes, K/M/G/T binary (optional 'iB')."""
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(?:([bBkKmMgGtT])(?:iB)?)?", text.strip())
    if not m:
        raise argparse.ArgumentTypeError(
            f"cannot parse size '{text}' (use e.g. 2000M, 2G, 2000MiB, or bytes like 2097152000b)")
    unit = (m.group(2) or "k").lower()
    return int(float(m.group(1)) * {"b": 1, "k": 1 << 10, "m": 1 << 20, "g": 1 << 30,
                                    "t": 1 << 40}[unit])


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("src", help="rclone source directory, e.g. TIMFBK2p:/dn/Boyoung")
    p.add_argument("dst", help="destination directory on the tgfuse mount")
    p.add_argument("--max-size", type=parse_size, default=parse_size("2000M"),
                   help="files LARGER than this are split (same value as your rclone "
                        "copy --max-size; default 2000M)")
    p.add_argument("--all", action="store_true",
                   help="also copy the small files (paced, same names)")
    p.add_argument("--rclone", default="rclone", help="rclone executable")
    p.add_argument("--rclone-args", default="",
                   help="extra arguments for rclone lsjson/cat, e.g. "
                        "'--config /path/rclone.conf --exclude *.tmp'")
    p.add_argument("--similar", type=float, default=0.80, metavar="RATIO",
                   help="ask before uploading when the directory already holds a file with a "
                        "similar name (0..1, default %(default)s; 0 turns the check off)")
    p.add_argument("--similar-any-size", action="store_true",
                   help="also treat files of a different size as candidates (default: the "
                        "size must be the same, which avoids prompting for sibling episodes)")
    p.add_argument("--on-similar", choices=("ask", "skip", "upload"), default="ask",
                   help="what to do about similar files: ask on the terminal (default; skips "
                        "when there is no terminal), always skip, or always upload")
    p.add_argument("--no-sidecar", dest="sidecar", action="store_false",
                   help="do not write the .sha256 files (skips re-reading finished parts)")
    p.add_argument("--retries", type=int, default=3,
                   help="attempts per part when reading the source or the upload fails")
    p.add_argument("--retry-wait", type=float, default=10.0)
    p.add_argument("--premium", action="store_true", help="Telegram Premium account (4 GB)")
    p.add_argument("--part-mib", type=float, default=None,
                   help="size of one part (default 1900, or 3900 with --premium)")
    p.add_argument("--spool-dir", default=z.tempfile.gettempdir(),
                   help="filesystem holding tgfuse's spool (default: %(default)s)")
    p.add_argument("--reserve-mib", type=float, default=256)
    p.add_argument("--interval", type=float, default=3.0,
                   help="min seconds between one upload finishing and the next starting")
    p.add_argument("--burst", type=int, default=1)
    p.add_argument("--max-rate-mibps", type=float, default=0, help="average upload cap, 0 = off")
    p.add_argument("--tgfuse-log", default="/tmp/tgfuse.log",
                   help="tgfuse log, scanned for FloodWait ('' disables)")
    p.add_argument("--dry-run", action="store_true", help="list what would be done")
    p.add_argument("--allow-non-fuse", action="store_true")
    p.add_argument("--no-spool-check", dest="spool_check", action="store_false")
    a = p.parse_args(argv)
    limit = 3900 if a.premium else 1900
    a.part_bytes = int((a.part_mib if a.part_mib else limit) * MIB)
    if a.part_bytes > (4000 if a.premium else 2000) * MIB:
        p.error("--part-mib exceeds Telegram's per-file limit (2000 MiB, 4000 MiB Premium)")
    if a.part_bytes < 1:
        p.error("--part-mib too small")
    if not 0 <= a.similar <= 1:
        p.error("--similar must be between 0 and 1")
    a.reserve_bytes = int(a.reserve_mib * MIB)
    a.extra = shlex.split(a.rclone_args)
    a.similar_skipped = []  # (file, existing name) pairs the user chose to skip
    return a


def say(msg=""):
    print(msg, file=sys.stderr, flush=True)


def src_join(src: str, rel: str) -> str:
    return src + rel if src.endswith(("/", ":")) else src + "/" + rel


def list_files(a):
    cmd = [a.rclone, "lsjson", "-R", "--files-only", "--no-mimetype", "--no-modtime",
           *a.extra, a.src]
    r = subprocess.run(cmd, capture_output=True, text=True, stdin=subprocess.DEVNULL)
    if r.returncode != 0:
        raise RuntimeError(f"rclone lsjson failed: {r.stderr.strip()[-400:]}")
    items = []
    for it in json.loads(r.stdout or "[]"):
        rel = it.get("Path") or it.get("Name")
        size = it.get("Size", -1)
        if it.get("IsDir") or not rel or rel.startswith("/") or ".." in rel.split("/") \
                or "" in rel.split("/"):
            continue
        if size < 0:
            say(f"- {rel}: size unknown to rclone, skipped")
            continue
        items.append((rel, size))
    items.sort()
    return items


def mkdirs_paced(path, pacer):
    missing, p = [], os.path.abspath(path)
    while not os.path.isdir(p):
        missing.append(p)
        parent = os.path.dirname(p)
        if parent == p:
            break
        p = parent
    for m in reversed(missing):
        pacer.acquire()
        os.mkdir(m)  # tgfuse stores a directory marker (one message)
        pacer.after_commit(0)


def norm_name(name: str) -> str:
    """Loose form of a file name: Unicode NFC, case-folded, every run of punctuation or
    separators ('.', '-', ' ', '_', ...) collapsed to one '_'. Telegram or a filesystem may
    rewrite those characters, which would make an uploaded file look like a new one."""
    return re.sub(r"[\W_]+", "_", unicodedata.normalize("NFC", name).casefold()).strip("_")


class DirCache:
    """Snapshot of a directory (file name -> size), kept up to date as this run creates files,
    so a run over many files does not rescan the directory for every one of them."""

    def __init__(self):
        self._dirs = {}

    def _load(self, path):
        if path not in self._dirs:
            names, norm, by_size = {}, {}, {}
            try:
                with os.scandir(path) as it:
                    for e in it:
                        try:
                            if not e.is_file(follow_symlinks=False):
                                continue
                            size = e.stat(follow_symlinks=False).st_size
                        except OSError:
                            continue
                        self._put(names, norm, by_size, e.name, size)
            except OSError:
                pass
            self._dirs[path] = (names, norm, by_size)
        return self._dirs[path]

    @staticmethod
    def _put(names, norm, by_size, name, size):
        old = names.get(name)
        if old is not None and name in by_size.get(old, ()):
            by_size[old].remove(name)
        names[name] = size
        lst = norm.setdefault(norm_name(name), [])
        if name not in lst:
            lst.append(name)
        by_size.setdefault(size, []).append(name)

    def names(self, path):
        return self._load(path)[0]

    def norm(self, path):
        return self._load(path)[1]

    def by_size(self, path):
        return self._load(path)[2]

    def add(self, path, name, size):
        self._put(*self._load(path), name, size)


PART_RE = re.compile(r"\.part\d{3}$")


def find_similar(a, cache, outdir, upload_name, size, own_names):
    """Files of `outdir` whose name is similar to `upload_name` (but not the same apart from
    punctuation, which is handled as 'already there'). Returns [(ratio, name, size)], best first."""
    if a.similar <= 0:
        return []
    names = cache.names(outdir)
    pool = names if a.similar_any_size else {n: names[n] for n in cache.by_size(outdir).get(size, ())}
    own = {norm_name(n) for n in own_names} | {norm_name(n + ".sha256") for n in own_names}
    up = norm_name(upload_name)
    found = []
    for name, esize in pool.items():
        if PART_RE.search(name) or (name.endswith(".sha256") and not upload_name.endswith(".sha256")):
            continue
        nn = norm_name(name)
        if nn in own:
            continue
        sm = difflib.SequenceMatcher(None, up, nn, autojunk=False)
        if sm.real_quick_ratio() < a.similar or sm.quick_ratio() < a.similar:
            continue
        ratio = sm.ratio()
        if ratio >= a.similar:
            found.append((ratio, name, esize))
    found.sort(key=lambda t: (-t[0], t[1]))
    return found


def col_width(ch):
    """Terminal columns used by a character (Hangul/CJK take two, combining marks none)."""
    if unicodedata.combining(ch):
        return 0
    return 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1


def mark_line(text, marked):
    """A line of '^' under the characters of `text` whose index is in `marked`."""
    return "".join(("^" if i in marked else " ") * col_width(ch) for i, ch in enumerate(text)).rstrip()


def diff_marks(x, y):
    marks_x, marks_y = set(), set()
    for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(None, x, y, autojunk=False).get_opcodes():
        if tag != "equal":
            marks_x.update(range(i1, i2))
            marks_y.update(range(j1, j2))
    return marks_x, marks_y


def human(n):
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


def show_similar(rel, outdir, upload_name, size, cands, nparts):
    ratio, name, esize = cands[0]
    ma, mb = diff_marks(upload_name, name)
    split = f", will be split into {nparts} parts" if nparts > 1 else ""
    say("")
    say(f"? A similar file already exists (similarity {ratio:.2f})")
    say(f"  directory : {outdir}")
    say(f"  to upload : {upload_name}   [{human(size)}{split}]")
    if ma:
        say(f"              {mark_line(upload_name, ma)}")
    say(f"  existing  : {name}   [{human(esize)}]")
    if mb:
        say(f"              {mark_line(name, mb)}")
    if len(cands) > 1:
        others = ", ".join(f"{n} ({r:.2f})" for r, n, _ in cands[1:4])
        say(f"  also similar: {others}" + (" ..." if len(cands) > 4 else ""))


def confirm_upload(a):
    """True = upload anyway, False = skip."""
    if a.on_similar == "skip":
        say("  -> skipped (--on-similar skip)")
        return False
    if a.on_similar == "upload":
        say("  -> uploading anyway (--on-similar upload)")
        return True
    if not sys.stdin.isatty():
        say("  -> no terminal to ask on, skipped (decide in advance with --on-similar upload|skip)")
        return False
    while True:
        sys.stderr.write("  y = upload anyway, s = skip this file   [y/s] > ")
        sys.stderr.flush()
        line = sys.stdin.readline()
        if line == "":
            say("\n  -> input closed, skipped")
            return False
        answer = line.strip().lower()
        if answer in ("y", "yes"):
            return True
        if answer in ("s", "skip"):
            return False
        say("  please answer y or s")


def stat_size(path):
    try:
        return os.stat(path).st_size
    except OSError:
        return None


def part_ranges(size, part_bytes):
    n = -(-size // part_bytes)
    return [(i + 1, i * part_bytes, min(part_bytes, size - i * part_bytes)) for i in range(n)]


def read_range(a, rel, off, count, whole):
    """Yield the bytes [off, off+count) of the source file from one `rclone cat`.
    The process has exited (and was checked) when the generator is exhausted."""
    cmd = [a.rclone, "cat", *a.extra]
    if not whole:
        cmd += ["--offset", str(off), "--count", str(count)]
    cmd.append(src_join(a.src, rel))
    errf = z.tempfile.TemporaryFile()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=errf, stdin=subprocess.DEVNULL)
    total = 0
    try:
        while True:
            c = proc.stdout.read(CHUNK)
            if not c:
                break
            total += len(c)
            if total > count:
                raise RuntimeError("source returned more data than expected (changed?)")
            yield c
        rc = proc.wait()
        if rc != 0:
            errf.seek(0)
            raise RuntimeError(f"rclone cat failed (exit {rc}): "
                               f"{errf.read().decode(errors='replace').strip()[-300:]}")
        if total != count:
            raise RuntimeError(f"received {total} of {count} bytes")
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait()
        proc.stdout.close()
        errf.close()


def write_all(fd, data):
    mv = memoryview(data)
    while len(mv):
        n = os.write(fd, mv)
        mv = mv[n:]


def discard_uncommitted(fd, path):
    """Throw away a file that was never committed, so it is never uploaded."""
    for step in (lambda: os.ftruncate(fd, 0), lambda: os.close(fd), lambda: os.unlink(path)):
        try:
            step()
        except OSError:
            pass


def hash_range(a, rel, off, count, whole):
    last = None
    for attempt in range(1, a.retries + 1):
        h = hashlib.sha256()
        try:
            with contextlib.closing(read_range(a, rel, off, count, whole)) as gen:
                for c in gen:
                    h.update(c)
            return h.hexdigest()
        except RuntimeError as exc:
            last = exc
            say(f"  ! read failed (attempt {attempt}/{a.retries}): {exc}")
            if attempt < a.retries:
                time.sleep(a.retry_wait)
    raise last


def upload_part(a, rel, off, count, whole, path, pacer, stats):
    """Read one range completely into a new file on the mount, then commit it.
    Returns the sha256 of the data."""
    last = None
    for attempt in range(1, a.retries + 1):
        z.check_space(a.spool_dir, 2 * count + a.reserve_bytes)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        h = hashlib.sha256()
        t0 = time.monotonic()
        try:
            with contextlib.closing(read_range(a, rel, off, count, whole)) as gen:
                for c in gen:
                    h.update(c)
                    write_all(fd, c)
        except RuntimeError as exc:  # the source failed: nothing was committed, retry
            discard_uncommitted(fd, path)
            last = exc
            say(f"  ! read failed (attempt {attempt}/{a.retries}): {exc}")
            if attempt < a.retries:
                time.sleep(a.retry_wait)
            continue
        except BaseException:
            discard_uncommitted(fd, path)
            raise
        say(f"  downloaded {count / MIB:.1f} MiB in {time.monotonic() - t0:.0f}s, uploading...")

        pacer.acquire()  # rclone has exited: the source connection is no longer idle
        free_before = z.shutil.disk_usage(a.spool_dir).free
        t1 = time.monotonic()
        try:
            os.close(fd)  # blocks until tgfuse uploaded the file and dropped its spool copy
        except OSError as exc:
            try:
                os.unlink(path)
            except OSError:
                pass
            if os.path.lexists(path):
                raise OSError(errno.EIO,
                              f"upload of {os.path.basename(path)} failed ({exc}) and tgfuse "
                              f"keeps a read-only placeholder. Remount tgfuse (or apply "
                              f"tgfuse-drop-failed-new-file.patch) and run again.") from exc
            last = exc
            say(f"  ! upload failed (attempt {attempt}/{a.retries}): {exc}")
            if attempt < a.retries:
                time.sleep(a.retry_wait)
            continue
        got = stat_size(path)
        if got != count:
            raise OSError(errno.EIO, f"size after commit is {got}, expected {count}")
        if a.spool_check and count >= 64 * MIB:
            freed = z.shutil.disk_usage(a.spool_dir).free - free_before
            if freed < count // 2:
                say(f"  ! only {freed // MIB} MiB of spool space was released; the file may "
                    f"not have been uploaded")
        stats["parts"] += 1
        stats["bytes"] += count
        say(f"  uploaded {os.path.basename(path)} ({count / MIB:.1f} MiB, "
            f"{time.monotonic() - t1:.0f}s)")
        pacer.after_commit(count)
        return h.hexdigest()
    raise last


def write_small(path, data: bytes, pacer):
    """Write a tiny file (a sidecar) and wait until tgfuse has uploaded it."""
    cur = stat_size(path)
    if cur is not None:
        if cur != len(data):
            say(f"  ! {os.path.basename(path)} already exists with different content; "
                f"left untouched")
        return
    pacer.acquire()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    os.write(fd, data)
    os.close(fd)
    pacer.after_commit(len(data))


def plan(rel, size, a):
    """(outdir, display name, part ranges, names to create, numbered) for one source file."""
    numbered = size > a.max_size
    d, fname = os.path.split(rel)
    outdir = os.path.join(a.dst, d) if d else a.dst
    base_s = os.fsdecode(z.fit_name(fname))
    ranges = part_ranges(size, a.part_bytes) if numbered else [(1, 0, size)]
    names = [base_s + f".part{i:03d}" if numbered else base_s for i, _, _ in ranges]
    return outdir, base_s, ranges, names, numbered


def copy_one(rel, size, a, pacer, stats, cache):
    outdir, base_s, ranges, names, numbered = plan(rel, size, a)
    want_side = numbered and a.sidecar

    def locate(name):
        """Path of an existing entry called `name` - or one that differs only in punctuation
        or Unicode form - otherwise the path where it would be created."""
        exact = os.path.join(outdir, name)
        if os.path.lexists(exact):
            return exact
        for actual in cache.norm(outdir).get(norm_name(name), ()):
            return os.path.join(outdir, actual)
        return exact

    if all(stat_size(locate(nm)) == n for nm, (_, _, n) in zip(names, ranges)) and (
            not want_side or all(stat_size(locate(nm + ".sha256")) is not None for nm in names)):
        stats["already"] += 1
        loose = [os.path.basename(locate(nm)) for nm in names if os.path.basename(locate(nm)) != nm]
        say(f"= {rel}: already complete, skipped" + (f" (existing as '{loose[0]}')" if loose else ""))
        return

    resuming = any(stat_size(locate(nm)) is not None for nm in names)  # our own partial upload
    if not resuming:
        cands = find_similar(a, cache, outdir, base_s, size, names)
        if cands:
            show_similar(rel, outdir, base_s, size, cands, len(ranges) if numbered else 1)
            if not confirm_upload(a):
                stats["similar_skipped"] += 1
                a.similar_skipped.append((rel, cands[0][1]))
                return
            stats["similar_uploaded"] += 1

    say(f"> {rel} ({size / MIB:.1f} MiB" + (f", {len(ranges)} parts)" if numbered else ")"))
    mkdirs_paced(outdir, pacer)
    for (i, off, n), nm in zip(ranges, names):
        path = locate(nm)
        say(f"  part {i}/{len(ranges)}" if numbered else "  copying")
        cur = stat_size(path)
        if cur is not None and os.path.basename(path) != nm:
            say(f"  found as '{os.path.basename(path)}' (same name apart from punctuation)")
        digest = None
        if cur is not None:
            if cur != n:
                hint = (" 0 bytes = a ghost entry tgfuse keeps after a failed upload; it "
                        "disappears when tgfuse is remounted." if cur == 0 else "")
                raise OSError(errno.EEXIST,
                              f"{nm} exists with {cur} bytes but {n} were expected (different "
                              f"--part-mib than before, or a leftover of a failed upload). "
                              f"Not touching it.{hint}")
            if not want_side or stat_size(locate(nm + ".sha256")) is not None:
                say("  already uploaded, skipped")
                stats["skipped_parts"] += 1
                continue
            say("  already uploaded; re-reading it once to create its .sha256 "
                "(use --no-sidecar to skip)")
            digest = hash_range(a, rel, off, n, not numbered)
        else:
            digest = upload_part(a, rel, off, n, not numbered, path, pacer, stats)
            cache.add(outdir, os.path.basename(path), n)
        if want_side:
            line = f"{digest}  {nm}\n".encode()
            side = locate(nm + ".sha256")
            write_small(side, line, pacer)
            cache.add(outdir, os.path.basename(side), len(line))
    stats["big" if numbered else "small"] += 1


def main(argv=None):
    a = parse_args(argv)
    try:
        items = list_files(a)
    except (RuntimeError, OSError, json.JSONDecodeError) as exc:
        say(f"ERROR: {exc}")
        return 1
    todo = [(r, s) for r, s in items if a.all or s > a.max_size]
    big = sum(1 for _, s in todo if s > a.max_size)
    say(f"{len(items)} files listed, {len(todo)} to handle here "
        f"({big} above {a.max_size // MIB} MiB, split into {a.part_bytes // MIB} MiB parts)")
    if a.dry_run:
        cache = DirCache()
        for rel, size in todo:
            outdir, base_s, ranges, names, numbered = plan(rel, size, a)
            say(f"  {size / MIB:10.1f} MiB  {len(ranges):3d} part(s)  {rel}")
            for ratio, name, esize in find_similar(a, cache, outdir, base_s, size, names)[:3]:
                say(f"      similar existing file: {name}  ({ratio:.2f}, {human(esize)})")
        return 0
    if not todo:
        return 0

    anc = os.path.abspath(a.dst)
    while not os.path.isdir(anc) and os.path.dirname(anc) != anc:
        anc = os.path.dirname(anc)
    if not a.allow_non_fuse and not z.is_fuse_mount(anc):
        say(f"ERROR: {anc} is not on a FUSE mount - refusing to write to local disk "
            f"(use --allow-non-fuse to override)")
        return 1
    try:
        z.check_space(a.spool_dir, 2 * a.part_bytes + a.reserve_bytes)
    except OSError as exc:
        say(f"ERROR: {exc.strerror or exc}")
        return 1

    pacer = z.Pacer(a.interval, a.burst, int(a.max_rate_mibps * MIB), a.tgfuse_log or None)
    stats = Counter()
    cache = DirCache()
    for i, (rel, size) in enumerate(todo, 1):
        say(f"[{i}/{len(todo)}]")
        try:
            copy_one(rel, size, a, pacer, stats, cache)
        except (OSError, RuntimeError, KeyboardInterrupt) as exc:
            say(f"\nERROR on '{rel}': {exc if str(exc) else type(exc).__name__}")
            say("Fix the cause and run the same command again: finished parts and files "
                "are skipped automatically.")
            say(f"\nparts-uploaded={stats['parts']} big-files-done={stats['big']} "
                f"small-files-done={stats['small']} already-complete={stats['already']}")
            return 1
    say(f"\nparts-uploaded={stats['parts']} big-files-done={stats['big']} "
        f"small-files-done={stats['small']} already-complete={stats['already']} "
        f"data={stats['bytes'] / MIB:.1f} MiB")
    if a.similar_skipped:
        say(f"\n{len(a.similar_skipped)} file(s) were NOT uploaded because a similar file exists:")
        for rel, existing in a.similar_skipped:
            say(f"  {rel}   ~   {existing}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
