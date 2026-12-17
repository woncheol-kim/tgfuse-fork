#!/usr/bin/env python3
"""Copy the files that `rclone copy --max-size=...` skips (too big for Telegram) into a
tgfuse mount, split into parts, reading each part from rclone with its own
`rclone cat --offset/--count` (nothing is stored locally except tgfuse's spool).

    SRC=TIMFBK2p:/dn/Boyoung
    DST=/home/ubuntu/dn/tgfuse_video/Boyoung
    rclone copy "$SRC" "$DST" --transfers=1 --max-size=2000M --progress
    TMPDIR=<tgfuse's TMPDIR> python3 tg_rclone_big_resume.py "$SRC" "$DST" --max-size 2000M

Each big file `dir/movie.mkv` becomes `dir/movie.mkv.part001`, `.part002`, ... and every
part gets `dir/movie.mkv.part001.sha256`. Restore and verify with:

    sha256sum -c movie.mkv.part*.sha256
    cat movie.mkv.part[0-9][0-9][0-9] > movie.mkv

Existing files: a file whose name matches an existing one exactly (or apart from
punctuation / Unicode form) and has the right size is skipped silently. Otherwise the file is
compared with the files already in the same directory, and you are asked on the terminal
whether to upload anyway (y) or skip (s) when
  * a file there has a SIMILAR name (and the same size, unless --similar-any-size), or
  * a file with the SAME EXTENSION exists that no file of the source accounts for (an
    "unmatched" file - typically the same file stored under a rewritten name).
Both names are shown one above the other with the differing characters marked.
See --similar, --similar-any-size, --no-same-ext and --on-similar.

While a file is transferring you can skip it: press `s` on the terminal (`q` skips it and stops
the run), or run `kill -USR1 <pid>` from another shell. A file that is still being read is simply
dropped; one whose upload is already running is cancelled by removing it (tgfuse cancels the
upload of a file that is unlinked). Parts of the file that were already uploaded stay.

A file that already exists at the destination as a SET OF PARTS (name.part001, name.part002, ...,
whatever part size was used and even if the name was rewritten) counts as present when the
parts are consecutive and add up to the file's size; an incomplete set is asked about.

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
import select
import shlex
import signal
import subprocess
import sys
import threading
import time
import unicodedata
from collections import Counter, namedtuple

try:
    import termios
    import tty
except ImportError:  # not a POSIX terminal
    termios = tty = None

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
    p.add_argument("--no-same-ext", dest="same_ext", action="store_false",
                   help="do not offer unmatched files of the same extension as candidates")
    p.add_argument("--same-ext-min", type=float, default=0.0, metavar="RATIO",
                   help="minimum name similarity for an unmatched same-extension file to be "
                        "offered (default %(default)s = any)")
    p.add_argument("--skip-list", metavar="FILE",
                   help="remember files you skipped with s/q in this file (one path per line) and "
                        "leave them out in later runs")
    p.add_argument("--no-skip-keys", dest="skip_keys", action="store_false",
                   help="do not listen for the s/q keys while a file transfers (kill -USR1 still works)")
    p.add_argument("--why", action="store_true",
                   help="for every file that is uploaded WITHOUT asking, print why nothing was "
                        "offered to compare with (what the directory holds and what was excluded)")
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
    if not 0 <= a.same_ext_min <= 1:
        p.error("--same-ext-min must be between 0 and 1")
    a.user_skipped = []     # files skipped while they were transferring
    a.similar_skipped = []  # (file, existing name) pairs the user chose to skip
    a.src_norms = {}        # source directory -> normalised names of all its files
    return a


def say(msg=""):
    print(msg, file=sys.stderr, flush=True)


class SkipFile(Exception):
    """The user asked to skip the file that is being transferred."""


class Control:
    """Skip / stop requests while a file transfers.

    `s` on the terminal skips the current file, `q` skips it and stops the run; SIGUSR1 skips the
    current file and works without a terminal. The keys are only listened for while a file is
    being transferred (not while y/s questions are asked)."""

    def __init__(self):
        self.skip = threading.Event()
        self.stop = threading.Event()
        self._halt = threading.Event()

    def request(self, stop=False):
        if stop:
            self.stop.set()
        self.skip.set()

    def check(self):
        if self.skip.is_set():
            raise SkipFile()

    @contextlib.contextmanager
    def watching(self, keys=True):
        self.skip.clear()
        fd, saved, thread = None, None, None
        if keys and termios and sys.stdin is not None and hasattr(sys.stdin, "isatty") and sys.stdin.isatty():
            try:
                fd = sys.stdin.fileno()
                saved = termios.tcgetattr(fd)
                tty.setcbreak(fd)  # keep Ctrl-C working, no echo, no Enter needed
            except (termios.error, OSError, ValueError, AttributeError):
                fd = None
        self._halt.clear()
        if fd is not None:
            thread = threading.Thread(target=self._listen, args=(fd,), daemon=True)
            thread.start()
        try:
            yield
        finally:
            self._halt.set()
            if thread:
                thread.join(timeout=1)
            if fd is not None:
                termios.tcflush(fd, termios.TCIFLUSH)  # drop keys typed in the meantime
                termios.tcsetattr(fd, termios.TCSADRAIN, saved)

    def _listen(self, fd):
        while not self._halt.is_set():
            ready, _, _ = select.select([fd], [], [], 0.2)
            if not ready:
                continue
            try:
                key = os.read(fd, 1)
            except OSError:
                return
            if key in (b"s", b"S"):
                say("  -> skip requested")
                self.request()
            elif key in (b"q", b"Q"):
                say("  -> stop requested: skipping this file and ending the run")
                self.request(stop=True)


CTRL = Control()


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


PARTSET_RE = re.compile(r"^(.*)_part(\d{3})$")  # matched against a normalised name


def ext_of(name):
    """Lower-case extension including the dot ('' when there is none)."""
    ext = os.path.splitext(name)[1].casefold()
    return ext if len(ext) > 1 else ""


class _Dir:
    def __init__(self):
        self.names = {}     # name -> size
        self.norm = {}      # normalised name -> [names]
        self.nm_norm = {}   # name -> normalised name
        self.by_size = {}   # size -> [names]
        self.by_ext = {}    # extension -> [names]
        self.partsets = {}  # normalised base name -> {part number: (name, size)}
        self.created = set()  # created by this run
        self.claimed = set()  # existing files the user already matched with a source file

    def put(self, name, size):
        old = self.names.get(name)
        if old is not None and name in self.by_size.get(old, ()):
            self.by_size[old].remove(name)
        self.names[name] = size
        nn = self.nm_norm[name] = norm_name(name)
        if name not in self.norm.setdefault(nn, []):
            self.norm[nn].append(name)
        self.by_size.setdefault(size, []).append(name)
        ext = ext_of(name)
        if ext and name not in self.by_ext.setdefault(ext, []):
            self.by_ext[ext].append(name)
        m = PARTSET_RE.match(nn)
        if m:
            self.partsets.setdefault(m.group(1), {})[int(m.group(2))] = (name, size)


class DirCache:
    """Snapshot of a directory (file name -> size), kept up to date as this run creates files,
    so a run over many files does not rescan the directory for every one of them."""

    def __init__(self):
        self._dirs = {}

    def dir(self, path):
        if path not in self._dirs:
            d = self._dirs[path] = _Dir()
            try:
                with os.scandir(path) as it:
                    for e in it:
                        try:
                            if e.is_file(follow_symlinks=False):
                                d.put(e.name, e.stat(follow_symlinks=False).st_size)
                        except OSError:
                            continue
            except OSError:
                pass
        return self._dirs[path]

    def names(self, path):
        return self.dir(path).names

    def norm(self, path):
        return self.dir(path).norm

    def add(self, path, name, size):
        d = self.dir(path)
        d.put(name, size)
        d.created.add(name)


PART_RE = re.compile(r"\.part\d{3}$")


Cand = namedtuple("Cand", "ratio name size kind parts is_set")  # parts: actual names to mark as taken


def find_candidates(a, cache, outdir, rel_dir, upload_name, size, own_names, diag=None):
    """Existing files - and existing SETS of parts (name.part001, ...) - of `outdir` that may be
    the file we are about to upload under another name, best first. kind is 'similar' (similar
    name, same size unless --similar-any-size) or 'extension' (same extension, nothing in the
    source accounts for it).

    Never offered: our own parts, anything another file of the source accounts for (same name
    apart from punctuation), files this run created, files the user already matched.
    `diag`, if given, is filled with what was seen and why things were left out."""
    d = cache.dir(outdir)
    up = norm_name(upload_name)
    own = {norm_name(n) for n in own_names} | {norm_name(n + ".sha256") for n in own_names}
    explained = a.src_norms.get(rel_dir, set()) - {up}
    ext = ext_of(upload_name)

    def reason(name):
        nn = d.nm_norm[name]
        if PARTSET_RE.match(nn):
            return "part"
        if name.endswith(".sha256") and not upload_name.endswith(".sha256"):
            return "sidecar"
        if nn in own:
            return "own"
        if nn in explained:
            return "explained"
        if name in d.created:
            return "created"
        if name in d.claimed:
            return "claimed"
        return None

    def ratio_of(norm):
        return difflib.SequenceMatcher(None, up, norm, autojunk=False)

    found = {}
    pool = d.names if a.similar_any_size else {n: d.names[n] for n in d.by_size.get(size, ())}
    if a.similar > 0:                                   # (A) similar name
        for name in pool:
            if reason(name):
                continue
            sm = ratio_of(d.nm_norm[name])
            if sm.real_quick_ratio() < a.similar or sm.quick_ratio() < a.similar:
                continue
            r = sm.ratio()
            if r >= a.similar:
                found[name] = Cand(r, name, d.names[name], "similar", [name], False)
    if a.same_ext and ext:                              # (B) unmatched file of the same extension
        for name in d.by_ext.get(ext, ()):
            if name not in found and not reason(name):
                r = ratio_of(d.nm_norm[name]).ratio()
                if r >= a.same_ext_min:
                    found[name] = Cand(r, name, d.names[name], "extension", [name], False)

    set_info = []                                       # sets of parts, e.g. Name.mkv.part001 ...
    for base_norm, parts in d.partsets.items():
        names = [n for n, _ in parts.values()]
        first = parts[min(parts)][0]
        base = re.sub(r"[._]part\d{3}$", "", first)
        total = sum(sz for _, sz in parts.values())
        skip = ("own" if base_norm == up else "explained" if base_norm in explained
                else "taken" if any(n in d.created or n in d.claimed for n in names) else None)
        set_info.append((base, base_norm, skip))
        if skip:
            continue
        r = ratio_of(base_norm).ratio()
        kind = None
        if a.similar > 0 and r >= a.similar and (a.similar_any_size or total == size):
            kind = "similar"
        elif a.same_ext and ext and ext_of(base) == ext and r >= a.same_ext_min:
            kind = "extension"
        if kind:
            found[("set", base_norm)] = Cand(r, base, total, kind, names, True)

    if diag is not None:
        names = list(d.names)
        diag["entries"] = len(names)
        diag["same_ext"] = sum(1 for n in names if ext and ext_of(n) == ext and not PARTSET_RE.match(d.nm_norm[n]))
        counts = Counter(reason(n) for n in names if ext and ext_of(n) == ext and not PARTSET_RE.match(d.nm_norm[n]))
        diag["ext_reasons"] = {k: v for k, v in counts.items() if k}
        diag["sets"] = len(set_info)
        diag["sets_skipped"] = Counter(sk for _, _, sk in set_info if sk)
        best = [(ratio_of(d.nm_norm[n]).ratio(), n) for n in names if not reason(n)]
        best += [(ratio_of(bn).ratio(), b + " (set of parts)") for b, bn, sk in set_info if not sk]
        diag["best"] = sorted(best, reverse=True)[:3]
    return sorted(found.values(), key=lambda c: (-c.ratio, c.kind != "similar", c.name))


def say_why(outdir, upload_name, diag):
    ext = ext_of(upload_name) or "(no extension)"
    say(f"  (why nothing was offered, directory {outdir}: {diag['entries']} file(s))")
    reasons = diag["ext_reasons"]
    say(f"    with extension {ext}: {diag['same_ext']}"
        + (f"  -> excluded: " + ", ".join(f"{v} {k}" for k, v in sorted(reasons.items())) if reasons else ""))
    if diag["sets"]:
        sk = diag["sets_skipped"]
        say(f"    sets of parts: {diag['sets']}" + (" -> excluded: " + ", ".join(f"{v} {k}" for k, v in sorted(sk.items())) if sk else ""))
    if diag["best"]:
        say("    closest remaining names: " + ", ".join(f"{n} ({r:.2f})" for r, n in diag["best"]))
    else:
        say("    nothing left to compare with")


def partset_state(cache, outdir, upload_name, size):
    """State of an existing set of parts of `upload_name`: None if there is none, otherwise
    (complete?, count, total size, first name, last name, missing numbers)."""
    parts = cache.dir(outdir).partsets.get(norm_name(upload_name))
    if not parts:
        return None
    nums = sorted(parts)
    missing = [i for i in range(1, nums[-1] + 1) if i not in parts]
    total = sum(sz for _, sz in parts.values())
    complete = not missing and nums[0] == 1 and total == size
    return complete, len(nums), total, parts[nums[0]][0], parts[nums[-1]][0], missing


def show_partset(outdir, upload_name, size, state):
    _, count, total, first, last, missing = state
    base = re.sub(r"[._]part\d{3}$", "", first)
    ma, mb = diff_marks(upload_name, base)
    say("")
    say(f"? A set of parts of this file already exists but is incomplete")
    say(f"  directory : {outdir}")
    say(f"  to upload : {upload_name}   [{human(size)}]")
    if ma:
        say(f"              {mark_line(upload_name, ma)}")
    say(f"  existing  : {first} ... {last}   [{count} part(s), {human(total)} of {human(size)}"
        + (f", missing part {', '.join(map(str, missing))}" if missing else "") + "]")
    if mb:
        say(f"              {mark_line(base, mb)}")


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


def show_similar(outdir, upload_name, size, cands, nparts):
    c = cands[0]
    ma, mb = diff_marks(upload_name, c.name)
    split = f", will be split into {nparts} parts" if nparts > 1 else ""
    stored = f" - stored as {len(c.parts)} parts" if c.is_set else ""
    say("")
    if c.kind == "similar":
        say(f"? A similar file already exists{stored} (similarity {c.ratio:.2f})")
    else:
        say(f"? A file with the same extension ({ext_of(upload_name)}) exists{stored} that no source file "
            f"accounts for (similarity {c.ratio:.2f})")
    say(f"  directory : {outdir}")
    say(f"  to upload : {upload_name}   [{human(size)}{split}]")
    if ma:
        say(f"              {mark_line(upload_name, ma)}")
    what = f"{len(c.parts)} parts, {human(c.size)} in total" if c.is_set else human(c.size)
    say(f"  existing  : {c.name}   [{what}]" + ("" if c.size == size else "   <- size differs"))
    if mb:
        say(f"              {mark_line(c.name, mb)}")
    if len(cands) > 1:
        others = ", ".join(f"{o.name}{' (parts)' if o.is_set else ''} ({o.ratio:.2f})" for o in cands[1:4])
        say(f"  also      : {others}" + (" ..." if len(cands) > 4 else ""))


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
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=errf, stdin=subprocess.DEVNULL, bufsize=0)
    total = 0
    try:
        while True:
            CTRL.check()  # skip requested?
            if not select.select([proc.stdout], [], [], 0.25)[0]:
                continue  # nothing yet (a slow source); look at the skip flag again
            c = proc.stdout.read(CHUNK)  # unbuffered: whatever is available, at most CHUNK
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


def commit_file(fd, path):
    """close() the file - this is what makes tgfuse upload it - in a worker thread, so that a skip
    request can still be handled. A skip removes the file: tgfuse cancels the running upload of a
    file that is unlinked. Returns True when the upload was cancelled (the file is gone)."""
    result = {}

    def work():
        try:
            os.close(fd)
        except BaseException as exc:  # reported in the calling thread
            result["exc"] = exc

    worker = threading.Thread(target=work, daemon=True)
    worker.start()
    removing = False
    while worker.is_alive():
        worker.join(0.25)
        if worker.is_alive() and CTRL.skip.is_set() and not removing:
            removing = True
            say("  -> cancelling the upload (removing the file)")
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError as exc:
                say(f"  ! could not cancel it ({exc}); waiting for the upload to finish")
    gone = removing and not os.path.lexists(path)
    if "exc" in result and not gone:
        raise result["exc"]
    return gone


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

        if CTRL.skip.is_set():
            discard_uncommitted(fd, path)
            raise SkipFile()
        pacer.acquire()  # rclone has exited: the source connection is no longer idle
        if CTRL.skip.is_set():
            discard_uncommitted(fd, path)
            raise SkipFile()
        free_before = z.shutil.disk_usage(a.spool_dir).free
        t1 = time.monotonic()
        try:
            # blocks until tgfuse uploaded the file and dropped its spool copy (or it was skipped)
            if commit_file(fd, path):
                raise SkipFile()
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


def make_locate(cache, outdir):
    def locate(name):
        """Path of an existing entry called `name` - or one that differs only in punctuation
        or Unicode form - otherwise the path where it would be created."""
        exact = os.path.join(outdir, name)
        if os.path.lexists(exact):
            return exact
        for actual in cache.norm(outdir).get(norm_name(name), ()):
            return os.path.join(outdir, actual)
        return exact
    return locate


def is_complete(a, ranges, names, numbered, locate):
    """True when every part (and sidecar) already exists with the expected size."""
    want_side = numbered and a.sidecar
    return all(stat_size(locate(nm)) == n for nm, (_, _, n) in zip(names, ranges)) and (
        not want_side or all(stat_size(locate(nm + ".sha256")) is not None for nm in names))


def copy_one(rel, size, a, pacer, stats, cache):
    outdir, base_s, ranges, names, numbered = plan(rel, size, a)
    want_side = numbered and a.sidecar
    locate = make_locate(cache, outdir)

    if is_complete(a, ranges, names, numbered, locate):
        stats["already"] += 1
        loose = [os.path.basename(locate(nm)) for nm in names if os.path.basename(locate(nm)) != nm]
        say(f"= {rel}: already complete, skipped" + (f" (existing as '{loose[0]}')" if loose else ""))
        return

    # our own partial upload: some of OUR parts exist with the expected size
    resuming = any(stat_size(locate(nm)) == n for nm, (_, _, n) in zip(names, ranges))
    if not resuming:
        ps = partset_state(cache, outdir, base_s, size)
        if ps and not ps[0] and any(stat_size(locate(nm)) is not None for nm in names):
            ps = None  # our own part names are taken by a wrong-size file: reported as a conflict below
        if ps and ps[0]:
            stats["already"] += 1
            say(f"= {rel}: already present as {ps[1]} part(s) ('{ps[3]}' ... '{ps[4]}'), skipped")
            return
        if ps:
            show_partset(outdir, base_s, size, ps)
            if not confirm_upload(a):
                stats["similar_skipped"] += 1
                a.similar_skipped.append((rel, ps[3]))
                return
            stats["similar_uploaded"] += 1
        diag = {} if a.why else None
        cands = [] if ps else find_candidates(a, cache, outdir, os.path.dirname(rel), base_s, size, names, diag)
        if cands:
            show_similar(outdir, base_s, size, cands, len(ranges) if numbered else 1)
            if not confirm_upload(a):
                stats["similar_skipped"] += 1
                a.similar_skipped.append((rel, cands[0].name))
                cache.dir(outdir).claimed.update(cands[0].parts)  # do not offer it for other files
                return
            stats["similar_uploaded"] += 1
        elif diag:
            say(f"? {rel}")
            say_why(outdir, base_s, diag)

    say(f"> {rel} ({size / MIB:.1f} MiB" + (f", {len(ranges)} parts)" if numbered else ")"))
    uploaded = []
    try:
        with CTRL.watching(a.skip_keys):
            transfer(rel, a, pacer, stats, cache, outdir, ranges, names, numbered, want_side, locate, uploaded)
    except SkipFile:
        if uploaded:
            say(f"  ! parts of this file that were already uploaded stay: {', '.join(uploaded)}")
        raise
    stats["big" if numbered else "small"] += 1


def transfer(rel, a, pacer, stats, cache, outdir, ranges, names, numbered, want_side, locate, uploaded):
    mkdirs_paced(outdir, pacer)
    for (i, off, n), nm in zip(ranges, names):
        CTRL.check()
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
            uploaded.append(os.path.basename(path))
        if want_side:
            line = f"{digest}  {nm}\n".encode()
            side = locate(nm + ".sha256")
            write_small(side, line, pacer)
            cache.add(outdir, os.path.basename(side), len(line))


def main(argv=None):
    a = parse_args(argv)
    try:
        items = list_files(a)
    except (RuntimeError, OSError, json.JSONDecodeError) as exc:
        say(f"ERROR: {exc}")
        return 1
    for r, _ in items:  # every source file, whatever its size: it accounts for a file at the destination
        a.src_norms.setdefault(os.path.dirname(r), set()).add(norm_name(os.path.basename(r)))
    todo = [(r, s) for r, s in items if a.all or s > a.max_size]
    big = sum(1 for _, s in todo if s > a.max_size)
    say(f"{len(items)} files listed, {len(todo)} to handle here "
        f"({big} above {a.max_size // MIB} MiB, split into {a.part_bytes // MIB} MiB parts)")
    if a.dry_run:
        cache = DirCache()
        counts = Counter()
        for rel, size in todo:
            outdir, base_s, ranges, names, numbered = plan(rel, size, a)
            locate = make_locate(cache, outdir)
            mb, parts = f"{size / MIB:10.1f} MiB", f"{len(ranges):3d} part(s)"
            if is_complete(a, ranges, names, numbered, locate):
                loose = [os.path.basename(locate(nm)) for nm in names if os.path.basename(locate(nm)) != nm]
                note = f" (existing as '{loose[0]}')" if loose else ""
                say(f"  =  {mb}  {parts}  already present, would skip{note}: {rel}")
                counts["skip"] += 1
                continue
            existing = [(nm, stat_size(locate(nm)), n) for nm, (_, _, n) in zip(names, ranges)
                        if stat_size(locate(nm)) is not None]
            ps = None if any(have == n for _, have, n in existing) else partset_state(cache, outdir, base_s, size)
            if ps and ps[0]:
                say(f"  =  {mb}  {parts}  already present as {ps[1]} part(s) "
                    f"('{ps[3]}' ... '{ps[4]}'), would skip: {rel}")
                counts["skip"] += 1
                continue
            if ps and not ps[0] and existing:
                ps = None  # name clash: reported as a conflict below
            if ps:
                say(f"  ?  {mb}  {parts}  incomplete set of {ps[1]} part(s) exists "
                    f"({human(ps[2])} of {human(size)}), would ask: {rel}")
                counts["ask"] += 1
                continue
            wrong = [(nm, have, n) for nm, have, n in existing if have != n]
            if wrong:
                say(f"  !  {mb}  {parts}  '{wrong[0][0]}' exists with {wrong[0][1]} bytes instead of "
                    f"{wrong[0][2]} - the real run would stop here: {rel}")
                counts["conflict"] += 1
                continue
            if existing:
                say(f"  ~  {mb}  {parts}  would resume ({len(existing)} part(s) already there): {rel}")
                counts["resume"] += 1
                continue
            diag = {} if a.why else None
            cands = find_candidates(a, cache, outdir, os.path.dirname(rel), base_s, size, names, diag)
            say(f"  +  {mb}  {parts}  would upload" + (" (after asking, see below)" if cands else "") + f": {rel}")
            counts["ask" if cands else "upload"] += 1
            for c in cands[:3]:
                what = "similar existing file" if c.kind == "similar" else "unmatched same-extension file"
                say(f"        {what}: {c.name}{' (stored as parts)' if c.is_set else ''}  ({c.ratio:.2f}, {human(c.size)})")
            if diag and not cands:
                say_why(outdir, base_s, diag)
        say(f"\nwould upload={counts['upload']} ask={counts['ask']} resume={counts['resume']} "
            f"skip={counts['skip']} conflict={counts['conflict']}")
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

    listed = set()
    if a.skip_list and os.path.exists(a.skip_list):
        with open(a.skip_list, encoding="utf-8") as f:
            listed = {line.rstrip("\n") for line in f if line.strip()}
    old_handler = None
    if hasattr(signal, "SIGUSR1") and threading.current_thread() is threading.main_thread():
        old_handler = signal.signal(signal.SIGUSR1, lambda *_: CTRL.request())
    keys = "press s to skip the file that is transferring, q to skip it and stop; or " \
        if a.skip_keys and termios and sys.stdin is not None and sys.stdin.isatty() else ""
    say(f"({keys}run `kill -USR1 {os.getpid()}` to skip the current file)")
    CTRL.stop.clear()
    try:
        return run_all(a, todo, pacer, stats, cache, listed)
    finally:
        if old_handler is not None:
            signal.signal(signal.SIGUSR1, old_handler)


def run_all(a, todo, pacer, stats, cache, listed):
    not_looked_at = None
    for i, (rel, size) in enumerate(todo, 1):
        say(f"[{i}/{len(todo)}]")
        if rel in listed:
            say(f"- {rel}: in the skip list, skipped")
            continue
        try:
            copy_one(rel, size, a, pacer, stats, cache)
        except SkipFile:
            stats["user_skipped"] += 1
            a.user_skipped.append(rel)
            say(f"  -> skipped by you: {rel}")
            if a.skip_list:
                with open(a.skip_list, "a", encoding="utf-8") as f:
                    f.write(rel + "\n")
            if CTRL.stop.is_set():
                not_looked_at = len(todo) - i
                break
            continue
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
    if not_looked_at is not None:
        say(f"\nStopped at your request; {not_looked_at} more file(s) were not looked at.")
    if a.user_skipped:
        say(f"\n{len(a.user_skipped)} file(s) were skipped while transferring:")
        for rel in a.user_skipped:
            say(f"  {rel}")
        say("  (without --skip-list a new run offers them again and resumes partly uploaded ones)")
    if a.similar_skipped:
        say(f"\n{len(a.similar_skipped)} file(s) were NOT uploaded because a similar file exists:")
        for rel, existing in a.similar_skipped:
            say(f"  {rel}   ~   {existing}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
