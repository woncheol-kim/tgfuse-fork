# forked by WonCheol Kim

Fork changes include incremental channel sync (see **Automatic synchronization**
below), the rclone helper scripts `tg_rclone_big.py` /
`tg_rclone_big_resume.py` (see **Copying large files from rclone** below), and
`cpjson.py`, a mountless uploader driven by an rclone listing JSON (see
**Copying without a mount: cpjson.py** below).

# tgfuse

TelegramFS `tgfuse` is a FUSE-based filesystem that allows you to mount a Telegram chat `channel` as a local directory on your machine. You can then browse, open, and `optionally` write files directly to Telegram, as if they were stored locally on your disk.

### Initial Setup

1. **Clone the repository**: Clone this repository using `git clone`.
2. **Install fuse3 on your distribution**:
    - fedora: `sudo dnf install fuse3-devel`
    - debian: `sudo apt-get install libfuse3-dev`
    - arch: `sudo pacman -S fuse3`
2. **Download Dependencies**: Download the required dependencies into the Virtual Environment `venv` using `uv`.

```shell
git clone https://github.com/ergolyam/tgfuse.git
cd tgfuse
python -m venv .venv
.venv/bin/python -m pip install uv
.venv/bin/python -m uv sync
```

### Deploy

- Create mount directory:
    ```bash
    mkdir /path/to/mount
    ```

- Run the bot:
    ```bash
    TG_ID="your_telegram_api_id" TG_HASH="your_telegram_api_hash" CHAT_ID="your_channel_id" uv run tgfuse /path/to/mount
    ```
    - *if something goes wrong, use it: `fusermount -u /path/to/mount`*

- Other working env's:
    ```env
    LOG_LEVEL="INFO"
    TG_ID="your_telegram_api_id"
    TG_HASH="your_telegram_api_hash"
    TG_TOKEN="your_telegram_bot_token" # if you don't have one, it's userbot.
    CHAT_ID="your_channel_id"
    TG_UPLOAD_WORKERS="4" # parallel Telegram upload workers for large files
    TG_UPLOAD_BUFFER_PARTS="16" # queued 512 KiB upload parts kept in memory
    TG_SYNC_INTERVAL_SECONDS="30" # incremental sync interval (new messages only)
    TG_SYNC_FULL_INTERVAL_SECONDS="21600" # full reconciliation interval, 0 disables
    ```

### Features

- **Channel as network drive**: Mount a Telegram channel as a local directory using pyfuse3.
- **Read-only or read/write**: If you have permissions to send messages in the specified chat/channel, the filesystem will act in read-write mode. Otherwise, it automatically becomes read-only.
- **Automatic synchronization**: After the initial full scan, periodic sync is incremental — only messages newer than the highest message ID seen so far are fetched (every `TG_SYNC_INTERVAL_SECONDS`, default 30s), so new files appear within about one interval instead of after a whole-channel rescan. A full reconciliation that also notices deletions/edits of old messages runs every `TG_SYNC_FULL_INTERVAL_SECONDS` (default 6h, `0` disables it after the initial scan). While mounted, `kill -USR1 <pid>` triggers an immediate incremental sync and `kill -USR2 <pid>` a full reconciliation.
- **Persistent directories**: Nested and empty directories are restored from versioned metadata stored in Telegram document captions.
- **Unmanaged compatibility directory**: The permanent root-level `unmanaged/` directory contains Telegram documents without valid `tgfuse:v1:` metadata. Files written there are uploaded without a tgfuse caption for compatibility with the original flat filesystem.
- **Lazy streamed downloads**: Files are read from Telegram on demand with bounded read-ahead for sequential media playback.
- **On-demand uploads**: When creating or modifying files, they are uploaded back to the Telegram chat. Removing a file cancels its pending or active upload, including queued large-file chunks.
- **Multiple Client Support**: Enjoy the flexibility to connect to Telegram in two distinct ways.
    - **Userbot Support**: Use your personal Telegram account (userbot) to access all available features when needed.  
    - **Bot Token Support**: Alternatively, utilize a dedicated bot token for accessing Telegram content, offering a robust and controlled method for managing your channels.

### Copying large files from rclone

Two helper scripts copy files from an rclone remote into a tgfuse mount,
splitting files that are too big for Telegram. They complement an
`rclone copy --max-size=...` run, which skips those files:

```bash
SRC=remote:/path/to/source
DST=/path/to/mount/destination
rclone copy "$SRC" "$DST" --transfers=1 --max-size=2000M --progress
TMPDIR=<tgfuse's TMPDIR> python3 tg_rclone_big.py "$SRC" "$DST" --max-size 2000M
```

- Files larger than `--max-size` (default `2000M`) are split into
  1900 MiB parts (3900 MiB with `--premium`, or set `--part-mib`):
  `dir/movie.mkv` becomes `dir/movie.mkv.part001`, `.part002`, ..., each
  with a `movie.mkv.part001.sha256` sidecar unless `--no-sidecar` is given.
  Restore with `sha256sum -c movie.mkv.part*.sha256` and
  `cat movie.mkv.part[0-9][0-9][0-9] > movie.mkv`.
- Each part is read with its own `rclone cat --offset/--count`, fully read
  before its upload starts, so nothing is stored locally except tgfuse's
  spool (point `TMPDIR` at the same spool filesystem tgfuse uses). The
  script refuses to write to a non-FUSE destination and checks spool space
  before starting.
- A file that already exists with the same name (or a name differing only
  in punctuation / Unicode form) and the right size is skipped, and
  re-running after an interruption skips parts that are already uploaded.
  An existing part with an unexpected size is reported and left untouched.
- If the destination directory holds a similarly named file of the same
  size, the script asks on the terminal whether to upload anyway or skip
  (`--similar`, `--similar-any-size`, `--on-similar` control this).
- `--all` also copies the small files, `--dry-run` only lists what would
  be done, and `--interval` / `--burst` / `--max-rate-mibps` pace uploads.
  Both scripts need `zip_to_tgfuse.py` in the same directory.

`tg_rclone_big_resume.py` is the later, extended version of the same
script (it was developed as `tg_rclone_big.py` and then renamed; the
current `tg_rclone_big.py` is the earlier version, restored). It takes the
same arguments plus:

- An existing set of parts (`name.part001`, `name.part002`, ...) counts as
  the file being present when the parts are consecutive and add up to the
  file's size, whatever part size was used and even if the name was
  rewritten; an incomplete set is asked about instead of erroring.
- Unmatched destination files with the same extension are also offered as
  similar-file candidates (`--no-same-ext`, `--same-ext-min`).
- A file being transferred can be skipped with the `s` key (`q` also stops
  the run) or `kill -USR1 <pid>` sent to the script; `--skip-list FILE`
  remembers skipped files across runs, and `--why` explains uploads that
  were not asked about. Note the script's `SIGUSR1` is unrelated to the
  mount process's `SIGUSR1` sync trigger above.

### Copying without a mount: cpjson.py

`cpjson.py` copies a directory tree into a Telegram channel **without any
FUSE mount**. It writes the same `tgfuse:v1:` caption metadata as the mount,
so a later tgfuse mount of the channel sees the uploaded structure as-is.
Use it on a server where mounting is unavailable or unwanted, or to upload
in parallel with a mount elsewhere.

The file list and directory structure come from an rclone `lsjson -R` JSON
file; file contents are fetched from an rclone remote path or a local
directory. Configuration lives in `cpjson.conf` (`KEY = value` lines:
`LISTING_JSON`, `LISTING_PREFIX`, `SOURCE`, `TARGET_DIR`, `CHAT_ID`,
state/staging/session paths, pacing, size filters); the script looks for
`--config PATH`, `$CPJSON_CONF`, `./cpjson.conf`, then `cpjson.conf` next
to itself, and any omitted key keeps the default built into the script.
Unknown keys warn and are ignored rather than aborting the run; values
are forgiving (`true`/`false`, unquoted strings, and quoted numbers such
as `CHAT_ID = "-100..."` all work), and `PART_BYTES` /
`SPLIT_THRESHOLD_BYTES` can override the split size and threshold. It needs Python 3.11+,
`pyrofork` (`pip install pyrofork`), rclone if `SOURCE` is a remote, and
`TG_ID` / `TG_HASH` / `TG_TOKEN` in the environment (the bot must be a
channel admin). Generate the listing and run:

```bash
rclone lsjson -R --no-mimetype --no-modtime remote:/path/to/source > listing.json
# edit LISTING_JSON / SOURCE / TARGET_DIR / CHAT_ID in cpjson.conf
./cpjson.py --dry-run   # print the plan from the JSON only
./cpjson.py
```

`LISTING_JSON` and `SOURCE` must describe the same root: paths in the JSON
are taken as relative to `SOURCE`, and the tree is created under
`TARGET_DIR` (a single folder name in the channel root; nested names such
as `video/2018` are not supported). If the JSON was generated from a
parent of the directory you want — e.g. `rclone lsjson -R remote:/dn`
while copying only `/dn/video` — set `LISTING_PREFIX = "video"` with
`SOURCE = "remote:/dn/video"` and `TARGET_DIR = "video"`: only entries
under `video/` are used, the prefix is stripped, and
`/dn/video/2018/...` lands in the channel as `/video/2018/...`.

The destination structure does not need to exist beforehand: missing
directory markers (including for empty directories) are created,
parent-first, before any file is uploaded. Each marker is one Telegram
message, so at the default 3-second pacing a tree of 420 directories
takes roughly 21 minutes just to create. Use a separate `STATE_FILE`
(and preferably a separate `STAGING_DIR`) per channel and per tree:
reusing a state file from another channel would apply that channel's
scan cache and completion records here and skip files that are not
actually present. A fresh session directory is fine; the script primes
its channel-peer cache itself, which also covers pyrogram versions that
reject modern channel ids when the peer is not yet cached.

- Before uploading, the channel is scanned (bot-mode message-ID chunks) and
  existing directory markers and files are indexed. A file whose name and
  size already exist under the same directory is skipped. Telegram
  truncates long document names (observed at 69 characters, keeping the
  extension) and may normalise punctuation, so existing-file matching
  also accepts a name as the same file when the extension is the same,
  the size (and parent directory) match, and the alphanumeric-only
  stems are equal, one is a long prefix of the other, or they are
  broadly similar (similarity at least 0.8, with the same digit
  sequences, so numbered siblings such as `Track 01`/`Track 02` never
  match each other); the size-mismatch prompt only fires on the
  equal/prefix forms, not on broad similarity alone. Two distinct long
  names that truncate to the same stored name are both kept in the
  index. The scan is
  cached in the state file with a message-ID watermark, so reruns only
  fetch newer messages; `--rescan` forces a full scan.
- The directory structure follows the markers already in the channel. On
  any mismatch (same path under a different directory id, a marker with an
  unexpected parent, an orphaned marker, an existing file part with an
  unexpected size) the run pauses and asks what to do: use the existing
  entry, re-send the marker (repair), skip the subtree/file, upload anyway,
  or quit.
- While a file is transferring (downloading, waiting out a FloodWait, or
  uploading), pressing `s` pauses and asks whether to skip the current
  file manually, skip its whole subdirectory, continue it, or quit.
  Manually skipped files and subdirectories are remembered in the state
  file.
- Progress is shown in real time on two lines (upload above, download
  below): current file and part, download/upload percentage, speed and
  ETA.
- Dropped Telegram connections (`Connection lost`) during scan, upload
  or send are retried with backoff for up to about 30 minutes instead of
  aborting the run; message sends reuse a fixed `random_id` across those
  retries so a lost response cannot post the file twice.
- Each file is downloaded whole first (resumable staging, prefetched ahead
  of the upload) and split only if its actual size exceeds 2000 MiB, into
  1,992,294,400-byte parts named `filename.ext.part.001`, `.part.002`, ...
  (note the extra dot compared with `tg_rclone_big.py`'s `.part001`).
  Files already in the channel as an older unconditional split (e.g.
  1800 MiB `.part001` chunks, including files that never needed splitting)
  are recognised, including when a long part name was truncated or
  normalised in the channel: a complete contiguous part set summing to
  the file size is skipped, a contiguous prefix is resumed in the same
  part size and naming, and a broken set pauses and asks before
  duplicating anything.
  Zero-byte files are skipped, as Telegram cannot store them.
  `STAGING_BUDGET_GB` only pauses prefetch downloads; it is not a hard
  cap on staging disk use. A file larger than the budget is still
  downloaded whole once staging is empty, and while a split file uploads,
  one part temp file (up to ~1.86 GiB) sits next to the whole staged
  file, so peak staging use is roughly the largest split file plus one
  part. Prefetch accounting counts those part temp files too.
  `SPLIT_TMP_DIR` moves the part temp files elsewhere (default: inside
  `STAGING_DIR`); pointing it at a tmpfs such as `/tmp` keeps the slice
  write and the upload read off disk and out of the staging budget, at
  the cost of up to one part (~1.86 GiB) of RAM/tmpfs space. Check
  `df -h /tmp` first: if `/tmp` is disk-backed there is no gain.
  `MIN_FILE_SIZE_BYTES` / `MAX_FILE_SIZE_BYTES` / `DEFER_IMAGES` restrict a
  run to e.g. large files only (`MIN_FILE_SIZE_BYTES = 20971521` for
  >20 MiB), complementing a small-file run elsewhere.
- After each marker and file-part upload, the returned message itself is
  checked against what was sent (directory id/parent/name, or
  parent/file name/size, with truncated/normalised file names accepted
  as above); it is fetched back by id only if that check fails. This
  catches the case where a concurrent
  uploader using the same bot makes the send response point at the other
  uploader's message, which would otherwise record a file as uploaded
  while it never landed in the channel. On mismatch the run pauses and
  asks whether to re-upload, continue, or quit.
- Nothing is ever deleted from the channel, and interrupting and rerunning
  resumes from the state file plus the channel scan.

Caution: run only one uploader per bot/channel at a time if you can.
Concurrent uploaders sharing one bot can lose or misrecord messages (see
the verification above), contend for FloodWait limits, and see each
other's work only after a rescan. If several must run at once, give them
disjoint directory trees, prefer "use existing"/"skip" over marker repair
while others are uploading, and reconcile the channel against the state
files with a full scan after all of them finish.

### Disclaimer

- **We do not recommend using your personal Telegram account for this project**. There is a potential risk that your account might be flagged or suspended due to excessive API usage or triggering Telegram's spam filters.
- It is best to use a regular bot **with a bot token** for this project to help avoid the risk of blocking. Normal bots, while limited in some API methods (e.g., they must fetch messages in chunks), provide a safer and more controlled environment for these operations.
- Use this project **at your own risk**. Respect Telegram’s terms of service and any relevant local laws when storing or distributing content via Telegram channels/groups.
