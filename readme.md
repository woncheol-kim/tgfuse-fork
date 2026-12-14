# tgfuse-fork

A fork of [ergolyam/tgfuse](https://github.com/ergolyam/tgfuse) — **TelegramFS `tgfuse`**, a FUSE filesystem that mounts a Telegram channel as a local directory.

This fork is aimed at one use case: **moving large amounts of data into a channel unattended** (multi-GB files, thousands of files, more than one machine) without duplicates, stuck entries or lost progress. It keeps upstream's on-channel format (`tgfuse:v1:` captions, the `unmanaged/` directory), so the same channel can be mounted with upstream tgfuse or with this fork.

> **Status: experimental.** The changes were written and tested against fake rclone / fake FUSE directories and run on real servers during development, but several behaviours depend on Telegram's servers and have **not** been verified end to end (see [Known limitations](#known-limitations)). Try new features on throw-away data first.

The original documentation is kept unchanged at the end of this file: [Upstream documentation](#upstream-documentation).

## Contents

- [What this fork adds](#what-this-fork-adds)
- [Changes to tgfuse itself](#changes-to-tgfuse-itself)
- [Tools](#tools): [`tg_rclone_big.py`](#toolstg_rclone_bigpy--rclone-remote--tgfuse-mount) · [`zip_to_tgfuse.py`](#toolszip_to_tgfusepy--stream-a-zip-into-a-mount) · [`tgfuse_ls.py`](#toolstgfuse_lspy--list-a-channel-without-mounting)
- [Operating notes](#operating-notes)
- [Platform notes](#platform-notes)
- [Using only the patches](#using-only-the-patches)
- [Known limitations](#known-limitations)
- [Testing status](#testing-status)
- [License and credits](#license-and-credits)

## What this fork adds

| Path | What |
|---|---|
| `tgfuse/` | Upstream's package plus five small, independent patches (below). Behaviour is unchanged unless noted. |
| `tools/tg_rclone_big.py` | Copy a folder from any rclone remote into a mount: splits files above Telegram's limit into parts, skips what is already there (even under a rewritten name), asks before uploading look-alikes, can be skipped file by file while it runs. |
| `tools/zip_to_tgfuse.py` | Extract a `.zip` straight into a mount while it streams in; the archive is never stored locally. |
| `tools/tgfuse_ls.py` | `ls -R` of a channel without mounting it. |
| `examples/` | `upload-folder.sh` (wrapper around `tg_rclone_big.py`) and `tg-env.sh` (read the API credentials from the desktop keyring). |
| `patches/` | Every change to `tgfuse/` as a stand-alone patch against upstream, plus one cumulative patch. |

## Changes to tgfuse itself

All five patches touch different places and can be applied in any order (`patches/`). The cumulative result is what is in `tgfuse/`.

| Patch | Files | Problem it solves | New setting |
|---|---|---|---|
| `tgfuse-verify-upload-parts` | `funcs/upload.py` | Large uploads failing late with `FILE_PART_X_MISSING` | — |
| `tgfuse-drop-failed-new-file` | `core/fuse.py` | A failed upload leaves an undeletable, read-only 0-byte entry until the next remount | — |
| `tgfuse-old-dirs-writable` | `core/fuse.py` | Old directories turn read-only (mode 555) and no file can be created in them | — |
| `tgfuse-no-bot-delete-window` | `core/fuse.py`, `config/config.py` | In bot mode everything older than 48 h is shown read-only (444 / 555) up front | `TG_BOT_DELETE_WINDOW_HOURS` (default `0` = off) |
| `tgfuse-session-dir` | `core/tg.py`, `config/config.py` | Session file (a login key) lands in an arbitrary place with default permissions | `TG_SESSION_DIR` (default unset = upstream behaviour) |

### Verified upload parts (`funcs/upload.py`)

The fast uploader (files of 10 MiB and more) never looked at the answer of `upload.SaveBigFilePart`. A part that was *not* stored was only noticed when the message was sent (`FILE_PART_X_MISSING`), after the whole file had been transferred. Now:

- the result of every part is checked; a part that comes back `false`, or fails with a timeout / `OSError`, is retried up to 5 times with back-off (`PART_RETRIES`);
- if Telegram still reports a missing part when the message is sent, the whole file is uploaded again under a new file id, up to 3 times (`UPLOAD_ATTEMPTS`).

### No ghost entries after a failed upload (`core/fuse.py`)

When uploading a **new** file failed with a Telegram error, the entry was rolled back to 0 bytes and then frozen read-only (`remote-delete-forbidden`): it could neither be removed nor written again until tgfuse was remounted (a remount means a full channel scan). An entry that never reached Telegram (it has no message id) is now simply dropped and its name is free again. Entries that already exist remotely keep the old protective behaviour.

### Directories stay usable (`core/fuse.py`)

A directory is stored as a marker message. When that marker was flagged read-only (older than the bot delete window, or Telegram refused to delete it), the flag also made the directory unusable as a *container*: `getattr` reported mode 555 and creating files inside failed with `EROFS`, although adding a file never touches the marker. Now the flag only protects operations on the marker itself (`rmdir`, rename, move of that directory); the directory is shown as 755 and stays writable. Old *files* keep their read-only mode.

### Configurable bot delete window (`core/fuse.py`, `config/config.py`)

Upstream assumes that a bot cannot delete messages older than 48 hours and shows everything older as read-only. With `TG_BOT_DELETE_WINDOW_HOURS=0` (the default in this fork) tgfuse just tries; an entry becomes read-only only if Telegram really refuses the delete (the entry is then marked and the call returns `EIO`). Set `48` to get upstream's behaviour back.

Consequences to be aware of: replacing an old file uploads the new copy first and only then tries to delete the old message; if Telegram refuses, the new copy is rolled back (a wasted upload) and the call fails with `EIO`. In bot mode the bot needs the *Delete messages* admin right to remove messages it did not post itself.

### Session directory (`core/tg.py`, `config/config.py`)

`TG_SESSION_DIR=/path` puts the Pyrogram session file there. A missing directory is created with mode `0700`; an existing one that other users can access only produces a warning (nothing is chmod-ed, so `/tmp` itself is safe to name); the session file is set to `0600` after login. **The session file is a login key** — anyone who can read it acts as that account or bot until the session is revoked (Telegram *Devices* list, or `/revoke` in BotFather). Prefer a bot token or a dedicated account, and do not run the same session file on two machines at once.

### Settings

| Variable | Default | Meaning |
|---|---|---|
| `TG_ID`, `TG_HASH`, `CHAT_ID`, `TG_TOKEN` | — | as upstream |
| `TG_UPLOAD_WORKERS`, `TG_UPLOAD_BUFFER_PARTS` | `4`, `16` | as upstream |
| `TG_BOT_DELETE_WINDOW_HOURS` | `0` | **new** — `0` off, `48` upstream behaviour |
| `TG_SESSION_DIR` | unset | **new** — directory for the session file |
| `TMPDIR` | system temp | where the upload spool lives, see [Operating notes](#operating-notes) |

## Tools

All tools are plain Python (standard library only) and need Python 3.12+, the same as tgfuse. `tg_rclone_big.py` imports `zip_to_tgfuse.py`, so keep them in the same directory. Run them from the repository root.

### `tools/tg_rclone_big.py` — rclone remote → tgfuse mount

```sh
SRC=myremote:media/show          # any rclone path
DST=/mnt/tgfuse/show             # a directory on the tgfuse mount
TMPDIR=/var/tmp/tgfuse python3 tools/tg_rclone_big.py "$SRC" "$DST" --all --dry-run   # look first
TMPDIR=/var/tmp/tgfuse python3 tools/tg_rclone_big.py "$SRC" "$DST" --all
```

`TMPDIR` must be the one tgfuse was started with. Without `--all` only files above `--max-size` (default 2000M) are handled, which makes the tool a companion to `rclone copy --max-size=2000M`. With `--all` every file is copied and small files keep their name.

**How it works.** The source is listed with `rclone lsjson`. For every file, each part is read with its own `rclone cat --offset/--count` into a new file on the mount; closing that file makes tgfuse upload it, and the call returns when the upload is done. One rclone process per part matters: while a part uploads (minutes) a single long-lived `rclone cat` would sit idle and be killed by rclone's idle timeout.

**Names.** A file larger than `--max-size` becomes `name.part001`, `name.part002`, … (every part is numbered; no part carries the original name) and each part gets `name.part001.sha256` (disable with `--no-sidecar`). Restore and verify:

```sh
sha256sum -c name.part*.sha256
cat name.part[0-9][0-9][0-9] > name
```

**Deciding what is already there.** Checked per directory, in this order:

1. Same name — also when only punctuation, case or Unicode form differs (`Show.2020.x265-GRP.mkv` ≙ `Show_2020_x265_GRP.mkv`) — and the right size: skipped silently.
2. A **set of parts** (`name.part001`, `name.part002`, … or `name_part001`, …) whose numbers are consecutive and whose sizes add up to the file's size: skipped, whatever part size was used. An incomplete set is asked about.
3. Otherwise the file is compared with what is in that directory and you are asked **`y`** (upload anyway) or **`s`** (skip) when
   - a file (or a set of parts) has a *similar name* (similarity ≥ `--similar`, default 0.80) and the same size (`--similar-any-size` drops the size condition), or
   - a file with the *same extension* exists that **nothing in the source accounts for** (`--no-same-ext` turns this off, `--same-ext-min` sets a minimum similarity).

   Both names are printed one above the other with the differing characters marked:

   ```
   ? A similar file already exists (similarity 0.91)
     directory : /mnt/tgfuse/show
     to upload : Some.Show.S01E01.1080p.x265-GRP.nfo   [4.8 KiB]
                     ^    ^      ^     ^    ^
     existing  : Some_Show_S01E01_1080p_x265_GRP.nfo   [4.8 KiB]
                     ^    ^      ^     ^    ^
     y = upload anyway, s = skip this file   [y/s] >
   ```

   Never offered as a candidate: the file's own parts, files another source file accounts for (so sibling episodes do not trigger questions), files created during this run, files you already matched with `s`.

   `--on-similar skip|upload` decides without asking (use it for unattended runs; with no terminal the default is to skip). Skipped files are listed at the end. `--why` prints, for every file that is uploaded without a question, what the directory contained and why nothing was offered.

`--dry-run` reports what would happen to every file without writing anything: `=` already present, `+` would upload (possibly after asking), `~` would resume, `?` incomplete part set, `!` name clash with a different size.

**Skipping while it runs.** While a file transfers, press `s` to skip it, or `q` to skip it and stop the run (no Enter needed); `kill -USR1 <pid>` skips the current file and works without a terminal. A file that is still being read is dropped; one whose upload has started is cancelled by removing it — tgfuse cancels the pending or active upload of a file that is unlinked. Parts that were already uploaded stay and are resumed by the next run; `--skip-list FILE` remembers skipped files so later runs leave them alone. `--no-skip-keys` disables the key handling.

**Safety.**

- Refuses to write unless the destination is on a FUSE mount (`--allow-non-fuse` overrides), so a typo cannot fill the local disk.
- Checks that the spool filesystem can hold two copies of a part plus `--reserve-mib` (tgfuse keeps spool and snapshot while uploading).
- A read failure or a short read never commits a part; failed reads and uploads are retried (`--retries`); a half-finished part is removed.
- If a failed upload leaves a read-only placeholder in tgfuse it says so and asks for a remount (or the `drop-failed-new-file` patch).
- Re-running is always safe: finished parts and files are skipped, a half-done file resumes at the missing part.

**Pacing.** `--interval` (default 3 s) is the minimum time between one upload *finishing* (that is when its message is sent) and the next one starting, with `--burst 1`; `--max-rate-mibps` caps the average rate. The tool also scans tgfuse's log (`--tgfuse-log`, default `/tmp/tgfuse.log`) for `FloodWait` and spaces uploads further apart when it sees one. These numbers are conservative heuristics; Telegram does not publish limits for user accounts. The bot guidance of one message per second per chat and 20 per minute per group is respected at the defaults.

Main options (`--help` lists all):

| Option | Default | |
|---|---|---|
| `--max-size` | `2000M` | files larger than this are split |
| `--part-mib` | `1900` (`3900` with `--premium`) | size of one part; keep it identical between runs |
| `--all` | off | also copy small files |
| `--rclone-args` | | extra arguments for `rclone lsjson/cat`, e.g. `'--config /path/rclone.conf'` |
| `--similar`, `--similar-any-size`, `--no-same-ext`, `--same-ext-min`, `--on-similar`, `--why` | see above | name comparison |
| `--skip-list`, `--no-skip-keys` | | skipping while running |
| `--interval`, `--burst`, `--max-rate-mibps`, `--tgfuse-log` | `3`, `1`, `0`, `/tmp/tgfuse.log` | pacing |
| `--spool-dir`, `--reserve-mib`, `--no-spool-check` | `$TMPDIR`, `256` | spool space check |
| `--retries`, `--retry-wait`, `--no-sidecar`, `--dry-run`, `--allow-non-fuse` | | |

`examples/upload-folder.sh` wraps the tool for the common case (`SRC_ROOT=… DST_ROOT=… SPOOL=… examples/upload-folder.sh "Folder"`, with `DRYRUN=1`, `ON_SIMILAR`, `WHY`, `SKIP_LIST`, `MAXMB`, `EXTRA` switches). It is POSIX `sh` (busybox ash, dash, bash).

### `tools/zip_to_tgfuse.py` — stream a zip into a mount

```sh
ssh host cat /path/big.zip | python3 tools/zip_to_tgfuse.py /mnt/tgfuse/unmanaged --dry-run
ssh host cat /path/big.zip | python3 tools/zip_to_tgfuse.py /mnt/tgfuse/unmanaged
```

The archive is parsed while it arrives (local file headers, so the central directory at the end is not needed) and every entry is decompressed and written into the mount one by one; the zip itself is never stored. Supported: stored, deflate, bzip2, zip64, data descriptors (streamed zips). Not supported: encryption, LZMA / deflate64 and similar (skipped when their size is known, otherwise the run stops), stored entries with a data descriptor.

- `unmanaged/` is flat, so paths are flattened (`dir/sub/a.txt` → `dir__sub__a.txt`, `--sep`); name collisions get `_2`, `_3`; names that tgfuse would keep local (`~`, `.swp`, `.#…`) are adjusted; names without the UTF-8 flag are decoded with `--legacy-encoding` (default `cp949`).
- Empty files are skipped (tgfuse cannot store 0-byte files).
- Every entry is CRC-checked **before** it is committed; a bad entry is discarded.
- Entries above `--part-mib` are split (`name`, `name.part002`, …).
- Resume: after an error the tool prints the byte offset of the entry it stopped at; restart the stream there (`ssh host "tail -c +N file"`) with `--base-offset`. `--state FILE` records the offset of the next entry. Files that already exist with the right size are skipped. Pacing, spool and mount checks are the same as in `tg_rclone_big.py`.

### `tools/tgfuse_ls.py` — list a channel without mounting

```sh
TG_ID=… TG_HASH=… TG_TOKEN=… CHAT_ID=… uv run --frozen python tools/tgfuse_ls.py
```

Prints the directory tree of the channel using tgfuse's own parser; nothing is sent or deleted. It scans the whole channel (like a mount does). It uses the same session file names as tgfuse (`tgfs_bot_session` with `TG_TOKEN`, `tgfs_user_session` without) but looks for them in the **current directory**; without a session file it logs in anew (a user account asks for the login code). Do not share one session file between this tool and a running tgfuse. Experimental.

## Operating notes

- **Spool space.** While a file uploads, tgfuse holds *two* full copies of it (spool and snapshot) under `$TMPDIR/tgfuse-*`: a 1.9 GB file needs about 3.8 GB. Start tgfuse with `TMPDIR` on a real disk, not on a RAM-backed `/tmp`. If the spool fills up the upload fails.
- **Size limit.** tgfuse refuses files above 2000 MiB (4000 MiB for Premium accounts); splitting is the job of the tools above.
- **Renames are re-uploads.** In tgfuse a file's name lives in the document's file-name attribute, which Telegram cannot edit, so renaming means download, upload under the new name, delete the old message. That is also why `rclone copy` into a mount should use `--inplace` (newer rclone writes `name.XXXXXX.partial` first and then renames, i.e. uploads everything twice) — or use `tg_rclone_big.py`, which writes the final name directly. `rclone copy --ignore-existing` / `--size-only` only recognise an *exactly* equal name.
- **One writer per channel.** tgfuse rescans the whole channel about every 30 seconds. Files uploaded from another machine show up with a delay of at least one scan, and two writers can both upload the same file.
- **Names can change.** Files uploaded through tgfuse have been seen to appear later with punctuation replaced by underscores (`a.b-c.mkv` → `a_b_c.mkv`) on a fresh mount. The cause has not been established. The copy tools therefore compare names loosely.
- **Bot mode.** Bots cannot search, so tgfuse scans message ids; to delete or replace messages a bot needs the *Delete messages* right (and, per Telegram's Bot API documentation, deleting is limited to messages younger than 48 hours — whether MTProto bots are limited the same way is not documented). Use `TG_BOT_DELETE_WINDOW_HOURS=48` if you prefer tgfuse to refuse such operations up front.
- **Logs.** `/tmp/tgfuse.log` (debug level) holds upload progress, flood waits (`Telegram FloodWait …`) and the exact Telegram error of a failed upload (`Upload failed inode=…`).

## Platform notes

- **Alpine Linux:** `apk add build-base pkgconf fuse3 fuse3-dev python3-dev linux-headers` before `uv sync` (pyfuse3 has no musl wheel and is built from source); load the module with `modprobe fuse` if `/dev/fuse` is missing. busybox `sh` is enough for `examples/upload-folder.sh`; `tg-env.sh` needs `bash` and `libsecret` (`secret-tool`).
- **Python 3.14:** upstream and `tgfuse_ls.py` import Pyrogram while an event loop is running, which Python 3.14 requires; `tg_rclone_big.py` and `zip_to_tgfuse.py` do not use Pyrogram at all.
- **Containers:** `/dev/fuse` must be passed through and the container needs the usual FUSE privileges.

## Using only the patches

```sh
git clone https://github.com/ergolyam/tgfuse.git && cd tgfuse
patch -p1 < /path/to/tgfuse-fork/patches/tgfuse-all.patch        # everything, or:
patch -p1 -N < /path/to/tgfuse-fork/patches/tgfuse-verify-upload-parts.patch   # one at a time
```

The patches were made against the upstream snapshot this fork was created from; if upstream moved on, `patch` reports which hunks need a manual look.

## Known limitations

- **Cancelling an upload by removing the file** (the skip feature, and upstream's documented "removing a file cancels its pending or active upload") is based on reading tgfuse's code and on a simulated mount. It has not been verified against live Telegram. In a rare race — the cancel arriving exactly while the final message is being created — Telegram may keep a message tgfuse no longer tracks; it then appears after the next sync. If a delete is refused, the upload simply finishes.
- Name comparison is heuristic. Equal name and size is treated as "same file"; content is not compared.
- Pacing waits (`--interval`) are not interrupted by a skip request; it takes effect afterwards.
- Directory renames, moves and file renames still cost a re-upload or need delete rights (see above).
- Not covered: encrypted or LZMA zips (`zip_to_tgfuse.py`), Windows/macOS (FUSE/termios specifics), channels that two machines write to at once.

## Testing status

The tools were exercised with automated tests against a fake `rclone` and plain directories standing in for the mount (split/resume/retry paths, failure injection, y/s prompts including real key presses on a pseudo-terminal, part-set and name matching, skip handling, streaming zip parsing). Those tests are not part of this repository. The `tgfuse/` patches were exercised against stubbed Telegram/FUSE objects and on real servers during development. Parts that rely on Telegram's behaviour are listed under [Known limitations](#known-limitations).

## License and credits

All credit for `tgfuse` goes to its author, [ergolyam](https://github.com/ergolyam). At the time this fork was created the upstream repository did not contain a license file; please check upstream before redistributing, and add a license to this fork that fits whatever upstream states. The additions in this fork (`tools/`, `examples/`, `patches/` and the changes to `tgfuse/`) are provided as is, without warranty.

---

# Upstream documentation

*The text below is upstream's `readme.md`, unchanged.*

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
    ```

### Features

- **Channel as network drive**: Mount a Telegram channel as a local directory using pyfuse3.
- **Read-only or read/write**: If you have permissions to send messages in the specified chat/channel, the filesystem will act in read-write mode. Otherwise, it automatically becomes read-only.
- **Automatic synchronization**: Periodically checks for new/removed files in the Telegram chat and updates the mounted filesystem accordingly.
- **Persistent directories**: Nested and empty directories are restored from versioned metadata stored in Telegram document captions.
- **Unmanaged compatibility directory**: The permanent root-level `unmanaged/` directory contains Telegram documents without valid `tgfuse:v1:` metadata. Files written there are uploaded without a tgfuse caption for compatibility with the original flat filesystem.
- **Lazy streamed downloads**: Files are read from Telegram on demand with bounded read-ahead for sequential media playback.
- **On-demand uploads**: When creating or modifying files, they are uploaded back to the Telegram chat. Removing a file cancels its pending or active upload, including queued large-file chunks.
- **Multiple Client Support**: Enjoy the flexibility to connect to Telegram in two distinct ways.
    - **Userbot Support**: Use your personal Telegram account (userbot) to access all available features when needed.  
    - **Bot Token Support**: Alternatively, utilize a dedicated bot token for accessing Telegram content, offering a robust and controlled method for managing your channels.

### Disclaimer

- **We do not recommend using your personal Telegram account for this project**. There is a potential risk that your account might be flagged or suspended due to excessive API usage or triggering Telegram's spam filters.
- It is best to use a regular bot **with a bot token** for this project to help avoid the risk of blocking. Normal bots, while limited in some API methods (e.g., they must fetch messages in chunks), provide a safer and more controlled environment for these operations.
- Use this project **at your own risk**. Respect Telegram’s terms of service and any relevant local laws when storing or distributing content via Telegram channels/groups.
