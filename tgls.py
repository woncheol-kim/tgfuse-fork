#!/home/woncheol/.local/bin/tgfuse/.venv/bin/python3
# ! /usr/bin/env python3
"""Read-only `ls -R` for a tgfuse channel. No FUSE mount, nothing is sent or deleted.

Run from the tgfuse repo root (so `tgfuse` is importable and `.env` is found):

    TG_ID=... TG_HASH=... CHAT_ID=... uv run --frozen python tgfuse_ls.py

Set TG_TOKEN to use a bot token instead of a user session.
"""
import asyncio
from collections import defaultdict

# NOTE: pyrogram (and tgfuse modules that import it) are imported lazily inside
# main(), like tgfuse's own __main__.py does. On Python 3.14, importing pyrogram
# outside a running event loop fails with "There is no current event loop".


def human(n: int) -> str:
    size = float(n)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if size < 1024:
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TiB"


def _s(b: bytes) -> str:
    return b.decode("utf-8", errors="replace")


def render_tree(docs: list) -> list[str]:
    """docs: tuples of (msg_id, file_id, name_bytes, size, timestamp, metadata)."""
    children = defaultdict(list)  # parent_id -> [(sort_key, line, dir_id | None)]
    unmanaged = []

    for _msg_id, _fid, name_b, size, _ts, meta in docs:
        if meta is None:
            unmanaged.append((_s(name_b), size))
        elif meta["kind"] == "file":
            children[meta["parent_id"]].append((_s(name_b), f"{_s(name_b)}  ({human(size)})", None))
        elif meta["kind"] == "symlink":
            line = f"{_s(meta['name'])} -> {_s(meta['target'])}"
            children[meta["parent_id"]].append((_s(meta["name"]), line, None))
        elif meta["kind"] == "directory":
            name = _s(meta["name"])
            children[meta["parent_id"]].append((name, name + "/", meta["directory_id"]))

    out: list[str] = []

    def walk(parent_id: str, indent: str, seen: frozenset) -> None:
        for _key, line, dir_id in sorted(children.get(parent_id, [])):
            out.append(indent + line)
            if dir_id and dir_id not in seen:
                walk(dir_id, indent + "  ", seen | {dir_id})

    out.append("/")
    walk("root", "  ", frozenset({"root"}))
    if unmanaged:
        out.append("  unmanaged/")
        for name, size in sorted(unmanaged):
            out.append(f"    {name}  ({human(size)})")
    return out


async def main() -> None:
    from pyrogram.client import Client

    from tgfuse.config.config import Config
    from tgfuse.funcs.channel import gather_all_docs, is_channel

    if not Config.tg_id or not Config.tg_hash or not Config.chat_id:
        raise SystemExit("Set TG_ID, TG_HASH and CHAT_ID (env or .env).")

    token = Config.tg_token or None
    session = "tgfs_bot_session" if token else "tgfs_user_session"
    # workdir="." keeps the session file in the current directory.
    async with Client(session, api_id=int(Config.tg_id), api_hash=Config.tg_hash,
                      bot_token=token, workdir="/home/woncheol/.local/bin/tgfuse") as app:
        if not await is_channel(app, Config.chat_id):
            raise SystemExit("CHAT_ID is not a channel.")
        docs = await gather_all_docs(app, Config.chat_id)

    print("\n".join(render_tree(docs)))
    print(f"\n{len(docs)} document(s)")


if __name__ == "__main__":
    asyncio.run(main())
