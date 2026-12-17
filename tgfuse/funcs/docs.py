from pyrogram.client import Client
from pyrogram.errors import FloodWait, RPCError
from pyrogram.enums import MessagesFilter
from tgfuse.config import logging_config
from tgfuse.funcs.floodwait import sleep_for_flood_wait, retry_flood_wait
from tgfuse.funcs.media import remote_entry_from_message
log = logging_config.setup_logging(__name__)

async def gather_docs_bot(
    client: Client, chat_id: int, *, raise_on_error: bool = False
) -> list:
    """
    For normal bots:
      - We can't use client.search_messages()
      - We can't reliably call client.get_chat_history() for everything
    So we iterate message IDs in chunks of 200 (the max that get_messages can fetch).
    We'll keep fetching until we repeatedly get "empty" sets (messages that don't exist).
    """
    all_docs = []
    chunk_size = 200
    
    empty_chunk_limit = 10
    empty_chunk_count = 0
    
    current_id = 1
    while True:
        chunk_ids = list(range(current_id, current_id + chunk_size))
        try:
            messages = await retry_flood_wait(
                lambda: client.get_messages(chat_id, chunk_ids),
                label=f"fetch bot messages {current_id}-{current_id + chunk_size - 1}",
            )
        except RPCError as exc:
            log.warning(f"Error while fetching messages in BOT mode: {exc}")
            if raise_on_error:
                # A partial list must not be treated as the whole channel:
                # callers doing a full reconciliation would mistake every
                # unscanned message for a deletion.
                raise
            break

        if not isinstance(messages, list):
            messages = [messages]
        
        found_any_messages = False
        for msg in messages:
            if not msg or msg.empty:
                continue
            found_any_messages = True
            remote_entry = remote_entry_from_message(msg)
            if remote_entry:
                f_id, fname_b, size, t, metadata = remote_entry
                all_docs.append((msg.id, f_id, fname_b, size, t, metadata))
        
        if not found_any_messages:
            empty_chunk_count += 1
        else:
            empty_chunk_count = 0
        
        if empty_chunk_count >= empty_chunk_limit:
            break
        
        current_id += chunk_size
    
    return all_docs


async def gather_docs_since(
    client: Client,
    chat_id: int,
    after_id: int,
    *,
    chunk_size: int = 200,
    empty_chunk_limit: int = 2,
) -> tuple[list, int]:
    """
    Fetch only messages with an ID greater than ``after_id``.

    Message IDs in a channel are assigned sequentially, so new documents can
    be found by walking ID chunks upward from the highest ID already seen
    instead of rescanning the whole channel. Walking stops after
    ``empty_chunk_limit`` consecutive chunks containing no existing message
    at all (deleted IDs leave gaps, so one empty chunk is not proof that
    the tail has been reached).

    Returns ``(docs, highest_existing_id)`` where ``docs`` has the same
    shape as the full-scan helpers and ``highest_existing_id`` is the
    largest ID of any existing message found (document or not), or
    ``after_id`` when nothing newer exists. RPC errors propagate so the
    caller can retry on the next cycle without advancing its watermark.
    """
    all_docs = []
    highest_existing_id = after_id
    empty_chunk_count = 0
    current_id = after_id + 1
    while empty_chunk_count < empty_chunk_limit:
        chunk_ids = list(range(current_id, current_id + chunk_size))
        messages = await retry_flood_wait(
            lambda chunk_ids=chunk_ids: client.get_messages(chat_id, chunk_ids),
            label=f"fetch new messages {chunk_ids[0]}-{chunk_ids[-1]}",
        )
        if not isinstance(messages, list):
            messages = [messages]

        found_any_messages = False
        for msg in messages:
            if not msg or msg.empty:
                continue
            found_any_messages = True
            highest_existing_id = max(highest_existing_id, msg.id)
            remote_entry = remote_entry_from_message(msg)
            if remote_entry:
                f_id, fname_b, size, t, metadata = remote_entry
                all_docs.append((msg.id, f_id, fname_b, size, t, metadata))

        empty_chunk_count = 0 if found_any_messages else empty_chunk_count + 1
        current_id += chunk_size

    return all_docs, highest_existing_id


async def gather_docs_userbot(client: Client, chat_id: int) -> list:
    """
    For user accounts, we can simply call client.search_messages()
    with filter=DOCUMENT and iterate over all results.
    """
    while True:
        all_docs = []
        try:
            async for msg in client.search_messages(chat_id, filter=MessagesFilter.DOCUMENT):
                remote_entry = remote_entry_from_message(msg)
                if not remote_entry:
                    continue

                f_id, fname_b, size, t, metadata = remote_entry
                all_docs.append((msg.id, f_id, fname_b, size, t, metadata))
            return all_docs
        except FloodWait as exc:
            await sleep_for_flood_wait(exc, label="search userbot documents")

if __name__ == "__main__":
    raise RuntimeError("This module should be run only via main.py")
