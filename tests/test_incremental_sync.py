"""Tests for incremental channel sync (gather_docs_since).

Run with: .venv/bin/python -m unittest discover -s tests
"""
import unittest
from types import SimpleNamespace

from tgfuse.funcs.docs import gather_docs_since
from tgfuse.funcs.media import build_file_caption


def make_msg(msg_id, *, document=True, caption=None):
    doc = None
    if document:
        doc = SimpleNamespace(
            file_id=f"file-{msg_id}",
            file_name=f"f{msg_id}.bin",
            file_size=123,
        )
    return SimpleNamespace(
        id=msg_id,
        empty=False,
        document=doc,
        video=None,
        audio=None,
        animation=None,
        caption=caption,
        date=None,
    )


class FakeClient:
    """get_messages over a fixed set of existing message IDs."""

    def __init__(self, messages):
        self.messages = {m.id: m for m in messages}
        self.calls = []

    async def get_messages(self, chat_id, ids):
        self.calls.append(list(ids))
        return [
            self.messages.get(i) or SimpleNamespace(id=i, empty=True)
            for i in ids
        ]


class GatherDocsSinceTests(unittest.IsolatedAsyncioTestCase):
    async def test_fetches_only_newer_than_watermark(self):
        client = FakeClient([make_msg(i) for i in range(1, 10)])
        docs, highest = await gather_docs_since(
            client, -100, after_id=7, chunk_size=3
        )
        self.assertEqual([d[0] for d in docs], [8, 9])
        self.assertEqual(highest, 9)
        # First chunk starts right after the watermark, never rescans 1..7.
        self.assertEqual(client.calls[0], [8, 9, 10])

    async def test_nothing_new_keeps_watermark(self):
        client = FakeClient([make_msg(i) for i in range(1, 10)])
        docs, highest = await gather_docs_since(
            client, -100, after_id=9, chunk_size=3
        )
        self.assertEqual(docs, [])
        self.assertEqual(highest, 9)

    async def test_gap_from_deleted_ids_is_crossed(self):
        # IDs 8..13 deleted, 14 exists: one empty chunk must not stop us.
        client = FakeClient([make_msg(7), make_msg(14)])
        docs, highest = await gather_docs_since(
            client, -100, after_id=7, chunk_size=3, empty_chunk_limit=3
        )
        self.assertEqual([d[0] for d in docs], [14])
        self.assertEqual(highest, 14)

    async def test_non_document_message_advances_watermark(self):
        client = FakeClient(
            [make_msg(8), make_msg(9, document=False), make_msg(10)]
        )
        docs, highest = await gather_docs_since(
            client, -100, after_id=7, chunk_size=10
        )
        self.assertEqual([d[0] for d in docs], [8, 10])
        self.assertEqual(highest, 10)

    async def test_caption_metadata_is_parsed(self):
        caption = build_file_caption("a" * 32)
        client = FakeClient([make_msg(8, caption=caption)])
        docs, _ = await gather_docs_since(client, -100, after_id=7)
        self.assertEqual(docs[0][5], {"kind": "file", "parent_id": "a" * 32})

    async def test_many_new_messages_span_chunks(self):
        client = FakeClient([make_msg(i) for i in range(101, 351)])
        docs, highest = await gather_docs_since(client, -100, after_id=100)
        self.assertEqual(len(docs), 250)
        self.assertEqual(highest, 350)


if __name__ == "__main__":
    unittest.main()
