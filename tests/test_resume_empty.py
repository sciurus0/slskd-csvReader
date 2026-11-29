"""Resume at end of CSV logs a clear nothing-left message (no SLSKD searches)."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from slskd_worker import process_csv


class TestResumeEmpty(unittest.TestCase):
    def test_checkpoint_complete_warns_nothing_left(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                csv = Path(tmp) / "q.csv"
                csv.write_text("Artist,Title\nA,B\nC,D\n", encoding="utf-8")
                stats = mock.Mock(
                    total_processed=0,
                    successful=0,
                    failed=0,
                    enqueued_files=0,
                )
                stats.recalculate_from_results = mock.Mock()
                with mock.patch("slskd_worker.initialize_slskd_client", return_value=object()), mock.patch(
                    "slskd_worker.process_batch", new=mock.AsyncMock()
                ) as batch, mock.patch(
                    "slskd_worker.wait_and_reconcile_downloads", new=mock.AsyncMock()
                ), mock.patch("slskd_worker.generate_report"), mock.patch(
                    "slskd_worker._maybe_write_pending_queue_csv"
                ), mock.patch("slskd_worker._maybe_record_success_ledger"), mock.patch(
                    "slskd_worker._maybe_trim_queue_from_ledger"
                ), mock.patch("slskd_worker.save_checkpoint"), mock.patch(
                    "slskd_worker._stats", stats
                ), mock.patch("slskd_worker.logger") as logger:
                    await process_csv(str(csv), start_row=2)
                    warn_text = " ".join(str(c) for c in logger.warning.call_args_list)
                    self.assertIn("nothing left to search", warn_text)
                    batch.assert_awaited()
                    rows = batch.await_args.args[1]
                    self.assertEqual(rows, [])

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
