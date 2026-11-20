"""Background backfill of the span-link reverse index.

Volumes created before the link index existed hold archived spans whose
links were never indexed.  This worker walks those spans in committed
batches (at most 64 spans each, see ``ArchiveStore.backfill_links_batch``)
and exits once the scan is complete.  Archiving, detail pages and the rest
of the store keep working throughout; only the reverse-lookup page waits
for the scan to finish.
"""

from __future__ import annotations

import logging
import threading
from typing import Optional

from .storage import MAX_BACKFILL_BATCH, ArchiveStore

log = logging.getLogger("tailsampler.backfill")

DEFAULT_INTERVAL_SECONDS = 0.2


class LinkIndexBackfiller:
    """Drives ``ArchiveStore.backfill_links_batch`` until the index is done."""

    def __init__(
        self,
        store: ArchiveStore,
        batch_size: int = MAX_BACKFILL_BATCH,
        interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
    ) -> None:
        self.store = store
        self.batch_size = max(1, min(int(batch_size), MAX_BACKFILL_BATCH))
        self.interval_seconds = max(0.01, float(interval_seconds))
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        if self.store.link_index_status()["done"]:
            log.info("span-link index already complete; no backfill needed")
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="span-link-backfill", daemon=True
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)
            self._thread = None

    def _run(self) -> None:
        log.info(
            "span-link backfill started (batch=%d)", self.batch_size
        )
        while not self._stop.is_set():
            try:
                result = self.store.backfill_links_batch(self.batch_size)
            except Exception:  # pragma: no cover - defensive
                log.exception("span-link backfill batch failed; retrying")
                self._stop.wait(1.0)
                continue
            if result["done"]:
                log.info("span-link backfill complete; reverse lookup is open")
                return
            # Yield between batches so archive writes and page reads barely
            # notice the scan.
            self._stop.wait(self.interval_seconds)
