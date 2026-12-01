"""
This module contains the QueueItem and QueueStorage classes.
"""

from __future__ import annotations

import functools
import threading
from typing import TYPE_CHECKING

from rich.console import Console
from rich.table import Table

from bec_lib import messages
from bec_lib.endpoints import MessageEndpoints
from bec_lib.scan_queue_cache import ScanQueueCache
from bec_lib.scan_queue_status import (
    NON_RESULT_INSTRUCTION_QUEUE_STATUS_NAMES,
    TERMINAL_INSTRUCTION_QUEUE_STATUS_NAMES,
)
from bec_lib.utils import threadlocked

if TYPE_CHECKING:  # pragma: no cover
    from bec_lib.request_items import RequestItem
    from bec_lib.scan_items import ScanItem
    from bec_lib.scan_manager import ScanManager


def update_queue(fcn):
    """Decorator to update the queue item"""

    @functools.wraps(fcn)
    def wrapper(self, *args, **kwargs):
        self._update_with_buffer()
        return fcn(self, *args, **kwargs)

    return wrapper


class QueueItem:
    # pylint: disable=too-many-arguments
    def __init__(
        self,
        scan_manager: ScanManager,
        queue_id: str,
        request_blocks: list[messages.RequestBlock],
        status: str,
        active_request_block: messages.RequestBlock | None,
        scan_id: list[str | None],
        reason: str | None = None,
        client_messages: list | None = None,
        **_kwargs,
    ) -> None:
        self.scan_manager = scan_manager
        self.queue_id = queue_id
        self.request_blocks = request_blocks
        self._status = status
        self.active_request_block = active_request_block
        self.scan_ids = scan_id
        self.reason = reason
        self._lock = threading.RLock()
        if client_messages is None:
            client_messages = []
        self.client_messages = client_messages

    @property
    @update_queue
    def scans(self) -> list[ScanItem | None]:
        """get the scans items assigned to the current queue item"""
        return [
            self.scan_manager.scan_storage.find_scan_by_ID(scan_id) for scan_id in self.scan_ids
        ]

    @property
    @update_queue
    def requestIDs(self):
        return [request_block.RID for request_block in self.request_blocks]

    @property
    @update_queue
    def requests(self) -> list[RequestItem | None]:
        """get the request items assigned to the current queue item"""
        return [
            self.scan_manager.request_storage.find_request_by_ID(requestID)
            for requestID in self.requestIDs
        ]

    @property
    @update_queue
    def status(self):
        return self._status

    @threadlocked
    def _get_device_lock_state(self) -> tuple[list[str], list[str]]:
        """
        Return a snapshot of owned and pending device locks.

        Returns:
            tuple[list[str], list[str]]: A tuple containing two lists:
                - The first list contains the names of devices whose locks are currently owned.
                - The second list contains the names of devices whose locks are pending.
        """
        owned_device_locks = sorted(
            {
                device
                for request_block in self.request_blocks
                for device in request_block.owned_device_locks
            }
        )
        pending_device_locks = sorted(
            {
                device
                for request_block in self.request_blocks
                for device in request_block.pending_device_locks
            }
        )
        return owned_device_locks, pending_device_locks

    def get_device_lock_state(self) -> tuple[list[str], list[str]]:
        """
        Refresh and return a consistent snapshot of device-lock state.

        Returns:
            tuple[list[str], list[str]]: A tuple containing two lists:
                - The first list contains the names of devices whose locks are currently owned.
                - The second list contains the names of devices whose locks are pending.
        """
        self._update_with_buffer()
        return self._get_device_lock_state()

    def _update_with_buffer(self):
        current_queue = self.scan_manager.queue_storage.current_scan_queue
        if not current_queue:
            return
        for queue in current_queue.values():
            queue_info = queue.info
            for queue_item in queue_info:
                if queue_item.queue_id == self.queue_id:
                    self.update_queue_item(queue_item)
                    return
        history = self.scan_manager.queue_storage.queue_history
        if not history:
            return
        for queue_item in history:
            if queue_item.queue_id == self.queue_id:
                self.update_queue_item(queue_item.info)
                return

    @threadlocked
    def update_queue_item(self, queue_item: messages.QueueInfoEntry):
        """update the queue item"""
        self._status = queue_item.status
        self.reason = queue_item.reason
        self.active_request_block = queue_item.active_request_block
        if queue_item.status == "STOPPED" and not queue_item.request_blocks:
            # The worker clears its stopped request before the queue removes the entry.
            return
        self.request_blocks = queue_item.request_blocks
        self.scan_ids = queue_item.scan_id

    @threadlocked
    def update_with_client_message(self, message: messages.ClientInfoMessage):
        """append a client message to the queue item"""
        self.client_messages.append(message)

    @property
    def queue_position(self) -> int | None:
        """get the current queue position"""
        current_queue = self.scan_manager.queue_storage.current_scan_queue
        if not current_queue:
            return None
        for queue_status in current_queue.values():
            if not isinstance(queue_status, messages.ScanQueueStatus):
                continue
            for queue_position, queue in enumerate(queue_status.info):
                if self.queue_id == queue.queue_id:
                    return queue_position
        return None

    @threadlocked
    def get_client_messages(self, only_asap: bool = False) -> list[messages.ClientInfoMessage]:
        """Consume client messages in arrival order, retaining any unselected messages.

        Args:
            only_asap (bool): If True, only return the asap messages.

        Returns:
            list[messages.ClientInfoMessage]: The messages removed from the queue item.
        """
        msgs = []
        remaining = []
        for msg in self.client_messages:
            if only_asap and not msg.show_asap:
                remaining.append(msg)
            else:
                msgs.append(msg)
        self.client_messages[:] = remaining
        return msgs

    @staticmethod
    def format_client_msg(msg: messages.ClientInfoMessage) -> str:
        """Format a client message for display.

        Args:
            msg (messages.ClientInfoMessage): client message
        """
        source = f" ({msg.source})" if msg.source else ""
        return f"Client info{source}: {msg.message}"


class QueueStorage:
    """stores queue items"""

    def __init__(self, scan_manager: ScanManager, maxlen=100) -> None:
        self._cache = ScanQueueCache[QueueItem](maxlen, key=lambda item: item.queue_id)
        self.storage = self._cache
        self._request_queue_ids: dict[str, str] = {}
        self._lock = threading.RLock()
        self.scan_manager = scan_manager
        self.current_scan_queue: dict[str, messages.ScanQueueStatus] | None = None
        self._status_received = False
        self.queue_history: list[messages.ScanQueueHistoryMessage] | None = None

    def _update_queue_history(self):
        """get the queue history from redis"""
        self.queue_history = self.scan_manager.connector.lrange(
            MessageEndpoints.scan_queue_history(), 0, 5
        )

    def _update_current_scan_queue(self):
        """get the current scan queue from redis"""
        msg: messages.ScanQueueStatusMessage = self.scan_manager.connector.get(
            MessageEndpoints.scan_queue_status()
        )
        if msg:
            self.current_scan_queue = msg.queue

    def _update_queue(self):
        self._update_current_scan_queue()
        self._update_queue_history()

    @staticmethod
    def _queue_table(
        queue_name: str, scan_queue: messages.ScanQueueStatus
    ) -> tuple[Table, str | None]:
        status = scan_queue.status
        if status == "LOCKED":
            status = "PAUSED (LOCKED 🔒)"
        table = Table(title=f"{queue_name} queue / {status}")
        table.add_column("queue_id", justify="center")
        table.add_column("scan_id", justify="center")
        table.add_column("is_scan", justify="center")
        table.add_column("type", justify="center")
        table.add_column("scan_number", justify="center")
        table.add_column("IQ status", justify="center")

        for instruction_queue in scan_queue.info:
            scan_msgs = [msg.msg for msg in instruction_queue.request_blocks or []]
            table.add_row(
                instruction_queue.queue_id,
                ", ".join([str(s) for s in instruction_queue.scan_id]),
                ", ".join([str(s) for s in instruction_queue.is_scan]),
                ", ".join([msg.scan_type for msg in scan_msgs]),
                ", ".join([str(s) for s in instruction_queue.scan_number]),
                instruction_queue.status,
            )

        def fmt_lock(lock):
            return f"  • [cyan]{lock.identifier}[/cyan]: {lock.reason}"

        # Add dedicated section for locks if queue is locked
        locks_message = (
            "\n".join(("\n[bold yellow]Locks:[/bold yellow]", *(map(fmt_lock, scan_queue.locks))))
            if scan_queue.status == "LOCKED" and scan_queue.locks
            else None
        )
        return table, locks_message

    def describe_queue(self) -> str:
        """
        Create a rich table description of the current scan queue.
        Returns:
            list[str]: list of rich table strings for each queue
        """
        self._update_queue()
        if not self.current_scan_queue:
            return "No current scan queue!"
        console = Console()
        with console.capture() as capture:
            for table, lock in (
                self._queue_table(name, status) for name, status in self.current_scan_queue.items()
            ):
                console.print(table)
                if lock:
                    console.print(lock)
        return capture.get()

    @threadlocked
    def restore_status(self, queue_msg: messages.ScanQueueStatusMessage) -> bool:
        """
        Take the queue status the server stored, unless a published one has already arrived:
        that one is newer.

        Args:
            queue_msg (messages.ScanQueueStatusMessage): The stored queue status.

        Returns:
            bool: True if the stored snapshot was applied, False if a published one was kept.
        """
        if self._status_received:
            return False
        self._apply_status(queue_msg)
        return True

    @threadlocked
    def update_with_status(self, queue_msg: messages.ScanQueueStatusMessage) -> None:
        """update a queue item with a new ScanQueueStatusMessage / queue message"""
        self._status_received = True
        self._apply_status(queue_msg)

    def _apply_status(self, queue_msg: messages.ScanQueueStatusMessage) -> None:
        self.current_scan_queue = queue_msg.queue
        self._cache.retain(
            (item.queue_id for queue in queue_msg.queue.values() for item in queue.info),
            result_ids=(
                item.queue_id
                for queue in queue_msg.queue.values()
                for item in queue.info
                if item.status not in NON_RESULT_INSTRUCTION_QUEUE_STATUS_NAMES
            ),
        )
        self._update_queue_history()
        for queue in queue_msg.queue.values():
            queue_info = queue.info
            for ii, queue_item in enumerate(queue_info):
                queue = self.find_queue_item_by_ID(queue_id=queue_item.queue_id)
                if queue:
                    queue.update_queue_item(queue_item)
                    continue
                self._cache.append(
                    QueueItem(
                        scan_manager=self.scan_manager,
                        queue_id=queue_item.queue_id,
                        request_blocks=queue_item.request_blocks,
                        status=queue_item.status,
                        active_request_block=queue_item.active_request_block,
                        scan_id=queue_item.scan_id,
                    )
                )
                if ii > 20:
                    # Avoid creating the entire backlog in one update. Existing items
                    # are updated above, and retain() keeps all live entries.
                    break

        self._request_queue_ids = {
            block.RID: item.queue_id for item in self._cache for block in item.request_blocks
        }
        live_requests = {}
        active_requests = {}
        # Prefer live entries over history, and running replacements over stopped attempts.
        for status in queue_msg.queue.values():
            for entry in status.info:
                if self._cache.get(entry.queue_id) is None:
                    continue
                for block in entry.request_blocks:
                    live_requests.setdefault(block.RID, entry.queue_id)
                    if entry.status not in TERMINAL_INSTRUCTION_QUEUE_STATUS_NAMES:
                        active_requests.setdefault(block.RID, entry.queue_id)
        self._request_queue_ids.update(live_requests)
        self._request_queue_ids.update(active_requests)

    @threadlocked
    def find_queue_item_by_ID(self, queue_id: str) -> QueueItem | None:
        """find a queue item based on its queue_id"""
        return self._cache.get(queue_id)

    @threadlocked
    def find_queue_item_by_requestID(self, requestID: str) -> QueueItem | None:
        """find a queue item based on its requestID"""
        queue_id = self._request_queue_ids.get(requestID)
        if queue_id is None:
            return None
        return self._cache.get(queue_id)

    @threadlocked
    def find_queue_item_by_scan_id(self, scan_id: str) -> QueueItem | None:
        """find a queue item based on its scan_id"""
        for queue_item in self._cache:
            if scan_id in queue_item.scans:
                return queue_item
        return None

    def update_with_client_message(self, client_message: messages.ClientInfoMessage) -> None:
        """Update the queue item with a new ClientInfoMessage"""
        if not self.current_scan_queue:
            return
        target_queue = self.scan_manager.get_default_scan_queue()
        if target_queue not in self.current_scan_queue:
            return
        queue_info = self.current_scan_queue[target_queue].info
        if not queue_info:
            return
        queue_item = self.find_queue_item_by_ID(queue_info[0].queue_id)
        if not queue_item:
            return
        queue_item.update_with_client_message(client_message)
