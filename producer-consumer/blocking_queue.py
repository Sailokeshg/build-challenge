"""
BlockingQueue - A thread-safe queue implementation with blocking operations.

This module provides a BlockingQueue class that implements a producer-consumer
pattern with proper thread synchronization using Python's threading module.
"""

import threading
import time
from typing import Any, List, Optional


class BlockingQueue:
    """
    A thread-safe queue implementation that blocks when the queue is full
    (on put operations) or empty (on get operations).

    This class demonstrates the use of condition variables for thread
    synchronization and implements the classic producer-consumer pattern.
    """

    def __init__(self, max_size: int = 10):
        """
        Initialize the BlockingQueue.

        Args:
            max_size (int): Maximum number of items the queue can hold.
                           Defaults to 10.
        """
        self.max_size = max_size
        self.queue: List[Any] = []
        self.condition = threading.Condition()
        self.is_shutdown = False

    def put(self, item: Any, timeout: Optional[float] = None) -> bool:
        """
        Add an item to the queue. Blocks if the queue is full until space
          becomes available.

        Args:
            item: The item to add to the queue
            timeout: Maximum time to wait in seconds. If None, waits
                indefinitely.

        Returns:
            bool: True if item was successfully added, False if timeout
                occurred

        Raises:
            RuntimeError: If the queue has been shutdown
        """
        if self.is_shutdown:
            raise RuntimeError("Cannot put items into a shutdown queue")

        with self.condition:
            # Wait until there's space in the queue or timeout
            start_time = time.time()
            while len(self.queue) >= self.max_size:
                if timeout is not None:
                    remaining_time = timeout - (time.time() - start_time)
                    if remaining_time <= 0:
                        return False
                    if not self.condition.wait(remaining_time):
                        return False
                else:
                    self.condition.wait()

            self.queue.append(item)
            self.condition.notify()  # Notify waiting consumers
            return True

    def get(self, timeout: Optional[float] = None) -> Any:
        """
        Remove and return an item from the queue. Blocks if the queue is empty
        until an item becomes available.

        Args:
            timeout: Maximum time to wait in seconds. If None, waits
             indefinitely.

        Returns:
            The item from the front of the queue

        Raises:
            RuntimeError: If the queue has been shutdown
        """
        if self.is_shutdown:
            raise RuntimeError("Cannot get items from a shutdown queue")

        with self.condition:
            # Wait until there's an item in the queue or timeout
            start_time = time.time()
            while len(self.queue) == 0:
                if timeout is not None:
                    remaining_time = timeout - (time.time() - start_time)
                    if remaining_time <= 0:
                        raise TimeoutError("Queue get operation timed out")
                    if not self.condition.wait(remaining_time):
                        raise TimeoutError("Queue get operation timed out")
                else:
                    self.condition.wait()

            item = self.queue.pop(0)
            self.condition.notify()  # Notify waiting producers
            return item

    def size(self) -> int:
        """
        Get the current number of items in the queue.

        Returns:
            int: Number of items currently in the queue
        """
        with self.condition:
            return len(self.queue)

    def is_empty(self) -> bool:
        """
        Check if the queue is empty.

        Returns:
            bool: True if queue is empty, False otherwise
        """
        with self.condition:
            return len(self.queue) == 0

    def is_full(self) -> bool:
        """
        Check if the queue is full.

        Returns:
            bool: True if queue is at maximum capacity, False otherwise
        """
        with self.condition:
            return len(self.queue) >= self.max_size

    def shutdown(self) -> None:
        """
        Shutdown the queue, preventing further put operations and unblocking
        any waiting threads.
        """
        with self.condition:
            self.is_shutdown = True
            self.condition.notify_all()
