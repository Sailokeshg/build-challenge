"""
Consumer - A thread-based consumer implementation for the producer-consumer
 pattern.

This module provides a Consumer class that reads items from a shared
BlockingQueue and stores them in a destination container, demonstrating
thread synchronization and concurrent programming principles.
"""

import threading
import time
import logging
from typing import Any, List, Callable, Optional
from blocking_queue import BlockingQueue

# Configure logging for the consumer
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class Consumer(threading.Thread):
    """
    A consumer thread that reads items from a shared BlockingQueue and stores
    them in a destination container.

    This class demonstrates:
    - Thread-based concurrent execution
    - Synchronization with shared resources
    - Graceful thread termination
    - Error handling in concurrent environments
    """

    def __init__(self,
                 queue: BlockingQueue,
                 destination_container: List[Any],
                 name: str = "Consumer",
                 consumption_delay: float = 0.1,
                 item_processor: Optional[Callable[[Any], Any]] = None,
                 expected_items: Optional[int] = None):
        """
        Initialize the Consumer thread.

        Args:
            queue: The shared BlockingQueue to get items from
            destination_container: List to store consumed items
            name: Name of the consumer thread (for logging)
            consumption_delay: Delay between consuming items (in seconds)
            item_processor: Optional function to process items before storing
            expected_items: Expected number of items to consume (None for 
                indefinite)
        """
        super().__init__(name=name)
        self.queue = queue
        self.destination_container = destination_container
        self.consumption_delay = consumption_delay
        self.item_processor = item_processor
        self.expected_items = expected_items
        self.items_consumed = 0
        self.running = True
        self.daemon = True  # Allow program to exit even if consumer is still
        # running

    def stop(self) -> None:
        """
        Signal the consumer to stop consuming items and terminate gracefully.
        """
        self.running = False

    def run(self) -> None:
        """
        Main execution method for the consumer thread.

        Reads items from the shared queue, optionally processes them,
        and stores them in the destination container. Continues until
        expected number of items are consumed, stop() is called, or
        queue shutdown occurs.
        """
        logger.info(f"{self.name} started consuming items")

        try:
            while self.running:
                # Check if we've consumed the expected number of items
                if self.expected_items is not None and self.items_consumed >= self.expected_items:
                    logger.info(f"{self.name} reached expected item count: {self.expected_items}")
                    break

                try:
                    # Get an item from the queue (this may block if queue is
                    # empty and timeout occurs)
                    item = self.queue.get(timeout=1.0)  # 1 second timeout

                    # Process the item if a processor is provided
                    processed_item = item
                    if self.item_processor:
                        try:
                            processed_item = self.item_processor(item)
                        except Exception as e:
                            logger.error(f"{self.name} failed to process item {item}: {e}")
                            continue

                    # Store the item in the destination container
                    self.destination_container.append(processed_item)
                    self.items_consumed += 1
                    logger.debug(f"{self.name} consumed item: {processed_item}")

                except TimeoutError:
                    # Timeout occurred, check if we should continue running
                    if not self.running:
                        break
                    continue
                except RuntimeError as e:
                    # Queue has been shutdown
                    logger.info(f"{self.name} stopping due to queue shutdown: {e}")
                    break

                # Add delay between consumptions to simulate real-world
                #  processing
                if self.consumption_delay > 0:
                    time.sleep(self.consumption_delay)

        except Exception as e:
            logger.error(f"{self.name} encountered unexpected error: {e}")

        logger.info(f"{self.name} finished. Total items consumed: {self.items_consumed}")

    def get_consumption_stats(self) -> dict:
        """
        Get statistics about the consumer's performance.

        Returns:
            dict: Dictionary containing consumption statistics
        """
        return {
            'items_consumed': self.items_consumed,
            'thread_name': self.name,
            'is_alive': self.is_alive(),
            'running': self.running
        }
