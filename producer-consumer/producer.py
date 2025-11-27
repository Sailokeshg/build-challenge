"""
Producer - A thread-based producer implementation for the producer-consumer pattern.

This module provides a Producer class that reads items from a source container
and places them into a shared BlockingQueue, demonstrating thread synchronization
and concurrent programming principles.
"""

import threading
import time
import logging
from typing import Any, List, Callable, Optional
from blocking_queue import BlockingQueue

# Configure logging for the producer
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class Producer(threading.Thread):
    """
    A producer thread that reads items from a source container and places them
    into a shared BlockingQueue.

    This class demonstrates:
    - Thread-based concurrent execution
    - Synchronization with shared resources
    - Graceful thread termination
    - Error handling in concurrent environments
    """

    def __init__(self,
                 queue: BlockingQueue,
                 source_container: List[Any],
                 name: str = "Producer",
                 production_delay: float = 0.1,
                 item_processor: Optional[Callable[[Any], Any]] = None):
        """
        Initialize the Producer thread.

        Args:
            queue: The shared BlockingQueue to put items into
            source_container: List of items to produce
            name: Name of the producer thread (for logging)
            production_delay: Delay between producing items (in seconds)
            item_processor: Optional function to process items before putting in queue
        """
        super().__init__(name=name)
        self.queue = queue
        self.source_container = source_container
        self.production_delay = production_delay
        self.item_processor = item_processor
        self.items_produced = 0
        self.running = True
        self.daemon = True  # Allow program to exit even if producer is still running

    def stop(self) -> None:
        """
        Signal the producer to stop producing items and terminate gracefully.
        """
        self.running = False

    def run(self) -> None:
        """
        Main execution method for the producer thread.

        Reads items from the source container, optionally processes them,
        and puts them into the shared queue. Continues until all items
        are processed or stop() is called.
        """
        logger.info(f"{self.name} started producing items")

        try:
            for item in self.source_container:
                if not self.running:
                    logger.info(f"{self.name} stopping due to stop signal")
                    break

                # Process the item if a processor is provided
                processed_item = item
                if self.item_processor:
                    try:
                        processed_item = self.item_processor(item)
                    except Exception as e:
                        logger.error(f"{self.name} failed to process item {item}: {e}")
                        continue

                # Put the item into the queue (this may block if queue is full)
                try:
                    success = self.queue.put(processed_item)
                    if success:
                        self.items_produced += 1
                        logger.debug(f"{self.name} produced item: {processed_item}")
                    else:
                        logger.warning(f"{self.name} failed to put item in queue (timeout)")
                        break
                except RuntimeError as e:
                    logger.error(f"{self.name} encountered error putting item in queue: {e}")
                    break

                # Add delay between productions to simulate real-world processing
                if self.production_delay > 0:
                    time.sleep(self.production_delay)

        except Exception as e:
            logger.error(f"{self.name} encountered unexpected error: {e}")

        logger.info(f"{self.name} finished. Total items produced: {self.items_produced}")

    def get_production_stats(self) -> dict:
        """
        Get statistics about the producer's performance.

        Returns:
            dict: Dictionary containing production statistics
        """
        return {
            'items_produced': self.items_produced,
            'thread_name': self.name,
            'is_alive': self.is_alive(),
            'running': self.running
        }
