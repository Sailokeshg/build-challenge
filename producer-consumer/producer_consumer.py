"""
ProducerConsumer - Main coordinator for the producer-consumer pattern implementation.

This module provides the ProducerConsumer class that coordinates producer and consumer
threads to demonstrate thread synchronization, concurrent programming, and the
classic producer-consumer design pattern.
"""

import time
import logging
from typing import Any, List, Callable, Optional, Dict
from blocking_queue import BlockingQueue
from producer import Producer
from consumer import Consumer

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class ProducerConsumer:
    """
    Main coordinator class for the producer-consumer pattern.

    This class manages the lifecycle of producer and consumer threads,
    coordinates data transfer between source and destination containers
    through a shared BlockingQueue, and provides monitoring and control
    capabilities.

    Features demonstrated:
    - Thread synchronization using blocking queues
    - Producer-consumer pattern implementation
    - Concurrent data processing
    - Thread lifecycle management
    - Performance monitoring
    """

    def __init__(self,
                 source_container: List[Any],
                 destination_container: List[Any],
                 queue_size: int = 10,
                 producer_delay: float = 0.1,
                 consumer_delay: float = 0.1,
                 producer_processor: Optional[Callable[[Any], Any]] = None,
                 consumer_processor: Optional[Callable[[Any], Any]] = None):
        """
        Initialize the ProducerConsumer coordinator.

        Args:
            source_container: List of items to be processed by the producer
            destination_container: List where processed items will be stored
            queue_size: Maximum size of the shared blocking queue
            producer_delay: Delay between producer operations (seconds)
            consumer_delay: Delay between consumer operations (seconds)
            producer_processor: Optional function to process items before queue
            consumer_processor: Optional function to process items after dequeue
        """
        self.source_container = source_container
        self.destination_container = destination_container

        # Create the shared blocking queue
        self.queue = BlockingQueue(queue_size)

        # Create producer and consumer threads
        self.producer = Producer(
            queue=self.queue,
            source_container=source_container,
            name="MainProducer",
            production_delay=producer_delay,
            item_processor=producer_processor
        )

        self.consumer = Consumer(
            queue=self.queue,
            destination_container=destination_container,
            name="MainConsumer",
            consumption_delay=consumer_delay,
            item_processor=consumer_processor,
            expected_items=len(source_container)  # Consumer knows how many items to expect
        )

        self.start_time: Optional[float] = None
        self.end_time: Optional[float] = None

    def start(self) -> None:
        """
        Start the producer-consumer processing.

        Starts both producer and consumer threads and begins the data transfer process.
        """
        logger.info("Starting producer-consumer pattern execution")

        self.start_time = time.time()

        # Start the consumer first to avoid producer blocking on full queue
        self.consumer.start()
        logger.info("Consumer thread started")

        # Start the producer
        self.producer.start()
        logger.info("Producer thread started")

    def wait_for_completion(self, timeout: Optional[float] = None) -> bool:
        """
        Wait for both producer and consumer threads to complete.

        Args:
            timeout: Maximum time to wait in seconds. If None, waits indefinitely.

        Returns:
            bool: True if both threads completed within timeout, False otherwise
        """
        logger.info("Waiting for producer-consumer completion")

        start_wait = time.time()

        # Wait for producer to finish
        self.producer.join(timeout)
        if timeout:
            elapsed = time.time() - start_wait
            timeout = max(0, timeout - elapsed)

        # Wait for consumer to finish
        self.consumer.join(timeout)

        self.end_time = time.time()

        # Check if both threads completed
        producer_done = not self.producer.is_alive()
        consumer_done = not self.consumer.is_alive()

        if producer_done and consumer_done:
            logger.info("Producer-consumer execution completed successfully")
            return True
        else:
            logger.warning("Producer-consumer execution timed out")
            return False

    def stop(self) -> None:
        """
        Stop the producer-consumer processing gracefully.

        Signals both threads to stop and shuts down the queue.
        """
        logger.info("Stopping producer-consumer execution")

        # Signal threads to stop
        self.producer.stop()
        self.consumer.stop()

        # Shutdown the queue to unblock any waiting threads
        self.queue.shutdown()

        # Wait a short time for threads to finish gracefully
        self.producer.join(1.0)
        self.consumer.join(1.0)

        self.end_time = time.time()

    def get_stats(self) -> Dict[str, Any]:
        """
        Get comprehensive statistics about the producer-consumer execution.

        Returns:
            dict: Dictionary containing execution statistics
        """
        producer_stats = self.producer.get_production_stats()
        consumer_stats = self.consumer.get_consumption_stats()

        stats = {
            'producer': producer_stats,
            'consumer': consumer_stats,
            'queue': {
                'current_size': self.queue.size(),
                'max_size': self.queue.max_size,
                'is_empty': self.queue.is_empty(),
                'is_full': self.queue.is_full()
            },
            'execution': {
                'start_time': self.start_time,
                'end_time': self.end_time,
                'duration': (self.end_time - self.start_time) if self.start_time and self.end_time else None,
                'items_transferred': min(producer_stats['items_produced'], consumer_stats['items_consumed']),
                'success': producer_stats['items_produced'] == consumer_stats['items_consumed']
            }
        }

        return stats

    def run(self, timeout: Optional[float] = None) -> bool:
        """
        Run the complete producer-consumer process from start to finish.

        Args:
            timeout: Maximum time to run in seconds. If None, runs until completion.

        Returns:
            bool: True if process completed successfully, False if timed out
        """
        try:
            self.start()
            return self.wait_for_completion(timeout)
        except Exception as e:
            logger.error(f"Error during producer-consumer execution: {e}")
            return False
        finally:
            # Ensure cleanup happens even if an error occurs
            if self.producer.is_alive() or self.consumer.is_alive():
                self.stop()
