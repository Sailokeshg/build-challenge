"""
Comprehensive unit tests for the Producer-Consumer pattern implementation.

This module contains extensive test cases covering:
- BlockingQueue thread safety and blocking behavior
- Producer thread functionality and error handling
- Consumer thread functionality and error handling
- ProducerConsumer coordination and lifecycle management
- Thread synchronization and concurrent programming aspects
"""

import unittest
import threading
import time
from typing import Any, List
from blocking_queue import BlockingQueue
from producer import Producer
from consumer import Consumer
from producer_consumer import ProducerConsumer


class TestBlockingQueue(unittest.TestCase):
    """Test cases for the BlockingQueue class."""

    def setUp(self):
        """Set up test fixtures before each test method."""
        self.queue = BlockingQueue(max_size=3)

    def test_initialization(self):
        """Test BlockingQueue initialization."""
        self.assertEqual(self.queue.max_size, 3)
        self.assertEqual(self.queue.size(), 0)
        self.assertTrue(self.queue.is_empty())
        self.assertFalse(self.queue.is_full())
        self.assertFalse(self.queue.is_shutdown)

    def test_put_and_get_basic(self):
        """Test basic put and get operations."""
        # Put items
        self.assertTrue(self.queue.put(1))
        self.assertEqual(self.queue.size(), 1)

        self.assertTrue(self.queue.put(2))
        self.assertEqual(self.queue.size(), 2)

        # Get items
        self.assertEqual(self.queue.get(), 1)
        self.assertEqual(self.queue.size(), 1)

        self.assertEqual(self.queue.get(), 2)
        self.assertEqual(self.queue.size(), 0)

    def test_queue_full_blocking(self):
        """Test that put blocks when queue is full."""
        # Fill the queue
        self.queue.put(1)
        self.queue.put(2)
        self.queue.put(3)
        self.assertTrue(self.queue.is_full())

        put_result = [None]
        put_duration = [0]

        def blocking_put():
            start_time = time.time()
            put_result[0] = self.queue.put(4)  # This should block until space is available
            put_duration[0] = time.time() - start_time

        # Start the put operation in a separate thread
        put_thread = threading.Thread(target=blocking_put)
        put_thread.start()

        # Give the put thread a moment to start and block
        time.sleep(0.02)

        # Verify put thread is still running (blocked)
        self.assertTrue(put_thread.is_alive())

        # Now consume an item to make space
        result = self.queue.get()
        self.assertEqual(result, 1)

        # Wait for the put thread to complete (should unblock now)
        put_thread.join(timeout=1.0)

        # Verify the put operation succeeded
        self.assertTrue(put_result[0])
        self.assertGreater(put_duration[0], 0.01)  # Should have blocked for at least 10ms

        # Verify the queue now contains the put item
        self.assertEqual(self.queue.size(), 3)  # Should have 2 original items + 1 put item
        self.assertEqual(self.queue.get(), 2)
        self.assertEqual(self.queue.get(), 3)
        self.assertEqual(self.queue.get(), 4)

    def test_queue_empty_blocking(self):
        """Test that get blocks when queue is empty."""
        # Start a thread that will put an item after a delay
        def delayed_put():
            time.sleep(0.1)
            self.queue.put(42)

        put_thread = threading.Thread(target=delayed_put)
        put_thread.start()

        # This should block until the delayed put happens
        start_time = time.time()
        result = self.queue.get()
        elapsed = time.time() - start_time

        self.assertEqual(result, 42)
        self.assertGreater(elapsed, 0.05)  # Should have blocked for at least 0.05 seconds
        put_thread.join()

    def test_put_timeout(self):
        """Test put operation with timeout."""
        # Fill the queue
        self.queue.put(1)
        self.queue.put(2)
        self.queue.put(3)

        # This should timeout since queue is full
        start_time = time.time()
        result = self.queue.put(4, timeout=0.05)
        elapsed = time.time() - start_time

        self.assertFalse(result)
        self.assertGreater(elapsed, 0.04)  # Should have waited for timeout

    def test_get_timeout(self):
        """Test get operation with timeout."""
        # This should timeout since queue is empty
        with self.assertRaises(TimeoutError):
            self.queue.get(timeout=0.05)

    def test_shutdown_behavior(self):
        """Test queue shutdown behavior."""
        self.queue.shutdown()
        self.assertTrue(self.queue.is_shutdown)

        # Should raise RuntimeError on put
        with self.assertRaises(RuntimeError):
            self.queue.put(1)

        # Should raise RuntimeError on get
        with self.assertRaises(RuntimeError):
            self.queue.get()

    def test_concurrent_access(self):
        """Test concurrent access from multiple threads."""
        results = []
        errors = []

        def producer_worker():
            try:
                for i in range(10):
                    self.queue.put(f"item_{i}")
                    time.sleep(0.001)  # Small delay to allow interleaving
            except Exception as e:
                errors.append(e)

        def consumer_worker():
            try:
                for _ in range(10):
                    item = self.queue.get()
                    results.append(item)
                    time.sleep(0.001)  # Small delay to allow interleaving
            except Exception as e:
                errors.append(e)

        # Start multiple producers and consumers
        threads = []
        for _ in range(2):
            threads.append(threading.Thread(target=producer_worker))
            threads.append(threading.Thread(target=consumer_worker))

        for thread in threads:
            thread.start()

        for thread in threads:
            thread.join()

        # Verify results
        self.assertEqual(len(errors), 0, f"Errors occurred: {errors}")
        self.assertEqual(len(results), 20)  # 2 producers * 10 items each
        expected_items = {f"item_{i}" for i in range(10)}
        # Each producer produces the same 10 items, so we expect each item to appear twice
        expected_results = expected_items.union(expected_items)
        self.assertEqual(set(results), expected_results)


class TestProducer(unittest.TestCase):
    """Test cases for the Producer class."""

    def setUp(self):
        """Set up test fixtures before each test method."""
        self.queue = BlockingQueue(max_size=5)
        self.source = [1, 2, 3, 4, 5]

    def test_producer_basic_operation(self):
        """Test basic producer operation."""
        producer = Producer(self.queue, self.source, production_delay=0.01)

        producer.start()
        producer.join()

        # Check that all items were produced
        self.assertEqual(producer.items_produced, 5)
        self.assertEqual(self.queue.size(), 5)

        # Verify items in queue
        items = []
        while not self.queue.is_empty():
            items.append(self.queue.get())

        self.assertEqual(set(items), set(self.source))

    def test_producer_with_processor(self):
        """Test producer with item processor."""
        def double_processor(x):
            return x * 2

        producer = Producer(self.queue, self.source, item_processor=double_processor, production_delay=0.01)

        producer.start()
        producer.join()

        # Check that all items were produced
        self.assertEqual(producer.items_produced, 5)

        # Verify processed items in queue
        items = []
        while not self.queue.is_empty():
            items.append(self.queue.get())

        self.assertEqual(set(items), {x * 2 for x in self.source})

    def test_producer_stop_signal(self):
        """Test producer stop functionality."""
        # Large source to ensure producer doesn't finish before stop
        large_source = list(range(100))
        producer = Producer(self.queue, large_source, production_delay=0.1)

        producer.start()
        time.sleep(0.05)  # Let producer start
        producer.stop()
        producer.join(timeout=1.0)

        # Producer should have produced some items but not all
        self.assertGreater(producer.items_produced, 0)
        self.assertLess(producer.items_produced, 100)

    def test_producer_stats(self):
        """Test producer statistics."""
        producer = Producer(self.queue, self.source, production_delay=0.01)

        stats = producer.get_production_stats()
        self.assertEqual(stats['items_produced'], 0)
        self.assertEqual(stats['thread_name'], 'Producer')
        self.assertFalse(stats['is_alive'])
        self.assertTrue(stats['running'])

        producer.start()
        producer.join()

        stats = producer.get_production_stats()
        self.assertEqual(stats['items_produced'], 5)
        self.assertFalse(stats['is_alive'])
        self.assertTrue(stats['running'])


class TestConsumer(unittest.TestCase):
    """Test cases for the Consumer class."""

    def setUp(self):
        """Set up test fixtures before each test method."""
        self.queue = BlockingQueue(max_size=5)
        self.destination = []

    def test_consumer_basic_operation(self):
        """Test basic consumer operation."""
        # Pre-fill queue
        for i in range(3):
            self.queue.put(i)

        consumer = Consumer(self.queue, self.destination, expected_items=3, consumption_delay=0.01)

        consumer.start()
        consumer.join()

        # Check that all items were consumed
        self.assertEqual(consumer.items_consumed, 3)
        self.assertEqual(len(self.destination), 3)
        self.assertEqual(set(self.destination), {0, 1, 2})

    def test_consumer_with_processor(self):
        """Test consumer with item processor."""
        # Pre-fill queue
        for i in range(3):
            self.queue.put(i)

        def square_processor(x):
            return x ** 2

        consumer = Consumer(self.queue, self.destination, expected_items=3,
                           item_processor=square_processor, consumption_delay=0.01)

        consumer.start()
        consumer.join()

        # Check that all items were consumed and processed
        self.assertEqual(consumer.items_consumed, 3)
        self.assertEqual(len(self.destination), 3)
        self.assertEqual(set(self.destination), {0, 1, 4})  # 0^2, 1^2, 2^2

    def test_consumer_stop_signal(self):
        """Test consumer stop functionality."""
        consumer = Consumer(self.queue, self.destination, consumption_delay=0.1)

        consumer.start()
        time.sleep(0.05)  # Let consumer start
        consumer.stop()
        consumer.join(timeout=1.0)

        # Consumer should have consumed 0 items (queue was empty)
        self.assertEqual(consumer.items_consumed, 0)

    def test_consumer_with_continuous_production(self):
        """Test consumer working with continuous producer."""
        source = [1, 2, 3]
        producer = Producer(self.queue, source, production_delay=0.01)
        consumer = Consumer(self.queue, self.destination, expected_items=3, consumption_delay=0.01)

        # Start consumer first
        consumer.start()
        # Start producer
        producer.start()

        # Wait for both to complete
        producer.join()
        consumer.join()

        # Verify all items were transferred
        self.assertEqual(producer.items_produced, 3)
        self.assertEqual(consumer.items_consumed, 3)
        self.assertEqual(set(self.destination), set(source))

    def test_consumer_stats(self):
        """Test consumer statistics."""
        consumer = Consumer(self.queue, self.destination)

        stats = consumer.get_consumption_stats()
        self.assertEqual(stats['items_consumed'], 0)
        self.assertEqual(stats['thread_name'], 'Consumer')
        self.assertFalse(stats['is_alive'])
        self.assertTrue(stats['running'])


class TestProducerConsumer(unittest.TestCase):
    """Test cases for the ProducerConsumer coordinator class."""

    def test_basic_data_transfer(self):
        """Test basic producer-consumer data transfer."""
        source = [1, 2, 3, 4, 5]
        destination = []

        pc = ProducerConsumer(source, destination, queue_size=3,
                             producer_delay=0.01, consumer_delay=0.01)

        success = pc.run()
        self.assertTrue(success)

        # Verify all items were transferred
        self.assertEqual(set(destination), set(source))

        # Check stats
        stats = pc.get_stats()
        self.assertEqual(stats['producer']['items_produced'], 5)
        self.assertEqual(stats['consumer']['items_consumed'], 5)
        self.assertTrue(stats['execution']['success'])
        self.assertIsNotNone(stats['execution']['duration'])

    def test_data_processing_pipeline(self):
        """Test producer-consumer with data processing."""
        source = [1, 2, 3]
        destination = []

        def producer_processor(x):
            return x * 10  # Multiply by 10

        def consumer_processor(x):
            return x + 1   # Add 1

        pc = ProducerConsumer(source, destination,
                             producer_processor=producer_processor,
                             consumer_processor=consumer_processor,
                             producer_delay=0.01, consumer_delay=0.01)

        success = pc.run()
        self.assertTrue(success)

        # Verify processing pipeline: (x * 10) + 1
        expected = {(x * 10) + 1 for x in source}
        self.assertEqual(set(destination), expected)

    def test_large_data_transfer(self):
        """Test producer-consumer with larger dataset."""
        source = list(range(50))
        destination = []

        pc = ProducerConsumer(source, destination, queue_size=10,
                             producer_delay=0.001, consumer_delay=0.001)

        success = pc.run(timeout=5.0)  # 5 second timeout
        self.assertTrue(success)

        # Verify all items were transferred
        self.assertEqual(set(destination), set(source))
        self.assertEqual(len(destination), 50)

    def test_stop_functionality(self):
        """Test stop functionality."""
        source = list(range(100))  # Large dataset
        destination = []

        pc = ProducerConsumer(source, destination, queue_size=5,
                             producer_delay=0.1, consumer_delay=0.1)

        pc.start()
        time.sleep(0.2)  # Let it run briefly
        pc.stop()

        # Should have transferred some items but not all
        stats = pc.get_stats()
        self.assertGreater(stats['producer']['items_produced'], 0)
        self.assertLess(stats['producer']['items_produced'], 100)
        self.assertGreater(stats['consumer']['items_consumed'], 0)
        self.assertLess(stats['consumer']['items_consumed'], 100)

    def test_timeout_behavior(self):
        """Test timeout behavior."""
        source = list(range(100))
        destination = []

        pc = ProducerConsumer(source, destination, queue_size=1,
                             producer_delay=0.1, consumer_delay=0.1)

        # Run with very short timeout
        success = pc.run(timeout=0.05)
        self.assertFalse(success)  # Should timeout

        # Cleanup
        pc.stop()

    def test_empty_source(self):
        """Test behavior with empty source."""
        source = []
        destination = []

        pc = ProducerConsumer(source, destination)

        success = pc.run()
        self.assertTrue(success)

        # Should have produced and consumed 0 items
        stats = pc.get_stats()
        self.assertEqual(stats['producer']['items_produced'], 0)
        self.assertEqual(stats['consumer']['items_consumed'], 0)
        self.assertEqual(len(destination), 0)


if __name__ == '__main__':
    # Configure test runner for better output
    unittest.main(verbosity=2)
