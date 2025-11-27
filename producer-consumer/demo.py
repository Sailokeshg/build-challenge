#!/usr/bin/env python3
"""
Demonstration script for the Producer-Consumer pattern implementation.

This script demonstrates various use cases of the producer-consumer pattern:
1. Basic data transfer
2. Data processing pipeline
3. Concurrent processing with multiple producers/consumers
4. Performance monitoring
"""

import time
import logging
from producer_consumer import ProducerConsumer
from blocking_queue import BlockingQueue
from producer import Producer
from consumer import Consumer

# Configure logging to show the demonstration
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')


def demo_basic_transfer():
    """Demonstrate basic producer-consumer data transfer."""
    print("\n" + "="*60)
    print("DEMO 1: Basic Producer-Consumer Data Transfer")
    print("="*60)

    # Create source and destination containers
    source_data = list(range(1, 11))  # Numbers 1-10
    destination = []

    print(f"Source data: {source_data}")
    print("Transferring data through producer-consumer pattern...")

    # Create and run producer-consumer
    pc = ProducerConsumer(
        source_container=source_data,
        destination_container=destination,
        queue_size=5,  # Small queue to demonstrate blocking
        producer_delay=0.05,  # 50ms delay between productions
        consumer_delay=0.03   # 30ms delay between consumptions
    )

    start_time = time.time()
    success = pc.run()
    end_time = time.time()

    print(f"Transfer completed successfully: {success}")
    print(f"Time taken: {end_time - start_time:.2f} seconds")
    print(f"Destination data: {destination}")
    print(f"Data integrity check: {set(source_data) == set(destination)}")

    # Show statistics
    stats = pc.get_stats()
    print("Execution Statistics:")
    print(f"  Items produced: {stats['producer']['items_produced']}")
    print(f"  Items consumed: {stats['consumer']['items_consumed']}")
    print(f"  Final queue size: {stats['queue']['current_size']}")
    print(f"  Execution time: {stats['execution']['duration']:.2f} seconds")


def demo_data_processing_pipeline():
    """Demonstrate producer-consumer with data processing."""
    print("\n" + "="*60)
    print("DEMO 2: Data Processing Pipeline")
    print("="*60)

    # Raw data
    raw_data = ["hello", "world", "producer", "consumer", "pattern"]
    processed_data = []

    print(f"Raw data: {raw_data}")

    def producer_processor(text: str) -> str:
        """Producer: Convert to uppercase."""
        return text.upper()

    def consumer_processor(text: str) -> str:
        """Consumer: Add exclamation marks."""
        return text + "!!!"

    # Create producer-consumer with processing
    pc = ProducerConsumer(
        source_container=raw_data,
        destination_container=processed_data,
        producer_processor=producer_processor,
        consumer_processor=consumer_processor,
        producer_delay=0.1,
        consumer_delay=0.1
    )

    success = pc.run()
    print(f"Processing completed: {success}")
    print(f"Processed data: {processed_data}")

    # Expected: ["HELLO!!!", "WORLD!!!", "PRODUCER!!!", "CONSUMER!!!", "PATTERN!!!"]
    expected = [word.upper() + "!!!" for word in raw_data]
    print(f"Processing correct: {processed_data == expected}")


def demo_multiple_producers_consumers():
    """Demonstrate multiple producers and consumers."""
    print("\n" + "="*60)
    print("DEMO 3: Multiple Producers and Consumers")
    print("="*60)

    # Create shared queue
    queue = BlockingQueue(max_size=10)

    # Source data split between producers
    source1 = [f"A{i}" for i in range(5)]
    source2 = [f"B{i}" for i in range(5)]
    destination = []

    print(f"Producer 1 data: {source1}")
    print(f"Producer 2 data: {source2}")

    # Create two producers
    producer1 = Producer(queue, source1, name="Producer-1", production_delay=0.05)
    producer2 = Producer(queue, source2, name="Producer-2", production_delay=0.05)

    # Create two consumers
    consumer1 = Consumer(queue, destination, name="Consumer-1",
                        consumption_delay=0.03, expected_items=5)
    consumer2 = Consumer(queue, destination, name="Consumer-2",
                        consumption_delay=0.03, expected_items=5)

    # Start all threads
    print("Starting concurrent processing...")
    consumer1.start()
    consumer2.start()
    producer1.start()
    producer2.start()

    # Wait for completion
    producer1.join()
    producer2.join()
    consumer1.join()
    consumer2.join()

    print(f"Concurrent processing completed")
    print(f"Final destination: {sorted(destination)}")

    # Verify all items were transferred
    expected_items = set(source1 + source2)
    actual_items = set(destination)
    print(f"All items transferred: {expected_items == actual_items}")
    print(f"Total items: {len(destination)}")


def demo_performance_comparison():
    """Compare performance of different configurations."""
    print("\n" + "="*60)
    print("DEMO 4: Performance Comparison")
    print("="*60)

    # Large dataset for performance testing
    large_data = list(range(100))

    configs = [
        {"name": "Small Queue", "queue_size": 5, "producer_delay": 0.001, "consumer_delay": 0.001},
        {"name": "Large Queue", "queue_size": 50, "producer_delay": 0.001, "consumer_delay": 0.001},
        {"name": "No Delay", "queue_size": 10, "producer_delay": 0.0, "consumer_delay": 0.0},
    ]

    for config in configs:
        print(f"\nTesting configuration: {config['name']}")

        destination = []
        pc = ProducerConsumer(
            source_container=large_data.copy(),
            destination_container=destination,
            queue_size=config["queue_size"],
            producer_delay=config["producer_delay"],
            consumer_delay=config["consumer_delay"]
        )

        start_time = time.time()
        success = pc.run(timeout=10.0)  # 10 second timeout
        end_time = time.time()

        if success:
            stats = pc.get_stats()
            print(".3f")
            print(f"  Throughput: {len(large_data) / stats['execution']['duration']:.1f} items/sec")
        else:
            print("  Configuration timed out or failed")


def main():
    """Run all demonstrations."""
    print("Producer-Consumer Pattern Demonstration")
    print("This demonstrates thread synchronization and concurrent programming")

    try:
        demo_basic_transfer()
        demo_data_processing_pipeline()
        demo_multiple_producers_consumers()
        demo_performance_comparison()

        print("\n" + "="*60)
        print("All demonstrations completed successfully!")
        print("="*60)

    except KeyboardInterrupt:
        print("\nDemonstration interrupted by user")
    except Exception as e:
        print(f"\nError during demonstration: {e}")
        raise


if __name__ == "__main__":
    main()
