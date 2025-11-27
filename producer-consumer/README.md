# Producer-Consumer Pattern Implementation

A comprehensive Python implementation of the classic producer-consumer pattern demonstrating thread synchronization, concurrent programming, and blocking queue mechanisms.

## Overview

This project implements a thread-safe producer-consumer pattern where:
- **Producer threads** read items from a source container and place them into a shared blocking queue
- **Consumer threads** read items from the queue and store them in a destination container
- **BlockingQueue** provides thread-safe operations with proper synchronization using condition variables

## Features

- **Thread Synchronization**: Uses Python's `threading.Condition` for proper synchronization
- **Blocking Operations**: Queue blocks on `put()` when full and `get()` when empty
- **Timeout Support**: Operations support timeouts to prevent indefinite blocking
- **Graceful Shutdown**: Clean termination of threads and queue shutdown
- **Data Processing Pipeline**: Support for item processing during production/consumption
- **Performance Monitoring**: Comprehensive statistics and performance metrics
- **Error Handling**: Robust error handling throughout the implementation
- **Comprehensive Testing**: Extensive unit tests covering all functionality

## Project Structure

```
producer-consumer/
├── blocking_queue.py      # Thread-safe blocking queue implementation
├── producer.py            # Producer thread implementation
├── consumer.py            # Consumer thread implementation
├── producer_consumer.py   # Main coordinator class
├── test_producer_consumer.py  # Comprehensive unit tests
├── demo.py                # Demonstration script
└── README.md             # This documentation
```

## Classes Overview

### BlockingQueue
A thread-safe queue that blocks when full (on put) or empty (on get).

**Key Methods:**
- `put(item, timeout=None)`: Add item to queue, blocks if full
- `get(timeout=None)`: Remove and return item, blocks if empty
- `size()`: Get current queue size
- `shutdown()`: Shutdown queue and unblock waiting threads

### Producer
A thread that reads from source container and puts items into queue.

**Features:**
- Configurable production delay
- Optional item processing
- Graceful stop functionality
- Production statistics

### Consumer
A thread that reads from queue and stores items in destination container.

**Features:**
- Configurable consumption delay
- Optional item processing
- Expected item count support
- Consumption statistics

### ProducerConsumer
Main coordinator that manages producer and consumer threads.

**Features:**
- Simple API for running producer-consumer pattern
- Performance monitoring
- Lifecycle management
- Data processing pipeline support

## Usage Examples

### Basic Usage

```python
from producer_consumer import ProducerConsumer

# Source and destination containers
source = [1, 2, 3, 4, 5]
destination = []

# Create and run producer-consumer
pc = ProducerConsumer(source, destination)
success = pc.run()

print(f"Transfer successful: {success}")
print(f"Result: {destination}")  # [1, 2, 3, 4, 5]
```

### Data Processing Pipeline

```python
from producer_consumer import ProducerConsumer

source = ["hello", "world"]
destination = []

def producer_processor(text):
    return text.upper()  # Convert to uppercase

def consumer_processor(text):
    return text + "!!!"  # Add exclamation marks

pc = ProducerConsumer(
    source,
    destination,
    producer_processor=producer_processor,
    consumer_processor=consumer_processor
)

pc.run()
print(destination)  # ["HELLO!!!", "WORLD!!!"]
```

### Advanced Usage with Direct Classes

```python
from blocking_queue import BlockingQueue
from producer import Producer
from consumer import Consumer

# Create shared queue
queue = BlockingQueue(max_size=10)

# Source and destination
source = list(range(20))
destination = []

# Create producer and consumer
producer = Producer(queue, source, production_delay=0.1)
consumer = Consumer(queue, destination, expected_items=20, consumption_delay=0.05)

# Start processing
consumer.start()
producer.start()

producer.join()
consumer.join()

print(f"Processed {len(destination)} items")
```

## Running the Code

### Run Unit Tests

```bash
python -m pytest test_producer_consumer.py -v
# or
python test_producer_consumer.py
```

### Run Demonstration

```bash
python demo.py
```

The demonstration shows:
1. Basic data transfer
2. Data processing pipeline
3. Multiple producers/consumers
4. Performance comparisons

## Technical Details

### Thread Synchronization
- Uses `threading.Condition` for proper synchronization
- Condition variables ensure atomic check-and-wait operations
- Prevents race conditions and ensures thread safety

### Blocking Behavior
- `put()` blocks when queue reaches `max_size`
- `get()` blocks when queue is empty
- Timeout support prevents indefinite blocking
- Shutdown mechanism unblocks waiting threads

### Performance Considerations
- Configurable queue size affects memory usage and throughput
- Production/consumption delays simulate real-world processing
- Statistics tracking helps identify bottlenecks

### Error Handling
- Graceful handling of queue shutdown
- Timeout exceptions for blocking operations
- Thread-safe error reporting
- Cleanup on exceptions

## Testing

The test suite covers:

- **BlockingQueue Tests**: Thread safety, blocking behavior, timeouts, shutdown
- **Producer Tests**: Basic operation, item processing, stop functionality, statistics
- **Consumer Tests**: Basic operation, item processing, stop functionality, statistics
- **ProducerConsumer Tests**: Data transfer, processing pipeline, large datasets, timeouts
- **Concurrency Tests**: Multiple threads, race conditions, synchronization

Run tests with:
```bash
python -m unittest test_producer_consumer.py
```

## Requirements

- Python 3.6+
- Standard library only (no external dependencies)

## Design Patterns Demonstrated

1. **Producer-Consumer Pattern**: Classic concurrent programming pattern
2. **Monitor Pattern**: Using condition variables for synchronization
3. **Thread Pool Pattern**: Managed thread lifecycle
4. **Observer Pattern**: Thread communication through shared queue
5. **Strategy Pattern**: Pluggable item processors

## Learning Objectives

This implementation demonstrates:
- Thread synchronization primitives
- Condition variables and monitors
- Blocking queues and bounded buffers
- Thread lifecycle management
- Concurrent data structures
- Testing concurrent programs
- Performance monitoring in concurrent systems

## Performance Characteristics

- **Throughput**: Scales with queue size and processing delays
- **Memory Usage**: Proportional to queue size
- **CPU Usage**: Minimal when blocked, scales with processing
- **Scalability**: Works with multiple producers/consumers

## Future Enhancements

Potential improvements:
- Priority queues
- Multiple queue support
- Asynchronous I/O integration
- Metrics collection
- Configuration files
- GUI monitoring interface

---

This implementation serves as both a learning tool and a production-ready producer-consumer pattern that can be adapted for various concurrent programming scenarios.
