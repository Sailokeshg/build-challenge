"""
Producer-Consumer Pattern Implementation

A comprehensive Python implementation demonstrating thread synchronization,
concurrent programming, and blocking queue mechanisms.
"""

__version__ = "1.0.0"
__author__ = "Producer-Consumer Implementation"
__description__ = "Thread-safe producer-consumer pattern with blocking queues"

from .blocking_queue import BlockingQueue
from .producer import Producer
from .consumer import Consumer
from .producer_consumer import ProducerConsumer

__all__ = [
    "BlockingQueue",
    "Producer",
    "Consumer",
    "ProducerConsumer"
]
