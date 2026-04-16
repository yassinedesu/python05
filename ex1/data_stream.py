"""
Exercise 1 — Polymorphic Data Stream
Adds a DataStream class that routes a heterogeneous stream to the right
registered processor using polymorphism, then prints processing statistics.
"""

from abc import ABC, abstractmethod
from typing import Any, Union
import typing


class DataProcessor(ABC):
    """Base class for all data processors."""
    """Stores items as (rank, string) tuples in FIFO order."""

    def __init__(self) -> None:
        self._storage: list[tuple[int, str]] = []
        self._counter: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """Return True if this processor can handle the given data."""
        ...

    @abstractmethod
    def ingest(self, data: Any) -> None:
        """Store data internally. Raises if data is invalid."""
        ...

    def output(self) -> tuple[int, str]:
        """Remove and return the oldest stored item as (rank, string)."""
        """Raises IndexError if empty."""
        if not self._storage:
            raise IndexError("No data available in processor")
        return self._storage.pop(0)

    def total_processed(self) -> int:
        """Return total items ever ingested."""
        return self._counter

    def remaining(self) -> int:
        """Return items currently waiting in storage."""
        return len(self._storage)

    def processor_name(self) -> str:
        """Return a readable name for this processor."""
        return self.__class__.__name__


class NumericProcessor(DataProcessor):
    """Handles int, float, and lists of both. Booleans are rejected."""

    def validate(self, data: Any) -> bool:
        """
        Return True for a number or a non-empty list of numbers (no booleans).
        """
        if isinstance(data, (int, float)) and not isinstance(data, bool):
            return True
        if isinstance(data, list) and len(data) > 0:
            return all(
                isinstance(item, (int, float)) and not isinstance(item, bool)
                for item in data
            )
        return False

    def ingest(self, data: Union[int, float, list[Union[int, float]]]) -> None:
        """
        Store each number as a string entry. Raises TypeError on invalid input.
        """
        if not self.validate(data):
            raise TypeError("Improper numeric data")
        items: list[Union[int, float]] = (
            data if isinstance(data, list) else [data])
        for item in items:
            self._storage.append((self._counter, str(item)))
            self._counter += 1

    def processor_name(self) -> str:
        return "Numeric Processor"


class TextProcessor(DataProcessor):
    """Handles str and list[str]."""

    def validate(self, data: Any) -> bool:
        """Return True for a string or a non-empty list of strings."""
        if isinstance(data, str):
            return True
        if isinstance(data, list) and len(data) > 0:
            return all(isinstance(item, str) for item in data)
        return False

    def ingest(self, data: Union[str, list[str]]) -> None:
        """
        Store each string individually. Raises TypeError on invalid input.
        """
        if not self.validate(data):
            raise TypeError("Improper text data")
        items: list[str] = data if isinstance(data, list) else [data]
        for item in items:
            self._storage.append((self._counter, item))
            self._counter += 1

    def processor_name(self) -> str:
        return "Text Processor"


class LogProcessor(DataProcessor):
    """Handles dict[str, str] and lists thereof.
    Formats entries as 'LEVEL: message'."""

    def validate(self, data: Any) -> bool:
        """Return True for a string-keyed/valued dict
         or a non-empty list of such dicts."""

        def _is_log_dict(d: Any) -> bool:
            return (
                isinstance(d, dict)
                and all(isinstance(k, str) for k in d)
                and all(isinstance(v, str) for v in d.values())
            )

        if _is_log_dict(data):
            return True
        if isinstance(data, list) and len(data) > 0:
            return all(_is_log_dict(item) for item in data)
        return False

    def ingest(
            self, data: Union[dict[str, str], list[dict[str, str]]]) -> None:
        """Format each log entry as 'LEVEL: message' and store it.
        Raises TypeError on invalid input."""
        if not self.validate(data):
            raise TypeError("Improper log data")
        items: list[dict[str, str]] = (
            data if isinstance(data, list) else [data])
        for entry in items:
            level = entry.get("log_level", "UNKNOWN")
            message = entry.get("log_message", "")
            self._storage.append((self._counter, f"{level}: {message}"))
            self._counter += 1

    def processor_name(self) -> str:
        return "Log Processor"


class DataStream:
    """
    Routes incoming data to the first registered processor that accepts it.
    """

    def __init__(self) -> None:
        self._processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        """Add a processor to the routing list."""
        self._processors.append(proc)

    def process_stream(self, stream: list[typing.Any]) -> None:
        """Send each item in the stream to the first compatible processor.
        Prints an error for items no processor can handle."""
        for item in stream:
            routed = False
            for proc in self._processors:
                if proc.validate(item):
                    proc.ingest(item)  # type: ignore[arg-type]
                    routed = True
                    break
            if not routed:
                print("DataStream error - ", end=None)
                print(f"Can't process element in stream: {item}")

    def print_processors_stats(self) -> None:
        """Print total processed and remaining
         items for every registered processor."""
        print("== DataStream statistics ==")
        if not self._processors:
            print("No processor found, no data")
            return
        for proc in self._processors:
            print(
                f"{proc.processor_name()}: total {proc.total_processed()} "
                f"items processed, remaining {proc.remaining()} on processor"
            )


if __name__ == "__main__":
    print("=== Code Nexus - Data Stream ===")
    print()

    print("Initialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()

    print("\nRegistering Numeric Processor")
    num_proc = NumericProcessor()
    stream.register_processor(num_proc)

    batch: list[Any] = [
        "Hello world",
        [3.14, -1, 2.71],
        [
            {"log_level": "WARNING",
             "log_message": "Telnet access! Use ssh instead"},
            {"log_level": "INFO", "log_message": "User wil is connected"},
        ],
        42,
        ["Hi", "five"],
    ]
    print(f"\nSend first batch of data on stream: {batch}")
    stream.process_stream(batch)
    stream.print_processors_stats()

    print("\nRegistering other data processors")
    txt_proc = TextProcessor()
    log_proc = LogProcessor()
    stream.register_processor(txt_proc)
    stream.register_processor(log_proc)

    print("Send the same batch again")
    stream.process_stream(batch)
    stream.print_processors_stats()

    print("\nConsume some elements from the data processors:", end=None)
    print(" Numeric 3, Text 2, Log 1")
    for _ in range(3):
        num_proc.output()
    for _ in range(2):
        txt_proc.output()
    log_proc.output()

    stream.print_processors_stats()
