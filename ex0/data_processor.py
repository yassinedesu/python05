"""
Exercise 0 — Data Processor
Defines the abstract DataProcessor base class and three concrete subclasses:
NumericProcessor, TextProcessor, and LogProcessor.
"""

from abc import ABC, abstractmethod
from typing import Any, Union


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
    """Handles dict[str, str] and lists thereof."""
    """Formats entries as 'LEVEL: message'."""

    def validate(self, data: Any) -> bool:
        """
        Return True for a string-keyed/valued dict
        or a non-empty list of such dicts.
        """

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
        """Format each log entry as 'LEVEL: message' and store it."""
        """Raises TypeError on invalid input."""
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


if __name__ == "__main__":
    print("=== Code Nexus - Data Processor ===")

    print("\nTesting Numeric Processor...")
    num_proc = NumericProcessor()
    print(f" Trying to validate input '42': {num_proc.validate(42)}")
    print(f" Trying to validate input 'Hello': {num_proc.validate('Hello')}")
    print(" Test invalid ingestion of string 'foo' without prior validation:")
    try:
        num_proc.ingest("foo")  # type: ignore[arg-type]
    except TypeError as exc:
        print(f"  Got exception: {exc}")
    data_num = [1, 2, 3, 4, 5]
    print(f" Processing data: {data_num}")
    num_proc.ingest(data_num)
    print(" Extracting 3 values...")
    for _ in range(3):
        rank, value = num_proc.output()
        print(f"  Numeric value {rank}: {value}")

    print("\nTesting Text Processor...")
    txt_proc = TextProcessor()
    print(f" Trying to validate input '42': {txt_proc.validate(42)}")
    data_text = ["Hello", "Nexus", "World"]
    print(f" Processing data: {data_text}")
    txt_proc.ingest(data_text)
    print(" Extracting 1 value...")
    rank, value = txt_proc.output()
    print(f"  Text value {rank}: {value}")

    print("\nTesting Log Processor...")
    log_proc = LogProcessor()
    print(f" Trying to validate input 'Hello': {log_proc.validate('Hello')}")
    data_logs = [
        {"log_level": "NOTICE", "log_message": "Connection to server"},
        {"log_level": "ERROR", "log_message": "Unauthorized access!!"},
    ]
    print(f" Processing data: {data_logs}")
    log_proc.ingest(data_logs)
    print(" Extracting 2 values...")
    for _ in range(2):
        rank, value = log_proc.output()
        print(f"  Log entry {rank}: {value}")
