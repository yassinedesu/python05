"""
Exercise 2 — Data Pipeline
Completes the pipeline with an export layer. Uses a Protocol to define the
ExportPlugin interface, enabling duck-typed plugins without inheritance.
Includes CSVExportPlugin and JSONExportPlugin.
"""

from abc import ABC, abstractmethod
from typing import Any, Union
import typing


class DataProcessor(ABC):
    """Base class for all data processors.
     Stores items as (rank, string) tuples in FIFO order."""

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
        """Remove and return the oldest stored item as (rank, string).
         Raises IndexError if empty."""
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
        """Return True for a number or a non-empty
         list of numbers (no booleans)."""
        if isinstance(data, (int, float)) and not isinstance(data, bool):
            return True
        if isinstance(data, list) and len(data) > 0:
            return all(
                isinstance(item, (int, float)) and not isinstance(item, bool)
                for item in data
            )
        return False

    def ingest(self, data: Union[int, float, list[Union[int, float]]]) -> None:
        """Store each number as a string entry.
         Raises TypeError on invalid input."""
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
        """Return True for a string-keyed/valued
         dict or a non-empty list of such dicts."""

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


class ExportPlugin(typing.Protocol):
    """Protocol that any export plugin must satisfy —
     no inheritance required (duck typing)."""

    def process_output(self, data: list[tuple[int, str]]) -> None:
        """
        Export a list of (rank, value) tuples in a plugin-specific format.
        """
        ...


class CSVExportPlugin:
    """Exports data as a comma-separated line of values."""

    def process_output(self, data: list[tuple[int, str]]) -> None:
        """Print the string values joined by commas."""
        if not data:
            return
        values = [value for _, value in data]
        print("CSV Output:")
        print(",".join(values))


class JSONExportPlugin:
    """Exports data as a JSON object with item_N keys."""

    def process_output(self, data: list[tuple[int, str]]) -> None:
        """Print items as a JSON object: {"item_N": "value", ...}."""
        if not data:
            return
        pairs = [f'"item_{rank}": "{value}"' for rank, value in data]
        print("JSON Output:")
        print("{" + ", ".join(pairs) + "}")


class DataStream:
    """Routes incoming data to registered processors
     and exports results through plugins."""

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

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        """Consume up to nb items from each processor and
         export them through the plugin. Each processor's
         batch is exported independently — one plugin call per processor.
        """
        for proc in self._processors:
            collected: list[tuple[int, str]] = []
            for _ in range(nb):
                try:
                    collected.append(proc.output())
                except IndexError:
                    break
            if collected:
                plugin.process_output(collected)

    def print_processors_stats(self) -> None:
        """Print total processed and remaining items
         for every registered processor."""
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
    print("=== Code Nexus - Data Pipeline ===")
    print()

    print("Initialize Data Stream...")
    pipeline = DataStream()
    pipeline.print_processors_stats()

    print("\nRegistering Processors")
    num_proc = NumericProcessor()
    txt_proc = TextProcessor()
    log_proc = LogProcessor()
    pipeline.register_processor(num_proc)
    pipeline.register_processor(txt_proc)
    pipeline.register_processor(log_proc)

    batch1: list[Any] = [
        "Hello world",
        [3.14, -1, 2.71],
        [
            {"log_level": "WARNING",
             "log_message": "Telnet access! Use ssh instead"},
            {"log_level": "INFO",
             "log_message": "User wil is connected"},
        ],
        42,
        ["Hi", "five"],
    ]
    print(f"\nSend first batch of data on stream: {batch1}")
    pipeline.process_stream(batch1)
    pipeline.print_processors_stats()

    csv_plugin = CSVExportPlugin()
    print("\nSend 3 processed data from each processor to a CSV plugin:")
    pipeline.output_pipeline(3, csv_plugin)
    pipeline.print_processors_stats()

    batch2: list[Any] = [
        21,
        ["I love AI", "LLMs are wonderful", "Stay healthy"],
        [
            {"log_level": "ERROR",
             "log_message": "500 server crash"},
            {"log_level": "NOTICE",
             "log_message": "Certificate expires in 10 days"},
        ],
        [32, 42, 64, 84, 128, 168],
        "World hello",
    ]
    print(f"\nSend another batch of data: {batch2}")
    pipeline.process_stream(batch2)
    pipeline.print_processors_stats()

    json_plugin = JSONExportPlugin()
    print("\nSend 5 processed data from each processor to a JSON plugin:")
    pipeline.output_pipeline(5, json_plugin)
    pipeline.print_processors_stats()
