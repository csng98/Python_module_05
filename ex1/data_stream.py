from abc import ABC, abstractmethod
from typing import Any, List, Tuple


class DataProcessor(ABC):

    def __init__(self) -> None:
        """Initialize the processor's internal storage and counters."""
        self._data: List[str] = []
        self._count: int = 0
        self._total: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """Return True when the provided data
        matches the processor's format."""
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        """Store valid input data for later output."""
        pass

    def output(self) -> Tuple[int, str]:
        """Return the next queued item together with its sequence key."""
        if not self._data:
            raise Exception("No data available")
        value = self._data.pop(0)
        key = self._count
        self._count += 1
        return (key, value)

    @property
    def total(self) -> int:
        """Return the total number of items accepted by the processor."""
        return self._total

    @property
    def remaining(self) -> int:
        """Return the number of items still waiting to be output."""
        return self._total - self._count


class NumericProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        """Check whether the input contains numeric values."""
        if isinstance(data, (int, float)) and not isinstance(data, bool):
            return True
        if isinstance(data, list):
            return all(
                isinstance(x, (int, float)) and not isinstance(x, bool)
                for x in data
            )
        return False

    def ingest(self, data: Any) -> None:
        """Store numeric data after validating the input."""
        if not self.validate(data):
            raise ValueError("Improper numeric data")

        if isinstance(data, (int, float)):
            self._data.append(str(data))
            self._total += 1
        elif isinstance(data, list):
            self._data.extend(str(x) for x in data)
            self._total += len(data)


class TextProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        """Check whether the input contains text values."""
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            return all(isinstance(s, str) for s in data)
        return False

    def ingest(self, data: Any) -> None:
        """Store text data after validating the input."""
        if not self.validate(data):
            raise ValueError("Improper text data")

        if isinstance(data, list):
            self._data.extend(data)
            self._total += len(data)
        else:
            self._data.append(data)
            self._total += 1


class LogProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        """Check whether the input contains log dictionaries."""
        if isinstance(data, dict):
            return all(isinstance(k, str) and isinstance(v, str)
                       for k, v in data.items())
        if isinstance(data, list):
            return all(
                isinstance(x, dict) and
                all(isinstance(k, str) and isinstance(v, str)
                    for k, v in x.items()) for x in data
            )
        return False

    def ingest(self, data: Any) -> None:
        """Store log entries after validating the input."""
        if not self.validate(data):
            raise ValueError("Improper log data")

        if isinstance(data, dict):
            elements = [data]
        else:
            elements = data

        for item in elements:
            level = item.get("log_level", "UNKNOWN")
            message = item.get("log_message", "")
            self._data.append(f"{level}: {message}")
            self._total += 1


class DataStream:

    def __init__(self) -> None:
        """Initialize an empty stream with no registered processors."""
        self.processor_list: List[DataProcessor] = []

    def get_processor_list(self) -> List[DataProcessor]:
        """Return the list of processors registered for this stream."""
        return self.processor_list

    def register_processor(self, proc: DataProcessor) -> None:
        """Register a processor so that it can receive stream items."""
        self.processor_list.append(proc)

    def process_stream(self, stream: List[Any]) -> None:
        """Route each item to the first compatible processor in the list."""
        for data in stream:
            handled = False
            for processor in self.processor_list:
                if processor.validate(data):
                    processor.ingest(data)
                    handled = True
                    break
            if not handled:
                print(f"DataStream error- Can't "
                      f"process element in stream: {data}")

    def print_processors_stats(self) -> None:
        """Print a summary of each processor's current processing state."""
        print("== DataStream statistics ==")
        if not self.processor_list:
            print("No processor found, no data")
            return

        for proc in self.processor_list:
            processor_name: str = proc.__class__.__name__
            name_with_space = processor_name.replace(
                "Processor", " Processor"
            )
            print(f"{name_with_space}: total {proc.total} items processed, "
                  f"remaining {proc.remaining} on processor")


if __name__ == "__main__":
    print("=== Code Nexus - Data Stream ===\n")
    print("Initialize Data Stream...")
    data_stream = DataStream()
    data_stream.print_processors_stats()
    print()

    print("Registering Numeric Processor")
    n_processor = NumericProcessor()
    data_stream.register_processor(n_processor)
    print()

    data_list = [
        'Hello world',
        [3.14, -1, 2.71],
        [
            {'log_level': 'WARNING',
             'log_message': 'Telnet access! Use ssh instead'},
            {'log_level': 'INFO', 'log_message': 'User wil is connected'}
        ],
        42,
        ['Hi', 'five']
    ]

    print(f"Send first batch of data on stream: {data_list}")
    data_stream.process_stream(data_list)
    data_stream.print_processors_stats()
    print()

    print("Registering other data processors")
    s_processor = TextProcessor()
    data_stream.register_processor(s_processor)
    d_processor = LogProcessor()
    data_stream.register_processor(d_processor)
    print()

    print("Send the same batch again")
    data_stream.process_stream(data_list)
    data_stream.print_processors_stats()
    print()

    print("Consume some elements from the data "
          "processors: Numeric 3, Text 2, Log 1")
    for _ in range(3):
        n_processor.output()
    for _ in range(2):
        s_processor.output()
    for _ in range(1):
        d_processor.output()

    data_stream.print_processors_stats()
