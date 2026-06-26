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


if __name__ == "__main__":
    print("=== Code Nexus - Data Processor ===\n")

    # ----------------------------------------------------
    print("Testing Numeric Processor...")
    n_processor = NumericProcessor()
    print(f"Trying to validate input '42': {n_processor.validate(42)}")
    print(f"Trying to validate input 'Hello': {n_processor.validate('Hello')}")

    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        n_processor.ingest('foo')
    except ValueError as e:
        print(f"Got exception: {e}")

    l_num: List[Any] = [1, 2, 3, 4, 5]
    print(f"Processing data: {l_num}")
    n_processor.ingest(l_num)

    print("Extracting 3 values...")
    for i in range(3):
        key, value = n_processor.output()
        print(f"Numeric value {key}: {value}")
    print()

    # ----------------------------------------------------
    print("Testing Text Processor...")
    s_processor = TextProcessor()
    print(f"Trying to validate input '42': {s_processor.validate(42)}")

    s_list = ['Hello', 'Nexus', 'World']
    print(f"Processing data: {s_list}")
    s_processor.ingest(s_list)

    print("Extracting 1 value...")
    key, value = s_processor.output()
    print(f"Text value {key}: {value}")
    print()

    # ----------------------------------------------------
    print("Testing Log Processor...")
    d_processor = LogProcessor()
    print(f"Trying to validate input 'Hello': {d_processor.validate('Hello')}")

    d_list = [
        {'log_level': 'NOTICE', 'log_message': 'Connection to server'},
        {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}
    ]
    print(f"Processing data: {d_list}")
    d_processor.ingest(d_list)

    print("Extracting 2 values...")
    for i in range(2):
        key, value = d_processor.output()
        print(f"Log entry {key}: {value}")
