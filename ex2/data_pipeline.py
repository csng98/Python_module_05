from abc import ABC, abstractmethod
from typing import Any, List, Protocol, Tuple


class DataProcessor(ABC):

    def __init__(self) -> None:
        self._data: List[str] = []
        self._count: int = 0
        self._total: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> Tuple[int, str]:
        if not self._data:
            raise Exception("No data available")
        value = self._data.pop(0)
        key = self._count
        self._count += 1
        return (key, value)

    @property
    def total(self) -> int:
        return self._total

    @property
    def remaining(self) -> int:
        return self._total - self._count


class NumericProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        if isinstance(data, (int, float)) and not isinstance(data, bool):
            return True
        if isinstance(data, list):
            return all(
                isinstance(x, (int, float)) and not isinstance(x, bool)
                for x in data
            )
        return False

    def ingest(self, data: Any) -> None:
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
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            return all(isinstance(s, str) for s in data)
        return False

    def ingest(self, data: Any) -> None:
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


class ExportPlugin(Protocol):
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        pass


class ExportCSV:
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        print("CSV Output:")
        csv_result = ",".join(tupla[1] for tupla in data)
        print(csv_result)


class ExportJSON:
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        print("JSON Output:")
        json_items = [f'"item_{k}": "{v}"' for k, v in data]
        print("{" + ", ".join(json_items) + "}")


class DataStream:

    def __init__(self) -> None:
        self.processor_list: List[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processor_list.append(proc)

    def process_stream(self, stream: List[Any]) -> None:
        for data in stream:
            handled = False
            for processor in self.processor_list:
                if processor.validate(data):
                    processor.ingest(data)
                    handled = True
                    break
            if not handled:
                print(f"DataStream error- Can't process element in stream: {data}")

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self.processor_list:
            print("No processor found, no data")
            return

        for proc in self.processor_list:
            raw_name = proc.__class__.__name__
            formatted_name = raw_name.replace("Processor", " Processor")
            print(
                f"{formatted_name}: total {proc.total} items processed, "
                f"remaining {proc.remaining} on processor"
            )

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        if nb <= 0:
            return
        for proc in self.processor_list:
            output_list = []
            for _ in range(nb):
                try:
                    output_list.append(proc.output())
                except Exception:
                    break
            if output_list:
                plugin.process_output(output_list)
