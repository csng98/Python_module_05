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
        elif isinstance(data, list):
            self._data.extend(str(x) for x in data)


class TextProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            return all(
                isinstance(s, str) for s in data
            )
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Improper text data")

        if isinstance(data, list):
            self._data.extend(data)
        else:
            self._data.append(data)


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
            nivel = data.get("log_level", "UNKNOWN")
            mensaje = data.get("log_message", "")
            self._data.append(f"{nivel}: {mensaje}")
        elif isinstance(data, list):
            for x in data:
                nivel = x.get("log_level", "UNKNOWN")
                mensaje = x.get("log_message", "")
                self._data.append(f"{nivel}: {mensaje}")


class ExportPlugin(Protocol):
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        pass


class ExportCSV:
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        print("CSV Output:")
        valores_limpios = [tupla[1] for tupla in data]
        csv_result = ','.join(valores_limpios)
        print(csv_result)


class ExportJSON:
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        print("JSON Output:")
        valores_json = [f'"item_{k}": "{v}"' for k, v in data]
        valores_unidos = ", ".join(valores_json)
        print("{" + valores_unidos + "}")


class DataStream():

    def __init__(self) -> None:
        self.processor_list: List[DataProcessor] = []
        self.total_save: int = 0

    def register_processor(self, proc: DataProcessor) -> None:
        self.processor_list.append(proc)

    def process_stream(self, stream: List[Any]) -> None:
        if self.processor_list is None or stream is None:
            print("No processor found, no data")
            return
        for data in stream:
            validate = 0
            for processor in self.processor_list:
                if processor.validate(data):
                    processor.ingest(data)
                    if isinstance(data, list):
                        processor._total += len(data)
                    else:
                        processor._total += 1
                    validate = 1
                    break
            if validate == 0:
                print(f"DataStream error - "
                      f"Can't process element in stream: {data}")

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self.processor_list:
            print("No processor found, no data")
            return

        for i in self.processor_list:
            processor_name: str = i.__class__.__name__
            name_with_space = processor_name.replace(
                "Processor", " Processor"
            )
            print(f"{name_with_space}: total {i._total} items processed, "
                  f"remaining {i._total - i._count} on processor")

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


if __name__ == "__main__":
    print("=== Code Nexus - Data Stream ===")
    print()
    print("Initialize Data Stream...")
    data_stream = DataStream()
    data_stream.print_processors_stats()

    print()

    print("Registering Processor")
    n_processor = NumericProcessor()
    data_stream.register_processor(n_processor)
    s_processor = TextProcessor()
    data_stream.register_processor(s_processor)
    d_processor = LogProcessor()
    data_stream.register_processor(d_processor)
    print()

    data_list = [
        'Hello world',
        [3.14, -1, 2.71],
        [
            {'log_level': 'WARNING',
             'log_message': 'Telnet access! Use ssh instead'},
            {'log_level': 'INFO', 'log_message': 'User wil isconnected'}
        ],
        42,
        ['Hi', 'five']
    ]

    print(f"Send first batch of data on stream: {data_list}")
    data_stream.process_stream(data_list)
    data_stream.print_processors_stats()
    print()

    print("Send 3 processed data from each processor to a CSV plugin:")
    pluginCSV = ExportCSV()
    data_stream.output_pipeline(3, pluginCSV)
    print()
    data_stream.print_processors_stats()
    print()
    print("Send the same batch again")
    data_stream.process_stream(data_list)
    data_stream.print_processors_stats()
    print()
    print("Send 5 processed data from each processor to a JSON plugin:")
    json_plugin = ExportJSON()
    data_stream.output_pipeline(5, json_plugin)
    print()
    data_stream.print_processors_stats()
