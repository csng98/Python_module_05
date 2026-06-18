from abc import ABC, abstractmethod
import typing


class DataProcessor(ABC):
    @abstractmethod
    def validate(self, data: Any) -> bool:   
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        pass


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        return True


    def ingest(self):
        return None
        # Accepts int, float, and lists of both types (including mixed-type lists)
        # Converts int to string
        # Converts float to string
        # Converts list to string


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        return True
    def ingest(self):
        return None
    # Accepts strings and lists of strings


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        return True
    
    def ingest(self):
        return None
        # Accets dictionaries of string key-value pairs, and lists of that type
        # Convetrs data into strings


if __name__ == "__main__":

