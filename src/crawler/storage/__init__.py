from crawler.storage.base import DataStorage, STANDARD_FIELDS, normalize_record
from crawler.storage.csv_storage import CSVStorage
from crawler.storage.json_storage import JSONStorage
from crawler.storage.sqlite_storage import SQLiteStorage

__all__ = [
    "DataStorage",
    "JSONStorage",
    "CSVStorage",
    "SQLiteStorage",
    "STANDARD_FIELDS",
    "normalize_record",
]
