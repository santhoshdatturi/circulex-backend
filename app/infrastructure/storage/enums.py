from enum import StrEnum


class StorageScope(StrEnum):
    CIRCULAR = "circulars"
    REPORT = "reports"
    USER = "users"
