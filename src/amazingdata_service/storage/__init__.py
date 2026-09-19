"""Durable local storage adapters for normalized market data."""

from amazingdata_service.storage.parquet import ParquetKlineStore, StorageWriteError, WriteResult

__all__ = ["ParquetKlineStore", "StorageWriteError", "WriteResult"]
