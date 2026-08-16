"""
Clickstream Streaming Sub-package
"""
from .spark_consumer import process_clickstream_stream, main

__all__ = ["process_clickstream_stream", "main"]
