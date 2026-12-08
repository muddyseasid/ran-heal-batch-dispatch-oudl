"""Public facade for multi-base-station stream multiplexing and bounded buffering."""

from .contracts import (
    BufferQuotaExceededError,
    CellStreamStatus,
    MuxConfig,
    MuxError,
    MuxIngestReceipt,
    MuxSessionInfo,
    MuxSnapshot,
    SessionAlreadyOpenError,
    SessionNotRegisteredError,
)
from .service import BoundedByteQueue, CellStreamMux

__all__ = [
    "BoundedByteQueue",
    "BufferQuotaExceededError",
    "CellStreamMux",
    "CellStreamStatus",
    "MuxConfig",
    "MuxError",
    "MuxIngestReceipt",
    "MuxSessionInfo",
    "MuxSnapshot",
    "SessionAlreadyOpenError",
    "SessionNotRegisteredError",
]
