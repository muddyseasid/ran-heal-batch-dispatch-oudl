"""Public facade for incremental UTF-8 stitching and offset accounting."""

from .contracts import StitcherStats, Utf8Fault, Utf8FaultKind, Utf8TextSpan
from .service import Utf8StreamStitcher

__all__ = [
    "StitcherStats",
    "Utf8Fault",
    "Utf8FaultKind",
    "Utf8StreamStitcher",
    "Utf8TextSpan",
]
