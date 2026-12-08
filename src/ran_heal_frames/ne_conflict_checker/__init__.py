"""Public facade for cross-NE handover mutex and topology whitelist validation."""

from .contracts import (
    ConflictCheckConfig,
    ConflictCode,
    ConflictFinding,
    ConflictVerdict,
)
from .service import NeConflictChecker

__all__ = [
    "ConflictCheckConfig",
    "ConflictCode",
    "ConflictFinding",
    "ConflictVerdict",
    "NeConflictChecker",
]
