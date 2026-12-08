"""Public facade for malformed frame quarantine, injection guards, and resync."""

from .contracts import InjectionFinding, ResyncResult, VaultFaultCode, VaultRecord
from .service import CorruptScriptVault

__all__ = [
    "CorruptScriptVault",
    "InjectionFinding",
    "ResyncResult",
    "VaultFaultCode",
    "VaultRecord",
]
