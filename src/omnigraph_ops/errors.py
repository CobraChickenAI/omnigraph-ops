"""Typed exit codes and structured exceptions for omnigraph-ops."""

from __future__ import annotations

EXIT_OK = 0
EXIT_PREFLIGHT = 2
EXIT_MANIFEST = 3
EXIT_VERIFY = 4
EXIT_LOAD = 5


class OmniOpsError(RuntimeError):
    """Fail-closed operational error carrying a typed process exit code."""

    def __init__(self, detail: str, exit_code: int = EXIT_PREFLIGHT) -> None:
        super().__init__(detail)
        self.detail = detail
        self.exit_code = exit_code
