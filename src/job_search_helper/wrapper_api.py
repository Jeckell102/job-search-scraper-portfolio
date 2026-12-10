"""Stable public HTML and normalized inventory boundary for independent wrappers.

The caller owns transport, source scope and authorization.  A wrapper receives
only a source-bound context; it does not open a browser or network session.
"""
from dataclasses import dataclass, field
from typing import Callable


class WrapperFetchError(Exception):
    """The shared public reader could not return usable HTML."""

    def __init__(self, status: str, reason: str):
        super().__init__(reason)
        self.status = status
        self.reason = reason


@dataclass(frozen=True)
class WrapperContext:
    company_id: str
    company: str
    source: str
    ats: str
    _read_html: Callable[[str], str] = field(repr=False)

    def get(self, url: str) -> str:
        return self._read_html(url)


@dataclass(frozen=True)
class WrapperResult:
    status: str
    jobs: list[dict] = field(default_factory=list)
    reason: str = ""
    verified_zero: str | None = None
