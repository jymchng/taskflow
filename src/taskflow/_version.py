"""Package version, kept dependency-free so importers stay cheap.

``taskflow.__init__`` re-exports :data:`__version__` and the CLI imports it
from here directly, so printing the version never loads the public API.
Keep this in sync with ``pyproject.toml``.
"""

from __future__ import annotations

__version__ = "0.4.0"

__all__ = ["__version__"]
