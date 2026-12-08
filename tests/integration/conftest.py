"""Integration-test path setup: make ``src/`` importable.

Unit tests get this from ``tests/unit/conftest.py``; integration tests run
from the same repo root and need the same path entry.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
