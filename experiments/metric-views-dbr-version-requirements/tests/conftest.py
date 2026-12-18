"""Pytest configuration adding experiment scripts/ to sys.path."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT / "scripts"
SPARK_DIR = SCRIPTS_DIR / "spark"

for p in (str(SCRIPTS_DIR), str(SPARK_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)
