"""QCF-014: bare pytest must not collect the archived provider smoke test."""

import subprocess
import sys
from pathlib import Path


def test_t13_bare_pytest_collects_tests_only():
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider"],
        cwd=root, capture_output=True, text=True, check=True,
    )
    assert "tests/" in result.stdout
    assert "archive/" not in result.stdout
