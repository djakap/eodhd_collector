"""Keep the Docker build exclusions available in a fresh checkout."""

from fnmatch import fnmatch
from pathlib import Path
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[1]


def test_t1_dockerignore_exists_and_is_tracked():
    if not (ROOT / ".git").exists():
        pytest.skip("Checking Git tracking requires a Git checkout")

    assert (ROOT / ".dockerignore").is_file()
    subprocess.run(
        ["git", "ls-files", "--error-unmatch", ".dockerignore"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )


def test_t2_gitignore_does_not_list_dockerignore():
    lines = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert ".dockerignore" not in lines


def test_t3_dockerignore_excludes_dotenv():
    lines = (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
    excluded = False
    for line in lines:
        pattern = line.strip()
        if not pattern or pattern.startswith("#"):
            continue
        negated = pattern.startswith("!")
        pattern = pattern.removeprefix("!")
        if fnmatch(".env", pattern) or ".env".startswith(pattern.rstrip("/") + "/"):
            excluded = not negated

    assert excluded, ".dockerignore must exclude .env from the build context"
