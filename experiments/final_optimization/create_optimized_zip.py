#!/usr/bin/env python3
"""Create Heavy_Key_Prediction_Final_Optimized_Submission.zip cleanly.

Excludes virtual environments, git metadata, caches, coverage artifacts,
temporary files, and secret/credential files while preserving all source code,
compiled Scala JAR, tests, docs, reports, raw CSVs, and graphs.
"""
from __future__ import annotations

import os
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ZIP_PATH = ROOT / "Heavy_Key_Prediction_Final_Optimized_Submission.zip"

EXCLUDE_DIRS = {
    ".git", ".venv", ".venv-wsl", "venv", "ENV",
    "__pycache__", ".pytest_cache", "htmlcov",
    ".idea", ".vscode", "duckdb_ext", "spark-warehouse",
    "classes", "test-classes", "analysis",
    "generated-sources", "generated-test-sources",
    "maven-archiver", "maven-status", "surefire-reports",
}
EXCLUDE_FILES = {
    ".coverage", ".DS_Store", "Thumbs.db", "desktop.ini", ".env",
}
EXCLUDE_EXTS = {
    ".pyc", ".pyo", ".zip", ".log", ".bak", ".tmp", ".pem", ".key",
}


def main() -> None:
    count = 0
    with zipfile.ZipFile(ZIP_PATH, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for dirpath, dirnames, filenames in os.walk(ROOT):
            dirnames[:] = sorted(d for d in dirnames if d not in EXCLUDE_DIRS)
            for fn in sorted(filenames):
                if fn in EXCLUDE_FILES or fn.startswith(".env."):
                    continue
                p = Path(dirpath) / fn
                if p.suffix.lower() in EXCLUDE_EXTS:
                    continue
                rel = p.relative_to(ROOT).as_posix()
                zf.write(p, rel)
                count += 1

    with zipfile.ZipFile(ZIP_PATH, "r") as zf:
        bad = zf.testzip()
        if bad is not None:
            raise RuntimeError(f"Corrupt ZIP entry: {bad}")
        entries = len(zf.namelist())

    print(f"✓ Created {ZIP_PATH.name}: {entries} entries, {ZIP_PATH.stat().st_size / (1024*1024):.2f} MB (testzip=OK)")


if __name__ == "__main__":
    main()
