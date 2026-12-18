"""Create and validate a private, non-overwriting SQLite online backup."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import os
from pathlib import Path
import sqlite3


def create_backup(source: Path, destination: Path) -> None:
    if not source.is_absolute() or not destination.is_absolute():
        raise ValueError("Use absolute paths for the source and backup destination.")
    if not source.is_file() or source.resolve() == destination.resolve():
        raise ValueError("The source must be an existing database separate from the destination.")
    fd = os.open(destination, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    try:
        with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as current:
            with closing(sqlite3.connect(destination)) as backup:
                current.backup(backup)
                integrity = backup.execute("PRAGMA integrity_check").fetchall()
                if integrity != [("ok",)]:
                    raise RuntimeError("The backup failed SQLite integrity validation.")
    except BaseException:
        destination.unlink(missing_ok=True)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path, nargs="?")
    parser.add_argument("--directory", type=Path, help="Write a new timestamped backup in this directory.")
    args = parser.parse_args()
    if (args.destination is None) == (args.directory is None):
        parser.error("Supply a destination file or --directory.")
    destination = args.destination or (
        args.directory / datetime.now(timezone.utc).strftime("own-%Y%m%dT%H%M%S%fZ.sqlite3")
    )
    create_backup(args.source, destination)
    print("SQLite backup created and integrity verified.")
