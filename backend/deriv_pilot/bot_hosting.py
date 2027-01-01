"""Launch the Deriv pilot from a private Bot-Hosting Python deployment."""

import hashlib
import json
import os
from pathlib import Path
import sys
import time

from . import __main__ as pilot
from .broker import PilotError
from .journal import Journal

REQUIRED = ("DERIV_APP_ID", "DERIV_DEMO_ACCOUNT_ID", "DERIV_PILOT_PAT")


def load_private_settings(root):
    if all(os.environ.get(key) for key in REQUIRED):
        return True
    path = root / "deriv-private-settings.json"
    if not path.exists():
        return False
    if path.is_symlink() or not path.is_file():
        raise PilotError("The Deriv settings path must be a private regular file.")
    path.chmod(0o600)
    values = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(values, dict) or set(values) != set(REQUIRED):
        raise PilotError("Invalid private Deriv settings.")
    if any(not isinstance(value, str) or not value for value in values.values()):
        raise PilotError("Incomplete private Deriv settings.")
    os.environ.update(values)
    return True


def serve(root):
    os.umask(0o077)
    data = root / "deriv-pilot-data"
    data.mkdir(mode=0o700, exist_ok=True)
    mode = os.environ.get("DERIV_HOST_MODE", "verify")
    if mode not in ("verify", "run"):
        raise PilotError("Unsupported Deriv hosting mode.")
    if mode == "verify":
        print("Deriv hosted verification mode. Execution stopped.", flush=True)
        while not load_private_settings(root):
            time.sleep(3)
        journal_path = data / "verification.sqlite3"
        journal = Journal(journal_path, create=not journal_path.exists())
        check = pilot.observation_preflight(journal, *pilot.pilot_settings())
        print("Hosted Deriv verification passed " + json.dumps(check), flush=True)
        while True:
            time.sleep(60)
    if not load_private_settings(root):
        raise PilotError("Private Deriv credentials are missing.")
    if os.environ.get("DERIV_PILOT_EXECUTE") != "1":
        raise PilotError("The hosted Deriv execution flag is disabled.")
    journal_path = data / "deriv-demo.sqlite3"
    journal = Journal(journal_path)
    with journal_path.open("rb") as handle:
        digest = hashlib.file_digest(handle, "sha256").hexdigest()
    print("Hosted Deriv journal SHA256 " + digest, flush=True)
    print("Hosted Deriv journal " + json.dumps(journal.summary()), flush=True)
    os.environ["DERIV_PILOT_DB"] = str(journal_path)
    sys.argv = [sys.argv[0], "run"]
    return pilot.main(dashboard_config=root / "deriv-dashboard-settings.json")


def main():
    try:
        return serve(Path.cwd())
    except KeyboardInterrupt:
        return 0
    except Exception as exc:
        message = str(exc) if isinstance(exc, PilotError) else f"Deriv hosting failed ({type(exc).__name__})."
        print(message, file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
