#!/bin/sh
set -eu
umask 077

cd "$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
if [ "$#" -eq 0 ]; then set -- preflight; fi
case "$1" in
    init|status|preflight|observe|arm|stop|run) ;;
    *) echo "Unknown Deriv pilot mode." >&2; exit 2 ;;
esac

export DERIV_PILOT_DB="${DERIV_PILOT_DB:-/home/container/deriv-pilot-data/deriv-demo.sqlite3}"
export DERIV_PILOT_STAKE_USD="${DERIV_PILOT_STAKE_USD:-1.00}"
export DERIV_PILOT_EXPIRY_SECONDS="${DERIV_PILOT_EXPIRY_SECONDS:-60}"
export DERIV_PILOT_EXECUTE="${DERIV_PILOT_EXECUTE:-0}"
mkdir -p "$(dirname -- "$DERIV_PILOT_DB")"

runtime="$PWD/.runtime"
export PYTHONPATH="$runtime"
if ! python -c 'import httpx, ntplib, websockets.sync.client' >/dev/null 2>&1; then
    python -m pip install --quiet --no-cache-dir --target "$runtime" -r requirements.txt
fi
exec python -u -m deriv_pilot "$@"
