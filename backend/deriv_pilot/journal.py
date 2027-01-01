"""SQLite storage dedicated to the Deriv pilot."""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time

from ntp_clock import get_wat_now
from training_policy import MAX_ORDER_STAKE, SESSION_MAX_ORDERS, SESSION_MAX_STAKE

from .broker import PilotError

APPLICATION_ID = 0x57414450
DAILY_TARGET_CENTS = 5000


class Journal:
    def __init__(self, path, *, create=False):
        self.path = Path(path)
        if not path or not self.path.is_absolute():
            raise PilotError("DERIV_PILOT_DB must be an absolute pilot database path.")
        if create:
            # Never initialize, truncate or alter an existing broker database.
            with self.path.open("xb"):
                pass
            with self._connection() as db:
                db.executescript(f"""
                    BEGIN IMMEDIATE;
                    CREATE TABLE controls (id INTEGER PRIMARY KEY CHECK (id = 1), stopped INTEGER NOT NULL
                        CHECK (stopped IN (0,1)));
                    INSERT INTO controls VALUES (1,1);
                    CREATE TABLE control_log (changed_at INTEGER NOT NULL, actor TEXT NOT NULL, stopped INTEGER NOT NULL);
                    CREATE TABLE slots (
                        mode TEXT NOT NULL, entry INTEGER NOT NULL, status TEXT NOT NULL,
                        note TEXT NOT NULL, symbol TEXT, direction TEXT, expiry INTEGER,
                        PRIMARY KEY (mode, entry)
                    );
                    CREATE TABLE orders (
                        entry INTEGER PRIMARY KEY, session INTEGER NOT NULL, day TEXT NOT NULL,
                        symbol TEXT NOT NULL, direction TEXT NOT NULL, expiry INTEGER NOT NULL
                            CHECK (expiry IN (60,120)),
                        stake INTEGER NOT NULL CHECK (stake BETWEEN 1 AND 1000),
                        status TEXT NOT NULL, contract INTEGER UNIQUE, profit INTEGER
                    );
                    PRAGMA application_id = {APPLICATION_ID};
                    COMMIT;
                """)
        with self.read() as db:
            self.stopped(db)

    @contextmanager
    def _connection(self, *, read_only=False):
        mode = "ro" if read_only else "rw"
        db = sqlite3.connect(f"{self.path.as_uri()}?mode={mode}", uri=True, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            db.close()

    def _verify(self, db):
        if db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID:
            raise PilotError("Database is not an initialized Deriv pilot journal.")

    @contextmanager
    def read(self):
        with self._connection(read_only=True) as db:
            self._verify(db)
            yield db

    @contextmanager
    def write(self):
        with self._connection() as db:
            db.execute("BEGIN IMMEDIATE")
            self._verify(db)
            yield db

    @staticmethod
    def stopped(db):
        row = db.execute("SELECT stopped FROM controls WHERE id = 1").fetchone()
        if row is None or row[0] not in (0, 1):
            raise PilotError("Persistent emergency stop could not be verified.")
        return bool(row[0])

    def set_stop(self, stopped, actor):
        with self.write() as db:
            previous = self.stopped(db)
            if previous != stopped:
                db.execute("UPDATE controls SET stopped=? WHERE id=1", (int(stopped),))
                db.execute("INSERT INTO control_log VALUES (?,?,?)", (int(time.time()), actor, int(stopped)))

    def claim_slot(self, mode, entry):
        with self.write() as db:
            return db.execute("""INSERT OR IGNORE INTO slots(mode,entry,status,note)
                                 VALUES (?,?,'PROCESSING','Scan started.')""", (mode, entry)).rowcount == 1

    def finish_slot(self, mode, entry, status, note, selection=None, expiry=None):
        with self.write() as db:
            symbol, side = (selection.symbol, selection.direction) if selection else (None, None)
            db.execute("""UPDATE slots SET status=?, note=?, symbol=?, direction=?, expiry=?
                          WHERE mode=? AND entry=?""", (status, note, symbol, side, expiry, mode, entry))

    def reserve(self, entry, session, selection, expiry, stake):
        day = get_wat_now(entry).date().isoformat()
        with self.write() as db:
            if self.stopped(db):
                raise PilotError("Emergency stop is active.")
            if db.execute("SELECT 1 FROM orders WHERE status IN ('PENDING','UNKNOWN','OPEN') LIMIT 1").fetchone():
                raise PilotError("An unresolved or open demo contract blocks new orders.")
            count, used = db.execute("""SELECT COUNT(*),COALESCE(SUM(stake),0) FROM orders
                                       WHERE session=? AND status<>'SKIPPED'""", (session,)).fetchone()
            if (not 0 < stake <= round(100 * MAX_ORDER_STAKE) or count >= SESSION_MAX_ORDERS
                    or used + stake > round(100 * SESSION_MAX_STAKE)):
                raise PilotError("Deriv pilot stake or session limit reached.")
            daily_profit = db.execute("""SELECT COALESCE(SUM(profit),0) FROM orders
                                         WHERE day=? AND status='SETTLED'""", (day,)).fetchone()[0]
            if daily_profit >= DAILY_TARGET_CENTS:
                raise PilotError("The Deriv pilot daily profit target has been reached.")
            cursor = db.execute("""INSERT OR IGNORE INTO orders(entry,session,day,symbol,direction,expiry,stake,status)
                                 VALUES (?,?,?,?,?,?,?,'PENDING')""",
                                (entry, session, day, selection.symbol, selection.direction, expiry, stake))
            if cursor.rowcount != 1:
                raise PilotError("The scheduled entry already has an order record.")

    def open_order(self):
        with self.read() as db:
            return db.execute("SELECT * FROM orders WHERE status='OPEN' LIMIT 1").fetchone()

    def settle(self, contract, profit):
        with self.write() as db:
            db.execute("UPDATE orders SET status='SETTLED',profit=? WHERE contract=? AND status='OPEN'",
                       (profit, contract))

    @contextmanager
    def runner_lock(self):
        """Fence workers sharing this pilot journal across Windows and Linux."""
        path = self.path.resolve().with_suffix(".worker.lock")
        with path.open("a+b") as handle:
            if handle.tell() == 0:
                handle.write(b"\x00")
                handle.flush()
            handle.seek(0)
            try:
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise PilotError("Another worker is using this Deriv journal.") from None
            with self.write() as db:
                db.execute("""UPDATE slots SET status='INTERRUPTED',note='Previous worker exited mid-slot.'
                              WHERE status='PROCESSING'""")
                db.execute("UPDATE orders SET status='UNKNOWN' WHERE status='PENDING'")
            yield

    def summary(self):
        with self.read() as db:
            counts = dict(db.execute("SELECT status,COUNT(*) FROM orders GROUP BY status"))
            net = db.execute("SELECT COALESCE(SUM(profit),0) FROM orders WHERE status='SETTLED'").fetchone()[0]
            latest = db.execute("SELECT * FROM slots ORDER BY entry DESC,rowid DESC LIMIT 1").fetchone()
            return {"emergency_stopped": self.stopped(db), "orders": counts,
                    "settled_net_cents": net, "latest_slot": dict(latest) if latest else None}
