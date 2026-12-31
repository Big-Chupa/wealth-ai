-- schema of own.db (structure only, no records)
CREATE TABLE conf(day TEXT, hm TEXT, pair TEXT, direction TEXT, votes TEXT, taken INTEGER);

CREATE TABLE follow(id INTEGER PRIMARY KEY, day TEXT, signal TEXT, level INTEGER, pair TEXT,
    direction TEXT, expiry INTEGER, stake REAL, position_id TEXT, placed TEXT, open_price REAL, close_price REAL,
    result TEXT, profit REAL);

CREATE TABLE fwd(day TEXT, signal TEXT, n INTEGER, first REAL, lostall REAL, ev REAL, PRIMARY KEY(day, signal));

CREATE TABLE gen(day TEXT, hm TEXT, pair TEXT, direction TEXT, score INTEGER, move_atr REAL, PRIMARY KEY(day, hm));

CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT);

CREATE TABLE verdict(day TEXT, signal TEXT, verdict TEXT, score INTEGER, checks TEXT, PRIMARY KEY(day, signal));

CREATE TABLE why(id INTEGER PRIMARY KEY, day TEXT, signal TEXT, net REAL, tags TEXT, text TEXT);

CREATE TABLE signals(
    signal_id TEXT PRIMARY KEY,
    day TEXT NOT NULL,
    slot_ts INTEGER NOT NULL,
    created_ts INTEGER NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE TABLE demo_test_runs(
    signal_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    requested_ts INTEGER NOT NULL,
    completed_ts INTEGER,
    error TEXT
);

CREATE TABLE demo_test_orders(
    signal_id TEXT NOT NULL,
    level INTEGER NOT NULL,
    day TEXT NOT NULL,
    stake REAL NOT NULL,
    status TEXT NOT NULL,
    position_id TEXT UNIQUE,
    result TEXT,
    profit REAL,
    error TEXT,
    created_ts INTEGER NOT NULL,
    updated_ts INTEGER NOT NULL,
    PRIMARY KEY(signal_id, level)
);

CREATE INDEX IF NOT EXISTS demo_test_orders_day_idx ON demo_test_orders(day);

CREATE TABLE training_sessions(
    session_key TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    start_ts INTEGER NOT NULL,
    end_ts INTEGER NOT NULL
);

CREATE TABLE training_session_runs(
    signal_id TEXT PRIMARY KEY,
    session_key TEXT NOT NULL REFERENCES training_sessions(session_key)
);

CREATE INDEX IF NOT EXISTS training_session_runs_key_idx ON training_session_runs(session_key);

CREATE TABLE training_slot_outcomes(
    slot_ts INTEGER PRIMARY KEY,
    entry_ts INTEGER NOT NULL,
    session_key TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PROCESSING','COMPLETED','SKIPPED','BLOCKED','FAILED')),
    reason_code TEXT NOT NULL,
    reason TEXT NOT NULL,
    signal_id TEXT,
    started_ts INTEGER NOT NULL,
    completed_ts INTEGER
);

CREATE TABLE emergency_stop_state(
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    stopped INTEGER NOT NULL CHECK (stopped IN (0, 1)),
    changed_ts INTEGER NOT NULL,
    changed_by TEXT NOT NULL
);

CREATE TABLE training_scan_metrics(
    slot_ts INTEGER PRIMARY KEY,
    detected INTEGER NOT NULL,
    qualified INTEGER NOT NULL,
    rejection_counts TEXT NOT NULL
);

CREATE TABLE emergency_stop_audit(
    id INTEGER PRIMARY KEY,
    stopped INTEGER NOT NULL CHECK (stopped IN (0, 1)),
    changed_ts INTEGER NOT NULL,
    changed_by TEXT NOT NULL
);

-- Older deployments have no durable record of their previous in-memory stop.
INSERT INTO emergency_stop_audit (stopped, changed_ts, changed_by)
SELECT 1, CAST(strftime('%s', 'now') AS INTEGER), 'schema-initialization'
WHERE NOT EXISTS (SELECT 1 FROM emergency_stop_state WHERE singleton = 1);

INSERT OR IGNORE INTO emergency_stop_state (singleton, stopped, changed_ts, changed_by)
VALUES (1, 1, CAST(strftime('%s', 'now') AS INTEGER), 'schema-initialization');

CREATE TABLE telegram_deliveries(
    report_key TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    message_id INTEGER,
    error TEXT,
    updated_ts INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS signal_only_sessions (
    session_key TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    start_ts INTEGER NOT NULL,
    end_ts INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS signal_only_slots (
    slot_ts INTEGER PRIMARY KEY,
    session_key TEXT NOT NULL REFERENCES signal_only_sessions(session_key),
    started_ts INTEGER NOT NULL,
    completed_ts INTEGER,
    status TEXT NOT NULL CHECK (status IN ('PROCESSING', 'COMPLETED', 'SKIPPED', 'BLOCKED', 'FAILED')),
    reason TEXT NOT NULL,
    signal_id TEXT REFERENCES signals(signal_id)
);

CREATE INDEX IF NOT EXISTS signal_only_slots_session ON signal_only_slots(session_key, status);

CREATE TABLE IF NOT EXISTS daily_profit_stops (
    day TEXT PRIMARY KEY,
    reached_ts INTEGER NOT NULL,
    profit REAL NOT NULL,
    target REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS operator_control_audit (
    id INTEGER PRIMARY KEY,
    changed_ts INTEGER NOT NULL,
    actor TEXT NOT NULL,
    setting TEXT NOT NULL,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ema_scan_checks(
    id INTEGER PRIMARY KEY,
    slot_ts INTEGER NOT NULL,
    pair TEXT NOT NULL,
    direction TEXT NOT NULL,
    checked_ts INTEGER NOT NULL,
    details TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS demo_orders_settlement_idx ON demo_test_orders(status, updated_ts);

CREATE TABLE IF NOT EXISTS order_settlement_clock (
    position_id TEXT PRIMARY KEY,
    broker_settled_ts INTEGER NOT NULL
);
