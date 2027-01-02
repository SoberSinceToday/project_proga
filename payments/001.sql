-- Persist the purchase snapshot and reserve one external creation attempt.
CREATE TABLE IF NOT EXISTS payment_orders (
    id TEXT PRIMARY KEY, business TEXT NOT NULL, project TEXT NOT NULL,
    buyer TEXT NOT NULL, sku TEXT NOT NULL, request_key TEXT NOT NULL,
    shop TEXT NOT NULL, connection TEXT NOT NULL, amount TEXT NOT NULL,
    currency TEXT NOT NULL, terms TEXT NOT NULL, operation TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL, status TEXT NOT NULL, reason TEXT,
    payment_id TEXT, payment_url TEXT, call_id TEXT, trace_id TEXT,
    UNIQUE (business, project, buyer, request_key), UNIQUE (shop, payment_id)
);
CREATE INDEX IF NOT EXISTS payment_orders_scope ON payment_orders(business, project);
CREATE TABLE IF NOT EXISTS payment_certificates (
    order_id TEXT PRIMARY KEY REFERENCES payment_orders(id), code TEXT NOT NULL UNIQUE
);
-- Publication log for operations. Contains correlation IDs and outcomes only.
CREATE TABLE IF NOT EXISTS payment_events (
    sequence INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
    published_at TEXT, business TEXT NOT NULL, project TEXT NOT NULL,
    order_id TEXT NOT NULL REFERENCES payment_orders(id), operation TEXT NOT NULL,
    call_id TEXT NOT NULL, trace_id TEXT NOT NULL, status TEXT NOT NULL,
    reason TEXT, recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS payment_events_pending ON payment_events(sequence) WHERE published_at IS NULL;
-- Preserve capability evidence separately from order and payment data.
CREATE TABLE IF NOT EXISTS payment_checks (
    id TEXT PRIMARY KEY, business TEXT NOT NULL, project TEXT NOT NULL,
    evidence TEXT NOT NULL
);
