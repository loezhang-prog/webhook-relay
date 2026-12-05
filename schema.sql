CREATE TABLE events (
    id text PRIMARY KEY,
    kind text NOT NULL,
    data jsonb NOT NULL CONSTRAINT events_data_size CHECK (octet_length(data::text) <= 65536)
);

CREATE TABLE deliveries (
    event_id text PRIMARY KEY REFERENCES events (id),
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'sending', 'delivered', 'failed')),
    attempts integer NOT NULL DEFAULT 0,
    ready_at timestamptz NOT NULL DEFAULT now(),
    last_error text
);

CREATE INDEX deliveries_ready ON deliveries (ready_at, event_id)
    WHERE status IN ('pending', 'sending');

-- The demo receiver commits its side effect in its own transaction.
CREATE TABLE demo_receipts (
    event_id text PRIMARY KEY,
    requests integer NOT NULL
);
