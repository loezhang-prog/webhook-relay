ALTER TABLE deliveries
    ADD COLUMN subscriber text NOT NULL DEFAULT 'default',
    ADD COLUMN round integer NOT NULL DEFAULT 1,
    DROP CONSTRAINT deliveries_pkey,
    ADD PRIMARY KEY (event_id, subscriber);

DROP INDEX deliveries_ready;
CREATE INDEX deliveries_ready ON deliveries (ready_at, event_id, subscriber)
    WHERE status IN ('pending', 'sending');

CREATE TABLE delivery_attempts (
    event_id text NOT NULL,
    subscriber text NOT NULL,
    round integer NOT NULL,
    number integer NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    outcome text NOT NULL CHECK (outcome IN ('sending', 'delivered', 'retry', 'failed', 'lease_expired')),
    http_status integer,
    error text,
    PRIMARY KEY (event_id, subscriber, round, number),
    FOREIGN KEY (event_id, subscriber) REFERENCES deliveries (event_id, subscriber)
);

-- Only the outstanding lease has a recoverable timestamp in the old schema.
INSERT INTO delivery_attempts (event_id, subscriber, round, number, started_at, outcome)
SELECT event_id, subscriber, round, attempts, ready_at - interval '15 seconds', 'sending'
FROM deliveries WHERE status = 'sending' AND attempts > 0;

ALTER TABLE demo_receipts
    ADD COLUMN subscriber text NOT NULL DEFAULT 'default',
    DROP CONSTRAINT demo_receipts_pkey,
    ADD PRIMARY KEY (event_id, subscriber);
