-- Raw event log (append-only, mirrors the Kafka stream for auditing/replay)
CREATE TABLE IF NOT EXISTS raw_events (
    event_id        VARCHAR(64) PRIMARY KEY,
    event_type      VARCHAR(32) NOT NULL,
    user_id         VARCHAR(32) NOT NULL,
    product_id      VARCHAR(32) NOT NULL,
    category        VARCHAR(64) NOT NULL,
    price           NUMERIC(10, 2) NOT NULL,
    quantity        INTEGER NOT NULL,
    event_timestamp TIMESTAMP NOT NULL,
    ingested_at     TIMESTAMP DEFAULT now()
);

-- Revenue & order counts aggregated per 1-minute tumbling window
CREATE TABLE IF NOT EXISTS revenue_by_minute (
    window_start    TIMESTAMP NOT NULL,
    window_end      TIMESTAMP NOT NULL,
    total_orders    BIGINT NOT NULL,
    total_revenue   NUMERIC(12, 2) NOT NULL,
    updated_at      TIMESTAMP DEFAULT now(),
    PRIMARY KEY (window_start, window_end)
);

-- Click/order activity aggregated per category per 1-minute window
CREATE TABLE IF NOT EXISTS activity_by_category (
    window_start    TIMESTAMP NOT NULL,
    window_end      TIMESTAMP NOT NULL,
    category        VARCHAR(64) NOT NULL,
    event_type      VARCHAR(32) NOT NULL,
    event_count     BIGINT NOT NULL,
    updated_at      TIMESTAMP DEFAULT now(),
    PRIMARY KEY (window_start, window_end, category, event_type)
);

CREATE INDEX IF NOT EXISTS idx_raw_events_timestamp ON raw_events (event_timestamp);
CREATE INDEX IF NOT EXISTS idx_revenue_window ON revenue_by_minute (window_start);
CREATE INDEX IF NOT EXISTS idx_activity_window ON activity_by_category (window_start);
