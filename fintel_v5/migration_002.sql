ALTER TABLE audit_batches ADD COLUMN news_repeated integer NOT NULL DEFAULT 0;
ALTER TABLE audit_batches ADD COLUMN stream_name text NOT NULL DEFAULT 'unknown';
ALTER TABLE audit_batches ADD COLUMN late_records integer NOT NULL DEFAULT 0;
CREATE TABLE alerts (
 alert_id text PRIMARY KEY, kind text NOT NULL CHECK(kind IN ('market','news')), symbol text NOT NULL,
 event_time timestamptz NOT NULL, detail text NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX alerts_time_idx ON alerts(event_time DESC);
CREATE INDEX news_duplicates_symbol_idx ON news_duplicates(symbol,canonical_id);
CREATE VIEW canonical_news AS SELECT n.* FROM news_sentiment n WHERE NOT EXISTS (
 SELECT 1 FROM news_duplicates d WHERE d.article_id=n.article_id AND d.symbol=n.symbol
);
CREATE VIEW metrics_status AS SELECT m.*, (m.window_end<=p.latest-interval '10 minutes') AS settled
 FROM stock_metrics m JOIN (SELECT symbol,max(event_time) AS latest FROM stock_observations GROUP BY symbol) p USING(symbol);
