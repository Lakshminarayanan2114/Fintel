CREATE TABLE IF NOT EXISTS securities(symbol text PRIMARY KEY, name text NOT NULL, isin text, nifty50 boolean NOT NULL DEFAULT false, listed boolean NOT NULL DEFAULT true, aliases text[] NOT NULL DEFAULT '{}', updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS subscriptions(symbol text PRIMARY KEY REFERENCES securities(symbol), requested_at timestamptz NOT NULL DEFAULT now(), pinned boolean NOT NULL DEFAULT false, active boolean NOT NULL DEFAULT true);
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS lease_until timestamptz NOT NULL DEFAULT '-infinity';
CREATE TABLE IF NOT EXISTS provider_status(symbol text REFERENCES securities(symbol), kind text NOT NULL, status text NOT NULL, detail text, updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(symbol,kind));
CREATE TABLE IF NOT EXISTS reference_prices(symbol text PRIMARY KEY, session_date date NOT NULL, open double precision NOT NULL, close double precision NOT NULL, fetched_at timestamptz NOT NULL);
CREATE TABLE IF NOT EXISTS latest_market(symbol text PRIMARY KEY, event_id text NOT NULL, event_time timestamptz NOT NULL, fetched_at timestamptz NOT NULL, price double precision NOT NULL, volume double precision, source text NOT NULL, mode text NOT NULL);
ALTER TABLE latest_market ADD COLUMN IF NOT EXISTS processed_at timestamptz;
CREATE TABLE IF NOT EXISTS market_bars(symbol text NOT NULL, bar_start timestamptz NOT NULL, bar_end timestamptz NOT NULL, open double precision NOT NULL, high double precision NOT NULL, low double precision NOT NULL, close double precision NOT NULL, tick_count bigint NOT NULL, volume double precision, PRIMARY KEY(symbol,bar_start));
ALTER TABLE market_bars ADD COLUMN IF NOT EXISTS first_event_time timestamptz;
ALTER TABLE market_bars ADD COLUMN IF NOT EXISTS last_event_time timestamptz;
CREATE TABLE IF NOT EXISTS market_samples(symbol text NOT NULL, sample_at timestamptz NOT NULL, event_time timestamptz NOT NULL, price double precision NOT NULL, PRIMARY KEY(symbol,sample_at));
CREATE TABLE IF NOT EXISTS news(article_id text NOT NULL, symbol text NOT NULL, headline text NOT NULL, publisher text, url text, published_at timestamptz NOT NULL, fetched_at timestamptz NOT NULL, available_at timestamptz NOT NULL, sentiment text NOT NULL, positive double precision, negative double precision, neutral double precision, score double precision, model text, dedup_status text NOT NULL, PRIMARY KEY(article_id,symbol));
CREATE INDEX IF NOT EXISTS news_symbol_time ON news(symbol,published_at DESC);
CREATE INDEX IF NOT EXISTS news_pub ON news(published_at DESC);
CREATE TABLE IF NOT EXISTS alerts(article_id text NOT NULL,symbol text NOT NULL, created_at timestamptz NOT NULL, score double precision NOT NULL, price double precision, price_time timestamptz, status text NOT NULL, PRIMARY KEY(article_id,symbol));
CREATE TABLE IF NOT EXISTS gold_stock(symbol text NOT NULL, window_start timestamptz NOT NULL, window_end timestamptz NOT NULL, open double precision, high double precision, low double precision, close double precision, tick_count bigint, volume double precision, volatility double precision, PRIMARY KEY(symbol,window_start));
CREATE TABLE IF NOT EXISTS gold_join(symbol text NOT NULL, window_start timestamptz NOT NULL, window_end timestamptz NOT NULL, open double precision, high double precision, low double precision, close double precision, tick_count bigint, volume double precision, volatility double precision, news_count bigint, avg_sentiment double precision, positive_count bigint, negative_count bigint, neutral_count bigint, price_change_pct double precision, PRIMARY KEY(symbol,window_start));
CREATE TABLE IF NOT EXISTS pipeline_runs(run_id text PRIMARY KEY, mode text NOT NULL, started_at timestamptz NOT NULL, completed_at timestamptz, status text NOT NULL);
CREATE TABLE IF NOT EXISTS batch_audit(audit_id bigserial PRIMARY KEY, run_id text NOT NULL, query_id text NOT NULL, batch_id bigint NOT NULL, attempt_id text NOT NULL, stage text NOT NULL, status text NOT NULL, started_at timestamptz NOT NULL, completed_at timestamptz NOT NULL, duration_ms double precision NOT NULL, input_count bigint, output_count bigint, exact_duplicates bigint, semantic_duplicates bigint, rejected_count bigint, late_records bigint, watermark_dropped bigint, details jsonb NOT NULL DEFAULT '{}', UNIQUE(query_id,batch_id,attempt_id));
CREATE INDEX IF NOT EXISTS audit_stage_time ON batch_audit(stage,completed_at DESC);
CREATE TABLE IF NOT EXISTS serving_commits(query_id text NOT NULL,batch_id bigint NOT NULL,committed_at timestamptz DEFAULT now(),PRIMARY KEY(query_id,batch_id));
CREATE OR REPLACE VIEW kafka_audit AS SELECT * FROM batch_audit WHERE stage LIKE 'producer_%' OR stage LIKE 'bronze_%';
CREATE OR REPLACE VIEW ticker_audit AS SELECT * FROM batch_audit WHERE stage IN ('bronze_stock','silver_stock','gold_stock','serving_stock');
CREATE OR REPLACE VIEW news_audit AS SELECT * FROM batch_audit WHERE stage IN ('bronze_news','silver_news','gold_news','serving_news');
CREATE OR REPLACE VIEW pipeline_audit AS SELECT * FROM batch_audit;

-- Optional best-effort preview, explicitly separate from committed Silver/Gold.
CREATE TABLE IF NOT EXISTS preview_market_samples(symbol text NOT NULL,sample_at timestamptz NOT NULL,event_time timestamptz NOT NULL,price double precision NOT NULL,source text NOT NULL,PRIMARY KEY(symbol,sample_at));
CREATE INDEX IF NOT EXISTS preview_market_time ON preview_market_samples(sample_at);
CREATE TABLE IF NOT EXISTS preview_news(article_id text NOT NULL,symbol text NOT NULL,headline text NOT NULL,publisher text,url text NOT NULL,published_at timestamptz NOT NULL,discovered_at timestamptz NOT NULL,PRIMARY KEY(article_id,symbol));
CREATE INDEX IF NOT EXISTS preview_news_symbol_time ON preview_news(symbol,published_at DESC);

ALTER TABLE preview_news ADD COLUMN IF NOT EXISTS source_status text NOT NULL DEFAULT 'TRUSTED_PENDING';
CREATE INDEX IF NOT EXISTS preview_news_pub ON preview_news(published_at DESC);
CREATE INDEX IF NOT EXISTS audit_run_stage ON batch_audit(run_id,stage,completed_at DESC);

-- Shared decisions reserve one canonical Bronze delivery across priority serving and replay.
CREATE TABLE IF NOT EXISTS news_decisions(
    symbol text NOT NULL, content_hash text NOT NULL, article_id text NOT NULL,
    canonical_id text NOT NULL, published_at timestamptz NOT NULL, fetched_at timestamptz NOT NULL,
    text text NOT NULL, embedding real[], prediction jsonb, model text, source text[],
    PRIMARY KEY(symbol,content_hash)
);
CREATE INDEX IF NOT EXISTS news_decisions_vectors ON news_decisions(symbol,published_at DESC)
    WHERE prediction IS NOT NULL AND embedding IS NOT NULL;
CREATE TABLE IF NOT EXISTS news_decision_seeds(query_id text PRIMARY KEY);

ALTER TABLE preview_news ALTER COLUMN published_at DROP NOT NULL;
CREATE TABLE IF NOT EXISTS news_publications(
    symbol text NOT NULL, article_id text NOT NULL, original_url text NOT NULL,
    rss_published_at timestamptz, publisher_published_at timestamptz NOT NULL,
    publisher_modified_at timestamptz, discovered_at timestamptz NOT NULL,
    verified_at timestamptz NOT NULL, processed_at timestamptz NOT NULL,
    category text NOT NULL, PRIMARY KEY(symbol,article_id)
);
ALTER TABLE news_publications ALTER COLUMN publisher_published_at DROP NOT NULL;
ALTER TABLE news_publications ALTER COLUMN verified_at DROP NOT NULL;
ALTER TABLE news_publications ADD COLUMN IF NOT EXISTS timestamp_source text NOT NULL DEFAULT 'PUBLISHER_VERIFIED';
CREATE OR REPLACE VIEW verified_news AS
    SELECT n.*,p.original_url,p.rss_published_at,p.publisher_published_at,p.publisher_modified_at,
           p.discovered_at,p.verified_at,p.processed_at,p.category,p.timestamp_source
    FROM news n JOIN news_publications p USING(symbol,article_id)
    WHERE p.timestamp_source='PUBLISHER_VERIFIED' AND n.published_at=p.publisher_published_at;
CREATE TABLE IF NOT EXISTS news_silver_commits(
    symbol text NOT NULL, article_id text NOT NULL, projected_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(symbol,article_id)
);
CREATE OR REPLACE VIEW classified_news AS
    SELECT n.*,p.original_url,p.rss_published_at,p.publisher_published_at,p.publisher_modified_at,
           p.discovered_at,p.verified_at,p.processed_at,p.category,p.timestamp_source,
           sc.projected_at AS silver_projected_at
    FROM news n JOIN news_publications p USING(symbol,article_id)
    LEFT JOIN news_silver_commits sc USING(symbol,article_id)
    WHERE n.published_at=coalesce(p.publisher_published_at,p.rss_published_at);
CREATE TABLE IF NOT EXISTS news_verification_epoch(
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), started_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO news_verification_epoch(singleton) VALUES (true) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS news_exact_keys(
    symbol text NOT NULL, key text NOT NULL, content_hash text NOT NULL,
    PRIMARY KEY(symbol,key)
);

-- Bounded dashboard Gold summaries use the global newest window.
CREATE INDEX IF NOT EXISTS gold_stock_latest_window ON gold_stock(window_end DESC);
CREATE INDEX IF NOT EXISTS gold_join_latest_window ON gold_join(window_end DESC);
