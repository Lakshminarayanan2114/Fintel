CREATE TABLE stock_observations (
  event_id text PRIMARY KEY, symbol text NOT NULL, event_time timestamptz NOT NULL,
  price double precision NOT NULL CHECK(price>0), source text NOT NULL, resolution text NOT NULL,
  origin text NOT NULL CHECK(origin IN ('history','live')), fetched_at timestamptz NOT NULL,
  available_at timestamptz NOT NULL DEFAULT clock_timestamp(), UNIQUE(symbol,event_time,source,resolution)
);
CREATE INDEX stock_time_idx ON stock_observations(symbol,event_time);
CREATE TABLE news_articles (
  article_id text PRIMARY KEY, headline text NOT NULL, description text NOT NULL, url text NOT NULL,
  source text NOT NULL, published_at timestamptz NOT NULL, fetched_at timestamptz NOT NULL,
  sentiment text NOT NULL CHECK(sentiment IN ('positive','negative','neutral')),
  score double precision NOT NULL CHECK(score BETWEEN -1 AND 1), confidence double precision NOT NULL CHECK(confidence BETWEEN 0 AND 1),
  embedding real[] NOT NULL, category text, available_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE article_symbols(article_id text REFERENCES news_articles(article_id), symbol text, PRIMARY KEY(article_id,symbol));
CREATE INDEX news_symbols_idx ON article_symbols(symbol,article_id);
CREATE INDEX news_pub_idx ON news_articles(published_at);
CREATE TABLE news_duplicates(article_id text REFERENCES news_articles(article_id),symbol text,canonical_id text REFERENCES news_articles(article_id),similarity real, PRIMARY KEY(article_id,symbol));
CREATE TABLE stock_metrics(symbol text,window_start timestamptz,window_end timestamptz,open double precision,high double precision,low double precision,close double precision,observation_count integer,computed_at timestamptz DEFAULT now(),PRIMARY KEY(symbol,window_start));
CREATE TABLE audit_batches(checkpoint_id text,batch_id bigint,started_at timestamptz,completed_at timestamptz,kafka_records integer,stock_new integer,stock_repeated integer,stock_corrected integer,news_new integer,news_mappings integer,news_duplicates integer,invalid_records integer,PRIMARY KEY(checkpoint_id,batch_id));
CREATE TABLE dead_letters(record_id text PRIMARY KEY,payload text,reason text,created_at timestamptz DEFAULT now());
CREATE TABLE service_health(service text PRIMARY KEY,status text,detail text,updated_at timestamptz DEFAULT now());
CREATE VIEW market_prices AS SELECT DISTINCT ON(symbol,event_time,resolution) * FROM stock_observations ORDER BY symbol,event_time,resolution,CASE WHEN source='Yahoo Finance' THEN 0 ELSE 1 END,fetched_at DESC;
CREATE VIEW news_sentiment AS SELECT n.article_id,s.symbol,n.headline,n.url,n.source,n.published_at,n.fetched_at,n.available_at,n.sentiment,n.score,n.confidence,n.category FROM news_articles n JOIN article_symbols s USING(article_id);
