"""Normalize immutable Silver news Parquet batches for Spark streaming.

Silver writes one Parquet file per batch. Some files contain nanosecond
Arrow timestamps, which Spark's Parquet reader cannot always decode.

This sidecar reads each new Silver file with pandas/pyarrow, casts its
timestamps to microseconds, and atomically publishes a normalized file
into the Gold v4 streaming inbox.

The Silver folders are read-only. No Silver files are modified or moved.
"""

from __future__ import annotations

import hashlib
import os
import threading
from pathlib import Path

import pandas as pd

from config import settings


class NewsSilverNormalizer:

    def __init__(self, poll_seconds: int | None = None):

        self.source_dir = Path(settings.SILVER_NEWS_BY_TICKER_PATH)
        self.output_dir = Path(settings.GOLD_V4_NEWS_INPUT_PATH)

        self.poll_seconds = int(
            poll_seconds or settings.GOLD_V4_NORMALIZER_INTERVAL_SECONDS
        )

        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

        self.output_dir.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _first_column(
        frame: pd.DataFrame,
        names: tuple[str, ...],
        required=False
    ):

        lookup = {
            str(column).lower(): column
            for column in frame.columns
        }

        for name in names:
            if name.lower() in lookup:
                return lookup[name.lower()]

        if required:
            raise KeyError(
                f"Missing required Silver column; tried {names}; "
                f"available={list(frame.columns)}"
            )

        return None

    @staticmethod
    def _symbols(value):

        if value is None:
            return []

        if isinstance(value, (list, tuple, set)):
            raw = list(value)

        elif hasattr(value, "tolist") and not isinstance(value, str):
            raw = value.tolist()

        elif isinstance(value, str):

            cleaned = value.strip().strip("[]")

            raw = (
                [
                    part.strip(" '\"\t")
                    for part in cleaned.split(",")
                ]
                if cleaned
                else []
            )

        else:
            raw = [value]

        symbols = []

        for item in raw:

            if item is None:
                continue

            symbol = str(item).strip().upper()

            for suffix in (".NS", ".BO", ".NSE", ".BSE"):

                if symbol.endswith(suffix):
                    symbol = symbol[:-len(suffix)]
                    break

            if symbol and symbol not in symbols:
                symbols.append(symbol)

        return symbols

    def _normalize_frame(self, source_file: Path) -> pd.DataFrame:

        frame = pd.read_parquet(source_file)

        if frame.empty:
            return pd.DataFrame()

        # --------------------------------------------------
        # Identify Silver columns
        # --------------------------------------------------

        article_col = self._first_column(
            frame,
            ("article_id", "id"),
            required=True
        )

        ticker_col = self._first_column(
            frame,
            ("ticker", "symbol", "stock_symbol")
        )

        matched_col = self._first_column(
            frame,
            ("matched_tickers", "matched_ticker")
        )

        headline_col = self._first_column(
            frame,
            ("headline", "cleaned_headline", "title")
        )

        source_col = self._first_column(
            frame,
            ("source", "publisher")
        )

        url_col = self._first_column(
            frame,
            ("url", "article_url", "link")
        )

        sentiment_col = self._first_column(
            frame,
            ("sentiment", "sentiment_label", "label")
        )

        score_col = self._first_column(
            frame,
            ("sentiment_score", "score", "compound")
        )

        positive_col = self._first_column(
            frame,
            ("positive_score",)
        )

        negative_col = self._first_column(
            frame,
            ("negative_score",)
        )

        neutral_col = self._first_column(
            frame,
            ("neutral_score",)
        )

        published_col = self._first_column(
            frame,
            ("published_at", "publication_timestamp")
        )

        # --------------------------------------------------
        # Event timestamp
        #
        # Never substitute published_at for event_time.
        # Event time represents when the news entered the
        # pipeline, not when the publisher originally
        # published the article.
        # --------------------------------------------------

        configured_event_col = str(
            settings.NEWS_TIME_COLUMN or "ingested_at"
        )

        event_candidates = []

        for candidate in (
            configured_event_col,
            "ingested_at"
        ):
            if (
                candidate.lower() != "published_at"
                and candidate.lower() not in [
                    name.lower() for name in event_candidates
                ]
            ):
                event_candidates.append(candidate)

        event_col = self._first_column(
            frame,
            tuple(event_candidates),
            required=True
        )

        # --------------------------------------------------
        # Build normalized rows
        # --------------------------------------------------

        rows = pd.DataFrame(index=frame.index)

        rows["article_id"] = (
            frame[article_col]
            .astype("string")
            .str.strip()
        )

        if ticker_col:

            rows["symbol"] = frame[ticker_col].apply(
                lambda value: self._symbols(value)[:1]
            )

        elif matched_col:

            rows["symbol"] = frame[matched_col].apply(
                self._symbols
            )

        else:

            raise KeyError(
                "Silver news needs ticker or matched_tickers"
            )

        # One article can produce multiple symbol rows.
        rows = rows.explode("symbol", ignore_index=False)

        rows["symbol"] = (
            rows["symbol"]
            .astype("string")
            .str.strip()
            .str.upper()
        )

        original_index = rows.index

        # --------------------------------------------------
        # Article attributes
        # --------------------------------------------------

        if headline_col:

            rows["headline"] = (
                frame.loc[original_index, headline_col]
                .astype("string")
                .to_numpy()
            )

        else:
            rows["headline"] = None

        if source_col:

            rows["source"] = (
                frame.loc[original_index, source_col]
                .astype("string")
                .to_numpy()
            )

        else:
            rows["source"] = None

        if url_col:

            rows["url"] = (
                frame.loc[original_index, url_col]
                .astype("string")
                .str.strip()
                .replace("", pd.NA)
                .to_numpy()
            )

        else:
            rows["url"] = pd.NA

        if sentiment_col:

            rows["sentiment"] = (
                frame.loc[original_index, sentiment_col]
                .astype("string")
                .to_numpy()
            )

        else:
            rows["sentiment"] = None

        # --------------------------------------------------
        # Numeric sentiment values
        # --------------------------------------------------

        def numeric(column):

            if column is None:

                return pd.Series(
                    [None] * len(rows),
                    index=rows.index,
                    dtype="object"
                )

            return pd.to_numeric(
                frame.loc[original_index, column],
                errors="coerce"
            ).reset_index(drop=True)

        rows["sentiment_score"] = numeric(
            score_col
        ).to_numpy()

        rows["positive_score"] = numeric(
            positive_col
        ).to_numpy()

        rows["negative_score"] = numeric(
            negative_col
        ).to_numpy()

        rows["neutral_score"] = numeric(
            neutral_col
        ).to_numpy()

        # --------------------------------------------------
        # Publication timestamp
        # --------------------------------------------------

        if published_col:

            rows["published_at"] = pd.to_datetime(
                frame.loc[original_index, published_col],
                errors="coerce",
                utc=True
            ).dt.tz_convert(None).astype(
                "datetime64[us]"
            ).to_numpy()

        else:

            rows["published_at"] = pd.NaT

        # --------------------------------------------------
        # Actual event / ingestion timestamp
        # --------------------------------------------------

        rows["event_time"] = pd.to_datetime(
            frame.loc[original_index, event_col],
            errors="coerce",
            utc=True
        ).dt.tz_convert(None).astype(
            "datetime64[us]"
        ).to_numpy()

        # Do not replace missing event_time with published_at.
        # Rows without a valid event timestamp are excluded.

        # --------------------------------------------------
        # Processing timestamp
        # --------------------------------------------------

        rows["processed_at"] = (
            pd.Timestamp.now(tz="UTC")
            .tz_convert(None)
            .to_datetime64()
        )

        # --------------------------------------------------
        # Validation and deduplication
        # --------------------------------------------------

        rows = rows.dropna(
            subset=[
                "article_id",
                "symbol",
                "event_time"
            ]
        )

        rows = rows[
            rows["article_id"].astype(str).str.len() > 0
        ]

        rows = rows[
            rows["symbol"].astype(str).str.len() > 0
        ]

        rows = rows.drop_duplicates(
            subset=["article_id", "symbol"],
            keep="last"
        )

        # --------------------------------------------------
        # Final normalized schema
        # --------------------------------------------------

        return rows[
            [
                "article_id",
                "symbol",
                "headline",
                "source",
                "url",
                "published_at",
                "event_time",
                "sentiment",
                "sentiment_score",
                "positive_score",
                "negative_score",
                "neutral_score",
                "processed_at",
            ]
        ].reset_index(drop=True)

    # ======================================================
    # Write normalized Parquet using microsecond timestamps
    # ======================================================

    @staticmethod
    def _write_microsecond_parquet(
        frame: pd.DataFrame,
        target: Path
    ):

        import pyarrow as pa
        import pyarrow.parquet as pq

        data = frame.copy()

        for column in (
            "article_id",
            "symbol",
            "headline",
            "source",
            "sentiment"
        ):

            data[column] = data[column].astype("string")

        for column in (
            "sentiment_score",
            "positive_score",
            "negative_score",
            "neutral_score"
        ):

            data[column] = pd.to_numeric(
                data[column],
                errors="coerce"
            ).astype("float64")

        for column in (
            "published_at",
            "event_time",
            "processed_at"
        ):

            data[column] = pd.to_datetime(
                data[column],
                errors="coerce"
            ).astype("datetime64[us]")

        table = pa.Table.from_pandas(
            data,
            preserve_index=False
        )

        for column in (
            "published_at",
            "event_time",
            "processed_at"
        ):

            index = table.schema.get_field_index(column)

            arrow_values = pa.array(
                data[column],
                type=pa.timestamp("us"),
                from_pandas=True
            )

            table = table.set_column(
                index,
                column,
                arrow_values
            )

        temporary = target.with_suffix(".parquet.tmp")

        pq.write_table(
            table,
            temporary,
            compression="snappy"
        )

        # Atomic publication
        os.replace(temporary, target)

    # ======================================================
    # Scan Silver files
    # ======================================================

    def scan_once(self) -> int:

        self.output_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        if not self.source_dir.exists():

            print(
                "[GOLD V4][NEWS NORMALIZER] "
                f"Source not found: {self.source_dir}"
            )

            return 0

        candidates = sorted(
            self.source_dir.rglob("*.parquet")
        )

        written = 0

        for source_file in candidates:

            try:

                relative = source_file.relative_to(
                    self.source_dir
                ).as_posix()

                stat = source_file.stat()

                identity = (
                    f"{relative}|"
                    f"{stat.st_size}|"
                    f"{stat.st_mtime_ns}"
                )

                digest = hashlib.sha256(
                    identity.encode("utf-8")
                ).hexdigest()[:20]

                target = (
                    self.output_dir /
                    f"news_{digest}.parquet"
                )

                if target.exists():
                    continue

                normalized = self._normalize_frame(
                    source_file
                )

                if normalized.empty:

                    print(
                        "[GOLD V4][NEWS NORMALIZER] "
                        f"No valid event-time rows in {source_file.name}"
                    )

                    continue

                self._write_microsecond_parquet(
                    normalized,
                    target
                )

                written += len(normalized)

                print(
                    "[GOLD V4][NEWS NORMALIZER] "
                    f"{source_file.name}: "
                    f"{len(normalized)} article-symbol rows "
                    f"-> {target.name}"
                )

            except Exception as exc:

                print(
                    "[GOLD V4][NEWS NORMALIZER] "
                    f"Skipped {source_file}: {exc}"
                )

        return written

    # ======================================================
    # Start background normalizer
    # ======================================================

    def start(self):

        if self._thread and self._thread.is_alive():
            return

        def loop():

            # Run the initial scan immediately.
            self.scan_once()

            # Continue periodic scans.
            while not self._stop.wait(self.poll_seconds):

                self.scan_once()

        self._stop.clear()

        self._thread = threading.Thread(
            target=loop,
            name="fintel-gold-v4-news-normalizer",
            daemon=True
        )

        self._thread.start()

        print(
            "[GOLD V4][NEWS NORMALIZER] "
            f"Watching {self.source_dir} "
            f"every {self.poll_seconds}s"
        )

    # ======================================================
    # Stop background normalizer
    # ======================================================

    def stop(self):

        self._stop.set()

        if self._thread and self._thread.is_alive():

            self._thread.join(
                timeout=max(2, self.poll_seconds + 1)
            )