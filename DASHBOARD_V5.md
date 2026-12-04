# FinTel V5 dashboard: event-focused analytics

Analytics now defaults to Live session (today, IST). History and News reaction use the sidebar date range. The single Plotly chart switches between views; the reaction table below it shows all canonical articles, matched/unmatched status, reference bar and 5/15/30/60-minute observed returns. Select an article in News reaction to isolate the event. No fabricated observations or indefinite sentiment carry-forward.

Intraday events use a preceding same-session minute close within the configured tolerance; the focused chart spans up to 30 minutes before publication and 60 minutes after, clipped to available session time. Outside-session articles have a separate next-configured-session comparison: the first available completed minute bar near 09:16 IST is the reference. The article's true publication timestamp remains in its header/table. The session gap compares the prior session's near-close to that first bar, when both exist. These are descriptive observations, not causal estimates. A horizon with no adequate data remains blank. Configure NSE_HOLIDAYS for exchange closure days. Historical provider corrections may be reflected; this is not point-in-time backtesting.

History compresses weekends/overnight periods; dotted session connectors link only near-close and near-open observations of consecutive configured sessions. Intraday gaps remain visible. Off-session articles are listed rather than placed at invented prices.

No Kafka, Spark, model, database or checkpoint changes. Existing Dashboard and Audit tabs are retained. Regression tests in tests_v5/test_event_analysis.py. Run python -m pytest -q tests_v5/test_event_analysis.py in the existing venv. Runtime visual verification is still required.
