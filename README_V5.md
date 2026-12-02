# FinTel V5 — development branch
This branch preserves Final_Pipeline (V4). V5 is an isolated implementation under fintel_v5, with separate Kafka topics, PostgreSQL schema and runtime state. The first commit adds the IST-aware foundation, infrastructure and model runtime. It is not yet an end-to-end validated deployment.
 
Design: stock and news stay independent; historical and current news are positioned at their original publication timestamps, with no indefinite sentiment carry-forward. Publication and system availability timestamps are distinct. Timestamp storage uses TIMESTAMPTZ and application/session timezone Asia/Kolkata.
 
Codespaces: open this branch, use its devcontainer, then run setup. The setup generates a local database password (gitignored). Standard Codespaces are CPU-only; GPU support remains conditional for other hosts. Keep the forwarded dashboard port private. Never commit credentials. Default calendar covers weekdays and configured NSE_HOLIDAYS only; official holidays and special sessions must be configured.
