# Agent instructions — FinTel V5

Read README_V5.md in full before modifying or executing. V5 lives under fintel_v5/ and scripts/*-v5.sh. Preserve Final_Pipeline and main. Keep all market/news times timezone-aware and display IST. Never carry historical sentiment forward onto unrelated live windows. No fake stock ticks or fixture contamination. Do not delete checkpoints, outboxes, databases or volumes to fix errors. Do not print secrets or expose ports publicly.

Codespaces procedure: inspect branch and container, run setup-v5.sh and check-v5.sh, run smoke-v5.sh with the V5 supervisor stopped, then start-v5.sh and status-v5.sh. Use the README troubleshooting section and service logs; verify results with SQL and dashboard HTTP health. Fix runtime errors in the V5 branch, rerun tests, commit only intended files. Leave real-data services running only if the user requested it. Never claim runtime verification without logs/results.
