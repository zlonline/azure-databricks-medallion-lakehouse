# Interview preparation
1. Why ADF plus Databricks? Cross-system ingestion and internal distributed processing.
2. Why separate extraction and processing checkpoints? Recover landed batches without losing source changes.
3. Can timestamps capture hard deletes? No; use native CDC or explicit events.
4. How ensure replay safety? Stable batch ID, event keys, version-aware MERGE and tombstones.
5. How preserve history? Compare tracked attributes, construct non-overlapping validity ranges, assign stable surrogate keys.
6. How resolve facts? Join business key and transaction date within the valid interval.
7. Why quarantine? Preserve evidence and avoid bad business results.
8. How recover partial Gold writes? Block consumption, rebuild affected snapshots and reconcile.
9. Is Time Travel a backup? No, retention limits access.
10. How optimize? Measure scans, shuffle, file layout and actual timings before selecting techniques.
