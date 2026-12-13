# Acceptance report
| Scenario | Expected | Actual cloud result |
|---|---|---|
| Batch 1 | Revenue 60.00 | Not run |
| Batch 2 | Revenue 100.00; two facts | Not run |
| Customer 101 | Toronto then Whitby | Not run |
| Order 502 | Tombstone; excluded from facts | Not run |
| Replay batch 2 | Same facts and history | Not run |
| Old event replay | Latest state unchanged | Not run |
| Invalid event | Quarantine; downstream blocked | Not run |
| Copy failure | No watermark advancement | Not run |
| Job repair | Reuse raw batch; reconcile | Not run |
| Time Travel | Retained version readable | Not run |
| OPTIMIZE | Same business values | Not run |

Record actual Run IDs, query outputs and sanitized screenshots after executing. Offline fixture checks do not establish cloud correctness.
