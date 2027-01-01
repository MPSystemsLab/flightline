# Hold report: toy-1

| Count | |
|---|---|
| Lines received | 9 |
| Lines that could not be used | 1 |
| Engines accepted | 1 |
| Engines held | 4 |
| Rows consumers can see | 2 |

## Held engines

| Split | Engine | Rows received | Last cycle expected | Reasons |
|---|---|---|---|---|
| toy | 2 | 3 | 2 | duplicate_reading |
| toy | 3 | 2 | 3 | missing_cycle |
| toy | 4 | 2 | 2 | invalid_row |
| toy | 5 | 0 | 2 | absent_engine |

Every finding, with its line number, is in [findings.csv](findings.csv).
