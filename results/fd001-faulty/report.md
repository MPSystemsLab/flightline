# Hold report: fd001-faulty-1

| Count | |
|---|---|
| Lines received | 33,727 |
| Lines that could not be used | 1 |
| Engines accepted | 197 |
| Engines held | 3 |
| Rows consumers can see | 33,283 |

## Held engines

| Split | Engine | Rows received | Last cycle expected | Reasons |
|---|---|---|---|---|
| test | 1 | 32 | 31 | duplicate_reading |
| test | 3 | 126 | 126 | invalid_row |
| train | 2 | 286 | 287 | missing_cycle |

Every finding, with its line number, is in [findings.csv](findings.csv).
