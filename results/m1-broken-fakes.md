# M1: broken fake stores caught by the checker

Code commit: `a276761`. Regenerate with `make m1-results`.

Each history: 4 clients, 3 keys (one hot), 200 operations, workload from TEST_SPEC section 4. Seeds 1 to 100 per store. A correct store passes 1,000 of 1,000 (T1.2).

| Store | What is wrong | First history flagged | Histories flagged | Mean check time |
|---|---|---|---|---|
| stale-read | reads served from a lagging replica | 1 | 100 of 100 | 158µs |
| lost-write | 5% of writes acknowledged but never applied | 1 | 95 of 100 | 198µs |
| double-apply | 5% of writes applied twice | 1 | 87 of 100 | 180µs |
| late-effect | reply sent before the write lands | 1 | 100 of 100 | 108µs |
| stale-condition | condition checked on the item as it was at request time | 1 | 100 of 100 | 127µs |
