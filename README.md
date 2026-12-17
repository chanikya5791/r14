# Quote totals job

With PySpark 4.0.1 and a compatible Java runtime installed, run:

```sh
spark-submit --master 'local[2]' aggregate_quotes.py --input /tmp/quote-report.jsonl --output /tmp/quote-summary
```

The r13 fixture should yield USD, 2 quotes, 5 units, and 10,095 cents. The destination must not already exist.
