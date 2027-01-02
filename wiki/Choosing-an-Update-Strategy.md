Every model starts as a table: rebuilt whole when something changed, skipped otherwise. Move to something else only when a rebuild costs too much. The question that decides is **how your source rows change**.

```mermaid
flowchart TD
  a{Is a full rebuild cheap enough?} -- yes --> b{Cheap to compute, few readers?}
  b -- yes --> view[view]
  b -- no --> table[table]
  a -- no --> c{Do rows change after they are first written?}
  c -- no, only new ones --> append[incremental]
  c -- yes --> d{Do rows belong to a fixed date?}
  d -- no, they have a key --> merge[incremental + unique_key]
  d -- yes --> e{How late do changes arrive?}
  e -- a few days --> lookback[incremental + lookback]
  e -- sometimes much later --> refresh[incremental + refresh]
```

## The same change, four ways

The source is a folder of CSV files. The first run reads this one:

```csv
id,ts,status
1,2026-01-01T09:00:00,new
2,2026-01-02T10:00:00,new
```

Then a second file arrives. It holds an update to row 1, and row 3, which is **late**: its timestamp is older than rows already built.

```csv
id,ts,status
1,2026-01-03T08:00:00,paid
3,2026-01-01T12:00:00,late
```

After the second run, the four models hold:

| Strategy | Rows (`id status`) | Row 1's update | Late row 3 |
|----------|--------------------|----------------|------------|
| table | 1 new, 3 late, 2 new, 1 paid | both versions, as in the source | there |
| incremental | 1 new, 2 new, 1 paid | added as another row | **missed** |
| incremental + `unique_key` | 2 new, 1 paid | replaced the old row | **missed** |
| incremental + `lookback` | 1 new, 3 late, 2 new, 1 paid | both versions, as in the source | there |

The run lines say what each one did:

```
✓ log_table                   4 rows     1.1 KB      7ms  -> ./target/pqflow/log_table.parquet
✓ log_append            +1 of 3 rows     2.2 KB     11ms  -> ./target/pqflow/log_append
✓ log_merge                   2 rows     1.1 KB     30ms  -> ./target/pqflow/log_merge
✓ log_lookback  rewrote 2 of 3 partitions     3.4 KB     31ms  -> ./target/pqflow/log_lookback
```

Two things to take from this:

- **A watermark can't see late rows.** Plain appends read rows after the newest `updated_at`, and merges read rows at or after it. Anything older is missed until a `--full-refresh`. So is a row without an `updated_at`, and in a plain append one that comes later with the newest `updated_at`; the run warns about both.
- **`lookback` reproduces the SELECT; it doesn't remove duplicates.** If the source holds both versions of a row, so does the output. Pick the newest in the SQL, for example with `ROW_NUMBER()`.

## The models

<details>
<summary><code>pqflow.toml</code> and the four model files</summary>

```toml
output_dir = "target/pqflow"

[sources]
events = { path = "data/events", format = "csv" }
```

`models/log_table.sql`

```sql
SELECT id, ts, status FROM events
```

`models/log_append.sql`

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
SELECT id, ts, status FROM events
```

`models/log_merge.sql`

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: unique_key=id
SELECT id, ts, status FROM events
```

`models/log_lookback.sql`

```sql
-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: partition_by=day
-- pqflow: lookback="3 days"
SELECT id, ts, status, CAST(ts AS DATE) AS day FROM events
```

</details>

## What each one costs

| Strategy | Work per run | Doesn't notice |
|----------|--------------|----------------|
| table | the whole SELECT, but only when something changed | only a file changed without a new time or size |
| incremental | adds one small file; run `pqflow compact` now and then | late rows, updates in place, deletes |
| `unique_key` | rewrites the **whole output**, so it grows with the output | rows older than the watermark, unless `late` says how far back to read, and deletes unless it sets `delete_when` or `delete_missing` |
| `unique_key` without `updated_at` | reads the **whole SELECT** and compares it with the output, in memory | several changes between two runs; deletes unless it sets `delete_when` or `delete_missing` |
| `unique_key` with `keep_history` | the same as with `unique_key` alone, and the output has every version | several changes between two runs, unless the source has them all |
| `lookback` | compares the newest N days, rewrites the days that differ | changes before the window |
| `refresh` | compares the partitions that are due, rewrites those that differ | changes to frozen partitions, without `--include-frozen` |

`keep_history` is for questions about the past, such as where a customer lived when they ordered: a changed row then ends its old version instead of replacing it. If changes can arrive after newer ones, set `late`, or the history lacks them for good. If people can ask to be forgotten, set `erase_when`: it takes them out of the history and the snapshots. Its output can't be rebuilt from the source, so back it up.

If nothing in the source says when a row changed, leave out `updated_at`: the run then finds the changes itself and adds their time, see [Without a column that says when a row changed](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md#without-a-column-that-says-when-a-row-changed).

If the source has only today's state and the date comes from the scheduler, set `on_vars_change = "append"`. A new value of a variable rebuilds an incremental model otherwise, and the days before are gone: see [A day per run](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md#a-day-per-run-on_vars_change).

If the source deletes old rows and the model should keep them, set `full_refresh = false`. One `--full-refresh` for the whole project would drop them otherwise: see [Keeping rows that the source forgets](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md#keeping-rows-that-the-source-forgets-full_refresh).

Writing less isn't reading less: for a folder of CSV or JSON files, each of these reads every file whenever it runs. If the names of the files sort by time, a model can read only the new ones, or those of the last days: see [Only the new files of a folder](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md#only-the-new-files-of-a-folder).

If each request to a web API costs money, `keep = true` in its `each` asks only for the values that an incremental model doesn't have yet: see [Ask for each value only once](https://github.com/nandanthakur/pqflow/blob/main/docs/sources.md#ask-for-each-value-only-once).

If a later file can bring `5.5` into a column of whole numbers, set `on_schema_change = "widen"`. An incremental model fails otherwise: see [Adding columns](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md#adding-columns-on_schema_change).

With `delete_missing`, `lookback` and `refresh`, a source that sends only half of its rows deletes the other half. Set `max_deleted = "20%"`, and such a run fails and keeps the output: see [A limit for what a run deletes](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md#a-limit-for-what-a-run-deletes-max_deleted).

`unique_key`, `lookback` and `refresh` exclude each other. The last two need exactly one `DATE` partition column, and count age from the newest partition in the output, not from today.

## `refresh` in one picture

`refresh` is `lookback` with tiers. With

```sql
-- pqflow: refresh=[{ within = "3 days", every = "run" }, { within = "30 days", every = "7 days" }]
```

a partition is treated by its age:

```
newest ├── 0–3 days ──┼────── 4–30 days ──────┼──── older ────▶
         every run        when last checked       frozen
                          7 or more days ago
```

A `refresh` model is never skipped, because partitions come due as time passes. The models that read it still are, when no partition changed. The same goes for plain appends that add no rows and `lookback` runs that rewrite nothing. A `unique_key` model rewrites its output whenever it runs, so its readers are rebuilt too.

**Reference:** [Models](https://github.com/nandanthakur/pqflow/blob/main/docs/models.md) has every rule and limit, and [the production guide](https://github.com/nandanthakur/pqflow/blob/main/docs/production.md#2-choose-a-materialization) has advice per layer.
