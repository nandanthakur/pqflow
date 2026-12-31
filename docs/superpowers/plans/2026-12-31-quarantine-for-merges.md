# Quarantine for Merges, Windows and Histories Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `severity = "quarantine"` also works for models with `unique_key`, `lookback`, `refresh` and `keep_history`, which are refused so far. This is the second and last part of [320](https://github.com/nandanthakur/pqflow/issues/320).

**Architecture:** The split of the first part stays as it is and moves in front of the row cache, so the SELECT still runs once. `outputs/quarantine.rs` learns to put any set of kept and new rows in place. A new module, `engine/runner/bad_rows.rs`, says for each kind of model which rows those are.

**Tech Stack:** Rust, DataFusion 56.0.0. No new dependency.

---

**Done.** What came out differently from the code below:

- The names `valid_from` and `valid_to` moved from `project/history.rs` to `project/settings.rs`: `project/dag.rs` needs them for its refusal, and it and `project/history.rs` would have imported each other.
- `replace_erased` puts the quarantine in place after `decide`, so a rejected output leaves it as it was.
- With half of the rows bad and `memory_limit = "64MB"`, `tests/cached_rows.rs` measured 82 to 108 MB for the four kinds, whose cached rows alone are 200 MB of text.

## What stays in quarantine

| Model | After a run |
|---|---|
| `lookback`, `refresh` | the bad rows of the partitions that the run computed are replaced, those of the others stay |
| `unique_key` | at most one row for each key: its newest version, while that is bad. The output keeps the last good one |
| `keep_history` | every bad version, until the same version is read again and is good |

### `unique_key`

A bad row leaves the quarantine when one of these is true:

1. The run read it again. It is back at once if it is still bad.
2. A newer version of its key was read, good or bad.
3. A newer row of its key meets `delete_when`.
4. With `delete_missing`, its key is gone from the SELECT.
5. `erase_when` erases its key, and the row isn't newer than the mark.

- **"Read again" has two meanings.** Normally it is every row at or after the point where the run starts to read, also one that has gone from the source since. With `on_vars_change = "append"` a run reads one day only, so there it is only a row with the same key and `updated_at`. The first part had this bug for appends: the bad rows of another day were lost.
- **Newer means strictly newer.** A bad and a good row with the same key and time are no tie any more: the good one is in the output, the bad one in quarantine.
- **With `late`**, a bad row can arrive after a newer good one of its key is in the output. It is superseded already, so it doesn't go into quarantine. This needs a comparison with the output.
- **A row with a NULL in its key** can't be superseded. It stays until it is read again. Today such a row fails the whole model; with `not_null` on the key it goes into quarantine.

### `keep_history`

A bad version isn't part of the history, so the one before it stays valid until the next good one. The source has often overwritten the bad version since, and the quarantine then has the only copy. So a newer version doesn't take it out, and neither does `--full-refresh` or `delete_missing`. `erase_when` does.

### `lookback` and `refresh`

- A partition whose rows are all bad is removed from the output, as one that the SELECT doesn't return any more is today. Its rows are in quarantine.
- With `not_null` on the date column, rows without a date go into quarantine. Today they fail the model.
- A bad row in a frozen partition stays until `--include-frozen` computes it again.

## Rules for all of them

- **A row that meets `delete_when` or `erase_when` isn't checked.** It often has empty columns, and what it says must not get lost.
- **`max_quarantined`:** `lookback` and `refresh` compute their partitions anew, so all bad rows of the run count, as for a table. `unique_key` and `keep_history` count only what is new, by key and `updated_at`, as an append does by `updated_at`. The known limit of the append, a coarse `updated_at`, is much smaller here.
- **A run whose rows are all bad fails if it would remove something:** a first build, `--full-refresh`, and a window with partitions in the output. A merge into an output succeeds, as it only leaves the old rows there.
- **The order is as before:** the quarantine, the snapshots that `erase_when` deletes, the output. With `replace = "after_tests"` the tests come before all three.
- **A check on `valid_from` or `valid_to` is refused** when the project is loaded. pqflow fills them in after the split, so every row would have a NULL in `valid_to`.
- No fingerprint changes and no model is built again. A project without such a check does the same as before.

## Erasing a person

The quarantine is a second copy of a person's data, and `erase_when` doesn't know it yet. It has to, in the same pull request: `unique_key` is what makes both settings possible in one model.

- The rows of an erased key leave the quarantine, both the saved ones and those that the run has just read.
- A saved file without one of the key columns is from before the model had it. If a run erases anything, all its rows go, as the snapshots of that kind do.
- `Event::Erased` is also sent when only the quarantine had the key. `keys` counts the keys of both together.
- Only what the output had decides whether the replaced output is kept as a snapshot.

## Not in this plan

- Checks across tables, other models that read `quarantine.<model>`, and a command that puts rows back. The issue leaves them out too.
- `rollback` doesn't cover the quarantine, as with the first part.

## Files

| Task | Changed |
|---|---|
| 1 | `src/outputs/quarantine.rs`, `src/engine/runner/write.rs` |
| 2 | new: `src/engine/runner/bad_rows.rs`, `tests/it/quarantine_kinds.rs`; `src/engine/runner.rs`, `src/engine/runner/partitions.rs`, `src/engine/runner/write.rs`, `src/project/dag.rs`, `tests/it/quarantine.rs`, `tests/it/main.rs`, `docs/architecture.md`, `dev/affected.map` |
| 3 | `src/engine/runner/bad_rows.rs`, `src/engine/runner/merge.rs`, `src/engine/runner/late.rs`, `src/engine/runner/write.rs`, `src/outputs/quarantine.rs`, `src/project/dag.rs`, `tests/it/quarantine_kinds.rs`, `tests/it/replace_after_tests.rs` |
| 4 | `src/engine/runner/erase.rs`, `src/engine/runner/write.rs`, `tests/it/erase.rs` |
| 5 | `src/engine/runner/history.rs`, `src/engine/runner/bad_rows.rs`, `src/project/quarantine.rs`, `src/project/dag.rs`, `tests/it/quarantine_kinds.rs` |
| 6 | `tests/cached_rows.rs`, `docs/testing.md`, `docs/models.md`, `docs/configuration.md`, `docs/running.md`, `docs/outputs.md`, `docs/production.md`, `wiki/How-a-Run-Works.md`, `wiki/FAQ.md`, `CHANGELOG.md` |

`run_loop.rs` is one line short of the limit of `tests/it/structure.rs` and needs no change. `tests/it/quarantine.rs` is long already, so the new tests get a file of their own. Its `Shop` moves to `tests/common/shop.rs`, for both to use.

Each task refuses one kind of model less, so every commit works on its own.

## Before you start

- [x] `gh pr view 359 --json state` says `MERGED`
- [x] A new worktree on a new branch `quarantine-for-merges` from `origin/main`. Not on the branch `quarantine`: its pull request is done

---

### Task 1: One way to put rows into quarantine

No behaviour changes. `put_appended` does two things today: it decides which rows stay, and it writes them. The second half becomes `keep`.

- [x] **Step 1: The two halves**, in `src/outputs/quarantine.rs`:

```rust
/// The bad rows around one run. The kind of model says which of them are in quarantine next.
pub(crate) struct Found {
    /// The rows that the run read, with the bad ones.
    pub(crate) read: u64,
    /// The bad ones, with `CHECKS` and `RUN_ID`.
    pub(crate) new: DataFrame,
    /// Those of earlier runs.
    pub(crate) saved: Option<DataFrame>,
    counts: Quarantined,
}

pub(crate) struct Keep<'k> {
    /// `None` for all that the run found: their file is staged already.
    pub(crate) new: Option<DataFrame>,
    /// Those of earlier runs that stay.
    pub(crate) saved: Option<DataFrame>,
    /// By which columns a bad row is known from an earlier run. It doesn't count for
    /// `max_quarantined` again. With none, every bad row counts.
    pub(crate) known_by: Vec<&'k str>,
    /// Whether good rows would replace some that are there: then a run without any fails.
    pub(crate) replaces: bool,
}

impl Aside<'_> {
    /// What the query took out, once it has run. `None` for a model without such a check.
    pub(crate) async fn found(&mut self) -> Result<Option<Found>>;

    /// Check the amount, and stage what will be in quarantine. Nothing is in place yet.
    pub(crate) async fn keep(&mut self, found: Found, keep: Keep<'_>) -> Result<()>;

    /// Put it in place, after the tests that decide about it and before the output changes.
    pub(crate) async fn put(&self) -> Result<()>;
}
```

`keep` writes `saved ∪ new` to `merged()` and renames it to the staged file, as `put_appended` does. It skips that when nothing is saved and `new` is `None`. When there are neither rows before nor after, it removes the staged file and `put` does nothing. `in_both` takes `by: &[&str]` in place of `updated_at`.

- [x] **Step 2: Tables and appends use it.** `check_whole` is `found` and `keep` with nothing saved and `replaces: true`; `put_whole` is `put`. The part of `put_appended` that finds `rest` stays, and ends in `keep` with `known_by: vec![updated_at]` and `replaces: false`, then `put`.
- [x] **Step 3: The tests pass unchanged:** `dev/run test --test it -- quarantine:: replace_after_tests::`
- [x] **Step 4: Commit:** `refactor: separate what stays in quarantine from writing it`

---

### Task 2: `lookback` and `refresh`

- [x] **Step 1: Failing tests** in `tests/it/quarantine_kinds.rs`, each locally and in the in-memory store (`Shop::both`):

| Test | Shows |
|---|---|
| `a_lookback_replaces_the_bad_rows_of_its_window_only` | three days, `lookback=1 day`, a bad row in the oldest and the newest. Both are repaired in the source: only the one in the window leaves the quarantine |
| `a_refresh_leaves_the_bad_rows_of_partitions_that_are_not_due` | the same with tiers; `--include-frozen` takes the old one out |
| `a_partition_of_only_bad_rows_goes_and_comes_back` | the other days stay; the repair brings the day back |
| `a_window_of_only_bad_rows_changes_nothing` | the run fails, output and quarantine are byte for byte as before |
| `a_row_without_a_date_goes_into_quarantine` | with `not_null` on the date, on the first build and after |
| `the_limit_counts_every_bad_row_of_the_window` | the same bad row twice in a row fails both times |
| `a_window_killed_between_the_two_files_loses_and_doubles_nothing` | `Stop::AfterQuarantine`, then a normal run: every row of the SELECT is there once |

- [x] **Step 2: They fail** with "only tables and models that append can do it so far".
- [x] **Step 3: The split in front of the cache**, in `rewrite_window` and `refresh_partitions`, which get `aside: &mut Aside<'_>`:

```rust
let is_read = in_window.or(ident(column).is_null());
let good = aside.split(df.filter(is_read.clone())?).await?;
let (rows, bytes) = cache_rows_sized(good, plans).await?;
```

and, after `window_days` (`due` for a refresh) is known and before `rewrite_days`:

```rust
let replaces = window_days.iter().any(|day| existing.contains(day));
bad_rows::of_window(aside, is_read, replaces).await?;
```

- [x] **Step 4: The new module** `src/engine/runner/bad_rows.rs`:

```rust
//! Which bad rows are in quarantine after a run, by the kind of model. `outputs/quarantine` takes
//! them out of the SELECT and writes them.
//!
//! A window computes its partitions anew, and so their bad rows.

/// The bad rows of a run that computed every row that `is_read`. `replaces` says whether the
/// output has some of them.
pub(super) async fn of_window(aside: &mut Aside<'_>, is_read: Expr, replaces: bool) -> Result<()> {
    let Some(mut found) = aside.found().await? else {
        return Ok(());
    };
    let saved = found.saved.take();
    let saved = saved.map(|saved| saved.filter(is_read.is_not_true())).transpose()?;
    let keep = Keep { new: None, saved, known_by: vec![], replaces };
    aside.keep(found, keep).await?;
    aside.put().await
}
```

- [x] **Step 5: The first build.** `Strategy::Rebuild` calls `check_no_null_days(&df, …)` before the split. Skip it when the model has a `not_null` rule for that column: the split takes these rows out. Add `Quarantine::has_not_null(&self, column: &str) -> bool`.
- [x] **Step 6:** Take `lookback` and `refresh` out of `can_leave_rows_out` in `dag.rs`, and their two cases out of `what_can_not_have_the_severity_says_what_to_do`.
- [x] **Step 7:** The new module gets its line in `docs/architecture.md`, and the new test file one in `dev/affected.map`.
- [x] **Step 8: Tests pass:** `dev/run test --test it -- quarantine lookback:: refresh:: structure:: layers::`
- [x] **Step 9: Commit:** `feat: put bad rows of lookback and refresh models into quarantine`

---

### Task 3: `unique_key`

- [x] **Step 1: Failing tests** in `tests/it/quarantine_kinds.rs`:

| Test | Shows |
|---|---|
| `a_key_keeps_its_last_good_version_while_the_newest_is_bad` | then a good one comes, and the key leaves the quarantine |
| `a_key_has_one_bad_version` | a second bad version replaces the first |
| `an_older_bad_version_of_the_same_run_is_dropped` | bad at 5 and good at 6 in one read: nothing in quarantine |
| `the_good_one_of_two_rows_with_the_same_time_wins` | it was an error about a tie |
| `a_deleted_row_with_empty_columns_still_deletes` | `delete_when`; also takes a bad version of the key out |
| `a_key_that_is_gone_leaves_the_quarantine` | `delete_missing`; and a key with only a bad row isn't deleted from the output |
| `a_late_bad_row_is_dropped_when_the_output_has_a_newer_one` | `late=7 days` |
| `a_row_without_a_key_goes_into_quarantine_once` | three runs, one row |
| `a_merge_keeps_the_bad_rows_of_another_day` | `on_vars_change=append`, with a day whose rows are all bad |
| `a_merge_counts_a_bad_row_only_when_it_is_new` | `max_quarantined = 0` after the first run |
| `a_merge_killed_between_the_two_files_loses_and_doubles_nothing` | `Stop::AfterQuarantine` |
| `a_published_table_gets_only_the_good_rows` | with a destination that takes only changes |

And in `replace_after_tests.rs`: a merge whose output is rejected leaves the quarantine as it was.

- [x] **Step 2: They fail** with "sets unique_key, and only tables and models that append".
- [x] **Step 3: Rows that aren't checked.** `Aside::split(df, unchecked: Option<Expr>)`; the condition of each rule becomes

```rust
let is_bad = df.parse_sql_expr(&rule.bad_row)?;
let is_bad = match &unchecked {
    Some(unchecked) => is_bad.and(unchecked.clone().is_not_true()),
    None => is_bad,
};
```

`merge.rs` gives it `delete_when OR erase_when`, both through `condition`, which has the messages for a wrong one. Tables, appends and windows give `None`.

- [x] **Step 4: The split in `Merge::rows`**, after the filter by the watermark and before `cache_rows`. `select`, which `delete_missing` reads, is cloned before it, so a key with only a bad row still counts as there.
- [x] **Step 5: What supersedes a row.** `late::not_older` has the join already. Its core moves out as

```rust
/// `rows` without those whose key `than` has a newer row of. A NULL key has none.
pub(super) fn not_beaten(
    model: &Model,
    rows: DataFrame,
    than: &DataFrame,
    updated_at: &str,
) -> Result<DataFrame>
```

and `not_older` calls it when `late` is set. `rows` is read twice and only its keys are held in memory, which matters if half of a large table is bad.

- [x] **Step 6: Which rows are the same**, in `bad_rows.rs`. A join doesn't find a NULL, so each column becomes two, its text and whether it is NULL:

```rust
/// `rows` without the versions that `read` has: the same key and `updated_at`, a NULL included.
fn without_versions(rows: DataFrame, read: DataFrame, version: &[&str]) -> Result<DataFrame> {
    let own = |i: usize| (format!("{OWN}{i}"), format!("{OWN}{i}_null"));
    let text = |c: &str| coalesce(vec![cast(ident(c), DataType::Utf8), lit("")]);
    let columns = version.iter().enumerate().flat_map(|(i, c)| {
        let (value, null) = own(i);
        [text(c).alias(value), ident(*c).is_null().alias(null)]
    });
    let read = read.select(columns.collect::<Vec<_>>())?.distinct()?;
    let same = version.iter().enumerate().flat_map(|(i, c)| {
        let (value, null) = own(i);
        [ident(value).eq(text(c)), ident(null).eq(ident(*c).is_null())]
    });
    // The versions just read go into the hash table, not the rows.
    Ok(read.join_on(rows, JoinType::RightAnti, same)?)
}
```

Look at the plan of this join once: it must be a `HashJoinExec`, not a `NestedLoopJoinExec`. If it isn't, select the text columns on both sides and join by name.

- [x] **Step 7: What stays**, in `bad_rows.rs`. `Merge::rows` returns what it needs as `Merged::seen`:

```rust
/// What a merge has read, for `of_keys`.
pub(super) struct Seen {
    /// Every row that it read and that isn't bad, before any was dropped.
    pub(super) read: DataFrame,
    /// The newest of each key, deleted ones included.
    pub(super) latest: DataFrame,
    /// The rows of the output before the run; `None` when it is built as a whole.
    pub(super) old: Option<DataFrame>,
    /// With `delete_missing`, the keys of the whole SELECT.
    pub(super) found: Option<DataFrame>,
    /// Which rows the run reads each time; `None` with `on_vars_change = "append"`.
    pub(super) is_read: Option<Expr>,
}
```

`of_keys(aside, model, updated_at, seen)` does this, in this order:

1. `saved`: none if `old` is `None`. Otherwise without the rows that `is_read`, or, if that is `None`, without the versions in `read ∪ new`.
2. Mark the rows of `saved` and of `new.distinct()`, and take their union.
3. The newest `updated_at` for each key, by the `RANK()` of `latest_per_key`. A row with a NULL in its key stays.
4. `not_beaten` by `latest`; with `late`, also by `old`.
5. With `found`: only the keys in it, or with a NULL.
6. Part them again by the mark, and `keep` them with `known_by` the key and `updated_at`, and `replaces: old.is_none()`.

It doesn't `put`: `replace_erased` does, between `decide` and `delete_snapshots`.

- [x] **Step 8:** `write.rs`: `of_keys` after `Merge::rows`, and `aside.put()` in `replace_erased` after `decide`. A failure discards the staged output, as in `Strategy::Rebuild`.
- [x] **Step 9:** Refuse only `keep_history` in `can_leave_rows_out`, until task 5.
- [x] **Step 10: Tests pass:** `dev/run test --test it -- quarantine merge late:: vars replace_after_tests:: publish`
- [x] **Step 11: Commit:** `feat: keep the last good version of a key whose newest is bad`

---

### Task 4: `erase_when`

- [x] **Step 1: Failing tests** in `tests/it/erase.rs`, with the helper `in_out`, which looks for a name in the bytes of every file:

| Test | Shows |
|---|---|
| `a_person_is_not_in_the_quarantine_either` | a bad row of Ben from an earlier run, then his mark: no file has "Ben" |
| `a_bad_row_that_comes_with_the_mark_is_erased` | both in one read, also with `--full-refresh` |
| `a_mark_with_empty_columns_still_erases` | the checks don't stop it |
| `a_person_only_in_quarantine_is_reported` | the event has `keys = 1`, and the snapshots stay |
| `a_bad_row_after_the_mark_stays` | with a newer `updated_at` |
| `a_run_that_dies_is_finished_by_the_next` (extended) | also with `Stop::AfterQuarantine` |

- [x] **Step 2:** `of_keys` gets `marks: Option<&Marks>`. As its first step it takes `marks.without(…)` of the new and the saved rows; if `saved` lacks a column of the key or `updated_at`, none of it stays.
- [x] **Step 3:** `Marks::keys_in` runs once more, over the keys of the output and the quarantine together, for `Event::Erased`. `erased`, which decides about the snapshot and the publish, stays about the output only.
- [x] **Step 4: Tests pass:** `dev/run test --test it -- erase:: quarantine`
- [x] **Step 5: Commit:** `feat: erase a person from the quarantine too`

---

### Task 5: `keep_history`

- [x] **Step 1: Failing tests** in `tests/it/quarantine_kinds.rs`:

| Test | Shows |
|---|---|
| `the_version_before_a_bad_one_stays_valid` | its `valid_to` is the `valid_from` of the next good one |
| `a_bad_version_stays_when_a_newer_one_comes` | also after `--full-refresh`, when the source doesn't have it any more |
| `a_repaired_version_moves_into_the_history` | the same `updated_at`, read again |
| `a_bad_version_is_there_once` | three runs |
| `a_deleted_row_with_empty_columns_ends_its_version` | `delete_when` |
| `a_history_killed_between_the_two_files_loses_and_doubles_nothing` | `Stop::AfterQuarantine` |
| `a_check_on_valid_to_is_refused` | the message names `keep_history` |

And one case more for `erase_when` with a history in `a_person_is_not_in_the_quarantine_either`.

- [x] **Step 2:** `all_versions` splits `df` right before `new_versions` caches it, with the same unchecked rows as a merge, and returns the rows it read next to the marks.
- [x] **Step 3:** `bad_rows::of_versions(aside, model, updated_at, read, marks)`: the marks as in task 4; then `saved` without the versions in `read ∪ new`, plus `new.distinct()`. `known_by` is the key and `updated_at`; `replaces` is whether there is no output yet.
- [x] **Step 4:** `rules` in `project/quarantine.rs` passes the column to `check_table`, and `can_leave_rows_out` refuses `VALID_FROM` and `VALID_TO` of a model with `keep_history`: "pqflow fills it in after the checks; check '<updated_at>' instead". The last kind of model that was refused is gone from there.
- [x] **Step 5: Tests pass:** `dev/run test --test it -- quarantine merge_history:: late:: erase::`
- [x] **Step 6: Commit:** `feat: leave bad versions out of a history`

---

### Task 6: Memory and documentation

- [x] **Step 1:** `tests/cached_rows.rs`: a merge and a `lookback` where half of the rows are bad stay below the limits that the file has for them without a check.
- [x] **Step 2:** The documentation:

| Page | Change |
|---|---|
| `docs/testing.md` | "Bad rows in quarantine": the line with refused kinds goes, `valid_from` and `valid_to` come; "A table and a model that appends" gets the three new kinds; what `max_quarantined` counts for each; "It is a second copy" names `erase_when` |
| `docs/models.md` | `unique_key`: a NULL key or a tie can go into quarantine; `lookback`: a row without a date; `erase_when`: the quarantine too |
| `docs/configuration.md` | `erase_when` and `max_quarantined` |
| `docs/running.md` | `keys` of the event `erased` |
| `docs/outputs.md`, `docs/production.md` | the file by kind; forgetting a person |
| `wiki/How-a-Run-Works.md`, `wiki/FAQ.md` | what is replaced for each kind; the crash between the two files |
| `CHANGELOG.md` | the entry of the first part covers all models, if no release came in between; otherwise a new one |

- [x] **Step 3:** Search `docs/`, `wiki/` and the `//!` comments for "appends" and "so far" next to quarantine.
- [x] **Step 4: Commit:** `docs: say what stays in quarantine for each kind of model`

---

### Task 7: Everything together

- [x] `dev/run changed`, in full. `tests`, `s3`, `gcs` and `azure` found the stack overflow of the first part, which no selected test had shown. Read the exit code of `dev/run` itself, not that of a wrapper.
- [x] `dev/run upgrade` rebuilds nothing, and the pinned fingerprints are unchanged.
- [x] Go through "Tests" and "Done when" of the issue. All four points hold after this, so the pull request says `Closes #320`.
- [ ] Push and open the pull request only when asked.
