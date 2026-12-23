# Replace a table with modified data and create a new snapshot

Replace a table with modified data and create a new snapshot

## Usage

``` r
replace_table(.data, table_name, .quiet = TRUE)
```

## Arguments

- .data:

  The new contents: a dplyr pipeline (a lazy table), a data frame, or a
  file path or URL, anything
  [`create_table()`](https://tgerke.github.io/ducklake-r/reference/create_table.md)
  loads.

- table_name:

  The table to replace. It must exist: a name that matches nothing, or
  that names a view, is refused. For a call that creates the table when
  it is missing and replaces it otherwise, see
  [`create_table()`](https://tgerke.github.io/ducklake-r/reference/create_table.md)
  with `replace = TRUE`.

- .quiet:

  Logical, whether to suppress messages (default TRUE)

## Value

Invisibly returns NULL

## Details

This function is designed for bulk transformations that should create a
new versioned snapshot. A dplyr pipeline on the package's connection
runs inside DuckDB: its result is materialized in DuckDB's temporary
storage (the query may read the table being replaced), the table is
dropped and recreated from it, and the metadata DuckLake keeps against
the table is put back. No rows pass through R. A data frame, a lazy
table on another connection, or a file is loaded the way
[`create_table()`](https://tgerke.github.io/ducklake-r/reference/create_table.md)
loads it.

The drop and create run atomically: when no transaction is open,
`replace_table()` wraps them in one of its own, so a failed create never
leaves the table dropped. Wrap the call in
[`with_transaction()`](https://tgerke.github.io/ducklake-r/reference/with_transaction.md)
(or
[`begin_transaction()`](https://tgerke.github.io/ducklake-r/reference/begin_transaction.md)/[`commit_transaction()`](https://tgerke.github.io/ducklake-r/reference/commit_transaction.md))
when you want to record an author and commit message on the snapshot, or
to group the replacement with other changes.

DuckLake gives the replacement a new table id, as it does for any
`DROP` + `CREATE`, and it stores comments, partition keys, sort order,
and table-scoped options against that id. `replace_table()` carries them
over inside the same transaction: the table comment, column comments
(and so variable labels) for columns that still exist, partition and
sort keys whose columns still exist, and options set with
[`set_ducklake_option()`](https://tgerke.github.io/ducklake-r/reference/set_ducklake_option.md)
at table scope, all put on the empty table before the rows are written,
so the rewrite itself lands partitioned, sorted, and governed by the
options, as one snapshot. Earlier snapshots keep the earlier id and stay
reachable by name through time travel.

What the open transaction has done to the table counts. Comments set
earlier in it are carried over, and so are keys set or reset there with
[`set_table_partitioning()`](https://tgerke.github.io/ducklake-r/reference/set_table_partitioning.md),
[`set_table_sorting()`](https://tgerke.github.io/ducklake-r/reference/set_table_sorting.md),
and their `reset_` counterparts. DuckLake shows pending keys nowhere, so
ducklake notes them as those functions run: keys changed in the same
transaction with a raw `ALTER TABLE` statement are not seen, and the
rewrite then carries the committed keys over instead.

**When to use replace_table():**

- **Bulk transformations** - a dplyr pipeline that recomputes, reshapes,
  or filters most of the table

**When to reach elsewhere:**

- **A script that must also work on its first run** -
  [`create_table()`](https://tgerke.github.io/ducklake-r/reference/create_table.md)
  with `replace = TRUE` creates the table when it is missing and
  rewrites it as this function does otherwise

- **Schema-only changes** -
  [`add_table_column()`](https://tgerke.github.io/ducklake-r/reference/add_table_column.md),
  [`drop_table_column()`](https://tgerke.github.io/ducklake-r/reference/drop_table_column.md),
  [`rename_table_column()`](https://tgerke.github.io/ducklake-r/reference/rename_table_column.md),
  and
  [`set_column_type()`](https://tgerke.github.io/ducklake-r/reference/set_column_type.md)
  alter the table in place; nothing is collected or rewritten

- **Derived columns** -
  [`add_table_column()`](https://tgerke.github.io/ducklake-r/reference/add_table_column.md)
  followed by a
  [`mutate()`](https://dplyr.tidyverse.org/reference/mutate.html)
  pipeline through
  [`ducklake_exec()`](https://tgerke.github.io/ducklake-r/reference/ducklake_exec.md)
  fills the new column with an in-database UPDATE

- **Targeted row changes** -
  [`rows_update()`](https://tgerke.github.io/ducklake-r/reference/rows_update.md),
  [`rows_upsert()`](https://tgerke.github.io/ducklake-r/reference/rows_upsert.md),
  or
  [`ducklake_exec()`](https://tgerke.github.io/ducklake-r/reference/ducklake_exec.md)
  modify only the affected rows

Both paths create a snapshot: replace_table() via DROP + CREATE, and
ducklake_exec() via the in-place UPDATE/DELETE/INSERT it runs, so either
way the change is available for time travel.

## See also

Other table operations:
[`add_data_files()`](https://tgerke.github.io/ducklake-r/reference/add_data_files.md),
[`create_schema()`](https://tgerke.github.io/ducklake-r/reference/create_schema.md),
[`create_table()`](https://tgerke.github.io/ducklake-r/reference/create_table.md),
[`create_view()`](https://tgerke.github.io/ducklake-r/reference/create_view.md),
[`drop_schema()`](https://tgerke.github.io/ducklake-r/reference/drop_schema.md),
[`drop_view()`](https://tgerke.github.io/ducklake-r/reference/drop_view.md),
[`ducklake_exec()`](https://tgerke.github.io/ducklake-r/reference/ducklake_exec.md),
[`get_ducklake_table()`](https://tgerke.github.io/ducklake-r/reference/get_ducklake_table.md),
[`get_metadata_table()`](https://tgerke.github.io/ducklake-r/reference/get_metadata_table.md),
[`list_ducklake_tables()`](https://tgerke.github.io/ducklake-r/reference/list_ducklake_tables.md),
[`show_ducklake_query()`](https://tgerke.github.io/ducklake-r/reference/show_ducklake_query.md)

## Examples

``` r
lake_dir <- tempfile("replace_lake_")
dir.create(lake_dir)
attach_ducklake("replace_lake", lake_path = lake_dir)
create_table(mtcars, "cars")

# Add new derived columns (atomic on its own; creates a new snapshot)
get_ducklake_table("cars") |>
  dplyr::mutate(
    thirsty = dplyr::if_else(mpg < 20, "Y", "N"),
    mpg_band = dplyr::case_when(
      mpg < 15 ~ "<15",
      mpg < 25 ~ "15-24",
      TRUE ~ ">=25"
    )
  ) |>
  replace_table("cars")

# Wrap in with_transaction() to record audit metadata on the snapshot
with_transaction(
  get_ducklake_table("cars") |>
    dplyr::select(-thirsty, -mpg_band) |>
    replace_table("cars"),
  author = "Data Engineer",
  commit_message = "Drop derived columns"
)
#> Committed snapshot 3 (Data Engineer): Drop derived columns

# Partition keys, sort order, comments, and table options survive the rewrite
set_table_partitioning("cars", "cyl")
#> Table "cars" is now partitioned by "cyl".
#> ℹ Only newly written data is partitioned; existing files keep their layout.
get_ducklake_table("cars") |>
  dplyr::filter(mpg > 15) |>
  replace_table("cars")
get_table_partitions("cars")
#>   schema_name table_name partition_key_index column_name transform
#> 1        main       cars                   0         cyl  identity

detach_ducklake("replace_lake", shutdown = TRUE)
unlink(lake_dir, recursive = TRUE)
```
