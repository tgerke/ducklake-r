#' Set a DuckLake option
#'
#' Sets a DuckLake configuration option, either lake-wide or scoped to a
#' schema or table. Options are persisted in the metadata catalog, so they
#' survive detach/attach cycles and apply to every client of the lake.
#'
#' @param option Name of the option, e.g. `"parquet_compression"`,
#'   `"target_file_size"`, `"sort_on_insert"`, or
#'   `"data_inlining_row_limit"`. See
#'   \url{https://ducklake.select/docs/stable/duckdb/usage/configuration}
#'   for the full list.
#' @param value The value to set. Logicals are rendered as `true`/`false`,
#'   numbers as numeric literals, and everything else as a quoted string.
#' @param table_name Optional table name to scope the option to one table,
#'   optionally qualified as `"schema.table"`. A table-scoped option is set
#'   with `ALTER TABLE ... SET`, which works on a table created in the open
#'   transaction too; [reset_ducklake_option()] removes it again.
#' @param schema_name Optional schema name to scope the option to one schema
#'   (or, together with `table_name`, to qualify the table).
#' @param ducklake_name Optional name of the attached DuckLake catalog. If
#'   `NULL`, the current database is used.
#'
#' @details
#' Table-scoped settings override schema-scoped ones, which override the
#' lake-wide default. Lake and schema scope run `CALL
#' <lake>.set_option(...)`; table scope runs `ALTER TABLE ... SET (...)`,
#' which persists the same setting. [create_table()] takes the same options
#' for a new table, so they govern its first load.
#'
#' The options DuckLake 1.1 persists, with their defaults:
#'
#' | Option | Default | What it controls |
#' |---|---|---|
#' | `auto_compact` | `true` | Whether the maintenance functions touch the table at all, named or not; orphan cleanup follows the lake-wide value only |
#' | `data_inlining_row_limit` | `10` | Rows below which an insert or delete is stored in the catalog instead of a file (see [set_inlining_row_limit()]) |
#' | `delete_older_than` | unset | How long a released file waits before [cleanup_old_files()] and checkpoints delete it |
#' | `expire_older_than` | unset | How old a snapshot must be before checkpoints expire it |
#' | `encrypted` | `false` | Encrypt the Parquet files written to the data path (set at creation; see `attach_ducklake(encrypted = )`) |
#' | `hive_file_pattern` | `true` | Write partitioned data in Hive-style directories |
#' | `parquet_compression` | `snappy` | Codec: `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4`, or `lz4_raw` |
#' | `parquet_compression_level` | `3` | Level for codecs that have one |
#' | `parquet_row_group_size` | `122880` | Rows per row group |
#' | `parquet_row_group_size_bytes` | unset | Bytes per row group, as an alternative to rows |
#' | `parquet_version` | `1` | Parquet format version, `1` or `2` |
#' | `per_thread_output` | `false` | One output file per thread during a parallel insert |
#' | `require_commit_message` | `false` | Refuse to commit a snapshot without a commit message |
#' | `rewrite_delete_threshold` | `0.95` | Deleted fraction of a file above which [rewrite_data_files()] rewrites it |
#' | `skip_stats_columns` | none | Table scope only: a column whose min/max bounds are not recorded, for a wide payload column no filter ever touches; set it by name, and [reset_ducklake_option()] records bounds again for later writes |
#' | `sort_on_insert` | `true` | Sort inserted rows by the table's sort keys (see [set_table_sorting()]) |
#' | `target_file_size` | `512MB` | Target data file size for inserts and compaction |
#' | `write_deletion_vectors` | `false` | Write Iceberg V3 deletion vectors instead of positional delete files |
#'
#' `created_by`, `data_path`, and `version` also appear in
#' [get_ducklake_options()] but describe the lake rather than configure it.
#' Retention settings (`expire_older_than`, `delete_older_than`) take
#' interval strings such as `"90 days"`.
#'
#' @returns Invisibly returns `NULL`.
#' @family options
#' @export
#'
#' @seealso [get_ducklake_options()], [reset_ducklake_option()],
#'   [set_inlining_row_limit()]
#'
#' @examplesIf ducklake_extension_available()
#' lake_dir <- tempfile("setopt_lake_")
#' dir.create(lake_dir)
#' attach_ducklake("setopt_lake", lake_path = lake_dir)
#' create_table(mtcars, "cars")
#'
#' # Smaller files at some write cost, lake-wide
#' set_ducklake_option("parquet_compression", "zstd")
#'
#' # Skip one table during compaction
#' set_ducklake_option("auto_compact", FALSE, table_name = "cars")
#'
#' # Make every snapshot carry a commit message (constrains later writes)
#' set_ducklake_option("require_commit_message", TRUE)
#'
#' detach_ducklake("setopt_lake", shutdown = TRUE)
#' unlink(lake_dir, recursive = TRUE)
set_ducklake_option <- function(option,
                                value,
                                table_name = NULL,
                                schema_name = NULL,
                                ducklake_name = NULL) {
  conn <- get_ducklake_connection()
  ducklake_name <- infer_ducklake_name(ducklake_name, conn)
  if (!is.null(table_name)) {
    ref <- resolve_table_ref(table_name, schema_name)
    table_name <- ref$table
    schema_name <- ref$schema
    if (!is.null(ref$lake)) {
      ducklake_name <- ref$lake
    }
  }

  if (!is.character(option) || length(option) != 1 ||
      !grepl("^[a-z][a-z0-9_]*$", option)) {
    cli::cli_abort(
      "{.arg option} must be a single option name in snake_case."
    )
  }

  if (!is.null(table_name)) {
    # ALTER TABLE ... SET persists the same row as set_option(table_name =>)
    # and, unlike it, is accepted on a table created in the open transaction
    db_execute(
      sprintf(
        "ALTER TABLE %s SET (%s);",
        quote_ident(qualified_table(ducklake_name, schema_name, table_name), conn),
        render_option_assignments(stats::setNames(list(value), option))
      ),
      conn = conn
    )
  } else {
    db_execute(
      sprintf(
        "CALL %s.set_option(%s, %s%s);",
        quote_ident(ducklake_name, conn),
        quote_sql(option),
        render_option_value(value),
        option_scope_args(NULL, schema_name)
      ),
      conn = conn
    )
  }

  scope <- if (!is.null(table_name)) {
    "table {.val {table_name}}"
  } else if (!is.null(schema_name)) {
    "schema {.val {schema_name}}"
  } else {
    "lake {.val {ducklake_name}}"
  }
  dl_inform(paste0(
    "Option {.val {option}} set to {.val {value}} for ", scope, "."
  ))

  invisible(NULL)
}

#' Remove a table's override of a DuckLake option
#'
#' Drops the table-scoped value set with [set_ducklake_option()] or
#' [create_table()], so the schema or lake-wide setting, or DuckLake's
#' default, applies to the table again. Runs `ALTER TABLE ... RESET`, the
#' one reset DuckLake offers: a lake-wide or schema option is changed by
#' setting it again. Resetting an option the table does not override does
#' nothing. Like the setter, this works on a table created in the open
#' transaction.
#'
#' @param option Name of the option, as for [set_ducklake_option()].
#' @param table_name The table, optionally qualified as `"schema.table"`.
#' @param schema_name Optional schema name that qualifies `table_name`.
#' @param ducklake_name Optional name of the attached DuckLake catalog. If
#'   `NULL`, the current database is used.
#'
#' @returns Invisibly returns `NULL`.
#' @family options
#' @export
#'
#' @seealso [set_ducklake_option()], [get_ducklake_options()]
#'
#' @examplesIf ducklake_extension_available()
#' lake_dir <- tempfile("resetopt_lake_")
#' dir.create(lake_dir)
#' attach_ducklake("resetopt_lake", lake_path = lake_dir)
#' create_table(mtcars, "cars", options = list(parquet_compression = "zstd"))
#'
#' # Back to the lake-wide codec
#' reset_ducklake_option("parquet_compression", table_name = "cars")
#'
#' detach_ducklake("resetopt_lake", shutdown = TRUE)
#' unlink(lake_dir, recursive = TRUE)
reset_ducklake_option <- function(option,
                                  table_name,
                                  schema_name = NULL,
                                  ducklake_name = NULL) {
  conn <- get_ducklake_connection()
  ducklake_name <- infer_ducklake_name(ducklake_name, conn)
  if (missing(table_name) || is.null(table_name)) {
    cli::cli_abort(c(
      "{.arg table_name} is required.",
      "i" = "DuckLake resets table-scoped options only; a lake-wide or schema option is changed by setting it again with {.fun set_ducklake_option}."
    ))
  }
  if (!is.character(option) || length(option) != 1 ||
      !grepl("^[a-z][a-z0-9_]*$", option)) {
    cli::cli_abort(
      "{.arg option} must be a single option name in snake_case."
    )
  }
  ref <- resolve_table_ref(table_name, schema_name)
  if (!is.null(ref$lake)) {
    ducklake_name <- ref$lake
  }

  db_execute(
    sprintf(
      "ALTER TABLE %s RESET (%s);",
      quote_ident(qualified_table(ducklake_name, ref$schema, ref$table), conn),
      option
    ),
    conn = conn
  )
  dl_inform("Option {.val {option}} reset for table {.val {table_name}}.")

  invisible(NULL)
}

#' List the options set on a DuckLake
#'
#' Reads the configuration options recorded in the metadata catalog,
#' including their scope (global, schema, or table).
#'
#' @param ducklake_name Optional name of the attached DuckLake catalog. If
#'   `NULL`, the current database is used.
#'
#' @returns A data frame with one row per option setting, including
#'   `option_name`, `value`, `scope` (`GLOBAL`, `SCHEMA`, or `TABLE`), and
#'   `scope_entry`. Options left at their defaults are not listed.
#' @family options
#' @export
#'
#' @seealso [set_ducklake_option()]
#'
#' @examplesIf ducklake_extension_available()
#' lake_dir <- tempfile("getopt_lake_")
#' dir.create(lake_dir)
#' attach_ducklake("getopt_lake", lake_path = lake_dir)
#'
#' set_ducklake_option("parquet_compression", "zstd")
#' get_ducklake_options()
#'
#' detach_ducklake("getopt_lake", shutdown = TRUE)
#' unlink(lake_dir, recursive = TRUE)
get_ducklake_options <- function(ducklake_name = NULL) {
  conn <- get_ducklake_connection()
  ducklake_name <- infer_ducklake_name(ducklake_name, conn)

  DBI::dbGetQuery(
    conn,
    sprintf("SELECT * FROM ducklake_options(%s);", quote_sql(ducklake_name))
  )
}

#' Render an R value as a set_option() SQL literal
#'
#' @noRd
render_option_value <- function(value) {
  if (length(value) != 1 || is.na(value)) {
    cli::cli_abort("{.arg value} must be a single non-missing value.")
  }
  if (is.logical(value)) {
    if (value) "true" else "false"
  } else if (is.numeric(value)) {
    format(value, scientific = FALSE)
  } else {
    quote_sql(as.character(value))
  }
}

#' Render a named list of options as `ALTER TABLE ... SET` assignments
#'
#' Validates the names (snake_case) and each value (through
#' `render_option_value()`), so [create_table()] can check its `options`
#' before anything is created.
#'
#' @param options A named list of option values.
#' @returns A string such as `parquet_compression = 'zstd', auto_compact = false`.
#' @noRd
render_option_assignments <- function(options) {
  if (!is.list(options) || length(options) == 0 || is.null(names(options)) ||
      any(is.na(names(options)) | !nzchar(names(options)))) {
    cli::cli_abort(
      "{.arg options} must be a named list of option values, such as {.code list(parquet_compression = \"zstd\")}."
    )
  }
  bad <- !grepl("^[a-z][a-z0-9_]*$", names(options))
  if (any(bad)) {
    cli::cli_abort(
      "Option name{?s} must be in snake_case: {.val {names(options)[bad]}}."
    )
  }
  values <- vapply(options, render_option_value, character(1))
  paste(sprintf("%s = %s", names(options), values), collapse = ", ")
}

#' The lake.schema.table path of a table, for an ALTER statement
#'
#' `ALTER TABLE` names its table rather than taking the lake as an
#' argument, so the path is spelled out in full; DuckLake's default schema
#' is `main` on every backend.
#' @noRd
qualified_table <- function(ducklake_name, schema_name, table_name) {
  paste(
    c(
      ducklake_name,
      if (is.null(schema_name)) "main" else schema_name,
      table_name
    ),
    collapse = "."
  )
}

#' Render optional schema/table scoping for set_option()
#'
#' @noRd
option_scope_args <- function(table_name, schema_name) {
  paste0(
    if (!is.null(schema_name)) {
      sprintf(", schema => %s", quote_sql(schema_name))
    } else {
      ""
    },
    if (!is.null(table_name)) {
      sprintf(", table_name => %s", quote_sql(table_name))
    } else {
      ""
    }
  )
}
