# A lake whose name is a DuckDB keyword
#
# attach_ducklake() quotes the name in its ATTACH. These tests cover the
# statements that name the lake as an identifier after that: CALL
# <lake>.set_commit_message(), CALL <lake>.set_option(), and CHECKPOINT
# <lake>. Written bare, `primary` and `order` (reserved keywords) and
# `left` (a type_function keyword) are parser errors in all three. `trial`
# is no keyword, and a lake of that name has to behave the same.

lake_names <- c("primary", "left", "order", "trial")

# Attach a new lake under `name`, run `body()`, and detach it again
with_named_lake <- function(name, body, ...) {
  lake_dir <- tempfile(paste0("named_lake_", name, "_"))
  old <- options(ducklake.verbose = FALSE)
  on.exit({
    options(old)
    detach_ducklake(name)
    unlink(lake_dir, recursive = TRUE)
  }, add = TRUE)
  attach_ducklake(name, lake_path = lake_dir, ...)
  body()
}

test_that("a lake named with a keyword records its commit metadata", {
  skip_if_no_ducklake()

  for (name in lake_names) {
    with_named_lake(name, function() {
      # commit_transaction() builds the CALL two ways, with and without
      # extra info
      expect_no_warning(
        with_transaction(
          create_table(data.frame(id = 1:3), "readings"),
          author = "Ann",
          commit_message = "Load readings",
          commit_extra_info = '{"run": 1}'
        )
      )
      begin_transaction()
      rows_insert(get_ducklake_table("readings"), data.frame(id = 4L), by = "id")
      expect_no_warning(
        commit_transaction(author = "Bob", commit_message = "Add a reading")
      )

      snapshots <- list_table_snapshots("readings")
      snapshots <- snapshots[order(snapshots$snapshot_id), ]
      expect_equal(snapshots$author, c("Ann", "Bob"), info = name)
      expect_equal(
        snapshots$commit_message, c("Load readings", "Add a reading"),
        info = name
      )
      expect_equal(snapshots$commit_extra_info, c('{"run": 1}', NA), info = name)
    })
  }
})

test_that("a lake named with a keyword takes options at every scope", {
  skip_if_no_ducklake()

  for (name in lake_names) {
    with_named_lake(name, function() {
      create_table(data.frame(id = 1:3), "readings")

      set_ducklake_option("parquet_compression", "zstd")
      set_ducklake_option("parquet_compression", "gzip", schema_name = "main")
      set_inlining_row_limit(5, schema_name = "main")
      set_inlining_row_limit(7, table_name = "readings")

      options_set <- get_ducklake_options()
      compression <- options_set[options_set$option_name == "parquet_compression", ]
      expect_equal(
        compression$value[order(compression$scope)], c("zstd", "gzip"),
        info = name
      )
      expect_equal(sort(compression$scope), c("GLOBAL", "SCHEMA"), info = name)
      expect_equal(get_inlining_row_limit(schema_name = "main"), 5L, info = name)
      expect_equal(get_inlining_row_limit(table_name = "readings"), 7L, info = name)
    })
  }
})

test_that("a lake named with a keyword checkpoints", {
  # CHECKPOINT's file-cleanup step cannot reopen a DuckDB-file catalog on
  # Windows while the lake is attached (see ?checkpoint_ducklake)
  skip_on_os("windows")
  skip_if_no_ducklake()

  for (name in lake_names) {
    # The limit is set here so that the three rows are inlined whatever the
    # session's default is
    with_named_lake(name, data_inlining_row_limit = 10, body = function() {
      create_table(data.frame(id = 1:3), "readings")
      expect_equal(nrow(list_ducklake_files("readings")), 0, info = name)

      # By the name given and by the database in use
      expect_no_error(checkpoint_ducklake(name))
      expect_no_error(checkpoint_ducklake())

      # The checkpoint flushed the inlined rows to a Parquet file
      expect_equal(nrow(list_ducklake_files("readings")), 1, info = name)
    })
  }
})

test_that("set_ducklake_option() quotes a keyword and writes any other lake name as it was", {
  skip_if_not_installed("duckdb")

  statements <- character()
  local_mocked_bindings(
    db_execute = function(sql, ...) {
      statements <<- c(statements, sql)
      invisible(0)
    }
  )
  old <- options(ducklake.verbose = FALSE)
  on.exit(options(old), add = TRUE)

  set_ducklake_option("parquet_compression", "zstd", ducklake_name = "primary")
  set_ducklake_option("parquet_compression", "zstd", ducklake_name = "trial")
  set_ducklake_option(
    "auto_compact", FALSE, schema_name = "main", ducklake_name = "left"
  )

  expect_equal(
    statements,
    c(
      "CALL \"primary\".set_option('parquet_compression', 'zstd');",
      "CALL trial.set_option('parquet_compression', 'zstd');",
      "CALL \"left\".set_option('auto_compact', false, schema => 'main');"
    )
  )
})
