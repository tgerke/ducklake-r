# Catalog format versions: DUCKLAKE_VERSION on attach, AUTOMATIC_MIGRATION
# from 1.0 to 1.1, the format version get_ducklake_info() reports, the
# format attach_ducklake() asks for when none is named, and its refusal of
# a format the package does not support

# A lake that does not exist yet, for a test to attach by hand
format_lake_spec <- function() {
  skip_if_no_ducklake()
  name <- paste0("fmtlake_", sample.int(.Machine$integer.max, 1))
  dir <- normalize_lake_path(tempfile("format_"))
  list(name = name, dir = dir, catalog = file.path(dir, paste0(name, ".ducklake")))
}

cleanup_format_lake <- function(lake) {
  tryCatch(detach_ducklake(lake$name), error = function(e) NULL)
  unlink(lake$dir, recursive = TRUE)
}

# attach_ducklake() with the lake reporting `version` as its catalog
# format. The DuckLake extension for duckdb 2.0 refuses to create or open a
# catalog in a format it does not know, so there is no such lake to attach.
attach_reporting <- function(version, ...) {
  local_mocked_bindings(lake_format_version = function(...) version)
  attach_ducklake(...)
}

# cli wraps an error at the console width, so the breaks are collapsed
# before more than one word is matched
one_line <- function(condition) {
  gsub("\\s+", " ", conditionMessage(condition))
}

attached_databases <- function() {
  DBI::dbGetQuery(
    get_ducklake_connection(),
    "SELECT database_name FROM duckdb_databases()"
  )$database_name
}

current_database <- function() {
  DBI::dbGetQuery(get_ducklake_connection(), "SELECT current_database() AS db")$db
}

test_that("build_attach_sql renders DUCKLAKE_VERSION", {
  sql <- build_attach_sql(
    "lake", "/data", "duckdb", NULL,
    read_only = FALSE, ducklake_version = "1.0"
  )
  expect_match(sql, "DUCKLAKE_VERSION '1.0'", fixed = TRUE)

  sql <- build_attach_sql(
    "lake", "/data", "duckdb", NULL,
    read_only = FALSE, ducklake_version = "1.1", automatic_migration = TRUE
  )
  expect_match(sql, "DUCKLAKE_VERSION '1.1', AUTOMATIC_MIGRATION", fixed = TRUE)

  sql <- build_attach_sql("lake", "/data", "duckdb", NULL, read_only = FALSE)
  expect_no_match(sql, "DUCKLAKE_VERSION")
})

test_that("build_attach_sql accepts only the strings 1.0 and 1.1", {
  for (bad in list("1.2", "0.4", 1.1, c("1.0", "1.1"), NA_character_)) {
    expect_error(
      build_attach_sql(
        "lake", "/data", "duckdb", NULL,
        read_only = FALSE, ducklake_version = bad
      ),
      "must be the string"
    )
  }
})

test_that("a lake created at version 1.0 migrates to 1.1 once, and never back", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("dplyr")

  lake <- create_temp_ducklake(ducklake_version = "1.0")
  on.exit(cleanup_temp_ducklake(lake), add = TRUE)
  expect_equal(get_ducklake_info()$format_version, "1.0")

  create_table(mtcars, "cars")
  snapshots_before <- nrow(list_table_snapshots())

  # Requesting 1.1 without migration is DuckLake's error, not a new lake
  detach_ducklake(lake$ducklake_name)
  expect_error(
    attach_ducklake(
      lake$ducklake_name, lake_path = lake$lake_path, ducklake_version = "1.1"
    ),
    "AUTOMATIC_MIGRATION"
  )

  # Without a version the lake opens in the format it has
  attach_ducklake(lake$ducklake_name, lake_path = lake$lake_path)
  expect_equal(get_ducklake_info()$format_version, "1.0")

  # Migration runs on the attach, keeps the data and the history, and
  # writes no snapshot of its own
  detach_ducklake(lake$ducklake_name)
  attach_ducklake(
    lake$ducklake_name, lake_path = lake$lake_path, automatic_migration = TRUE
  )
  expect_equal(get_ducklake_info()$format_version, "1.1")
  expect_equal(nrow(dplyr::collect(get_ducklake_table("cars"))), 32)
  expect_equal(nrow(list_table_snapshots()), snapshots_before)

  # Later attaches need nothing, and a downgrade is refused
  detach_ducklake(lake$ducklake_name)
  attach_ducklake(lake$ducklake_name, lake_path = lake$lake_path)
  expect_equal(get_ducklake_info()$format_version, "1.1")
  detach_ducklake(lake$ducklake_name)
  expect_error(
    attach_ducklake(
      lake$ducklake_name, lake_path = lake$lake_path, ducklake_version = "1.0"
    ),
    "downgrade"
  )
})

test_that("a SQLite catalog takes a version and migrates the same way", {
  skip_if_no_ducklake()
  skip_if_not_installed("duckdb")
  skip_if_not_installed("dplyr")

  temp_dir <- tempfile("test_sqlite_version")
  dir.create(temp_dir, showWarnings = FALSE, recursive = TRUE)
  sqlite_catalog <- file.path(temp_dir, "metadata.sqlite")
  sqlite_data <- file.path(temp_dir, "data")
  dir.create(sqlite_data, showWarnings = FALSE, recursive = TRUE)

  tryCatch(
    {
      attach_ducklake(
        "sqlite_version_lake",
        backend = "sqlite",
        catalog_connection_string = sqlite_catalog,
        lake_path = sqlite_data,
        ducklake_version = "1.0"
      )
      expect_equal(get_ducklake_info()$format_version, "1.0")
      create_table(mtcars, "cars")

      detach_ducklake("sqlite_version_lake")
      attach_ducklake(
        "sqlite_version_lake",
        backend = "sqlite",
        catalog_connection_string = sqlite_catalog,
        lake_path = sqlite_data,
        automatic_migration = TRUE
      )
      expect_equal(get_ducklake_info()$format_version, "1.1")
      expect_equal(nrow(dplyr::collect(get_ducklake_table("cars"))), 32)

      detach_ducklake("sqlite_version_lake", shutdown = TRUE)
    },
    finally = {
      unlink(temp_dir, recursive = TRUE)
    }
  )
})

test_that("lake_format_version() reads the format, and gives NA when it cannot", {
  lake <- create_temp_ducklake(ducklake_version = "1.0")
  on.exit(cleanup_temp_ducklake(lake), add = TRUE)

  expect_equal(lake_format_version(lake$ducklake_name), "1.0")
  expect_true(is.na(lake_format_version("no_lake_of_this_name")))
})

test_that("with no version named, a new local catalog and a migration ask for 1.1", {
  lake <- format_lake_spec()
  on.exit(cleanup_format_lake(lake), add = TRUE)
  other <- format_lake_spec()
  on.exit(cleanup_format_lake(other), add = TRUE)

  statements <- character()
  run <- db_execute
  local_mocked_bindings(
    db_execute = function(sql, ...) {
      statements <<- c(statements, sql)
      run(sql, ...)
    }
  )
  attach_statement <- function(...) {
    statements <<- character()
    attach_ducklake(...)
    grep("^ATTACH", statements, value = TRUE)
  }

  sql <- attach_statement(lake$name, lake_path = lake$dir)
  expect_match(sql, "DUCKLAKE_VERSION '1.1'", fixed = TRUE)
  detach_ducklake(lake$name)

  # An existing catalog gets no version: naming 1.1 would refuse a 1.0 lake
  sql <- attach_statement(lake$name, lake_path = lake$dir)
  expect_length(sql, 1)
  expect_no_match(sql, "DUCKLAKE_VERSION")
  detach_ducklake(lake$name)

  # A migration names its target, or DuckLake picks the newest format it knows
  sql <- attach_statement(lake$name, lake_path = lake$dir, automatic_migration = TRUE)
  expect_match(sql, "DUCKLAKE_VERSION '1.1', AUTOMATIC_MIGRATION", fixed = TRUE)
  detach_ducklake(lake$name)

  sql <- attach_statement(other$name, lake_path = other$dir, ducklake_version = "1.0")
  expect_match(sql, "DUCKLAKE_VERSION '1.0'", fixed = TRUE)
})

test_that("a new catalog on a server gets no version, a migration there does", {
  on.exit(detach_ducklake("pg_format_lake"), add = TRUE)

  statements <- character()
  local_mocked_bindings(
    db_execute = function(sql, ...) {
      statements <<- c(statements, sql)
      invisible(0)
    }
  )
  attach_statement <- function(...) {
    statements <<- character()
    attach_ducklake(
      "pg_format_lake",
      backend = "postgres",
      catalog_connection_string = "dbname=lakes",
      lake_path = "s3://lakes/pg_format_lake",
      commit_message = NULL,
      ...
    )
    grep("^ATTACH", statements, value = TRUE)
  }

  # Whether the lake exists is not known before the ATTACH
  sql <- attach_statement()
  expect_length(sql, 1)
  expect_no_match(sql, "DUCKLAKE_VERSION")

  sql <- attach_statement(automatic_migration = TRUE)
  expect_match(sql, "DUCKLAKE_VERSION '1.1', AUTOMATIC_MIGRATION", fixed = TRUE)

  # So a refusal there cannot say whether the call created the lake
  local_mocked_bindings(lake_format_version = function(...) "2.0")
  err <- expect_error(attach_statement(), "catalog format")
  expect_match(one_line(err), "If this call created the lake", fixed = TRUE)
})

test_that("attach_ducklake() refuses a catalog format the package does not support", {
  skip_if_not_installed("dplyr")
  lake <- format_lake_spec()
  on.exit(cleanup_format_lake(lake), add = TRUE)
  home <- current_database()

  err <- expect_error(
    attach_reporting("2.0", lake$name, lake_path = lake$dir),
    "catalog format"
  )
  msg <- one_line(err)
  expect_match(msg, 'catalog format "2.0"', fixed = TRUE)
  expect_match(msg, 'supports formats "1.0" and "1.1"', fixed = TRUE)
  expect_match(msg, 'ducklake_version = "1.1"', fixed = TRUE)
  expect_match(msg, "detached again", fixed = TRUE)
  expect_match(msg, basename(lake$catalog), fixed = TRUE)

  # The session is as it was before the call
  expect_false(lake$name %in% attached_databases())
  expect_null(get_ducklake_env()$lakes[[lake$name]])
  expect_equal(current_database(), home)

  # The catalog the call created is still on disk, with snapshot 0 unlabeled
  expect_true(file.exists(lake$catalog))
  attach_ducklake(lake$name, lake_path = lake$dir)
  expect_equal(get_ducklake_info()$format_version, "1.1")
  expect_true(is.na(list_table_snapshots()$commit_message))
})

test_that("a development label is refused as it reads, and an existing lake is not called new", {
  skip_if_not_installed("dplyr")
  lake <- format_lake_spec()
  on.exit(cleanup_format_lake(lake), add = TRUE)

  attach_ducklake(lake$name, lake_path = lake$dir)
  create_table(mtcars, "cars")
  detach_ducklake(lake$name)

  err <- expect_error(
    attach_reporting("2.0-dev1", lake$name, lake_path = lake$dir),
    "catalog format"
  )
  msg <- one_line(err)
  expect_match(msg, 'catalog format "2.0-dev1"', fixed = TRUE)
  expect_no_match(msg, "created the catalog")
  expect_false(lake$name %in% attached_databases())

  attach_ducklake(lake$name, lake_path = lake$dir)
  expect_equal(nrow(dplyr::collect(get_ducklake_table("cars"))), 32)
})

test_that("a refusal inside an open transaction leaves the transaction usable", {
  skip_if_not_installed("dplyr")
  lake <- create_temp_ducklake()
  on.exit(cleanup_temp_ducklake(lake), add = TRUE)
  other <- format_lake_spec()
  on.exit(cleanup_format_lake(other), add = TRUE)

  suppressMessages(with_transaction({
    create_table(data.frame(id = 1:2), "before_refusal")
    expect_error(
      attach_reporting("2.0", other$name, lake_path = other$dir),
      "catalog format"
    )
    create_table(data.frame(id = 3L), "after_refusal")
  }))

  expect_false(other$name %in% attached_databases())
  expect_equal(current_database(), lake$ducklake_name)
  expect_equal(nrow(dplyr::collect(get_ducklake_table("before_refusal"))), 2)
  expect_equal(nrow(dplyr::collect(get_ducklake_table("after_refusal"))), 1)
})

test_that("a SQLite catalog in an unsupported format is refused and detached", {
  skip_if_no_ducklake()

  temp_dir <- tempfile("test_sqlite_format")
  dir.create(temp_dir, showWarnings = FALSE, recursive = TRUE)
  sqlite_catalog <- file.path(temp_dir, "metadata.sqlite")
  sqlite_data <- file.path(temp_dir, "data")
  dir.create(sqlite_data, showWarnings = FALSE, recursive = TRUE)

  tryCatch(
    {
      err <- expect_error(
        attach_reporting(
          "2.0", "sqlite_format_lake",
          backend = "sqlite",
          catalog_connection_string = sqlite_catalog,
          lake_path = sqlite_data
        ),
        "catalog format"
      )
      expect_match(one_line(err), "metadata.sqlite", fixed = TRUE)
      expect_false("sqlite_format_lake" %in% attached_databases())
      expect_true(file.exists(sqlite_catalog))

      # Detached in full: the same file attaches again
      attach_ducklake(
        "sqlite_format_lake",
        backend = "sqlite",
        catalog_connection_string = sqlite_catalog,
        lake_path = sqlite_data
      )
      expect_equal(get_ducklake_info()$format_version, "1.1")

      detach_ducklake("sqlite_format_lake", shutdown = TRUE)
    },
    finally = {
      unlink(temp_dir, recursive = TRUE)
    }
  )
})

test_that("a lake attached before the call is checked and left attached", {
  lake <- format_lake_spec()
  on.exit(cleanup_format_lake(lake), add = TRUE)
  conn <- get_ducklake_connection()

  attach_ducklake(lake$name, lake_path = lake$dir)
  detach_ducklake(lake$name)
  DBI::dbExecute(
    conn,
    build_attach_sql(lake$name, lake$dir, "duckdb", NULL, read_only = FALSE)
  )
  home <- current_database()

  err <- expect_error(
    attach_reporting("2.0", lake$name, lake_path = lake$dir),
    "catalog format"
  )
  expect_match(one_line(err), "stays attached", fixed = TRUE)
  expect_true(lake$name %in% attached_databases())
  expect_equal(current_database(), home)
  expect_null(get_ducklake_env()$lakes[[lake$name]])

  # In a format the package supports, the call takes the lake over
  attach_ducklake(lake$name, lake_path = lake$dir)
  expect_equal(current_database(), lake$name)
  expect_equal(get_ducklake_env()$lakes[[lake$name]]$backend, "duckdb")
})

test_that("a database of another type under the name is not read for a format", {
  skip_if_not_installed("duckdb")
  conn <- get_ducklake_connection()
  lake_path <- tempfile("plain_format_")
  DBI::dbExecute(conn, "ATTACH ':memory:' AS plain_format_db;")
  on.exit(
    {
      detach_ducklake("plain_format_db")
      unlink(lake_path, recursive = TRUE)
    },
    add = TRUE
  )

  # The read would be a failed statement, which aborts an open transaction
  local_mocked_bindings(
    lake_format_version = function(...) stop("read a format from a plain database")
  )
  expect_no_error(attach_ducklake("plain_format_db", lake_path = lake_path))
  expect_equal(current_database(), "plain_format_db")
})

test_that("a format that cannot be read lets the attach stand", {
  lake <- format_lake_spec()
  on.exit(cleanup_format_lake(lake), add = TRUE)

  expect_no_error(
    attach_reporting(NA_character_, lake$name, lake_path = lake$dir)
  )
  expect_true(lake$name %in% attached_databases())
  expect_equal(get_ducklake_info()$format_version, "1.1")
})

test_that("a refusal says so when the lake could not be detached", {
  lake <- format_lake_spec()
  on.exit(cleanup_format_lake(lake), add = TRUE)

  run <- db_execute
  local_mocked_bindings(
    lake_format_version = function(...) "2.0",
    db_execute = function(sql, ...) {
      if (grepl("^DETACH", sql)) {
        stop("simulated detach failure")
      }
      run(sql, ...)
    }
  )
  err <- expect_error(
    attach_ducklake(lake$name, lake_path = lake$dir),
    "catalog format"
  )
  expect_match(one_line(err), "could not be detached", fixed = TRUE)
  expect_true(lake$name %in% attached_databases())
})
