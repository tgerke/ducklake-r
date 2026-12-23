# attach_ducklake() refuses two kinds of call before the ATTACH: one that
# cannot create a lake (create = FALSE, read_only = TRUE, or a snapshot
# pin) when its local catalog file does not exist, and a metadata_schema
# other than "main" on a SQLite catalog. DuckLake refuses them as well, all
# but the read-only one after it has created an empty catalog file.

# A lake that does not exist, alone under a root, so that anything a call
# leaves behind shows in a listing of the root
missing_lake_spec <- function() {
  root <- normalize_lake_path(tempfile("refusal_"))
  dir.create(root)
  name <- paste0("nolake_", sample.int(.Machine$integer.max, 1))
  dir <- file.path(root, "lake")
  list(
    name = name, root = root, dir = dir,
    catalog = file.path(dir, paste0(name, ".ducklake")),
    sqlite_catalog = file.path(root, "catalogs", "metadata.sqlite")
  )
}

cleanup_missing_lake <- function(lake) {
  tryCatch(detach_ducklake(lake$name), error = function(e) NULL)
  unlink(lake$root, recursive = TRUE)
}

attach_sqlite <- function(lake, ...) {
  attach_ducklake(
    lake$name, lake_path = lake$dir, backend = "sqlite",
    catalog_connection_string = lake$sqlite_catalog, ...
  )
}

left_under <- function(root) {
  list.files(
    root, all.files = TRUE, no.. = TRUE, recursive = TRUE, include.dirs = TRUE
  )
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

# The calls that cannot create a lake, with the argument each error names
non_creating <- list(
  list(args = list(create = FALSE), named = "create = FALSE"),
  list(args = list(read_only = TRUE), named = "read_only = TRUE"),
  list(args = list(snapshot_version = 0), named = "snapshot_version"),
  list(args = list(snapshot_time = "2026-01-01 00:00:00"), named = "snapshot_time")
)

test_that("a call that cannot create a lake is refused when the catalog file is missing", {
  skip_if_not_installed("duckdb")
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)

  for (case in non_creating) {
    err <- expect_error(
      do.call(attach_ducklake, c(list(lake$name, lake_path = lake$dir), case$args)),
      "Cannot find a catalog file"
    )
    msg <- one_line(err)
    expect_match(msg, basename(lake$catalog), fixed = TRUE)
    expect_match(msg, case$named, fixed = TRUE)
    # The path was put together from two arguments, and the error says so
    expect_match(msg, "ducklake_name", fixed = TRUE)

    # Nothing is created, the lake directory included
    expect_length(left_under(lake$root), 0)
    expect_false(lake$name %in% attached_databases())
    expect_null(get_ducklake_env()$lakes[[lake$name]])
  }
})

test_that("a missing SQLite catalog file is refused the same way", {
  skip_if_not_installed("duckdb")
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)

  for (case in non_creating) {
    err <- expect_error(
      do.call(attach_sqlite, c(list(lake), case$args)),
      "Cannot find a catalog file"
    )
    msg <- one_line(err)
    expect_match(msg, basename(lake$sqlite_catalog), fixed = TRUE)
    expect_match(msg, case$named, fixed = TRUE)
    expect_no_match(msg, "ducklake_name")
    expect_length(left_under(lake$root), 0)
  }
})

test_that("a refused call leaves the path clear for the attach that creates the lake", {
  skip_if_no_ducklake()
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)

  expect_error(
    attach_ducklake(lake$name, lake_path = lake$dir, create = FALSE),
    "Cannot find a catalog file"
  )
  expect_error(
    attach_ducklake(lake$name, lake_path = lake$dir, snapshot_version = 0),
    "Cannot find a catalog file"
  )

  statements <- character()
  run <- db_execute
  local_mocked_bindings(
    db_execute = function(sql, ...) {
      statements <<- c(statements, sql)
      run(sql, ...)
    }
  )
  attach_ducklake(lake$name, lake_path = lake$dir, author = "Data Engineer")

  # An empty catalog file would have passed for a lake that already exists:
  # no format named in the ATTACH, and snapshot 0 left without a label
  sql <- grep("^ATTACH", statements, value = TRUE)
  expect_match(sql, "DUCKLAKE_VERSION '1.1'", fixed = TRUE)
  snaps <- list_table_snapshots()
  expect_equal(snaps$author, "Data Engineer")
  expect_equal(snaps$commit_message, "Create lake")
})

test_that("a refused call leaves the path clear on a SQLite catalog too", {
  skip_if_no_ducklake()
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)

  expect_error(attach_sqlite(lake, create = FALSE), "Cannot find a catalog file")
  expect_error(attach_sqlite(lake, snapshot_version = 0), "Cannot find a catalog file")
  expect_false(file.exists(lake$sqlite_catalog))

  statements <- character()
  run <- db_execute
  local_mocked_bindings(
    db_execute = function(sql, ...) {
      statements <<- c(statements, sql)
      run(sql, ...)
    }
  )
  attach_sqlite(lake, author = "Data Engineer")

  sql <- grep("^ATTACH", statements, value = TRUE)
  expect_match(sql, "DUCKLAKE_VERSION '1.1'", fixed = TRUE)
  snaps <- list_table_snapshots()
  expect_equal(snaps$author, "Data Engineer")
  expect_equal(snaps$commit_message, "Create lake")
})

test_that("a refusal leaves an open transaction usable", {
  skip_if_not_installed("dplyr")
  home <- create_temp_ducklake()
  on.exit(cleanup_temp_ducklake(home), add = TRUE)
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)

  # DuckLake's own refusal is a failed statement, which aborts the
  # transaction and loses the table created before it
  suppressMessages(with_transaction({
    create_table(data.frame(id = 1:2), "before_refusal")
    for (case in non_creating) {
      expect_error(
        do.call(attach_ducklake, c(list(lake$name, lake_path = lake$dir), case$args)),
        "Cannot find a catalog file"
      )
    }
    create_table(data.frame(id = 3L), "after_refusal")
  }))

  expect_equal(current_database(), home$ducklake_name)
  expect_equal(nrow(dplyr::collect(get_ducklake_table("before_refusal"))), 2)
  expect_equal(nrow(dplyr::collect(get_ducklake_table("after_refusal"))), 1)
})

test_that("an existing lake opens through each of those calls", {
  skip_if_no_ducklake()
  skip_if_not_installed("dplyr")
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)

  attach_ducklake(lake$name, lake_path = lake$dir)
  create_table(data.frame(id = 1:3), "t")
  detach_ducklake(lake$name)

  for (args in list(
    list(create = FALSE), list(read_only = TRUE),
    list(snapshot_version = 1), list(snapshot_time = Sys.time())
  )) {
    do.call(attach_ducklake, c(list(lake$name, lake_path = lake$dir), args))
    expect_equal(nrow(dplyr::collect(get_ducklake_table("t"))), 3)
    detach_ducklake(lake$name)
  }
})

test_that("a call that cannot create a lake creates no data directory", {
  skip_if_no_ducklake()
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)
  catalog <- file.path(lake$root, "catalogs", "lake.ducklake")
  attach_split <- function(...) {
    attach_ducklake(
      lake$name, lake_path = lake$dir, catalog_connection_string = catalog, ...
    )
  }

  # A creating attach makes the directories it needs
  attach_split()
  expect_true(dir.exists(lake$dir))
  detach_ducklake(lake$name)

  # An existing lake attaches without its data directory, as on a machine
  # that reads the catalog only, and opening it does not make one
  unlink(lake$dir, recursive = TRUE)
  for (case in non_creating[1:3]) {
    do.call(attach_split, case$args)
    expect_equal(current_database(), lake$name)
    expect_false(dir.exists(lake$dir))
    detach_ducklake(lake$name)
  }
})

test_that("a catalog on a server or on object storage is left to DuckLake", {
  on.exit(detach_ducklake("unchecked_lake"), add = TRUE)

  statements <- character()
  local_mocked_bindings(
    db_execute = function(sql, ...) {
      statements <<- c(statements, sql)
      invisible(0)
    }
  )
  attach_statement <- function(...) {
    statements <<- character()
    attach_ducklake("unchecked_lake", ..., commit_message = NULL)
    grep("^ATTACH", statements, value = TRUE)
  }

  # Whether the lake exists cannot be read before the ATTACH
  for (case in non_creating[1:3]) {
    sql <- do.call(attach_statement, c(
      list(
        backend = "postgres",
        catalog_connection_string = "dbname=lakes",
        lake_path = "s3://lakes/unchecked_lake"
      ),
      case$args
    ))
    expect_length(sql, 1)
  }

  sql <- attach_statement(
    lake_path = "s3://lakes/unchecked_lake",
    catalog_connection_string = "s3://lakes/unchecked_lake.ducklake",
    read_only = TRUE
  )
  expect_match(sql, "READ_ONLY", fixed = TRUE)
})

test_that("a call that cannot create a lake writes no label on a server catalog", {
  on.exit(detach_ducklake("unlabeled_lake"), add = TRUE)

  local_mocked_bindings(db_execute = function(sql, ...) invisible(0))
  attach_server <- function(...) {
    attach_ducklake(
      "unlabeled_lake",
      backend = "postgres",
      catalog_connection_string = "dbname=lakes",
      lake_path = "s3://lakes/unlabeled_lake",
      ...
    )
  }

  # Nothing is attached under the mock, so an attempt to label snapshot 0
  # fails and warns, which is what a creating attach does here
  expect_warning(attach_server(), "creation snapshot")

  # No file says whether the lake was there before, so these arguments are
  # all that keeps the label off a lake the call only opened
  for (case in non_creating) {
    expect_no_warning(do.call(attach_server, case$args))
  }
})

test_that("a lake that is already attached is switched to, not refused", {
  skip_if_no_ducklake()
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)
  other <- create_temp_ducklake()
  on.exit(cleanup_temp_ducklake(other), add = TRUE)

  attach_ducklake(lake$name, lake_path = lake$dir)
  attach_ducklake(other$ducklake_name, lake_path = other$lake_path)
  expect_equal(current_database(), other$ducklake_name)

  # The call runs no ATTACH, so its path is not where the lake's catalog
  # has to be
  elsewhere <- file.path(lake$root, "elsewhere")
  for (case in non_creating) {
    expect_no_error(
      do.call(attach_ducklake, c(list(lake$name, lake_path = elsewhere), case$args))
    )
    expect_equal(current_database(), lake$name)
    expect_false(dir.exists(elsewhere))
    attach_ducklake(other$ducklake_name, lake_path = other$lake_path)
  }
})

test_that("a catalog file that holds no lake is DuckLake's to refuse", {
  skip_if_no_ducklake()
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)
  conn <- get_ducklake_connection()

  # An empty DuckDB file, as a raw ATTACH or an earlier version of the
  # package can have left
  dir.create(lake$dir)
  DBI::dbExecute(conn, sprintf("ATTACH '%s' AS empty_catalog;", lake$catalog))
  DBI::dbExecute(conn, "DETACH empty_catalog;")
  expect_true(file.exists(lake$catalog))

  expect_error(
    attach_ducklake(lake$name, lake_path = lake$dir, create = FALSE),
    "explicitly disabled"
  )
  expect_false(lake$name %in% attached_databases())
  expect_null(get_ducklake_env()$lakes[[lake$name]])
})

test_that("metadata_schema on a SQLite catalog is refused unless it is main", {
  skip_if_not_installed("duckdb")
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)

  # DuckLake accepts the lowercase spelling only
  for (schema in c("study_a", "MAIN")) {
    err <- expect_error(
      attach_sqlite(lake, metadata_schema = schema),
      "metadata_schema"
    )
    expect_match(one_line(err), paste0('"', schema, '"'), fixed = TRUE)
  }
  expect_length(left_under(lake$root), 0)
})

test_that("a SQLite catalog takes metadata_schema = \"main\"", {
  skip_if_no_ducklake()
  lake <- missing_lake_spec()
  on.exit(cleanup_missing_lake(lake), add = TRUE)

  attach_sqlite(lake, metadata_schema = "main", author = "Data Engineer")
  expect_equal(get_ducklake_env()$lakes[[lake$name]]$metadata_schema, "main")
  expect_equal(list_table_snapshots()$author, "Data Engineer")
})
