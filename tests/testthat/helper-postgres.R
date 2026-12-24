# Helpers for the tests that keep a lake's catalog in PostgreSQL
#
# `DUCKLAKE_TEST_POSTGRES` is a libpq connection string for a server the
# tests may create databases on and drop them from, for example
# "host=localhost port=5432 user=postgres password=postgres". The
# PostgreSQL and coverage workflows set it and nothing else does, so these
# tests skip on CRAN and in the R-CMD-check matrix. Every catalog is a
# database the test creates and drops again: a lake then sits in the default
# `public` schema of a clean database, and nothing that was on the server is
# touched. A `dbname` in the variable is ignored for that reason.
#
# `DUCKLAKE_TEST_BACKEND=postgres` puts the rest of the suite on that server
# as well: every lake from create_temp_ducklake() in helper-setup.R then
# keeps its catalog in a database of its own there.

#' Skip tests that need a PostgreSQL server
#'
#' Only an unset variable skips. With the variable set, a server that
#' cannot be reached or an extension that cannot be loaded is a failure.
skip_if_no_postgres <- function() {
  skip_if_no_ducklake()
  testthat::skip_if(
    !nzchar(Sys.getenv("DUCKLAKE_TEST_POSTGRES")),
    "DUCKLAKE_TEST_POSTGRES is not set"
  )
  invisible(TRUE)
}

#' The connection string of one database on the test server
postgres_connection_string <- function(database) {
  # libpq takes the last of a repeated keyword, so this wins over a dbname
  # in the variable
  paste(Sys.getenv("DUCKLAKE_TEST_POSTGRES"), paste0("dbname=", database))
}

#' Run `fn` on a DuckDB connection that has one server database attached
#'
#' A DuckDB instance of its own, not the package connection: a transaction
#' a failed test left open there would otherwise block the cleanup.
with_postgres_database <- function(database, fn) {
  conn <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  suppressMessages(ducklake:::load_or_install_extension("postgres", conn = conn))
  DBI::dbExecute(conn, sprintf(
    "ATTACH %s AS server (TYPE postgres)",
    ducklake:::quote_sql(postgres_connection_string(database))
  ))
  fn(conn)
}

#' Run one statement in PostgreSQL
postgres_execute <- function(sql, database = "postgres") {
  with_postgres_database(database, function(conn) {
    # CREATE DATABASE and DROP DATABASE cannot run inside a transaction
    DBI::dbExecute(conn, sprintf(
      "CALL postgres_execute('server', %s, use_transaction = false)",
      ducklake:::quote_sql(sql)
    ))
  })
  invisible(NULL)
}

#' Run one query in PostgreSQL and return its rows
postgres_query <- function(sql, database = "postgres") {
  with_postgres_database(database, function(conn) {
    DBI::dbGetQuery(conn, sprintf(
      "SELECT * FROM postgres_query('server', %s)", ducklake:::quote_sql(sql)
    ))
  })
}

#' A new, empty database on the test server
#'
#' @return The database's name
new_postgres_database <- function() {
  database <- sprintf(
    "ducklake_test_%d_%d", Sys.getpid(), sample.int(.Machine$integer.max, 1)
  )
  postgres_execute(sprintf("CREATE DATABASE %s", database))
  database
}

#' Drop a database of the test server
drop_postgres_database <- function(database) {
  # FORCE ends the sessions of a lake a failed test left attached
  tryCatch(
    postgres_execute(
      sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", database)
    ),
    error = function(e) NULL
  )
  invisible(NULL)
}

#' A new database on the test server, with a lake name and a data directory
#'
#' @return List with name, database, connection_string, and dir
new_postgres_catalog <- function() {
  skip_if_no_postgres()

  database <- new_postgres_database()

  # tempfile() doubles a slash on macOS. attach_ducklake() stores the path
  # collapsed, and a raw ATTACH from a second client has to give the same
  # text.
  dir <- gsub("/+", "/", tempfile("pglake_"))
  dir.create(dir, recursive = TRUE)

  list(
    name = paste0("pglake_", sample.int(.Machine$integer.max, 1)),
    database = database,
    connection_string = postgres_connection_string(database),
    dir = dir
  )
}

#' Attach a lake whose catalog is the database of `catalog`
#'
#' @param catalog Output from new_postgres_catalog()
#' @param ... Passed to attach_ducklake()
#' @param name,lake_path For a second lake in the same database
attach_postgres_lake <- function(catalog, ..., name = catalog$name,
                                 lake_path = catalog$dir) {
  attach_ducklake(
    name,
    lake_path = lake_path,
    backend = "postgres",
    catalog_connection_string = catalog$connection_string,
    ...
  )
}

#' Detach a catalog's lakes, then drop its database and its data files
#'
#' @param catalog Output from new_postgres_catalog()
#' @param lakes Names the catalog's lakes were attached under
drop_postgres_catalog <- function(catalog, lakes = catalog$name) {
  # A test that failed inside a transaction would otherwise leave it open on
  # the shared connection, and every later test would fail with it
  conn <- get_ducklake_connection()
  if (ducklake:::in_transaction(conn)) {
    try(DBI::dbExecute(conn, "ROLLBACK"), silent = TRUE)
  }
  for (lake in lakes) {
    tryCatch(detach_ducklake(lake), error = function(e) NULL)
  }
  drop_postgres_database(catalog$database)
  unlink(catalog$dir, recursive = TRUE)
}

#' Wait until this machine's clock has passed a snapshot time
#'
#' PostgreSQL stamps a snapshot with the server's clock, and DuckLake
#' refuses time travel to a time this machine's clock has not reached yet.
#' A server on the same machine agrees with it; one in a VM or on another
#' host can run ahead, and a timestamp read back from the lake is then
#' briefly in the future here.
wait_until_past <- function(time, timeout = 10) {
  deadline <- Sys.time() + timeout
  while (Sys.time() <= time) {
    if (Sys.time() > deadline) {
      testthat::skip("The PostgreSQL server's clock is far ahead of this machine's")
    }
    Sys.sleep(0.05)
  }
  invisible(time)
}
