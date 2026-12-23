# Helper functions for setting up test environments
# This file is automatically loaded by testthat

#' Get the package environment for tests
get_ducklake_env <- function() {
  asNamespace("ducklake")[[".ducklake_env"]]
}

#' Skip tests that need the ducklake DuckDB extension
#'
#' The extension is not bundled with the duckdb R package: installing it
#' needs network access on first use, so these tests cannot run on CRAN.
skip_if_no_ducklake <- function() {
  testthat::skip_on_cran()
  testthat::skip_if_not(
    ducklake::ducklake_extension_available(),
    "ducklake extension not available"
  )
  invisible(TRUE)
}

#' The catalog backend of the helper lakes in this run
#'
#' `DUCKLAKE_TEST_BACKEND` is unset in an ordinary run, and a lake from
#' create_temp_ducklake() keeps its catalog in a DuckDB file. Set to
#' "postgres", each of those lakes gets a database of its own on the server
#' `DUCKLAKE_TEST_POSTGRES` names (see helper-postgres.R). Any other value
#' is an error, and so is "postgres" without a server: the run would
#' otherwise pass on DuckDB files and say nothing about PostgreSQL.
test_backend <- function() {
  backend <- Sys.getenv("DUCKLAKE_TEST_BACKEND")
  if (!nzchar(backend)) {
    return("duckdb")
  }
  if (!backend %in% c("duckdb", "postgres")) {
    stop(
      "DUCKLAKE_TEST_BACKEND must be \"duckdb\" or \"postgres\", not \"",
      backend, "\".",
      call. = FALSE
    )
  }
  if (backend == "postgres" && !nzchar(Sys.getenv("DUCKLAKE_TEST_POSTGRES"))) {
    stop(
      "DUCKLAKE_TEST_BACKEND is \"postgres\", but DUCKLAKE_TEST_POSTGRES ",
      "names no server.",
      call. = FALSE
    )
  }
  backend
}

#' Create a temporary ducklake for testing
#'
#' Creates a test ducklake in a temporary directory with proper DuckLake catalog
#'
#' @param ... Passed to attach_ducklake()
#' @param backend "duckdb" for a catalog file in the lake directory, or
#'   "postgres" for a new database on the test server. A test whose subject
#'   is the catalog file passes "duckdb", and then has one whatever the
#'   run's backend is.
#' @return List with ducklake_name, temp_dir, lake_path, backend, and conn,
#'   and on a server catalog database and catalog_connection_string
create_temp_ducklake <- function(..., backend = test_backend()) {
  skip_if_no_ducklake()
  backend <- match.arg(backend, c("duckdb", "postgres"))

  temp_dir <- tempfile()
  dir.create(temp_dir, showWarnings = FALSE, recursive = TRUE)

  # Use simple name without special characters that might cause issues
  ducklake_name <- paste0(
    "testlake_",
    format(Sys.time(), "%Y%m%d%H%M%S"), "_",
    sample.int(.Machine$integer.max, 1)
  )

  lake <- list(
    ducklake_name = ducklake_name,
    temp_dir = temp_dir,
    lake_path = temp_dir,
    backend = backend
  )
  if (backend == "postgres") {
    lake$database <- new_postgres_database()
    lake$catalog_connection_string <- postgres_connection_string(lake$database)
  }

  # Attach the ducklake - this creates the DuckLake catalog
  reattach_temp_ducklake(lake, ...)

  # Get the connection
  lake$conn <- get_ducklake_connection()
  lake
}

#' Attach a helper lake on the catalog it was created with
#'
#' create_temp_ducklake() makes its first attach here. A test that detaches
#' its lake attaches it again through this too: attach_ducklake() by hand
#' names no backend, so it would look for a DuckDB file.
#'
#' @param lake Output from create_temp_ducklake()
#' @param ... Passed to attach_ducklake()
reattach_temp_ducklake <- function(lake, ...) {
  if (lake$backend == "postgres") {
    attach_ducklake(
      lake$ducklake_name,
      lake_path = lake$lake_path,
      backend = "postgres",
      catalog_connection_string = lake$catalog_connection_string,
      ...
    )
  } else {
    attach_ducklake(lake$ducklake_name, lake_path = lake$lake_path, ...)
  }
}

#' Clean up temporary ducklake files
#'
#' @param test_lake Output from create_temp_ducklake()
cleanup_temp_ducklake <- function(test_lake) {
  # Detach the ducklake properly
  tryCatch({
    detach_ducklake(test_lake$ducklake_name)
  }, error = function(e) {
    # Ignore errors during cleanup
  })

  if (!is.null(test_lake$database)) {
    drop_postgres_database(test_lake$database)
  }

  # Clean up files
  if (!is.null(test_lake$temp_dir) && dir.exists(test_lake$temp_dir)) {
    unlink(test_lake$temp_dir, recursive = TRUE)
  }
}

#' The table-scoped options of one table, as `name = value` text
#'
#' @param lake Output from create_temp_ducklake()
#' @param table_name A table in the lake's `main` schema
table_options_of <- function(lake, table_name) {
  opts <- get_ducklake_options(lake$ducklake_name)
  opts <- opts[opts$scope == "TABLE" & opts$scope_entry %in% paste0("main.", table_name), ]
  stats::setNames(opts$value, opts$option_name)[order(opts$option_name)]
}
