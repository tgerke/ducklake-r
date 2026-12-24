# A lake whose catalog is a PostgreSQL database
#
# These tests need a server and skip unless DUCKLAKE_TEST_POSTGRES is set
# (see helper-postgres.R). They cover the code that reads or writes
# DuckLake's metadata tables itself, which is where the catalog backend
# shows: the tables sit in the `public` schema of the catalog database, the
# postgres extension runs most of these statements in PostgreSQL as a whole,
# the server stamps the snapshots, and whether a lake is new cannot be told
# before the ATTACH.

snapshot_zero <- function(ducklake_name = NULL) {
  snaps <- list_table_snapshots(ducklake_name = ducklake_name)
  snaps[snaps$snapshot_id == 0, , drop = FALSE]
}

is_blank <- function(snapshot) {
  is.na(snapshot$author) && is.na(snapshot$commit_message)
}

labels_of <- function(data) {
  unlist(lapply(data, attr, "label"))
}

# --- Attaching ---

test_that("a lake attaches on a PostgreSQL catalog and keeps its metadata in public", {
  skip_if_not_installed("dplyr")
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)

  expect_no_warning(attach_postgres_lake(catalog))
  expect_equal(get_ducklake_backend(catalog$name), "postgres")
  expect_equal(get_ducklake_info(catalog$name)$backend, "postgres")

  # The prefix names no schema: DuckDB resolves a bare table name in the
  # default schema of the metadata database, and for PostgreSQL that is
  # `public`
  conn <- get_ducklake_connection()
  expect_equal(
    ducklake:::metadata_prefix(catalog$name, conn),
    ducklake:::quote_ident(paste0("__ducklake_metadata_", catalog$name), conn)
  )
  on_server <- postgres_query(
    "select table_schema from information_schema.tables where table_name = 'ducklake_snapshot'",
    catalog$database
  )
  expect_equal(on_server$table_schema, "public")

  create_table(data.frame(id = 1:3, grp = c("a", "b", "a")), "t")
  expect_equal(nrow(dplyr::collect(get_ducklake_table("t"))), 3)
  expect_equal(list_ducklake_tables()$table_name, "t")
  snapshots <- get_metadata_table("ducklake_snapshot") |> dplyr::collect()
  expect_equal(sort(snapshots$snapshot_id), c(0, 1))

  # Detaching gives the server its sessions back
  sessions <- function() {
    as.numeric(postgres_query(
      sprintf(
        "select count(*) as n from pg_stat_activity where datname = '%s'",
        catalog$database
      )
    )$n)
  }
  expect_gt(sessions(), 0)
  detach_ducklake(catalog$name)
  # PostgreSQL ends a backend a moment after its client has gone
  for (i in seq_len(50)) {
    if (sessions() == 0) break
    Sys.sleep(0.1)
  }
  expect_equal(sessions(), 0)
})

test_that("a new lake on a server catalog is in format 1.1", {
  # attach_ducklake() names a format only where it knows the lake is new,
  # and it cannot know that for a server, so this is DuckLake's own
  # default. An extension that defaults to a newer format shows here first:
  # the format check then refuses the lake this call created.
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)

  attach_postgres_lake(catalog)
  expect_equal(get_ducklake_info(catalog$name)$format_version, "1.1")
})

test_that("a 1.0 lake on a server catalog reads, and migrates to 1.1", {
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)

  attach_postgres_lake(catalog, ducklake_version = "1.0")
  expect_equal(get_ducklake_info(catalog$name)$format_version, "1.0")

  # A 1.0 catalog has no parent_schema_id, so the metadata readers take the
  # flat form of the schema-path query
  create_table(data.frame(id = 1:4, grp = c("a", "b", "a", "b")), "t")
  suppressMessages(set_table_partitioning("t", "grp"))
  expect_equal(get_table_partitions("t")$column_name, "grp")
  expect_equal(nrow(list_table_snapshots("t")), 2)

  detach_ducklake(catalog$name)
  attach_postgres_lake(catalog, automatic_migration = TRUE)
  expect_equal(get_ducklake_info(catalog$name)$format_version, "1.1")
  expect_equal(get_table_partitions("t")$column_name, "grp")
  expect_equal(nrow(list_table_snapshots("t")), 2)
})

test_that("an attach that cannot create a lake leaves nothing on the server", {
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  lake_tables <- function() {
    as.numeric(postgres_query(
      "select count(*) as n from information_schema.tables where table_name like 'ducklake%'",
      catalog$database
    )$n)
  }

  # A server catalog cannot be checked before the ATTACH, so these are
  # DuckLake's refusals
  expect_error(attach_postgres_lake(catalog, create = FALSE), "explicitly disabled")
  expect_error(attach_postgres_lake(catalog, read_only = TRUE), "explicitly disabled")
  expect_error(attach_postgres_lake(catalog, snapshot_version = 0), "read-only mode")

  expect_equal(lake_tables(), 0)
  conn <- get_ducklake_connection()
  attached <- DBI::dbGetQuery(conn, "SELECT database_name FROM duckdb_databases()")
  expect_false(catalog$name %in% attached$database_name)
  expect_false(catalog$name %in% names(get_ducklake_env()$lakes))

  attach_postgres_lake(catalog)
  expect_gt(lake_tables(), 0)
})

test_that("a password in the connection string shows in neither a refusal nor the lake's information", {
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  given <- catalog$connection_string
  # The pair as the workflow's string holds it. A string that leaves the
  # password to a password file has none, and then nothing to mask.
  pair <- regmatches(given, regexpr("password=[^ ]+", given))

  # DuckLake quotes the whole string when it finds no lake to open. Caught
  # with tryCatch(), which gives the error as the package raised it: the
  # one expect_error() returns has a backtrace that testthat adds, and the
  # source references in it hold the text of this directory's files, the
  # example string in helper-postgres.R included.
  refusal <- tryCatch(attach_postgres_lake(catalog, create = FALSE), error = function(e) e)
  expect_s3_class(refusal, "error")
  expect_match(conditionMessage(refusal), "explicitly disabled")
  attach_postgres_lake(catalog)
  shown <- get_ducklake_info(catalog$name)$catalog

  expect_equal(shown, mask_connection_string(given))
  for (p in pair) {
    expect_no_match(conditionMessage(refusal), p, fixed = TRUE)
    # In no field of the condition, which has lost the backtrace duckdb's
    # error came with
    expect_length(grepRaw(p, serialize(refusal, NULL), fixed = TRUE), 0)
    expect_no_match(shown, p, fixed = TRUE)
  }
})

# --- The creation snapshot ---

test_that("attach_ducklake() labels snapshot 0 through a PostgreSQL catalog", {
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)

  expect_no_warning(attach_postgres_lake(catalog, author = "Data Engineer"))
  zero <- snapshot_zero()
  expect_equal(zero$author, "Data Engineer")
  expect_equal(zero$commit_message, "Create lake")

  # A labeled lake keeps its first label
  detach_ducklake(catalog$name)
  attach_postgres_lake(catalog, author = "Someone Else")
  expect_equal(snapshot_zero()$author, "Data Engineer")
})

test_that("a lake on a server counts as new while a blank snapshot 0 is all it has", {
  # A local catalog file that exists is never labeled. A server catalog
  # cannot be checked before the ATTACH, so the label goes by what the
  # catalog holds after it.
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)

  attach_postgres_lake(catalog, commit_message = NULL)
  expect_true(is_blank(snapshot_zero()))
  detach_ducklake(catalog$name)

  # Created by another client and never written to: the next attach labels it
  attach_postgres_lake(catalog, author = "Second Client")
  zero <- snapshot_zero()
  expect_equal(zero$author, "Second Client")
  expect_equal(zero$commit_message, "Create lake")

  # A second snapshot ends that
  written <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(written), add = TRUE)
  attach_postgres_lake(written, commit_message = NULL)
  create_table(data.frame(id = 1:2), "t")
  detach_ducklake(written$name)
  attach_postgres_lake(written, author = "Late")
  expect_true(is_blank(snapshot_zero()))
})

test_that("read-only, non-creating, and pinned attaches leave snapshot 0 alone", {
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)

  attach_postgres_lake(catalog, commit_message = NULL)
  detach_ducklake(catalog$name)

  expect_no_warning(attach_postgres_lake(catalog, read_only = TRUE, author = "x"))
  expect_true(is_blank(snapshot_zero()))
  detach_ducklake(catalog$name)

  expect_no_warning(attach_postgres_lake(catalog, create = FALSE, author = "x"))
  expect_true(is_blank(snapshot_zero()))
  detach_ducklake(catalog$name)

  # A pinned attach leaves the metadata catalog writable, so on a server
  # the pin check in attach_ducklake() is all that keeps the label out. A
  # catalog file that exists rules the label out before that check is
  # reached, which is why only a server catalog can show it.
  expect_no_warning(attach_postgres_lake(catalog, snapshot_version = 0, author = "x"))
  expect_true(is_blank(snapshot_zero()))
  conn <- get_ducklake_connection()
  expect_true(ducklake:::label_creation_snapshot(catalog$name, "x", NULL, conn))
  expect_equal(snapshot_zero()$author, "x")
})

test_that("an attach inside a transaction skips the label and leaves writes working", {
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)

  begin_transaction()
  attach_postgres_lake(catalog, author = "x")
  create_table(data.frame(id = 1), "t")
  expect_message(commit_transaction(), "Committed snapshot 1")
  expect_true(is_blank(snapshot_zero()))
})

test_that("a SQLite lake created beside a PostgreSQL attachment gets its label", {
  # With a PostgreSQL database attached to the session and the new lake as
  # the database in use, the label's UPDATE fails on a SQLite catalog with
  # "database is locked" (DuckDB 2.0.1), which is why attach_ducklake()
  # writes the label before USE
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  attach_postgres_lake(catalog)

  dir <- tempfile("beside_postgres_")
  dir.create(file.path(dir, "data"), recursive = TRUE)
  name <- paste0("sqlake_", sample.int(.Machine$integer.max, 1))
  on.exit(
    {
      tryCatch(detach_ducklake(name), error = function(e) NULL)
      unlink(dir, recursive = TRUE)
    },
    add = TRUE, after = FALSE
  )

  expect_no_warning(attach_ducklake(
    name,
    lake_path = file.path(dir, "data"),
    backend = "sqlite",
    catalog_connection_string = file.path(dir, "metadata.sqlite"),
    author = "Data Engineer"
  ))
  zero <- snapshot_zero(name)
  expect_equal(zero$author, "Data Engineer")
  expect_equal(zero$commit_message, "Create lake")
})

# --- Metadata readers and writers ---

test_that("set_snapshot_metadata() reads and writes a PostgreSQL catalog", {
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  attach_postgres_lake(catalog)
  create_table(data.frame(id = 1), "one")
  create_table(data.frame(id = 2), "two")

  expect_message(
    set_snapshot_metadata(
      catalog$name, author = "A", commit_message = "first table", snapshot_id = 1
    ),
    "snapshot 1"
  )
  # The default is the latest snapshot
  expect_message(set_snapshot_metadata(catalog$name, author = "B"), "snapshot 2")
  snaps <- list_table_snapshots()
  expect_equal(snaps$author, c(NA, "A", "B"))
  expect_equal(snaps$commit_message, c("Create lake", "first table", NA))

  expect_error(
    set_snapshot_metadata(catalog$name, author = "C", snapshot_id = 1),
    "already has"
  )
  suppressMessages(
    set_snapshot_metadata(catalog$name, author = "C", snapshot_id = 1, overwrite = TRUE)
  )
  expect_equal(list_table_snapshots()$author[2], "C")
  expect_error(
    set_snapshot_metadata(catalog$name, author = "x", snapshot_id = 99),
    "does not exist"
  )

  # The values are written as literals, so a quote has to survive
  suppressMessages(
    set_snapshot_metadata(catalog$name, commit_extra_info = "it's {\"k\": 1}")
  )
  expect_equal(list_table_snapshots()$commit_extra_info[3], "it's {\"k\": 1}")
})

test_that("partition and sort keys are read back from a PostgreSQL catalog", {
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  attach_postgres_lake(catalog)

  # A nested schema, so the recursive part of the schema-path query runs
  suppressMessages(create_schema("sales.europe"))
  create_table(
    data.frame(
      id = 1:4,
      region = c("n", "s", "n", "s"),
      sold_on = as.Date("2026-01-01") + 0:3
    ),
    "sales.europe.orders"
  )
  create_table(data.frame(id = 1:2), "plain")
  suppressMessages({
    set_table_partitioning("sales.europe.orders", c("region", "year(sold_on)"))
    set_table_sorting("sales.europe.orders", c("sold_on DESC", "id"))
  })

  keys <- get_table_partitions("sales.europe.orders")
  expect_equal(keys$schema_name, c("sales.europe", "sales.europe"))
  expect_equal(keys$column_name, c("region", "sold_on"))
  expect_equal(keys$transform, c("identity", "year"))
  expect_equal(get_table_partitions()$table_name, c("orders", "orders"))
  expect_equal(nrow(get_table_partitions("plain")), 0)

  sorting <- get_table_sorting("sales.europe.orders")
  expect_equal(sorting$schema_name, c("sales.europe", "sales.europe"))
  expect_equal(sorting$expression, c("sold_on", "id"))
  expect_equal(sorting$sort_direction, c("DESC", "ASC"))

  suppressMessages({
    reset_table_partitioning("sales.europe.orders")
    reset_table_sorting("sales.europe.orders")
  })
  expect_equal(nrow(get_table_partitions()), 0)
  expect_equal(nrow(get_table_sorting()), 0)
})

test_that("replace_table() carries comments, keys, and options to the new table id", {
  skip_if_not_installed("dplyr")
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  attach_postgres_lake(catalog)

  create_table(mtcars[1:12, c("mpg", "cyl", "gear")], "cars")
  suppressMessages({
    set_table_comment("cars", "Motor Trend")
    set_column_comments("cars", mpg = "Miles per gallon", cyl = "Cylinders")
    set_table_partitioning("cars", "cyl")
    set_table_sorting("cars", "mpg DESC")
    set_ducklake_option("parquet_compression", "zstd", table_name = "cars")
  })
  before <- list_table_snapshots("cars")

  get_ducklake_table("cars") |>
    dplyr::mutate(kpl = mpg * 0.425144) |>
    replace_table("cars")

  comments <- get_table_comments("cars")
  comments <- comments[order(comments$object_type, comments$column_name), ]
  expect_equal(comments$column_name, c("cyl", "mpg", NA))
  expect_equal(comments$comment, c("Cylinders", "Miles per gallon", "Motor Trend"))
  expect_equal(get_table_partitions("cars")$column_name, "cyl")
  sorting <- get_table_sorting("cars")
  expect_equal(sorting$expression, "mpg")
  expect_equal(sorting$sort_direction, "DESC")
  expect_equal(
    table_options_of(list(ducklake_name = catalog$name), "cars"),
    c(parquet_compression = "zstd")
  )

  # The rewrite gave the table a new id. The earlier snapshots name the
  # table by its old id only, and the history still finds them.
  expect_length(ducklake:::table_ids_for_name("cars", "main", catalog$name), 2)
  expect_equal(nrow(list_table_snapshots("cars")), nrow(before) + 1)
})

test_that("the readers that fall back to nothing on an error find their rows", {
  # table_ids_for_name(), ducklake_table_id_names(), and schema_history()
  # catch a failed metadata query and return an empty result, so a query
  # PostgreSQL rejected would show only as missing history
  skip_if_not_installed("dplyr")
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  attach_postgres_lake(catalog)
  conn <- get_ducklake_connection()

  suppressMessages(create_schema("sales.europe"))
  create_table(data.frame(id = 1:3, v = c(1, 2, 3)), "sales.europe.orders")
  get_ducklake_table("sales.europe.orders") |>
    dplyr::mutate(v = v * 2) |>
    replace_table("sales.europe.orders")
  suppressMessages(add_table_column("sales.europe.orders", "note", "VARCHAR"))

  ids <- ducklake:::table_ids_for_name("orders", "sales.europe", catalog$name, conn)
  expect_length(ids, 2)
  id_names <- ducklake:::ducklake_table_id_names(catalog$name, conn)
  expect_equal(
    unname(id_names[as.character(ids)]),
    c("sales.europe.orders", "sales.europe.orders")
  )

  payload <- ducklake:::build_changes_payload(get_table_changes("sales.europe.orders"))
  expect_true(payload$schema$available)
  expect_equal(payload$schema$columns$name, c("id", "v", "note"))
  expect_equal(payload$schema$columns$status, c("created", "created", "added"))
})

test_that("time-travel reads restore the labels in force, on a server in another time zone", {
  skip_if_not_installed("dplyr")
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)

  # PostgreSQL writes the snapshot times and compares them, so a session
  # there that is not in UTC must not move a timestamp literal
  postgres_execute(
    sprintf("ALTER DATABASE %s SET timezone TO 'Asia/Kolkata'", catalog$database)
  )
  expect_equal(
    postgres_query("select current_setting('TimeZone') as tz", catalog$database)$tz,
    "Asia/Kolkata"
  )
  attach_postgres_lake(catalog)

  create_table(data.frame(id = 1:3, v = c(1, 2, 3)), "t")
  suppressMessages(set_column_comments("t", v = "first label"))
  snaps <- list_table_snapshots("t")
  first <- snaps[nrow(snaps), ]
  suppressMessages(set_column_comments("t", v = "second label"))
  snaps <- list_table_snapshots("t")
  wait_until_past(max(snaps$snapshot_time))

  # The server's clock wrote these, and they are close to this machine's
  expect_lt(abs(as.numeric(difftime(Sys.time(), first$snapshot_time, units = "secs"))), 120)

  expect_equal(
    labels_of(dplyr::collect(get_ducklake_table("t"))),
    c(v = "second label")
  )
  expect_equal(
    labels_of(dplyr::collect(get_ducklake_table_version("t", first$snapshot_id))),
    c(v = "first label")
  )
  # A snapshot's own time reads that snapshot
  expect_equal(
    labels_of(dplyr::collect(get_ducklake_table_asof("t", first$snapshot_time))),
    c(v = "first label")
  )
  # A character timestamp is read as UTC, whatever the server's zone
  expect_equal(
    labels_of(dplyr::collect(
      get_ducklake_table_asof("t", ducklake:::format_timestamp(first$snapshot_time))
    )),
    c(v = "first label")
  )
  expect_equal(
    labels_of(dplyr::collect(get_ducklake_table_asof("t", Sys.time()))),
    c(v = "second label")
  )
})

test_that("two lakes share one PostgreSQL database through metadata_schema", {
  skip_if_not_installed("dplyr")
  catalog <- new_postgres_catalog()
  lake_a <- paste0(catalog$name, "_a")
  lake_b <- paste0(catalog$name, "_b")
  on.exit(drop_postgres_catalog(catalog, lakes = c(lake_a, lake_b)), add = TRUE)
  attach_lake <- function(name, ...) {
    attach_postgres_lake(
      catalog, ..., name = name, lake_path = file.path(catalog$dir, name)
    )
  }

  attach_lake(lake_a, metadata_schema = "study_a", author = "A")
  attach_lake(lake_b, metadata_schema = "study_b", author = "B")
  on_server <- postgres_query(
    "select table_schema from information_schema.tables where table_name = 'ducklake_snapshot' order by 1",
    catalog$database
  )
  expect_equal(on_server$table_schema, c("study_a", "study_b"))
  expect_match(ducklake:::metadata_prefix(lake_a), '[.]"?study_a"?$')

  create_table(data.frame(id = 1:3), paste0(lake_a, ".t"))
  create_table(data.frame(id = 1:4, grp = c("a", "b", "a", "b")), paste0(lake_b, ".t"))
  suppressMessages(set_table_partitioning(paste0(lake_b, ".t"), "grp"))

  # Each lake's readers and writers stay in its own schema
  expect_equal(snapshot_zero(lake_a)$author, "A")
  expect_equal(snapshot_zero(lake_b)$author, "B")
  expect_equal(nrow(get_table_partitions(ducklake_name = lake_a)), 0)
  expect_equal(get_table_partitions(ducklake_name = lake_b)$column_name, "grp")
  expect_equal(nrow(list_table_snapshots("t", ducklake_name = lake_a)), 1)
  expect_equal(nrow(list_table_snapshots("t", ducklake_name = lake_b)), 2)
  tables <- get_metadata_table("ducklake_table", lake_a) |> dplyr::collect()
  expect_equal(tables$table_name, "t")
  suppressMessages(set_snapshot_metadata(lake_b, commit_extra_info = "b only"))
  expect_equal(list_table_snapshots(ducklake_name = lake_b)$commit_extra_info[3], "b only")
  expect_true(all(is.na(list_table_snapshots(ducklake_name = lake_a)$commit_extra_info)))

  # The schema is part of where the lake is. Without it an attach looks in
  # `public`, where there is no lake, and create = FALSE says so in place
  # of creating an empty one.
  detach_ducklake(lake_b)
  expect_error(attach_lake(lake_b, create = FALSE), "explicitly disabled")
  attach_lake(lake_b, metadata_schema = "study_b", create = FALSE)
  expect_equal(list_ducklake_tables(lake_b)$table_name, "t")
})

test_that("backup_ducklake() copies the data files and leaves the catalog to pg_dump", {
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  backup_root <- tempfile("pg_backup_")
  on.exit(unlink(backup_root, recursive = TRUE), add = TRUE)
  attach_postgres_lake(catalog)
  create_table(mtcars, "cars")

  expect_warning(
    backup_dir <- suppressMessages(
      backup_ducklake(catalog$name, catalog$dir, backup_root)
    ),
    "pg_dump"
  )
  files <- list.files(backup_dir, recursive = TRUE)
  expect_gt(length(files), 0)
  expect_true(all(grepl("[.]parquet$", files)))
})

# --- Statements that bind parameters ---

test_that("the statements that bind parameters run beside a PostgreSQL catalog", {
  # They read DuckDB's catalog functions, not the catalog database. The
  # queries on the metadata tables write literals, because a catalog served
  # over Quack cannot bind; PostgreSQL can, and nothing depends on it.
  skip_if_not_installed("dplyr")
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  attach_postgres_lake(catalog)

  suppressMessages(create_schema("sales"))
  suppressMessages(create_schema("sales", if_not_exists = TRUE))
  create_table(data.frame(id = 1:3, v = c(1, 2, 3)), "sales.orders")
  create_table(data.frame(id = 1:4, v = c(1, 2, 3, 4)), "sales.orders", replace = TRUE)
  expect_equal(nrow(dplyr::collect(get_ducklake_table("sales.orders"))), 4)

  suppressMessages({
    set_column_comments("sales.orders", v = "Value")
    create_view(
      get_ducklake_table("sales.orders") |> dplyr::filter(v > 1), "sales.big"
    )
    set_table_comment("sales.big", "Orders over 1")
    create_view(
      get_ducklake_table("sales.orders") |> dplyr::filter(v > 2), "sales.big",
      replace = TRUE
    )
  })
  listed <- list_ducklake_tables()
  expect_equal(listed$table_name[order(listed$table_name)], c("big", "orders"))
  comments <- get_table_comments()
  expect_equal(sort(comments$comment), c("Orders over 1", "Value"))

  suppressMessages(create_check(
    get_ducklake_table("sales.orders"), "v_positive", v > 0, label = "v is positive"
  ))
  checks <- run_checks()
  expect_equal(checks$check, "v_positive")
  expect_equal(as.numeric(checks$n_fail), 0)
})

# --- More than one client ---

test_that("a second client's commits and conflicts come through the catalog", {
  skip_if_not_installed("dplyr")
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  attach_postgres_lake(catalog)
  create_table(data.frame(id = 1:3, v = c(10, 20, 30)), "t")

  # The package connection and a raw neighbor, as two DuckDB instances
  neighbor <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(neighbor, shutdown = TRUE), add = TRUE, after = FALSE)
  DBI::dbExecute(neighbor, "LOAD ducklake")
  DBI::dbExecute(neighbor, "LOAD postgres")
  DBI::dbExecute(neighbor, sprintf(
    "ATTACH 'ducklake:postgres:%s' AS other (DATA_PATH '%s')",
    catalog$connection_string, catalog$dir
  ))

  DBI::dbExecute(neighbor, "INSERT INTO other.main.t VALUES (4, 40)")
  expect_equal(nrow(dplyr::collect(get_ducklake_table("t"))), 4)

  # The confirmation names this client's snapshot, not the neighbor's
  begin_transaction()
  DBI::dbExecute(neighbor, "INSERT INTO other.main.t VALUES (5, 50)")
  rows_insert(
    get_ducklake_table("t"), data.frame(id = 6L, v = 60),
    by = "id", copy = TRUE, in_place = TRUE
  )
  expect_message(
    commit_transaction(author = "Me", commit_message = "six"),
    "Committed snapshot 4 \\(Me\\): six"
  )
  snaps <- list_table_snapshots()
  expect_equal(snaps$author[snaps$snapshot_id == 4], "Me")
  expect_true(is.na(snaps$author[snaps$snapshot_id == 3]))

  # Two clients change one row: the second to commit is refused, and the
  # failed commit leaves no transaction open
  conn <- get_ducklake_connection()
  begin_transaction()
  DBI::dbExecute(
    conn, sprintf("UPDATE %s.main.t SET v = 11 WHERE id = 1", catalog$name)
  )
  DBI::dbExecute(neighbor, "UPDATE other.main.t SET v = 12 WHERE id = 1")
  expect_error(commit_transaction(), "conflict")
  expect_false(ducklake:::in_transaction(conn))
  row <- dplyr::collect(dplyr::filter(get_ducklake_table("t"), id == 1))
  expect_equal(row$v, 12)
})

# --- End to end ---

test_that("a full workflow runs on a PostgreSQL catalog", {
  skip_if_not_installed("dplyr")
  catalog <- new_postgres_catalog()
  on.exit(drop_postgres_catalog(catalog), add = TRUE)
  attach_postgres_lake(catalog)

  suppressMessages(with_transaction(
    create_table(mtcars, "cars"),
    author = "Test",
    commit_message = "Initial load"
  ))
  expect_equal(nrow(dplyr::collect(get_ducklake_table("cars"))), 32)
  first <- list_table_snapshots("cars")
  expect_equal(first$author, "Test")
  expect_equal(first$commit_message, "Initial load")

  suppressMessages(with_transaction(
    get_ducklake_table("cars") |>
      dplyr::mutate(kpl = mpg * 0.425144) |>
      replace_table("cars"),
    commit_message = "Add kpl"
  ))
  expect_true("kpl" %in% names(dplyr::collect(get_ducklake_table("cars"))))
  v1 <- dplyr::collect(get_ducklake_table_version("cars", first$snapshot_id))
  expect_false("kpl" %in% names(v1))

  # Small writes are inlined, which on this backend means rows in PostgreSQL
  create_table(data.frame(id = 1:3, v = c("a", "b", "c")), "small")
  small <- get_ducklake_table("small")
  rows_update(small, data.frame(id = 2L, v = "B"), by = "id", copy = TRUE, in_place = TRUE)
  rows_delete(small, data.frame(id = 3L), by = "id", copy = TRUE, in_place = TRUE)
  suppressMessages(merge_into(
    "small", data.frame(id = c(1L, 4L), v = c("A", "d")), by = "id"
  ))
  result <- dplyr::collect(dplyr::arrange(get_ducklake_table("small"), id))
  expect_equal(result$id, c(1, 2, 4))
  expect_equal(result$v, c("A", "B", "d"))

  changes <- dplyr::collect(get_table_changes("small"))
  expect_setequal(
    changes$change_type,
    c("insert", "update_preimage", "update_postimage", "delete")
  )

  expect_equal(nrow(list_ducklake_files("small")), 0)
  suppressMessages(flush_inlined_data(catalog$name, table_name = "small"))
  expect_gt(nrow(list_ducklake_files("small")), 0)
  expect_equal(nrow(dplyr::collect(get_ducklake_table("small"))), 3)

  suppressMessages(restore_table_version("cars", version = first$snapshot_id))
  expect_false("kpl" %in% names(dplyr::collect(get_ducklake_table("cars"))))
})
