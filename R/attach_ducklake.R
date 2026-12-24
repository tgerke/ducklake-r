#' Create or attach a ducklake
#'
#' Wrapper for the ducklake [ATTACH](https://ducklake.select/docs/stable/duckdb/usage/connecting) command.
#' Creates a new DuckLake if the specified name does not exist, or connects to
#' an existing one, and labels the creation snapshot of a lake it creates.
#' The lake can be detached with [detach_ducklake()].
#'
#' By default DuckDB is used as the catalog database. Alternative backends
#' (PostgreSQL, SQLite, MySQL) can be selected with the `backend` parameter,
#' which enables concurrent multi-client access.
#' See \url{https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database}.
#'
#' The ducklake extension, and the extension for a non-DuckDB backend, are
#' loaded on each attach and downloaded the first time they are needed; a
#' message names the extension and the directory before any download. Where
#' that directory is depends on duckdb (see `?duckdb::duckdb_storage`): in an
#' interactive session duckdb offers to create `~/.duckdb` the first time it
#' connects, and with that the download happens once per machine. To fetch
#' the extensions ahead of time, for a container image or a machine that is
#' offline when the lake is attached, use [install_ducklake()].
#'
#' @param ducklake_name Name for the ducklake, used as the database alias in DuckDB
#' @param lake_path Directory where the Parquet data files are stored
#'   (DuckLake's `DATA_PATH`). May be a local directory, which a call that
#'   can create a lake creates if it does not exist yet, or an
#'   object-storage URI such as `"s3://bucket/path"`
#'   -- register credentials first with [create_storage_secret()]. For `"duckdb"` the catalog file lives in this
#'   directory too by default; give `catalog_connection_string` to place it
#'   elsewhere, which is how a local catalog pairs with remote data.
#' @param backend Catalog backend: `"duckdb"` (default), `"postgres"`,
#'   `"sqlite"`, `"mysql"`, or `"quack"` (experimental: a DuckDB catalog
#'   that a Quack server holds open for several clients, see Details).
#' @param catalog_connection_string Backend-specific connection string:
#'   \describe{
#'     \item{`"duckdb"`}{Optional path for the catalog database file.
#'       Defaults to `{lake_path}/{ducklake_name}.ducklake`. Set it to keep
#'       the catalog on local disk while `lake_path` points at object
#'       storage.}
#'     \item{`"postgres"`}{libpq string, e.g. `"dbname=mydb host=localhost"`.}
#'     \item{`"sqlite"`}{Path to the SQLite file, e.g. `"metadata.sqlite"`.}
#'     \item{`"mysql"`}{MySQL connection string, e.g. `"db=mydb host=localhost"`.}
#'     \item{`"quack"`}{The Quack server's address, e.g.
#'       `"quack:catalog.example.org:9494"`; a bare host is prefixed with
#'       `quack:`, and the default port is 9494.}
#'   }
#' @param read_only Attach in read-only mode (default `FALSE`).
#' @param override_data_path Override the stored DATA_PATH in the catalog
#'   (default `FALSE`). Needed when restoring a backup to a different location.
#' @param data_inlining_row_limit Optional integer. Sets the per-connection
#'   data inlining row limit. Inserts or deletes affecting fewer rows than
#'   this threshold are stored directly in the catalog instead of writing
#'   Parquet files. The default (when `NULL`) uses the DuckLake default of 10
#'   rows. Set to `0` to disable inlining for this connection. This setting is
#'   not persisted; use [set_inlining_row_limit()] for persistent overrides.
#' @param encrypted If `TRUE`, DuckLake encrypts the Parquet data files it
#'   writes. Encryption keys are stored in the catalog database, so anyone
#'   with access to the catalog can read the data -- protect the catalog
#'   accordingly. Only applies when the lake is first created; an existing
#'   lake keeps the setting it was created with. The httpfs extension is
#'   loaded automatically: on some platforms (notably Windows) DuckDB's
#'   built-in crypto module is read-only and httpfs provides the writer.
#'   Parquet data and delete files are encrypted; the Puffin deletion
#'   vectors of the experimental `write_deletion_vectors` option are not.
#'   Default `FALSE`.
#' @param meta_encryption_key Optional key that encrypts the catalog
#'   database file itself, with AES-256-GCM (`"duckdb"` backend only; the
#'   `META_` prefix is how DuckLake forwards the option to the metadata
#'   catalog). The key takes effect when the catalog is first created -- an
#'   existing unencrypted catalog cannot be encrypted after the fact -- and
#'   the same key is required on every later attach, with no recovery if it
#'   is lost. Pairs naturally with `encrypted`, whose Parquet keys are
#'   stored in the catalog. Pass `askpass::askpass()` to be prompted rather
#'   than putting the key in code. The key is interpolated into the
#'   `ATTACH` statement text, so it can surface where statements are logged
#'   or profiled.
#' @param snapshot_version Optional snapshot id. Attaches the lake pinned to
#'   that snapshot: queries see the lake exactly as it was then, and writes
#'   are rejected. Mutually exclusive with `snapshot_time`.
#' @param snapshot_time Optional POSIXct or UTC timestamp string. Attaches
#'   the lake pinned to its state at that moment. Mutually exclusive with
#'   `snapshot_version`.
#' @param ducklake_version Optional DuckLake catalog format version,
#'   `"1.0"` or `"1.1"` (DuckLake's `DUCKLAKE_VERSION` option). When `NULL`,
#'   the default, an existing lake opens in the format it has, and a new
#'   lake whose catalog is a local DuckDB or SQLite file is created in
#'   format 1.1, the newest this version of the package supports. A new
#'   lake on a PostgreSQL, MySQL, or Quack catalog gets the format DuckLake
#'   picks, see Details. Pass
#'   `"1.0"` to create a lake that duckdb 1.5 clients can still open, for a
#'   team on a SQLite or PostgreSQL catalog that is not upgrading together;
#'   a DuckDB-file catalog gives no such compatibility, see Details. A 1.0
#'   lake does without the 1.1 features (nested schemas, comments on view
#'   columns, and the `"NULL"` column type among them). Requesting `"1.1"`
#'   for an existing 1.0 lake is an error unless `automatic_migration =
#'   TRUE` migrates it, and a 1.1 lake cannot be taken back to 1.0.
#' @param automatic_migration If `TRUE`, let DuckLake migrate a catalog in
#'   the 1.0 format to 1.1 when the lake is attached (the
#'   `AUTOMATIC_MIGRATION` option). A lake created with duckdb 1.5 is a 1.0
#'   catalog, which duckdb 2.0 reads and writes as it is; the 1.1 features
#'   need the migration. It goes to 1.1 unless `ducklake_version` names
#'   another format, even when the DuckLake extension knows a newer one.
#'   The migration is permanent (DuckLake refuses
#'   to downgrade a catalog), and after it no duckdb 1.5 client can open
#'   the lake, whatever the catalog backend. So move every client of the
#'   lake to duckdb 2.0 first, take a backup with [backup_ducklake()], and
#'   attach once with this option from a writable session that may alter
#'   the catalog's tables (on PostgreSQL, the owner of the metadata
#'   tables); later attaches need nothing. A catalog from before 1.0
#'   (DuckDB 1.5.1 wrote 0.4) cannot be opened at all, not even read-only,
#'   until it is migrated. Default `FALSE`, in which case a lake opens in
#'   the format it has and a `ducklake_version` newer than that format is
#'   an error.
#' @param create Create the lake when none exists at the catalog location
#'   (default `TRUE`, DuckLake's `CREATE_IF_NOT_EXISTS`). Pass `FALSE` when
#'   you mean to open an existing lake, so a mistyped path or name is an
#'   error rather than a new, empty lake. When the catalog is a local file,
#'   the error names the file and nothing is created, see Details.
#' @param quack_token Token of the Quack server that holds the catalog
#'   (`"quack"` backend only), sent as DuckLake's `META_TOKEN` option. Like
#'   `meta_encryption_key`, it is interpolated into the `ATTACH` statement
#'   text. `NULL` lets a Quack secret in the session supply it.
#' @param metadata_schema Optional schema inside the catalog database that
#'   holds this lake's metadata tables (DuckLake's `METADATA_SCHEMA`).
#'   Without it DuckLake uses the backend's default schema: `main` for a
#'   DuckDB or SQLite catalog, usually `public` for PostgreSQL. Lets several
#'   lakes share one PostgreSQL database, each in its own schema. A SQLite
#'   catalog has the one schema, `main`, and any other value is an error
#'   there.
#' @param author Author to record on snapshot 0, the creation snapshot, when
#'   this call creates the lake. Defaults to the `ducklake.author` option
#'   when it is set (see `?ducklake`), otherwise none. Not written for a
#'   lake that already exists.
#' @param commit_message Commit message to record on snapshot 0 when this
#'   call creates the lake (default `"Create lake"`). `NULL`, with no
#'   author, leaves snapshot 0 as DuckLake writes it, without metadata.
#'
#' @details
#' DuckLake writes snapshot 0 itself when it creates a lake, with no author
#' and no commit message. When this call creates the lake, it fills those
#' two fields on snapshot 0 from `author` and `commit_message`, the way
#' [set_snapshot_metadata()] labels a snapshot after the fact, so the
#' history from [list_table_snapshots()] starts with a labeled entry.
#' Nothing is written when the lake already exists, when `read_only` is
#' set, when the attach is pinned with `snapshot_version` or
#' `snapshot_time`, or when the call runs inside an open transaction;
#' `set_snapshot_metadata(snapshot_id = 0)` labels such a lake later. The
#' write is silent, and a failure to write is a warning, not an error. For
#' a PostgreSQL or MySQL catalog, whether the lake already existed is read
#' from the catalog after the attach (one snapshot, id 0, no metadata), so
#' a lake another client created and never wrote to is labeled too.
#'
#' **A missing lake:** A call with `create = FALSE`, with
#' `read_only = TRUE`, or pinned with `snapshot_version` or `snapshot_time`
#' opens an existing lake and cannot create one. When the catalog is a
#' local DuckDB or SQLite file that does not exist, such a call stops
#' before the `ATTACH` with an error that names the file. It creates no
#' directory and no file, and a transaction that is open stays usable.
#' DuckLake refuses these attaches as well, but with `create = FALSE` or a
#' pin it first creates an empty catalog file, which a later attach would
#' take for an existing lake. A catalog on a server or on object storage
#' cannot be checked beforehand, so there the refusal is DuckLake's.
#'
#' **Catalog formats:** This version of the package works with catalogs in
#' the 1.0 and 1.1 formats. It reads DuckLake's metadata tables itself, and
#' a newer format can arrange them differently, so the call reads the
#' lake's format right after the `ATTACH`. A lake in any other format is
#' detached again, and the call stops with an error that names the format.
#' With duckdb 2.0 that does not happen, because its DuckLake extension
#' opens only 1.0 and 1.1 catalogs; it can with a later extension that
#' creates catalogs in a newer format by default. For the same reason the
#' package names format 1.1 in the `ATTACH` when `ducklake_version` is
#' `NULL` and the call either creates a local catalog file or runs with
#' `automatic_migration = TRUE`. DuckLake would otherwise create the
#' catalog in, or migrate it to, the newest format its extension knows, and
#' a migration cannot be undone. The package cannot tell before attaching
#' whether a lake on a PostgreSQL, MySQL, or Quack catalog exists, so a new
#' lake there gets DuckLake's own default; pass `ducklake_version = "1.1"`
#' when creating one.
#'
#' **Upgrading duckdb:** The first write from duckdb 2.0 to a lake whose
#' catalog is a DuckDB file rewrites that file in a storage format duckdb
#' 1.5 cannot open, whatever the lake's catalog format version, and no
#' attach option prevents it: a lake created on duckdb 2.0 with
#' `ducklake_version = "1.0"` is just as unreadable on 1.5 when its catalog
#' is a DuckDB file. SQLite and PostgreSQL catalogs are not affected. So
#' before the first duckdb 2.0 session writes to a DuckDB-file lake that
#' other machines open, take a backup with [backup_ducklake()] and move
#' every client of the lake to 2.0 together; a team that cannot upgrade
#' together belongs on a SQLite or PostgreSQL catalog. The catalog format
#' migration (`automatic_migration`) is a separate, opt-in step.
#' `vignette("deployment")` has the full sequence.
#'
#' **A catalog served over Quack (experimental).** A DuckDB-file catalog
#' admits one process at a time. With `backend = "quack"`, that file is
#' opened by one DuckDB process running a Quack server (see
#' [quack_serve()] and `vignette("quack-remote-access")`), and every
#' client attaches the lake through it: the metadata lives on the server,
#' commits go through it, and the clients read and write the Parquet files
#' themselves, so `lake_path` must be storage the server and every client
#' can reach by the same path, such as a mounted share or an object store.
#' Backups of the catalog are the server's DuckDB file; [backup_ducklake()]
#' copies the data files only.
#'
#' For credential management with PostgreSQL or MySQL, consider DuckDB's
#' built-in secrets manager instead of embedding credentials in the connection
#' string:
#'
#' \preformatted{conn <- get_ducklake_connection()
#' DBI::dbExecute(conn, "CREATE SECRET (
#'     TYPE postgres,
#'     HOST '127.0.0.1',
#'     PORT 5432,
#'     DATABASE ducklake_catalog,
#'     USER 'analyst',
#'     PASSWORD 'secret'
#' )")}
#'
#' Then pass an empty or partial `catalog_connection_string`; DuckDB fills in
#' the rest from the secret. See
#' \url{https://duckdb.org/docs/stable/configuration/secrets_manager}.
#'
#' A password that is written into `catalog_connection_string` is masked
#' where the package shows the string. [get_ducklake_info()] reports
#' `password=***`, or `user:***@host` for a `postgresql://` URI, and an
#' error from the `ATTACH` is raised with the same masking. DuckLake and
#' the catalog database's extension quote the whole string when a
#' connection fails, so the password would otherwise print whenever the
#' server could not be reached. Every value in the string is masked except
#' those of settings known to hold no secret, such as `host`, `port`,
#' `dbname`, `user`, and `sslmode`, so a mistyped `pasword=` is masked as
#' well. The password part of a URI is masked, and the values in its query
#' by the same rule. Two things stay outside the masking. When a
#' string cannot be parsed, for example because a password with a space in
#' it was not quoted, the complaint from the database's client library can
#' quote a piece of it. And DuckDB itself keeps the string as it was given
#' and lists it in `duckdb_databases()`. A secret avoids both.
#'
#' **Windows limitation:** The `postgres` and `mysql` DuckDB extensions are not
#' available on Windows (MinGW toolchain). Only `duckdb` and `sqlite` backends
#' work there. Use Linux, macOS, or WSL for PostgreSQL/MySQL backends.
#' See \url{https://github.com/duckdb/duckdb/issues/7892}. The `aws` and
#' `azure` extensions are missing on Windows too, so
#' [create_storage_secret()] with `provider = "credential_chain"` or
#' `type = "azure"` does not work there; explicit S3 keys do.
#'
#' @returns Invisibly, `NULL`. Called for its side effect of attaching the
#'   DuckLake catalog to the package's DuckDB connection and, for a lake it
#'   creates, of labeling snapshot 0.
#' @family connection management
#' @export
#'
#' @seealso [detach_ducklake()], [install_ducklake()], [create_storage_secret()]
#'
#' @examplesIf ducklake_extension_available()
#' # DuckDB catalog (default)
#' lake_dir <- tempfile("my_lake_")
#' dir.create(lake_dir)
#' attach_ducklake("my_lake", lake_path = lake_dir, author = "Data Engineer")
#' detach_ducklake("my_lake")
#'
#' # Custom inlining threshold for a streaming workload
#' stream_dir <- tempfile("streaming_lake_")
#' dir.create(stream_dir)
#' attach_ducklake(
#'   "streaming_lake",
#'   lake_path = stream_dir,
#'   data_inlining_row_limit = 100
#' )
#'
#' detach_ducklake("streaming_lake", shutdown = TRUE)
#' unlink(c(lake_dir, stream_dir), recursive = TRUE)
#'
#' # The remaining forms need a catalog server, or extensions that are
#' # downloaded on first use, so they are not run here.
#' \dontrun{
#' # PostgreSQL catalog
#' attach_ducklake(
#'   "my_lake",
#'   backend = "postgres",
#'   catalog_connection_string = "dbname=ducklake_catalog host=localhost",
#'   lake_path = "/shared/lake/data/"
#' )
#'
#' # SQLite catalog
#' attach_ducklake(
#'   "my_lake",
#'   backend = "sqlite",
#'   catalog_connection_string = "metadata.sqlite",
#'   lake_path = "data_files/"
#' )
#'
#' # MySQL catalog
#' attach_ducklake(
#'   "my_lake",
#'   backend = "mysql",
#'   catalog_connection_string = "db=ducklake_catalog host=localhost",
#'   lake_path = "data_files/"
#' )
#'
#' # A DuckDB catalog held open by a Quack server, shared by several clients
#' # (experimental); the data path is a share every client mounts
#' attach_ducklake(
#'   "my_lake",
#'   backend = "quack",
#'   catalog_connection_string = "quack:catalog.example.org",
#'   quack_token = askpass::askpass("Quack token"),
#'   lake_path = "/shared/lake/data/"
#' )
#'
#' # DuckDB catalog on local disk, Parquet data on S3
#' create_storage_secret("s3", provider = "credential_chain")
#' attach_ducklake(
#'   "trial_lake",
#'   lake_path = "s3://my-trial-lake/data",
#'   catalog_connection_string = "trial_lake.ducklake"
#' )
#'
#' # Read-only attach of a .ducklake catalog straight from object storage
#' attach_ducklake(
#'   "trial_lake",
#'   lake_path = "s3://my-trial-lake/data",
#'   catalog_connection_string = "s3://my-trial-lake/trial_lake.ducklake",
#'   read_only = TRUE
#' )
#'
#' # Encrypted Parquet files (keys live in the catalog); needs httpfs
#' attach_ducklake("secure_lake", lake_path = "path/to/lake", encrypted = TRUE)
#'
#' # Encrypt the catalog database too -- it is where the Parquet keys live.
#' # askpass prompts for the key so it never sits in code.
#' attach_ducklake(
#'   "secure_lake",
#'   lake_path = "path/to/lake",
#'   encrypted = TRUE,
#'   meta_encryption_key = askpass::askpass("Catalog encryption key")
#' )
#'
#' # A frozen view of the lake as of snapshot 12, e.g. to reproduce a report.
#' # A pinned attach opens an existing lake, under the name it was created with
#' attach_ducklake("my_lake", lake_path = "path/to/lake", snapshot_version = 12)
#'
#' # A lake made with duckdb 1.5 is a 1.0 catalog and opens as it is. Once
#' # every client is on duckdb 2.0: back it up, then attach once with
#' # automatic_migration to move it to 1.1; later attaches need nothing
#' attach_ducklake("old_lake", lake_path = "path/to/lake")
#' backup_ducklake("old_lake", lake_path = "path/to/lake", backup_path = "path/to/backups")
#' detach_ducklake("old_lake")
#' attach_ducklake("old_lake", lake_path = "path/to/lake", automatic_migration = TRUE)
#' get_ducklake_info("old_lake")$format_version
#'
#' # A new lake that duckdb 1.5 clients can still open: a 1.0 catalog in
#' # SQLite (a DuckDB-file catalog written by 2.0 would lock them out)
#' attach_ducklake(
#'   "shared_lake",
#'   backend = "sqlite",
#'   catalog_connection_string = "/shared/lakes/shared_lake/catalog.sqlite",
#'   lake_path = "/shared/lakes/shared_lake/data",
#'   ducklake_version = "1.0"
#' )
#'
#' # Open an existing lake, and error if it is not there
#' attach_ducklake("prod_lake", lake_path = "/lakes/prod", create = FALSE)
#'
#' # Several lakes in one PostgreSQL database, one schema each
#' attach_ducklake(
#'   "study_a",
#'   backend = "postgres",
#'   catalog_connection_string = "dbname=lakes host=db.example.org",
#'   lake_path = "s3://lakes/study_a",
#'   metadata_schema = "study_a"
#' )
#' }
attach_ducklake <- function(ducklake_name, lake_path,
                             backend = c("duckdb", "postgres", "sqlite", "mysql", "quack"),
                             catalog_connection_string = NULL,
                             read_only = FALSE,
                             override_data_path = FALSE,
                             data_inlining_row_limit = NULL,
                             encrypted = FALSE,
                             meta_encryption_key = NULL,
                             snapshot_version = NULL,
                             snapshot_time = NULL,
                             ducklake_version = NULL,
                             automatic_migration = FALSE,
                             create = TRUE,
                             metadata_schema = NULL,
                             quack_token = NULL,
                             author = NULL,
                             commit_message = "Create lake") {
  backend <- match.arg(backend)
  check_identifier(ducklake_name)
  author <- resolve_author(author)
  check_optional_string(commit_message, "commit_message")
  check_optional_string(quack_token, "quack_token")
  if (!is.null(quack_token) && backend != "quack") {
    cli::cli_abort(c(
      "{.arg quack_token} applies to the {.val quack} backend only.",
      "i" = "It is the token of the Quack server that holds the catalog."
    ))
  }

  if (!is.null(snapshot_version) && !is.null(snapshot_time)) {
    cli::cli_abort(
      "Provide only one of {.arg snapshot_version} and {.arg snapshot_time}."
    )
  }
  if (!is.null(snapshot_time)) {
    check_not_future(snapshot_time, "snapshot_time")
  }

  if (!is.null(meta_encryption_key)) {
    if (backend != "duckdb") {
      cli::cli_abort(c(
        "{.arg meta_encryption_key} is only supported for the {.val duckdb} backend.",
        "i" = "It encrypts the DuckDB catalog database file. A {.val {backend}} catalog is encrypted with that database's own tools."
      ))
    }
    if (!is.character(meta_encryption_key) ||
        length(meta_encryption_key) != 1 ||
        is.na(meta_encryption_key) ||
        !nzchar(meta_encryption_key)) {
      cli::cli_abort(
        "{.arg meta_encryption_key} must be a single, non-empty string."
      )
    }
  }

  # DuckLake refuses any other schema on a SQLite catalog, but only after
  # the ATTACH has created an empty catalog file
  if (backend == "sqlite" && !is.null(metadata_schema) &&
      !identical(metadata_schema, "main")) {
    cli::cli_abort(c(
      "{.arg metadata_schema} must be {.val main} for the {.val sqlite} backend, or left out.",
      "x" = "Got {.val {metadata_schema}}.",
      "i" = "A SQLite catalog has a single schema, so each lake needs a SQLite file of its own."
    ))
  }

  # DuckDB refuses a statement that is not valid UTF-8, so a string with
  # other bytes in it can never attach, and R's regex functions warn about
  # one with the whole string, a password or a key, quoted in the warning
  check_valid_text(catalog_connection_string, "catalog_connection_string")
  check_valid_text(meta_encryption_key, "meta_encryption_key")
  check_valid_text(quack_token, "quack_token")

  if (missing(lake_path) || is.null(lake_path)) {
    cli::cli_abort(c(
      "A {.arg lake_path} is required.",
      "i" = "This specifies the directory where the catalog and Parquet data files are stored.",
      "i" = "Example: {.code attach_ducklake(\"{ducklake_name}\", lake_path = \"path/to/lake\")}"
    ))
  }
  lake_path <- normalize_lake_path(lake_path)

  # DuckLake creates a lake only through a writable attach that is not
  # pinned to a snapshot
  can_create <- isTRUE(create) && !read_only &&
    is.null(snapshot_version) && is.null(snapshot_time)

  # DuckDB cannot create a database file in a directory that does not
  # exist, so when the call can create a lake, create the local lake
  # directory (and the directory of a local catalog file) on demand. An
  # attach of an existing lake needs neither.
  if (can_create) {
    ensure_local_dir(lake_path)
    if (backend %in% c("duckdb", "sqlite") && !is.null(catalog_connection_string)) {
      ensure_local_dir(dirname(catalog_connection_string))
    }
  }

  # Non-DuckDB backends also need a connection string
  if (backend != "duckdb") {
    if (is.null(catalog_connection_string)) {
      cli::cli_abort(c(
        "A {.arg catalog_connection_string} is required for the {.val {backend}} backend.",
        "i" = "See {.url https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database} for connection string formats."
      ))
    }
  }
  
  # The catalog file of a file-based backend, NULL for a server catalog.
  # Whether it exists is noted before ATTACH, which creates it, so a lake
  # that was already there can be told from one this call makes.
  catalog_path <- switch(backend,
    duckdb = if (!is.null(catalog_connection_string)) {
      catalog_connection_string
    } else {
      file.path(lake_path, paste0(ducklake_name, ".ducklake"))
    },
    sqlite = catalog_connection_string,
    NULL
  )

  # DuckDB cannot create or write a database file on object storage, so a
  # writable duckdb-backend lake needs its catalog on local disk
  if (backend == "duckdb" && !read_only && is_remote_path(catalog_path)) {
    cli::cli_abort(c(
      "DuckDB cannot write its catalog file to object storage.",
      "x" = "The catalog would live at {.val {mask_connection_string(catalog_path)}}.",
      "i" = "Pass {.arg catalog_connection_string} with a local path for the catalog file; {.arg lake_path} then only sets where the Parquet data goes.",
      "i" = "Or attach an existing remote catalog with {.code read_only = TRUE}.",
      "i" = "Or pick a {.arg backend} whose catalog lives elsewhere, such as {.val sqlite} or {.val postgres}."
    ))
  }
  catalog_existed <- !is.null(catalog_path) &&
    !is_remote_path(catalog_path) && file.exists(catalog_path)
  # A local catalog file that is not there. A catalog on a server or on
  # object storage cannot be checked from here, so it is never "missing".
  catalog_missing <- !is.null(catalog_path) &&
    !is_remote_path(catalog_path) && !catalog_existed

  if (backend == "mysql") {
    cli::cli_warn(c(
      "MySQL has known issues as a DuckLake catalog backend.",
      "i" = "See {.url https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database#mysql} for details."
    ))
  }
  
  conn <- get_ducklake_connection()

  # Check if this ducklake is already attached to avoid conflicts
  # Query the list of attached databases
  attached <- tryCatch({
    DBI::dbGetQuery(conn, "SELECT database_name, type FROM duckdb_databases();")
  }, error = function(e) NULL)

  if (ducklake_name %in% attached$database_name) {
    # Already attached - just switch to it. The registry keeps the metadata
    # schema of the first attach unless this call names one. This call did
    # not attach the lake, so a refusal leaves it attached. Only a DuckLake
    # has a format to read: on a database of another type the read would be
    # a failed statement, which aborts a caller's open transaction.
    if (identical(attached$type[attached$database_name == ducklake_name], "ducklake")) {
      check_catalog_format(ducklake_name, conn, attached_here = FALSE)
    }
    db_execute(sprintf("USE %s;", quote_ident(ducklake_name, conn)))
    if (is.null(metadata_schema)) {
      metadata_schema <- .ducklake_env$lakes[[ducklake_name]]$metadata_schema
    }
    register_lake(ducklake_name, backend, catalog_connection_string, metadata_schema)
    return(invisible(NULL))
  }

  # DuckLake refuses these calls too, but with create = FALSE or a pin only
  # after it has created the catalog file, and the empty file would pass
  # for an existing lake at the next attach. Its failed ATTACH also aborts
  # a caller's open transaction. So the call stops before any statement.
  if (catalog_missing && !can_create) {
    why <- if (!isTRUE(create)) {
      "{.code create = FALSE} opens an existing lake and does not create one."
    } else if (read_only) {
      "A {.code read_only = TRUE} attach opens an existing lake and cannot create one."
    } else {
      pin <- if (!is.null(snapshot_version)) "snapshot_version" else "snapshot_time"
      "An attach pinned with {.arg {pin}} opens an existing lake and cannot create one."
    }
    cli::cli_abort(c(
      "Cannot find a catalog file at {.path {catalog_path}}.",
      "x" = why,
      "i" = if (backend == "duckdb" && is.null(catalog_connection_string)) {
        "The catalog file is looked for in {.arg lake_path} under the lake's name, so check {.arg lake_path} and {.arg ducklake_name}."
      }
    ))
  }

  # Load required extensions (ducklake + backend-specific + crypto/remote IO)
  ensure_extensions(
    backend,
    encrypted = encrypted || !is.null(meta_encryption_key),
    remote = is_remote_path(lake_path) ||
      (!is.null(catalog_connection_string) &&
         is_remote_path(catalog_connection_string))
  )

  # With no version named, DuckLake creates a catalog, and migrates one, in
  # the newest format the extension knows, which can be newer than this
  # package supports. Name the newest supported format where nothing can
  # conflict with it: for a migration, and for a local catalog file that
  # does not exist yet. An existing catalog in an older format would be
  # refused without a migration, so it gets no version.
  if (is.null(ducklake_version) &&
      (isTRUE(automatic_migration) || catalog_missing)) {
    ducklake_version <- supported_formats[length(supported_formats)]
  }

  # Build and run the ATTACH command
  attach_sql <- build_attach_sql(ducklake_name, lake_path, backend,
                                  catalog_connection_string, read_only,
                                  override_data_path,
                                  data_inlining_row_limit,
                                  encrypted,
                                  meta_encryption_key,
                                  snapshot_version,
                                  snapshot_time,
                                  automatic_migration,
                                  create,
                                  metadata_schema,
                                  ducklake_version = ducklake_version,
                                  quack_token = quack_token,
                                  alias = quote_ident(ducklake_name, conn))
  # DuckLake and the catalog database's extension quote the connection
  # string in their errors, a password in it included. The path of a local
  # catalog file is no secret, and its errors are left as DuckDB gives them.
  to_mask <- if (!is_local_catalog(backend, catalog_connection_string)) {
    catalog_connection_string
  }
  if (is.null(to_mask)) {
    db_execute(attach_sql)
  } else {
    tryCatch(
      db_execute(attach_sql),
      error = function(e) stop(mask_attach_error(e, to_mask))
    )
  }

  # Whether this call may have created the lake: not when the catalog was
  # already there
  may_have_created <- can_create && !catalog_existed

  # Checked before USE: a refusal detaches the lake, DuckDB does not detach
  # the database in use, and a failed statement aborts a caller's open
  # transaction
  check_catalog_format(
    ducklake_name, conn,
    may_have_created = may_have_created, catalog_path = catalog_path
  )

  register_lake(ducklake_name, backend, catalog_connection_string, metadata_schema)

  # Label snapshot 0 when this call created the lake. A pinned attach
  # leaves the metadata catalog writable, so `may_have_created` is what
  # stops the write there. Not inside an open transaction: a transaction
  # can write to one attached database, so a label there would block the
  # lake writes that follow it. Before USE: with the lake as the database
  # in use and a PostgreSQL database attached to the session, the label's
  # UPDATE fails on a SQLite catalog with "database is locked".
  if (may_have_created && !in_transaction(conn)) {
    label_creation_snapshot(ducklake_name, author, commit_message, conn, mask = to_mask)
  }

  db_execute(sprintf("USE %s;", quote_ident(ducklake_name, conn)))

  invisible(NULL)
}

#' Catalog formats this version of the package can use, oldest first
#' @noRd
supported_formats <- c("1.0", "1.1")

#' Stop when a lake's catalog is in a format the package cannot use
#'
#' The metadata readers and the table rewrites name columns of DuckLake's
#' catalog tables, so on a format the package does not know they fail with
#' binder errors the first time one is called. This turns that into one
#' error at attach. A version that cannot be read lets the attach stand.
#'
#' @param ducklake_name The lake, attached and not the database in use.
#' @param conn A DBI connection.
#' @param attached_here `TRUE` when the calling `attach_ducklake()` ran the
#'   `ATTACH`. The lake is then detached before the error; a lake that was
#'   attached already is left as it was.
#' @param may_have_created Whether that `ATTACH` may have created the lake.
#' @param catalog_path The lake's local catalog file, `NULL` for a catalog
#'   on a server.
#' @returns Invisibly, the format version, `NA` when it could not be read.
#' @noRd
check_catalog_format <- function(ducklake_name, conn, attached_here = TRUE,
                                 may_have_created = FALSE, catalog_path = NULL) {
  version <- lake_format_version(ducklake_name, conn)
  if (is.na(version) || version %in% supported_formats) {
    return(invisible(version))
  }

  state <- if (!attached_here) {
    "The lake was attached before this call and stays attached."
  } else {
    detached <- tryCatch(
      {
        db_execute(sprintf("DETACH %s;", quote_ident(ducklake_name, conn)), conn = conn)
        TRUE
      },
      error = function(e) FALSE
    )
    if (detached) {
      "The lake has been detached again."
    } else {
      "The lake could not be detached. Detach it with {.code detach_ducklake(\"{ducklake_name}\")}."
    }
  }
  left_behind <- if (!may_have_created) {
    NULL
  } else if (!is.null(catalog_path)) {
    "This call created the catalog at {.path {catalog_path}}, and it is still there. Delete it before creating the lake again: DuckLake does not downgrade a catalog."
  } else {
    "If this call created the lake, its catalog is still in the catalog database. Remove it before creating the lake again: DuckLake does not downgrade a catalog."
  }
  newest <- supported_formats[length(supported_formats)]

  cli::cli_abort(c(
    "Lake {.val {ducklake_name}} is in DuckLake catalog format {.val {version}}, which ducklake {utils::packageVersion('ducklake')} cannot use.",
    "x" = "This version of ducklake supports formats {.val {supported_formats}}.",
    "i" = state,
    "i" = "To use this lake, update ducklake to a version that supports format {.val {version}}.",
    "i" = "To create a new lake in a supported format, pass {.code ducklake_version = \"{newest}\"}.",
    "i" = left_behind
  ))
}

#' Collapse duplicate slashes in a local lake path
#'
#' DuckLake stores DATA_PATH verbatim and compares file paths as exact
#' strings, so a doubled slash -- which R's [tempdir()] produces on macOS --
#' makes every live data file look untracked to
#' `ducklake_delete_orphaned_files()`, turning orphan cleanup destructive.
#' Remote URIs (`s3://`, `gs://`, ...) are left untouched.
#'
#' @param lake_path Path as supplied by the user.
#' @returns The path with runs of `/` collapsed to one.
#' @noRd
normalize_lake_path <- function(lake_path) {
  if (is_remote_path(lake_path)) {
    return(lake_path)
  }
  gsub("/{2,}", "/", lake_path)
}

#' Install and load required DuckDB extensions for a given backend
#'
#' @param backend Catalog backend type
#' @param encrypted Whether the lake uses encrypted storage. Writing
#'   encrypted files requires the full crypto module from the httpfs
#'   extension on platforms where the built-in module is read-only
#'   (notably Windows).
#' @param remote Whether the data path or catalog path is a remote URI, in
#'   which case httpfs handles the IO. Loading it up front beats relying on
#'   DuckDB's mid-statement autoload, which can fail.
#' @returns Invisibly, `NULL`. Called for its side effect of loading (and, if
#'   necessary, installing) the required DuckDB extensions.
#' @keywords internal
ensure_extensions <- function(backend, encrypted = FALSE, remote = FALSE) {
  load_or_install_extension("ducklake")

  # A Quack catalog speaks HTTP, which httpfs provides
  if (encrypted || remote || backend == "quack") {
    tryCatch(
      load_or_install_extension("httpfs"),
      error = function(e) {
        cli::cli_warn(c(
          "Could not load the {.pkg httpfs} extension: {e$message}",
          "i" = if (encrypted) {
            "Writing encrypted files may fail where DuckDB's built-in crypto module is read-only (e.g., Windows)."
          } else {
            "Remote paths will only work if DuckDB manages to autoload httpfs itself."
          }
        ))
      }
    )
  }

  ext <- switch(backend,
    postgres = "postgres",
    sqlite = "sqlite",
    mysql = "mysql",
    quack = "quack",
    NULL
  )

  if (!is.null(ext)) {
    load_or_install_extension(ext)
  }
}

#' Build the ATTACH SQL for a DuckLake
#'
#' @param ducklake_name Name for the ducklake alias
#' @param lake_path Path for data files
#' @param backend Catalog backend type
#' @param catalog_connection_string Backend-specific connection string; for
#'   the duckdb backend, an optional path for the catalog file
#' @param read_only Whether to attach in read-only mode
#' @param override_data_path Whether to add OVERRIDE_DATA_PATH TRUE
#' @param data_inlining_row_limit Optional integer for DATA_INLINING_ROW_LIMIT
#' @param encrypted Whether to add ENCRYPTED TRUE
#' @param meta_encryption_key Optional key for META_ENCRYPTION_KEY
#' @param snapshot_version Optional snapshot id for SNAPSHOT_VERSION
#' @param snapshot_time Optional timestamp for SNAPSHOT_TIME
#' @param automatic_migration Whether to add AUTOMATIC_MIGRATION
#' @param create Whether to allow creating the lake (CREATE_IF_NOT_EXISTS)
#' @param metadata_schema Optional schema for METADATA_SCHEMA
#' @param ducklake_version Optional catalog format version for
#'   DUCKLAKE_VERSION, `"1.0"` or `"1.1"`
#' @param quack_token Optional token for META_TOKEN (`"quack"` backend)
#' @param alias The lake's name as it is written after `AS`. A name that is
#'   a reserved word (`primary`, `left`) has to be quoted there, or the
#'   statement is a parser error, and DuckDB's parser error quotes the
#'   statement, the connection string and the encryption key with it.
#'
#' @returns A SQL ATTACH statement string
#' @keywords internal
build_attach_sql <- function(ducklake_name, lake_path, backend,
                              catalog_connection_string, read_only,
                              override_data_path = FALSE,
                              data_inlining_row_limit = NULL,
                              encrypted = FALSE,
                              meta_encryption_key = NULL,
                              snapshot_version = NULL,
                              snapshot_time = NULL,
                              automatic_migration = FALSE,
                              create = TRUE,
                              metadata_schema = NULL,
                              ducklake_version = NULL,
                              quack_token = NULL,
                              alias = ducklake_name) {
  connection_string <- switch(backend,
    duckdb = {
      ducklake_path <- if (!is.null(catalog_connection_string)) {
        catalog_connection_string
      } else {
        file.path(lake_path, paste0(ducklake_name, ".ducklake"))
      }
      sprintf("ducklake:%s", ducklake_path)
    },
    postgres = sprintf("ducklake:postgres:%s", catalog_connection_string),
    sqlite = sprintf("ducklake:sqlite:%s", catalog_connection_string),
    mysql = sprintf("ducklake:mysql:%s", catalog_connection_string),
    quack = sprintf("ducklake:%s", build_quack_uri(catalog_connection_string))
  )
  
  options <- character()
  
  if (!is.null(lake_path)) {
    options <- c(options, sprintf("DATA_PATH %s", quote_sql(lake_path)))
  }
  
  if (read_only) {
    options <- c(options, "READ_ONLY")
  }

  if (override_data_path) {
    options <- c(options, "OVERRIDE_DATA_PATH TRUE")
  }

  if (!is.null(data_inlining_row_limit)) {
    options <- c(options, sprintf("DATA_INLINING_ROW_LIMIT %d", as.integer(data_inlining_row_limit)))
  }

  if (encrypted) {
    options <- c(options, "ENCRYPTED TRUE")
  }

  if (!is.null(meta_encryption_key)) {
    options <- c(
      options,
      sprintf("META_ENCRYPTION_KEY %s", quote_sql(meta_encryption_key))
    )
  }

  # META_ options are forwarded to the metadata catalog's own ATTACH; for a
  # Quack catalog that is the server's authentication token
  if (!is.null(quack_token)) {
    options <- c(options, sprintf("META_TOKEN %s", quote_sql(quack_token)))
  }

  if (!is.null(snapshot_version)) {
    options <- c(
      options,
      sprintf("SNAPSHOT_VERSION %d", as.integer(snapshot_version))
    )
  }

  if (!is.null(snapshot_time)) {
    options <- c(
      options,
      sprintf("SNAPSHOT_TIME %s", quote_sql(format_timestamp(snapshot_time)))
    )
  }

  if (!is.null(ducklake_version)) {
    if (!is.character(ducklake_version) || length(ducklake_version) != 1 ||
        is.na(ducklake_version) || !ducklake_version %in% supported_formats) {
      cli::cli_abort(c(
        "{.arg ducklake_version} must be the string {.or {.val {supported_formats}}}.",
        "x" = "Got {.val {ducklake_version}}."
      ))
    }
    options <- c(
      options,
      sprintf("DUCKLAKE_VERSION %s", quote_sql(ducklake_version))
    )
  }

  if (automatic_migration) {
    options <- c(options, "AUTOMATIC_MIGRATION")
  }

  if (!isTRUE(create)) {
    options <- c(options, "CREATE_IF_NOT_EXISTS false")
  }

  if (!is.null(metadata_schema)) {
    check_identifier(metadata_schema, arg = "metadata_schema")
    options <- c(options, sprintf("METADATA_SCHEMA %s", quote_sql(metadata_schema)))
  }

  if (length(options) > 0) {
    options_str <- paste(options, collapse = ", ")
    sprintf("ATTACH %s AS %s (%s);", quote_sql(connection_string), alias, options_str)
  } else {
    sprintf("ATTACH %s AS %s;", quote_sql(connection_string), alias)
  }
}
