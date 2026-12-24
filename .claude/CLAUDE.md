# ducklake development notes

## Scope decisions

- **MotherDuck is out of scope** (decided 2026-08-10). The package targets
  self-hosted DuckLake catalogs (DuckDB, PostgreSQL, SQLite, MySQL): no
  `md:` backend and no MotherDuck-specific attach forms. Revisit only if
  that decision is explicitly reopened.
- **SQL macros are deliberately not wrapped** (2026-08-10). A macro body is
  raw SQL, and dbplyr cannot translate R calls into user-defined macros, so
  a wrapper would add quoting risk without removing any SQL from user code.
  Views (`create_view()`) cover shared logic; `vignette("views-comments-labels")`
  documents the raw `DBI::dbExecute()` escape hatch for macros.

## Reference

- The feature set was cross-checked against "DuckLake: The Definitive
  Guide" (Martin & Monahan, O'Reilly early release 4, chapters 1-4) in
  August 2026. Watch items when later chapters publish: one-command
  Iceberg catalog export (chapter 6), performance-tuning guidance
  (chapter 5).
- DuckLake limits confirmed empirically (August 2026, DuckDB 1.5.1): one
  update/delete action per MERGE statement (`merge_into()` falls back to
  MERGE + DELETE in one transaction), no MERGE RETURNING, `ALTER COLUMN
  SET TYPE` allows widening promotions only, and `ADD COLUMN ... DEFAULT`
  backfills existing rows. Rechecked on DuckDB 2.0.0 with DuckLake 1.1
  (2026-10-21): still one action per MERGE, and `RETURNING` is refused on
  a lake table for `INSERT`, `UPDATE`, and `DELETE` as well (so
  data-modifying CTEs that return rows do not work there); triggers and
  `CHECK` constraints are refused on lake tables; the widening set grew
  (integers to `HUGEINT`/`FLOAT`/`DOUBLE`, `TIMESTAMP` to `TIMESTAMPTZ`,
  `"NULL"` to any scalar type). Rechecked on DuckDB 2.0.1 (2026-12-23):
  unchanged, with `PRIMARY KEY` and `UNIQUE` refused as well. A `MERGE`
  whose source has several rows for one target row succeeds there; the
  2.0.1 release post says 2.0.0 raised an error and that 2.1 will change
  it again, and the `merge_into()` docs already say to keep source keys
  unique.
- ATTACH behavior confirmed empirically (2026-08-27): `META_`-prefixed
  ATTACH options are forwarded to the catalog database, so
  `META_ENCRYPTION_KEY` encrypts a duckdb-format catalog
  (`meta_encryption_key` in `attach_ducklake()`). ATTACH cannot take bound
  parameters -- DuckLake re-serializes forwarded options into an internal
  second ATTACH -- so option values interpolate via `quote_sql()`.
  `META_TOKEN` authenticates a catalog served over Quack the same way
  (2026-10-22).

## Decisions from the September 2026 review

- **Writes from lazy tables run in-engine** (2026-09-04). `create_table()`
  runs `CREATE TABLE ... AS`; `replace_table()` materializes the query in
  a DuckDB temp table, then rebuilds the target. Column comments are copied
  by name from the query's base tables so labels survive pipelines.
- **DuckLake in-transaction rules, confirmed empirically on DuckDB 1.5.5**
  (2026-09-04): `ALTER TABLE ... SET PARTITIONED BY / SORTED BY` is refused
  on a table holding inlined rows written in the open transaction, so keys
  go on the empty table before the rows are inserted; `set_option()` is
  refused for a table created in the open transaction (still so on 2.0,
  where `ALTER TABLE ... SET (...)` is accepted instead, see the DDL
  options entry below); `CREATE OR REPLACE TABLE` followed by
  `INSERT` in one transaction commits an empty table (fixed in 1.1; the
  rewrites keep `DROP` + `CREATE` anyway); a `DEFAULT` accepts plain
  constants only (on 2.0 `ADD COLUMN` takes typed literals and casts and
  still refuses `now()`); some failed DDL leaves an aborted transaction
  even in autocommit mode, which `db_execute_ddl()` rolls back (the tested
  case no longer does on 2.0; the helper stays); DuckDB temp tables are
  transactional, so the rollback handler must run before the temp-table
  cleanup.
- **`replace_table()` and `restore_table_version()` change the table id**
  (DuckLake has no in-place replace); every piece of metadata DuckLake
  keys to the id is captured first and put back.
- **`set_snapshot_metadata()` fills blanks only** unless `overwrite = TRUE`;
  at-commit metadata is the audited path, and an overwrite is an edit to
  the audit trail.
- **Minimum duckdb is 2.0.1** (raised from 2.0.0 on 2026-12-23; 2.0.0
  replaced 1.5.5 on 2026-10-21, the day DuckDB 2.0.0 and DuckLake 1.1
  shipped). The 0.9.0 code already ran on
  2.0 (7 of 1,257 expectations failed, from two upstream changes), but the
  1.1 features the package wraps next need the 2.0 extension, and a dual
  floor would put a version branch in every rewrite path; 1.5 users stay
  on ducklake 0.9.0. The research behind the pass, with every 1.0-era fact
  in this file rechecked on 2.0, is
  `.claude/research/2026-10-21-duckdb-2.0-ducklake-1.1.md`; entries below
  labeled 1.5.5 are rewritten as the PRs that act on them land. Earlier
  floors: 1.5.2 shipped DuckLake 1.0, and 1.5.5 is where duckdb-r settled
  its extension storage API (`duckdb_storage_status()`, `duckdb(home = )`),
  which `ducklake_extension_available()` still uses. The step to 2.0.1 is
  for a read bug: DuckDB 2.0.0 could miss rows holding `NULL` in a
  database file written by 1.x, a DuckLake catalog kept in a DuckDB file
  included (duckdb/duckdb#28355 and duckdb/ducklake#1871; taken from the
  2.0.1 release notes, not reproduced here). duckdb reached CRAN as 2.0.0
  on 2026-10-23 and as 2.0.1 on 2026-11-23, so CI takes duckdb from CRAN
  again. `https://duckdb.r-universe.dev`, which the workflows used while
  2.0.0 was a GitHub tag only, now serves 2.0.99.9000, a DuckDB 2.1 alpha
  build, and stays out of them.
- **A DuckDB 2.0 write to a DuckDB-file catalog locks 1.5 clients out**
  (confirmed 2026-10-21). DuckDB 2.0 rewrites the catalog file at storage
  version 69 on its first write, whatever the catalog's DuckLake format
  version; 1.5.5 then fails with "cannot initialize database with storage
  version 7 - which is lower than what the database itself uses (69)".
  `DUCKLAKE_VERSION '1.0'` pins the format, not the storage version, and
  `META_STORAGE_VERSION` is refused ("Unexpected duplicate option
  storage_version") because DuckLake sets it itself. A writable 2.0 attach
  that only read left the file readable. A SQLite catalog went through the
  same steps and stayed readable on 1.5.5; PostgreSQL was not tested. New
  2.0 lakes are 1.1 catalogs; a 1.0 catalog stays 1.0 until attached with
  `AUTOMATIC_MIGRATION`, which cannot be undone.
- **Catalog format versions, confirmed on DuckDB 2.0.0 with extension
  417a9117f5** (2026-10-21, pinned in `test-catalog-version.R`).
  `ducklake_options()` reports `version` (`1.0` or `1.1`, scope GLOBAL),
  which `get_ducklake_info()$format_version` returns. `DUCKLAKE_VERSION
  '1.0'` creates a 1.0 catalog; DuckLake validates the option itself
  ("ducklake_version must be '1.0' or '1.1'"), and `build_attach_sql()`
  checks it first. A 1.0 lake opens as it is with no option;
  `DUCKLAKE_VERSION '1.1'` on it without `AUTOMATIC_MIGRATION` fails with
  "catalog version mismatch ... set AUTOMATIC_MIGRATION to TRUE". The
  migration runs during ATTACH (it renames inlined-data metadata columns,
  so a `READ_ONLY` attach fails on the ALTER), writes no snapshot, is a
  no-op on a 1.1 lake, and `DUCKLAKE_VERSION '1.0'` afterwards fails with
  "Cannot downgrade a DuckLake catalog". SQLite catalogs behave the same.
  DuckDB's global `ducklake_default_version` setting supplied the version
  when the option was absent, for existing catalogs too, and set to `'1.0'`
  it kept `AUTOMATIC_MIGRATION` from migrating. Since the extension build
  for DuckDB 2.0.1 (`08089b16dc`, confirmed 2026-12-23) it applies to new
  catalogs only: an existing 1.1 catalog attaches under `'1.0'`, and
  `AUTOMATIC_MIGRATION` migrates a 1.0 catalog despite it. The package
  does not touch the setting. 1.1 reserves column names starting with `_ducklake_`, and a
  migration that meets one in an inlined table stops until the column is
  renamed and the inlined data flushed on a 1.0 attach.
- **`migrate_ducklake()` was considered and declined** (2026-10-21). The
  registry carries what a re-attach needs (backend, connection string,
  metadata schema), but the wrapper would have to refuse the deployments
  where the backup matters most: `backup_ducklake()` copies no catalog for
  PostgreSQL or MySQL and refuses remote data paths, an encrypted DuckDB
  catalog needs `meta_encryption_key` carried through `...` or the lake is
  left detached, and per-connection settings such as
  `data_inlining_row_limit` would be dropped silently. The three-call
  sequence (backup, detach, attach with `automatic_migration = TRUE`)
  works on every deployment and is documented in `vignette("deployment")`
  and `attach_ducklake()`, with `get_ducklake_info()$format_version` as
  the check before and after.
- **A future time-travel timestamp is refused in R** (2026-10-21). DuckLake
  1.1 rejects `AT (TIMESTAMP => future)`, `SNAPSHOT_TIME`, the change-feed
  bounds, and `ducklake_list_files(snapshot_time = )` with "Cannot time
  travel to a future timestamp", and through dbplyr that arrives as "Can't
  query fields" when the lazy table is first touched. `check_not_future()`
  runs first in `get_ducklake_table_asof()`, `restore_table_version()`,
  `get_table_changes()`, `list_ducklake_files()`, and `attach_ducklake()`;
  a character timestamp is read as UTC, an unparseable one is left to
  DuckLake. A snapshot's own time is inclusive (`AT (TIMESTAMP => its
  time)` reads it; `Sys.time()` works because it is past by the time the
  query runs), so docs and tests no longer add a second. That needed
  `format_timestamp()` to round to the microsecond: R's `%OS6` truncates
  the binary fraction, so about half of all snapshot times rendered one
  microsecond early and "does not exist at timestamp" followed; `+ 1`
  had hidden it. On a catalog server both statements about a snapshot's
  own time and `Sys.time()` hold only while the server's clock is not
  ahead of the client's, see the 2026-12-23 entry on snapshot times.
- **`snapshots()` change keys** (read from the extension source,
  2026-10-21; the same on the 1.0 and 1.1 branches): `tables_created`,
  `tables_inserted_into`, `tables_deleted_from`, `tables_altered`,
  `tables_dropped`, `schemas_created`, `schemas_dropped`, `views_created`,
  `views_altered`, `views_dropped`, `scalar_macros_created`,
  `scalar_macros_dropped`, `table_macros_created`,
  `table_macros_dropped`, `inlined_insert`, `inlined_delete`,
  `flushed_inlined`, `merge_adjacent`, `rewrite_delete`, and
  `compacted_table` (1.1 only, for catalogs written by older versions).
  `plot_snapshots()` had looked for `compacted`, which no version writes.
  Under 1.1 a compaction result is one row per operation and
  `files_created` can be more than 1, or 0.
- **`CHECKPOINT` expires and deletes nothing without a policy**
  (`expire_older_than`, `delete_older_than`); verified 2026-09-04.
- **Schema-qualified names go through `dbplyr::tbl_sql()` with a quoted
  `I()` path**, because the duckdb driver's `tbl()` method wraps any
  dotted name it cannot find as a literal table name in raw SQL, which
  `rows_*()` cannot write to. duckdb-r 2.0.1 leaves `I()` names to dbplyr,
  and `rows_insert(in_place = TRUE)` writes to `tbl(con, I("lake.a.b.t"))`
  (confirmed 2026-12-23), so the driver's reason is gone for `I()` paths;
  the `tbl_sql()` route was kept as it is.
- **Windows (`windows_amd64_mingw`, what duckdb-r uses)**: `sqlite_scanner`,
  `httpfs`, `quack`, and `ducklake` exist; `postgres`, `mysql`, `aws`, and
  `azure` do not (checked 2026-09-04 for v1.5.1 and v1.5.5, and
  2026-10-21 for v2.0.0: unchanged).
- **Extension persistence** (duckdb-r 1.5.5, confirmed 2026-09-07): every
  new `duckdb()` driver resolves one home root, `home` argument →
  `duckdb.home` option → `DUCKDB_R_HOME` → existing `~/.duckdb` →
  interactive one-time offer to create `~/.duckdb` (`askYesNo`, default
  yes) → per-session tempdir; non-interactive sessions get a throttled
  message instead. The R client sets `autoinstall_known_extensions =
  false`, so an explicit `LOAD` never downloads and
  `load_or_install_extension()` is the package's only install path. Local
  development and CI set `DUCKDB_R_HOME`.
- **No load-time extension check or install** (2026-09-07).
  `install_ducklake()` is optional: `attach_ducklake()` installs on first
  use after a message, and duckdb's connect-time prompt handles the durable
  directory. An `.onLoad()`/`.onAttach()` probe would start DuckDB on every
  `library(ducklake)` (dependency loads and `R CMD check` included) to
  answer a question the attach path already answers; a load-time download
  would break CRAN's rule against writing outside the session tempdir
  without consent; a startup message about the directory would fire in
  every session for every user without the setting and duplicate duckdb's
  prompt. `create_ducklake_connection()` deliberately passes no `home`, so
  that prompt is not suppressed.
- **Iceberg interop is documented, not wrapped** (2026-09-04): `COPY FROM
  DATABASE lake TO iceberg_catalog` and `iceberg_to_ducklake()` live in
  DuckDB's iceberg extension; `vignette("loading-data")` shows them. This closes the
  "one-command Iceberg catalog export" watch item above.
- **A commit is confirmed with one line naming its snapshot** (2026-09-06,
  revised 2026-09-11). `begin_transaction()` is silent and stashes what
  this connection last committed; `commit_transaction()` reads it again
  after `COMMIT` and prints `Committed snapshot N (author): message`, or
  says nothing changed when the id did not move, naming the snapshot the
  lake stands at. The id comes from DuckLake's
  `last_committed_snapshot()`, which is attachment state shared by the
  connections of one DuckDB instance (corrected 2026-10-21: the earlier
  note called it connection state, but a second connection's commit moved
  the first connection's value on 1.5.5 and 2.0 alike, and the 1.1 docs
  say so): NA until a change is committed through the attachment, then
  the id of the latest such commit, unmoved by empty commits, rollbacks,
  and commits from other processes. The 2.0.0 floor dropped the fallback
  to `current_snapshot()` for an extension without the function; the
  2026-09-06 note that no better query existed was wrong. `begin_transaction()` reads the
  stash before `BEGIN`: DuckDB starts the transaction on a catalog at the
  first statement that touches it, and on a SQLite catalog that
  transaction holds the file's shared lock until it ends, so a neighbor's
  commit fails with "database is locked" from that point on. The test in
  `test-transactions.R` stages the neighbor's commits in the window before
  the first lake statement. Functions that commit for themselves
  (`restore_table_version()`) print no second confirmation.
- **Article layout** (2026-09-06): `vignette("ducklake")` (Getting
  Started) is one short linear session; recipes live in topical articles
  (Loading Data; Views, Comments, and Labels; Modifying Tables; Choosing a
  Deployment). New recipes go to those, not to Getting Started.
- **The README follows the Getting Started arc** (2026-09-08): one layered
  session in short headed steps (attach, load, derive, read, rebuild,
  history, detach), commit confirmations visible, printed results collected
  so no temp path shows. The dplyneage section screenshots the lake's
  stitched bronze/silver/gold lineage. Rendering `README.Rmd` needs
  dplyneage (GitHub only), webshot2, and Chrome, none of them package
  dependencies, so `README.Rmd` stays build-ignored and `README.md` is
  rendered locally with `devtools::build_readme()`. The lineage chunk
  renders without a warning only with dplyneage newer than 0.3.1, which
  exempts a model's own sources from its unstitched-model check. Since
  2026-12-23 the chunk names its models with the lake in front (see the
  dplyneage entry of that date); CRAN had dplyneage 0.3.1 by then, so the
  GitHub build is still the one to render with.
- **The clinical article is pkgdown-only** (2026-09-09).
  `vignettes/articles/clinical-trial-datalake.Rmd` is built by pkgdown,
  not R CMD check, so it can use dplyneage (GitHub-only), haven, admiral,
  and pharmaversesdtm, declared in `Config/Needs/website`. Bronze loads an
  XPT transfer written from pharmaversesdtm, because pharmaversesdtm has
  no blank cells and the silver blank-to-`NA` step was a no-op on it; XPT
  read with haven does carry blanks. dplyneage draws the gold-to-results
  hop only: admiral runs on data frames and leaves no query tree, so the
  admiral layers' traceability is ADaM metadata. The article claims no
  "Part 11 compliance"; it maps the snapshot history onto the audit-trail
  elements in FDA's 2024 Q&A (Q12-Q14) and cites ICH E6(R3) section 4.2.2.
- **Snapshot 0 is labeled at attach time, by one conditional UPDATE**
  (2026-09-11). DuckLake writes snapshot 0 itself during ATTACH and
  ignores `set_commit_message()` around it (confirmed on DuckDB 1.5.5 and
  again on 2.0.0:
  `BEGIN; ATTACH ...; CALL lake.set_commit_message(...); COMMIT` leaves it
  NULL), and no ATTACH option or setting supplies a default author. So
  `attach_ducklake()` runs one UPDATE on `ducklake_snapshot_changes`
  (`snapshot_id = 0`, all three fields NULL, exactly one row in
  `ducklake_snapshot`) after creating a lake; the rows-affected count says
  whether the lake was new, with no probe-then-write window. It skips
  read-only and pinned attaches (a pinned attach leaves the metadata
  catalog writable), `create = FALSE`, a local catalog file that existed
  before the ATTACH, and an open transaction (a DuckDB transaction writes
  to one attached database, so a label there blocks the lake writes after
  it). Silent; warns on failure. A read-only ATTACH cannot create a lake,
  so that guard matters only for existing lakes on server catalogs. The
  pin guard is in the same position since the extension build for DuckDB
  2.0.1 (`08089b16dc`, confirmed 2026-12-23): a snapshot-pinned ATTACH of
  a lake that does not exist fails with "Cannot write to ..., which is
  attached in read-only mode" and leaves an empty catalog file behind,
  where it used to create the lake. A pinned attach of an existing lake
  still leaves the metadata catalog writable, so the guard stays, but
  `test-creation-snapshot.R` can no longer isolate it with a file catalog,
  whose existing file rules the label out first. `test-postgres.R`
  isolates it on a PostgreSQL catalog (2026-12-23): a pinned attach of a
  blank lake writes no label, and `label_creation_snapshot()` called by
  hand under the same pin does.
- **`ducklake.author` applies at the package's commit points**
  (2026-09-11): `commit_transaction()` (so `with_transaction()` and
  `restore_table_version()`) and the creation snapshot. Not
  `set_snapshot_metadata()`, where the person labeling is not always the
  one who committed, and not autocommit writes, which record no metadata.
  An empty string is refused, so an unset environment variable fails
  loudly instead of recording `""`.
- **`metadata_schema` lives in the lake registry** (2026-09-11). The
  metadata database is hidden from `duckdb_databases()` and
  `duckdb_tables()`, so the schema cannot be discovered after ATTACH;
  `register_lake()` keeps it, and `metadata_prefix()` and
  `get_metadata_table()` read it there. SQLite catalogs refuse
  `METADATA_SCHEMA`.
- **The change viewer is an htmlwidget with hand-written JavaScript**
  (2026-09-15). `view_table_changes()` draws the feed from
  `get_table_changes()`. Every diff fact is computed in R by
  `build_changes_payload()` (update images paired by snapshot and rowid,
  changed cells, counts, column history), so the tests need no browser and
  `inst/htmlwidgets/ducklake_changes.js` only draws. There is no framework
  and no build step: the files in `inst/htmlwidgets` are the sources.
  `htmlwidgets` is in Suggests, gated like ggplot2. The layout is adapted
  from Hadley Wickham's data-diff (https://github.com/hadley/data-diff);
  no code is shared. The feed is capped at `max_rows` after
  `arrange(snapshot_id, rowid, change_type)`, and the cut moves up one row
  rather than separate an update's two images.
- **`ducklake_column` semantics, confirmed empirically on DuckDB 1.5.5**
  (2026-09-15, `test-view-table-changes.R`): every ALTER writes a new
  version of the changed column with the same `column_id` and closes the
  old one; `end_snapshot` is exclusive, so a version ending at N and one
  beginning at N describe one change made by N; `ADD COLUMN` does not
  re-version the other columns; column types are DuckLake names (`int32`,
  `int64`, `float64`, `varchar`). The schema panel reads the table's
  current id only, so a `replace_table()` or `restore_table_version()`
  inside the range appears as the table's creation.
- **Change-feed facts, confirmed on DuckDB 1.5.5** (2026-09-15):
  `ducklake_table_changes()` accepts a start before the current table id's
  `begin_snapshot` and returns the current id's changes only; an insert
  followed by an update in one transaction is one `insert`, and two
  updates of one row in one transaction are one pair, so `(snapshot_id,
  rowid)` is unique per image; a no-op update writes a pair of equal
  images; the feed is read with the schema as of the end snapshot; exact
  timestamp bounds are inclusive at both ends. An attribute on the lazy
  feed survives dbplyr verbs because they assign into `x$lazy_query` on
  the same object. The 1.1 docs add, not probed here: a row updated and
  then deleted in one transaction is reported as a deletion of its
  committed version, a row inserted and deleted in one transaction is not
  reported, and a data column named `rowid`, `snapshot_id`, or
  `change_type` is renamed (`rowid_1`) so the change columns stay
  reachable.
- **Validation rules are views, not catalog tags and not a rules table**
  (2026-09-17). A check is a view in a schema of its own that returns the
  rows breaking a rule; the view's comment is the label and
  `run_checks()` (experimental) counts the rows of every view in the
  schema. Views are the supported way to put rule logic in the catalog:
  no format for the package to own, no metadata write, SQL written by
  dbplyr when the rule is authored and never spliced from stored text (the
  risk that kept macros unwrapped), cross-table rules as plain joins, and
  `WHERE NOT (rule)` passing `NA` the way data-dict's `assert` does.
  Rejected: custom keys in `ducklake_tag` / `ducklake_column_tag` (no SQL
  surface but `COMMENT ON`; hand-written rows fabricate or edit a
  snapshot, are invisible in an open transaction, and are keyed to ids
  that `replace_table()` changes), and a rules table with a stored
  predicate evaluator (a format to migrate, stored SQL text to execute).
  Tags would not suit checks even if writable, since a string still needs
  something to parse and run it; they would suit descriptive dictionary
  facts (units, codelists, origin). `run_checks()` aborts on a missing
  schema so a mistyped name cannot pass a gate, reads labels from
  `duckdb_views()` instead of the metadata tables, and puts one `UNION ALL`
  branch per line so a binder error quotes the broken view. Waiting was
  considered and declined: DuckDB 2.0 triggers shipped on 2026-10-21 and
  are refused on DuckLake tables ("Triggers are not supported for this
  table type"), as are `CHECK` constraints, both confirmed on 2.0.0, and
  nothing upstream signals a tag surface
  (not on the April 2026 roadmap; duckdb/duckdb#10981 and
  duckdb/ducklake#357 unanswered). Watch items: DuckLake CHECK constraints
  ("likely" per the 1.0 docs), a SQL surface for tags (then view tags for
  check attributes and a column dictionary), triggers on DuckLake tables,
  data-dict SQL sources (then a catalog-to-`data-dict.yaml` exporter, with
  `range` from `ducklake_table_column_stats`); nested schemas
  (tgerke/ducklake-r#72) landed with DuckLake 1.1, see the entry below.
- **View and tag behavior, confirmed empirically on DuckDB 1.5.5**
  (2026-09-17, extension d8a1881e): `COMMENT ON TABLE` on a view is
  refused ("Cannot use ALTER TABLE on entry ... it is not a table") and
  leaves no aborted transaction in autocommit, `COMMENT ON VIEW` works, and
  `COMMENT ON COLUMN` on a view is refused on a 1.0 catalog and accepted
  on a 1.1 one (see the column defaults entry); `set_table_comment()` looks the
  name up in `duckdb_views()` first because a failed statement aborts a
  caller's open transaction. `CREATE VIEW` plus `COMMENT ON VIEW` in one
  transaction is one snapshot. `CREATE OR REPLACE VIEW` assigns a new view
  id and drops the comment (`create_view()` puts it back, see below).
  `duckdb_views().comment` shows a label inside
  the creating transaction and as of a snapshot-pinned attach; the
  `ducklake_tag` tables show neither, which moved `get_table_comments()`
  onto the catalog functions (see below). A view read inside an
  open transaction sees pending inserts, updates, and an in-transaction
  `replace_table()`, and views survive a committed `replace_table()` that
  changes a column type. A view in another schema that reads an
  unqualified table can fail to bind when it is first used while another
  database is current, and recurses when it shares the table's name
  (`checks.cars` over `cars`); a schema-qualified table (`main.cars`) binds
  in every case. View changes carry the qualified name for a create
  (`views_created`, also written by a replace) and the view id for
  `views_altered` (comment) and `views_dropped`, and `table_ids_for_name()`
  reads `ducklake_table` only, so `list_table_snapshots()` on a view shows
  creates and replaces but not comment-only changes or drops. A second
  attach of a lake under another name makes a new catalog file, so a pinned
  view of a lake is a detach and re-attach of the same name. On a throwaway
  lake: a hand-inserted `ducklake_tag` row with another key loads and shows
  in `duckdb_tables().tags`; a hand-inserted `ducklake_column_tag` row with
  another key makes every attach, read, and listing fail with "Only comment
  tags are supported for columns currently".
- **`create_schema()` keeps the SQL term** (2026-09-17). `create_layer()`
  was considered. "Schema" is the literal object (`CREATE SCHEMA`,
  `ducklake_schema`) and the word on every surface a user meets next
  (`schema_name` in the listing and comment functions, `set_option(schema
  => ...)`, dbplyr's `in_schema()`, the DuckLake docs, other clients);
  "layer" names one use among several (medallion layers, per-study areas,
  scratch space, `checks`). The second meaning of "schema", a table's
  column layout as in the Schema Evolution reference section, is handled
  in prose where it could confuse.
- **`create_view()` carries a view's comment across a replace**
  (2026-09-17). DuckLake keys the comment to the view id and a replace
  assigns a new one, the situation `replace_table()` handles for tables,
  and since the data checks work a view's comment is a check's label. With
  `replace = TRUE` the comment is read from `duckdb_views()` and set again
  inside the transaction that replaces the view (its own when none is
  open, the caller's otherwise), so the replacement and the comment are one
  snapshot and a view created earlier in the same transaction is covered.
  Silent, like `replace_table()`, and with no argument to opt out:
  `set_table_comment(view, NULL)` clears a comment. Confirmed on DuckDB
  1.5.5: replace plus `COMMENT ON VIEW` in one transaction is one snapshot
  (`views_created`, `views_dropped`, `views_altered`), and a second comment
  in the same transaction leaves one current tag row holding the last
  value, so re-labelling after a replace stays clean.
- **`get_table_comments()` reads DuckDB's catalog functions, not the tag
  tables** (2026-09-17). The metadata query filtered on `end_snapshot IS
  NULL`, the lake's latest committed state, which is not what a session
  sees in two cases. On a snapshot-pinned attach it returned present-day
  comments, so `collect()` restored labels that were not in force at the
  pin. Inside an open transaction it missed pending comments, so
  `capture_table_metadata()` made `replace_table()` and
  `restore_table_version()` put older committed comments back over ones
  set earlier in the same transaction, and `source_column_comments()` did
  not inherit them. `duckdb_tables()`, `duckdb_views()`, and
  `duckdb_columns()` follow the pin and show pending comments (confirmed on
  DuckDB 1.5.5), need no `metadata_prefix()` or registry entry, and do not
  depend on the catalog's table layout. The alternative was a snapshot
  filter on the metadata tables: `current_snapshot()` returns the pinned id
  for version and time pins alike (while `snapshots()` still lists every
  snapshot), so it needed no registry change, but it cannot see an open
  transaction. Rough timing on 60 tables of 25 commented columns: 1.5 ms
  against 2.9 ms for one table, the path `collect()` takes, and 6.4 ms
  against 2.8 ms for the whole lake. Two gaps were confirmed the same day:
  a time-travel read (`get_ducklake_table_version()`,
  `get_ducklake_table_asof()`) got present-day labels from `collect()`,
  which the catalog functions cannot serve because they read one snapshot
  (fixed, see the as-of labels entry below); and `get_table_partitions()` /
  `get_table_sorting()` keep the `end_snapshot IS NULL` filter with no
  catalog function to replace it, so partition and sort keys set in the
  same transaction as a `replace_table()` were lost by it (fixed with a
  stash, see the pending keys entry below).
- **Time-travel reads restore as-of labels from the versioned metadata
  rows** (2026-09-17). `as_ducklake_tbl()` records what a time-travel read
  asked for in a `ducklake_asof` attribute (the version, or the timestamp
  literal sent to DuckLake), which survives dplyr verbs like
  `ducklake_table_name`, and `collect.tbl_ducklake()` then reads column
  comments through the internal `column_comments_asof()` instead of
  `get_table_comments()`. That reader filters `ducklake_table`,
  `ducklake_schema`, `ducklake_column`, and `ducklake_column_tag` on
  `begin_snapshot <= N AND (end_snapshot IS NULL OR end_snapshot > N)` and
  looks the table up by the name it had at N. Confirmed on DuckDB 1.5.5:
  `AT (VERSION => n)` resolves the name as of n (after a rename the current
  name fails with "does not exist at version n" and the old name reads the
  old table with its old column names); a timestamp resolves to the latest
  snapshot at or before it, a snapshot's own time included; and the
  filtered query matched `get_table_comments()` on a snapshot-pinned attach
  at every snapshot of a history with a relabel, a cleared label, a column
  rename, a `replace_table()`, and a table rename. A timestamp becomes a
  snapshot id inside the same query with `CAST('...' AS TIMESTAMPTZ)` (a
  bound parameter until 2026-10-22; see the Quack entry), the cast
  DuckLake applies to the literal, so rows and labels stay on one snapshot;
  this was checked without the icu extension (naive literals read as UTC)
  and not under icu with a non-UTC session time zone. A failed lookup
  leaves the rows unlabelled and never falls back to today's labels.
  Deliberately unchanged: `get_table_comments()` has no `version` argument
  (it documents the session's view, and a pinned attach gives a whole
  dictionary as of a snapshot), and `source_column_comments()` still reads
  present-day comments, because `get_ducklake_table_version("t", n) |>
  replace_table("t")` is a manual restore and `restore_table_version()`
  keeps the current table's metadata on purpose. In a join, only the left
  table's labels are restored, as before.
- **Pending partition and sort keys are stashed by transaction id**
  (2026-09-17). `capture_table_metadata()` reads keys from
  `ducklake_partition_info` and `ducklake_sort_info`, which hold committed
  rows, so a `replace_table()` in the transaction that set keys lost them,
  and one in the transaction that reset keys brought them back. Confirmed
  on DuckDB 1.5.5: nothing shows keys pending in an open transaction, not
  `duckdb_tables()` (its `sql` has no `PARTITIONED BY`, `tags` is empty,
  only `table_oid` changes), `ducklake_table_info()`,
  `information_schema.tables`, `duckdb_constraints()`, `duckdb_indexes()`,
  `DESCRIBE`, or `SHOW ALL TABLES`; table options are different, since
  `ducklake_options()` does show a pending one. So
  `set_table_partitioning()`, `reset_table_partitioning()`,
  `set_table_sorting()`, and `reset_table_sorting()` note what they did in
  `.ducklake_env$pending_keys` while a transaction is open, and
  `reapply_table_layout()` (`reapply_table_keys()` until 2026-10-21)
  prefers the note (an empty one is a reset).
  Entries carry `current_transaction_id()`, which is constant inside a
  transaction and not reused, so an entry from a finished transaction can
  never match and no commit or rollback hook is needed. Known limits: a raw
  `ALTER TABLE ... SET PARTITIONED BY` in the same transaction bypasses the
  note, and the note is keyed by table name, so a `rename_ducklake_table()`
  or a column rename between the setter and the rewrite, in one
  transaction, loses the key as before. Rejected: aborting the rewrite when
  a note exists (same machinery, less useful), and rebuilding with `DELETE`
  plus `INSERT` to keep the table id (changes the snapshot and change-feed
  semantics of a replace). The two readers still return present-day keys on
  a snapshot-pinned attach; writes are refused there, so it was left alone.
- **Table options go through `ALTER TABLE ... SET` / `RESET`** (2026-10-21,
  replacing the 2026-09-17 post-commit reapply). Confirmed on DuckDB 2.0.0
  with DuckLake 1.1: `ALTER TABLE t SET (opt = value)` persists the same
  row as `set_option(table_name =>)` and is accepted on a table created in
  the open transaction, also one holding transaction-local inlined rows,
  where `set_option()` says "Settings cannot be set for transaction-local
  tables"; `ALTER TABLE t RESET (opt)` removes the row, is a no-op when
  the option is not set, and works on a transaction-local table too;
  `set_option(name, NULL)` is refused at every scope ("option can't be
  null"), so a lake-wide or schema option cannot be reset, only set
  again; an option set between an empty `CREATE TABLE ... AS ... LIMIT 0`
  and the first `INSERT` governs that insert (`data_inlining_row_limit =
  0` wrote a file for three rows); `ALTER TABLE SET` on a view is refused
  without an aborted transaction. So `apply_table_layout()` issues the
  keys and the options for the setters, for `create_table()`'s new
  `partition_by`/`sort_by`/`options`, and for the rewrites, and
  `reapply_table_options()` is gone with its follow-up snapshot and its
  in-transaction warning. The value forms still matter: `ducklake_options()`
  reports `target_file_size` and `parquet_row_group_size_bytes` as a bare
  number of bytes and `parquet_version` as `V2`, and `ALTER TABLE SET`
  refuses both as `set_option()` did ("Unknown unit for memory"), so
  `option_value_for_set()` stays, and `typed_option_value()` turns the
  reported `true`/`false` and bare integers back into logical and numeric
  so they render without quotes. `create_table()` does not use `CREATE TABLE ... PARTITIONED BY /
  SORTED BY / WITH` (DuckLake 1.1 syntax, works on 1.0 catalogs): `SORTED
  BY` there takes ascending keys only (`DESC` is a parser error), so the
  empty create plus `ALTER` sequence the rewrites already use serves all
  three.
- **Every dot in a name is a schema level inside one lake** (2026-10-22,
  nested schemas, closes tgerke/ducklake-r#72). `split_table_name()`
  gives `lake` (a first component that names a registered lake, stripped),
  `schema` (the dotted path), and `table`; `schema_name` arguments take
  the same paths; a schema whose own name contains a dot is unreachable.
  Decided over resolving the first part against attached catalogs the way
  DuckDB's binder does, because that inherits the shadowing DuckLake's docs
  warn about (an attached database named `sales` hijacks
  `sales.europe.orders`, confirmed), and over keeping the old last-two-parts
  rule, which read `sales.europe.orders` as schema `europe`. `table_sql()`
  renders every table and view reference fully qualified
  (`lake.sales.europe.orders`), which DuckDB 2.0 accepts in `SELECT`,
  `AT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `ALTER TABLE`, `CREATE`/`DROP
  TABLE`, `CREATE OR REPLACE`/`DROP VIEW` (all confirmed on 2.0.0). The
  exception on 2.0.0 was `COMMENT ON TABLE/VIEW/COLUMN`, whose parser took
  at most three qualifiers ("Too many qualifications found"), reported
  upstream as duckdb/duckdb#27663 and fixed in DuckDB 2.0.1
  (duckdb/duckdb#27710). With the 2.0.1 floor the comment statements take
  the `table_sql()` path like every other statement (confirmed 2026-12-23
  for 4-, 5-, and 6-part targets on tables, columns, and views), so
  `comment_target_sql()`, the refusal of deeper tables, the dropped-label
  warning in `store_column_labels()`, and the need for the lake to be the
  current database are gone. Facts confirmed on DuckDB 2.0.0 with DuckLake 1.1:
  `CREATE SCHEMA IF NOT EXISTS a.b` fails when `a` is missing, so
  `create_schema()` creates parents outermost first; `DROP SCHEMA a`
  refuses when children exist ("entries that depend on it"), and `CASCADE`
  ends every child's `ducklake_schema` row too; a dropped nested table
  stays reachable through `AT (VERSION => n)`; `snapshots()` records
  `tables_created=sales.europe.orders` and `schemas_created=sales.europe`,
  and `options()` reports `scope_entry` as the full path, so the change
  targets and the `scope_entry` matching work on paths; `duckdb_tables()`,
  `duckdb_views()`, `duckdb_columns()` give the last component in
  `schema_name` plus `schema_oid`, and `duckdb_schemas()` has
  `parent_schema` and `parent_schema_oid`, so `catalog_schema_paths_cte()`
  rebuilds paths with a recursive CTE for the listings (works on 1.0
  catalogs too, where parents are all NULL); `ducklake_schema` has
  `parent_schema_id` on 1.1 catalogs and not on 1.0 ones, so
  `metadata_schema_paths_cte()` branches on `lake_has_nested_schemas()`,
  which reads the format version from `options()` (never a probe statement
  that could fail inside a caller's transaction) and caches it in the
  registry entry; `ducklake_table_info()` has `schema_id`, not a name;
  `ducklake_table_changes()`, `ducklake_list_files()`, `set_option()`,
  and `ducklake_flush_inlined_data()` take dotted schema paths, while
  `lake.table_changes('sales.europe.orders', ...)` does not;
  `get_metadata_table()` bypasses `get_ducklake_table()` because the
  metadata database name would otherwise be read as a schema path.
- **Column defaults, epoch transforms, compaction windows, and view column
  comments** (2026-10-22, confirmed on DuckDB 2.0.0 with DuckLake 1.1).
  `ADD COLUMN` takes typed literal defaults (`TRUE`, `DATE '...'`,
  `TIMESTAMP '...'`, `TIMESTAMPTZ '...'`, `NULL`) and backfills existing
  rows, so `render_sql_literal()` writes them typed and passes a
  `DBI::SQL()` value through verbatim; `ALTER ... SET DEFAULT now()` works
  on a committed column and fills later inserts, `DROP DEFAULT` works, a
  literal `SET DEFAULT` works even on a column added in the open
  transaction, but an expression one there is refused with the `ADD
  COLUMN` "non-literal" message, which is why `set_column_default()` is a
  separate call and its docs say to commit first. `ducklake_column` keeps
  an expression default as text (`now()`) in `default_value`, with
  `initial_default` NULL. `epoch_month(ts)` is stored as transform
  `epoch_month`, so `partition_expressions()` rebuilds it; a 1.0 catalog
  refuses the epoch transforms with a migration hint.
  `ducklake_merge_adjacent_files(newer_than =>, older_than =>)` take naive
  `TIMESTAMP` literals (read as UTC, the `format_timestamp()` convention),
  and `ducklake_rewrite_data_files(max_compacted_files =>)` is accepted.
  `CREATE OR REPLACE VIEW` drops the view's column comments along with
  the view comment, and `COMMENT ON COLUMN view.col` sets them again, so
  `create_view(replace = TRUE)` reads them through `get_table_comments()`
  (whose column union reads `duckdb_columns()`, which lists view columns)
  and puts back the ones the new view still has.
- **A DuckLake catalog served over Quack, and the duckdb R client**
  (2026-10-22, confirmed on DuckDB 2.0.0 with DuckLake 1.1 and duckdb-r
  2.0.0, server and client in separate R processes). `ATTACH
  'ducklake:quack:host:port' AS lake (DATA_PATH ..., META_TOKEN 'tok')`
  authenticates through the forwarded `META_` option, so no secret is
  needed; a wrong token fails with "Authentication failed"; `META_CLIENT_ID`
  forwards too; `READ_ONLY` refuses writes. Through the served catalog,
  everything the package does works unchanged: the metadata tables read
  and write at `__ducklake_metadata_<lake>.main` (so the creation-snapshot
  `UPDATE` labels snapshot 0), `set_commit_message()`, `set_option()`,
  `ALTER TABLE SET PARTITIONED BY`, time travel, the change feed,
  comments, and a second attach of the same served catalog under another
  name. `backend = "quack"` takes the server URI as
  `catalog_connection_string` and `quack_token` for `META_TOKEN`, loads
  `quack` and `httpfs`, and falls into the `main` metadata-prefix branch.
  A statement that touches a Quack-served catalog cannot bind parameters
  ("Values were not provided for the following parameters: 1" from
  `rapi_prepare`, for a `SELECT` or `UPDATE` on
  `__ducklake_metadata_lk.main.*`), while the same query with literals
  works and a parameterized read of a lake *table* through DuckLake works;
  so `table_filter()`, `table_ids_for_name()`, `column_comments_asof()`,
  `schema_history()`, `read_snapshot_metadata()`, and
  `update_snapshot_metadata()` interpolate `quote_sql()` literals and
  `%d` integers, and new metadata queries must do the same. Queries on
  DuckDB's catalog functions (`duckdb_tables()` and friends) may keep
  parameters.
  DuckDB 2.0.0's `CONNECT qk` broke the duckdb R client: every statement
  after it, `USE memory` included, failed with "INTERNAL Error: PREPARE
  succeeded but the prepared statement was not registered", so `CONNECT`
  was not wrapped and the docs said not to run it. That was engine bug
  duckdb/duckdb#27269 (confirmed 2026-10-22 on duckdb-r 2.0.0 and the
  2.0.0 CLI, fixed in 2.0.1): under a CONNECT binding
  `ClientContext::PrepareInternal` forwards the statement to the remote
  and registers nothing locally, so every client that prepares fails
  (duckdb-r prepares all statements; the CLI does not and works), a
  forwarded `DISCONNECT` fails too, and other connections on the same
  instance are fine. The parameter-binding failure above happens in the
  CLI's SQL `PREPARE` as well and is quack-extension behaviour, filed as
  duckdb/duckdb-quack#323 (open since 2026-10-04: remote pushdown ships
  the `$1`/`?` placeholders without their values). Neither wants a
  duckdb-r issue. Rechecked on duckdb-r 2.0.1 (2026-12-23): `CONNECT`, a
  read of a served table, `DISCONNECT`, and `USE` all work from R, and
  bound parameters still fail on a Quack attachment and under `CONNECT`
  (#323 still open, so the metadata queries keep their literals).
  `CONNECT` stays unwrapped for another reason now: a connected session
  runs its statements on the server, where the lakes attached locally do
  not exist, so `list_ducklake_tables()`, a `collect()` on a lake table,
  and `create_table()` fail until `DISCONNECT`, after which they work
  again. The DuckLake docs dropped "experimental" from the Quack catalog
  option on 2026-11-03, and the package dropped its own label on
  2026-12-23 (see the 1.0.0 release decisions entry).
  `quack_serve()` on 2.0 never leaves a server open: with no `token` it
  uses the default Quack secret or generates a random token and returns
  it (`listen_uri`, `listen_url`, `auth_token`); `secret = name`,
  `create_secret_if_not_exists` (writes a persistent `__default_quack`
  secret), and `ssl_cert_file`/`ssl_key_file` with the pair
  `quack_generate_keys(directory =)` writes all work, and `disable_ssl =
  false` with the pair serves HTTPS even on localhost. Client options
  `client_id`, `heartbeat_timeout`, and `ssl_fingerprint` (must be 64 hex
  digits) are accepted by `ATTACH` and `quack_query()`. The live test
  starts the server as a second `Rscript` process that polls for a stop
  file, since one process cannot both serve a catalog file and attach the
  lake through it in the package's model.
- **`restore_table_version()` joins an open transaction** (2026-10-21,
  reversing the 2026-09-17 refusal). It refused because its own
  `with_transaction()` could not nest and the options needed a post-commit
  snapshot; with options set inside the rewrite, it now runs
  `rebuild_table_from()` directly inside a caller's transaction and
  refuses `author`/`commit_message` there (they belong to the caller's
  commit). Outside a transaction it still commits for itself with the
  default "Restored t to ..." message.
- **`create_check()` takes the rule as it is said** (2026-09-17). A check
  view holds the failure query, so writing one by hand means negating the
  rule, and a rule that forbids something ("dose is not 0") turns into
  `filter(!(dose != 0))`. affirm and data-dict both avoid that by taking
  the rule in its natural polarity and working out the failures themselves:
  affirm names the polarity (`affirm_true()`, `affirm_false()`), and
  data-dict's `assert` only states what must be true, with a row passing on
  TRUE or NULL. `create_check(.data, check_name, rule, label, listing,
  schema_name, replace)` does the same: `filter(!({{ rule }}))`, a
  tidy-select `listing` (affirm's `report_listing`), `create_view()`, and
  the label, with the schema created when missing, all in one transaction
  (its own when none is open), so a new or revised check is one snapshot.
  `label` is required, because the point is that code and label are read
  side by side. The two ways of writing a check select the same rows,
  NULLs included, since three-valued logic obeys De Morgan (pinned by a
  test), and dbplyr even stores `dose != 0` as `WHERE (dose = 0.0)`. Checks
  that are naturally failure queries (duplicates, orphans through an
  `anti_join()`) stay pipelines into `create_view()`. The schema defaults
  to `"checks"` through `resolve_table_ref()`, so a qualified `check_name`
  names its own schema and a conflicting `schema_name` is an error. The
  inner confirmations are silenced with the package's own
  `ducklake.verbose` option (`quietly()`), leaving one line per check. The
  article compares the approach with affirm and data-dict; the data-dict
  facts are dated to its 0.0.3 preview (August 2026: Parquet sources only,
  its own expression engine without joins, subqueries, windows, or
  references to other tables, `draft` generating types and observed
  ranges), and want re-checking when it moves.
- **`create_table(replace = TRUE)` is the idempotent write; the
  `make_layer()` factory of tgerke/ducklake-r#81 was declined**
  (2026-10-22). The gap behind the issue was a pipeline script that fails
  on its second run ("already exists") until its verb is switched to
  `replace_table()` by hand. `replace` mirrors `create_view(replace = )`:
  a missing table takes the plain create path, an existing one takes the
  `replace_table()` rewrite (`rewrite_table()`, shared by both verbs),
  with an explicit `partition_by` or `sort_by` replacing the carried keys
  and `options` merged per option (`reapply_table_layout(layout = )`);
  the schema must exist, and a view of the name is refused before any
  statement runs. `lake_object_type()` answers table, view, or nothing
  from `duckdb_tables()` and `duckdb_views()` on the full schema path, so
  it sees objects created in the open transaction and may bind parameters.
  `replace_table()` now refuses a missing table with a hint: it had
  created one silently through `DROP TABLE IF EXISTS` + `CREATE`
  (confirmed on 2.0.0), so a mistyped name spawned a new table while the
  real one went stale. The guard sits in `replace_table()`, not in
  `rebuild_table_from()`, because `restore_table_version()` relies on
  that sequence to bring a dropped table back (confirmed on 2.0.0, pinned
  by a test). The factory was declined because it names tables from
  unquoted R symbols (`bronze(mtcars)` reads `bronze.mtcars`,
  `bronze(mtcars, "msg")` writes the R object), decides read or write by
  `missing(commit_message)`, assigns into the caller's workspace through
  an inline `<-`, cannot run inside a caller's `with_transaction()` (its
  own `BEGIN` aborts the outer one), duplicates `ducklake.author`, and
  reopens the schema-versus-layer naming; the package uses no
  non-standard evaluation anywhere. Nested schemas make a layer a path
  (`study1.bronze`), which the issue's two-part name split could not
  express; a project-local factory over `create_table(replace = TRUE)`
  and string names is the suggested alternative.
- **December 2026 upstream review** (2026-12-23). What duckdb 2.0.1
  changed here and what the DuckLake 2.0 preview docs describe are written
  up in `.claude/research/2026-12-23-duckdb-2.0.1-ducklake-2.0-preview.md`.
  Two points from it shape later work. DuckLake 2.0 needs DuckDB 2.1
  (first half of 2027), and its catalog format drops `end_snapshot` from
  every catalog table in favor of `ducklake_*_visibility` tables, adds
  `branch_id` throughout, and makes snapshot ids unique per branch, so
  every metadata query here that filters on `end_snapshot` fails on a 2.0
  catalog; new catalogs will default to 2.0 and existing ones keep their
  format. And a guard in `attach_ducklake()` that refuses a catalog
  format the package does not know was recommended for 1.0.0; it was
  added the same day, see the next entry.
- **`attach_ducklake()` refuses a catalog format the package does not
  support** (2026-12-23, the guard the December review recommended).
  `supported_formats` is `c("1.0", "1.1")`, matched exactly, so
  `2.0-dev1`, the label development builds of DuckLake 2.0 write, is
  refused as it reads. ducklake 1.0.0 will be the CRAN release when
  duckdb 2.1 arrives, and on a 2.0 catalog the readers and rewrites that
  name `begin_snapshot` or `end_snapshot` would fail one at a time with
  binder errors; `check_catalog_format()` makes that one error at attach.
  It reads the format with `lake_format_version()` (the `options()` query
  `lake_has_nested_schemas()` already ran) right after the `ATTACH`,
  before `USE`, `register_lake()`, and the snapshot-0 label. On a refusal
  it runs `DETACH` and aborts, so the session is as it was and nothing on
  disk is touched. The message gives the format found, the package
  version with its formats, and the two ways out (update the package, or
  create new lakes with `ducklake_version = "1.1"`). It adds that the
  catalog is still there when the local catalog file did not exist before
  the call, and "If this call created the lake" for a server catalog,
  where the package cannot tell. A format that cannot be read lets the
  attach stand: the guard refuses only a format it can name. A lake that
  was already attached is checked before the `USE` of the early return,
  but only when `duckdb_databases()` gives its `type` as `ducklake`, and
  a refusal there detaches nothing, because the call attached nothing.
  Confirmed on DuckDB 2.0.1 with extension
  `08089b16dc`: the `options()` read returns one row (scope GLOBAL) and
  works before `USE`, on `READ_ONLY` and `SNAPSHOT_VERSION` attaches, on
  a SQLite catalog, through a catalog served over Quack (the live test in
  `test-quack.R` attaches through the guard), and inside an open
  transaction; `DETACH lake` alone releases the metadata database (the
  catalog file then attaches raw in the same process) and works inside an
  open transaction that goes on to commit; `DETACH` of the database in
  use fails ("Cannot detach database ... because it is the default
  database") and aborts an open transaction, which is why the check comes
  before `USE`; `options()` does not exist on a plain database ("Table
  Function with name options does not exist"), which is why the early
  return looks at `type` first; and the first statement to touch a lake
  after `ATTACH` loads the catalog (about 12 ms on a local DuckDB file),
  a cost `USE` carried before, so the read adds about 3 ms, with attach
  plus detach near 20 ms either way. The guard cannot fire on the 2.0.1
  extension: a catalog whose `version` row was edited to `2.0` fails at
  `ATTACH` with "Unsupported ducklake_version '2.0'", as does
  `DUCKLAKE_VERSION '2.0'`, and `ResolveTargetVersion()` in
  `ducklake_initializer.cpp` (branch `v2.0-cyanoptera`) opens a catalog
  as it is only at 1.0 or 1.1, so `1.1-dev1` needs a migration first. The
  tests therefore mock `lake_format_version()`. With the `version` row
  edited under a live attachment, every statement that touches the lake
  fails with "The catalog was migrated by another connection from version
  1.1 to 2.0, reattach to pick up the new version": `options()`, a table
  read, `USE`, and `duckdb_tables()` for the whole session. So the read
  in the early return adds no failure its `USE` did not already have.
  Deleting a catalog that a refused call created was considered and
  rejected. Found on the way and not acted on: `ATTACH` is transactional
  on 2.0.1 (`BEGIN; ATTACH; ROLLBACK` leaves the lake unattached while
  the registry still lists it), and a lake name that is a reserved word
  (`left`) is a parser error, because the `ATTACH` alias is not quoted.
- **`attach_ducklake()` names format 1.1 where DuckLake would pick its
  newest** (2026-12-23, a pin Travis approved with the guard above). With
  no version in the `ATTACH`, DuckLake creates a catalog in, and under
  `AUTOMATIC_MIGRATION` migrates one to, the newest format its extension
  knows. That is read from `InitializeNewDuckLake()` and
  `ResolveTargetVersion()` on duckdb/ducklake main (`0925b2bafa`,
  2026-12-23), where the newest is `2.0-dev1`, and the preview docs say
  the same ("or to 2.0 if no version is requested"). Left alone, a
  default `attach_ducklake()` on duckdb 2.1 would create a catalog the
  guard then refuses, and `automatic_migration = TRUE` would move a 1.0
  or 1.1 lake to 2.0 for good. So when `ducklake_version` is `NULL` the
  call names the last entry of `supported_formats` in two cases:
  `automatic_migration = TRUE` on any backend, and a local catalog file
  that does not exist yet. An existing catalog gets no version, because
  `DUCKLAKE_VERSION '1.1'` on a 1.0 catalog is refused without a
  migration. Confirmed on 2.0.1, where the newest format is 1.1 and so
  nothing changes: a new catalog is 1.1 with the option, alone or with
  `AUTOMATIC_MIGRATION`; the pair writes no snapshot on an existing 1.1
  catalog (read-only included) and migrates a 1.0 one; and a missing
  catalog under `READ_ONLY`, `CREATE_IF_NOT_EXISTS false`, or
  `SNAPSHOT_VERSION` fails with the same error with and without the
  option. Not run on a 2.0 extension, which needs DuckDB 2.1: that
  `DUCKLAKE_VERSION '1.1'` creates a 1.1 catalog there comes from the
  preview docs and the source, and so does the expectation that
  `automatic_migration = TRUE` on a catalog already at 2.0 fails with
  DuckLake's "Cannot downgrade a DuckLake catalog" in place of the
  guard's message, because the package named 1.1. With the pin, the
  guard's "This call created the catalog" line is a backstop for a
  DuckLake that does not honor the option. The pin misses two cases, both
  left to the guard: a new lake on a PostgreSQL, MySQL, or Quack catalog,
  where whether the lake exists is not known before the `ATTACH`; and a
  local catalog file that exists but holds no lake.
  `CREATE_IF_NOT_EXISTS false` on a missing catalog leaves such a file
  behind (12,288 bytes, confirmed on 2.0.1), as a pinned attach does, and
  the next attach then finds `catalog_existed` true, names no version,
  and, as before this change, does not label snapshot 0.
  `attach_ducklake()` has refused both calls before the `ATTACH` since
  the same day (see the next entry), so such a file now comes from a raw
  `ATTACH` or an earlier version of the package. Rejected:
  setting `ducklake_default_version` around the `ATTACH`, which would
  cover every new catalog because DuckLake decides what is new, but is a
  session-wide setting on a connection that may be the user's, changed
  meaning between the 2.0.0 and 2.0.1 extension builds, and does not
  steer a migration, so the option would be needed anyway; and naming 1.1
  always and retrying on a version-mismatch error, since a failed
  statement aborts a caller's open transaction.
- **A call that cannot create a lake is refused in R when its local
  catalog file is missing** (2026-12-23, closing the gap the pin entry
  above names; Travis approved the plan with `read_only` included).
  `attach_ducklake()` computes `can_create` (`create`, not `read_only`,
  no `snapshot_version` or `snapshot_time`) and `catalog_missing` (the
  catalog path of a `duckdb` or `sqlite` backend, with no URI scheme,
  that `file.exists()` does not find). A call with `catalog_missing` and
  without `can_create` aborts with "Cannot find a catalog file at ..."
  and names the argument that rules out creating ("cannot find", because
  `file.exists()` is also false for a path R may not read). The check
  comes after the early return for a lake that is already attached,
  which runs no `ATTACH` and whose catalog need not be at the path
  given, and before `ensure_extensions()`, so no statement runs and
  nothing is downloaded.
  `ensure_local_dir()` runs only under `can_create`, so a refused call
  leaves no directory either, and `may_have_created` is `can_create &&
  !catalog_existed`. Confirmed on DuckDB 2.0.1 with extension
  `08089b16dc` and sqlite_scanner `ce0987fda4`, by raw `ATTACH`
  statements with a fresh directory per case, then through the package.
  On a missing catalog file `CREATE_IF_NOT_EXISTS false` fails with
  "Existing DuckLake at metadata catalog ... does not exist - and
  creating a new DuckLake is explicitly disabled", and `SNAPSHOT_VERSION`
  or `SNAPSHOT_TIME` with "Cannot write to ..., which is attached in
  read-only mode". Each leaves a 12,288-byte DuckDB file or a 0-byte
  SQLite file. So do the pin and the flag together, on either backend,
  and the flag with `META_ENCRYPTION_KEY` on a DuckDB catalog.
  `READ_ONLY` fails with "Cannot open database ... in read-only mode:
  database does not exist" (SQLite: "Failed to probe DuckLake metadata:
  Unable to open database") and leaves nothing. A missing catalog
  directory fails a create-disabled, a pinned, and a creating attach
  alike, and leaves nothing. The file left behind opens as a database
  with no tables, the three calls fail on it again (`READ_ONLY` then
  with the "explicitly disabled" message), and a creating attach makes a
  1.1 lake in it. Through the package that next attach named no
  `DUCKLAKE_VERSION` and left snapshot 0 unlabeled, on both backends,
  where the same call on a clean path did both. Each of the three failed
  `ATTACH`es aborts a caller's open transaction ("Current transaction is
  aborted"), and a table created before it is gone after `COMMIT`. That,
  and the lake directory R used to create first for the read-only and
  pinned calls, is why `read_only` is in the rule although it leaves no
  file. DuckLake needs no local data directory at attach: with the
  catalog elsewhere, creating, read-only, pinned, and create-disabled
  attaches all succeeded without one and did not make it. Rejected:
  deleting the file after a failed `ATTACH`, because another process may
  have created the catalog in between; telling an empty catalog from a
  lake by its size, because a new lake's DuckDB file is also 12,288
  bytes until its WAL is checkpointed (12,288 bytes beside a 12,451-byte
  `.wal` while attached); and a read-only probe attach before the real
  one, which is a failed statement inside a caller's transaction. Still
  open: an empty catalog file already on disk, from a raw `ATTACH` or an
  earlier version, passes for an existing lake at the next attach as
  before, and `create = FALSE` on it gets DuckLake's "explicitly
  disabled" error (pinned in `test-attach-refusals.R`). The check trusts
  `file.exists()`. R and DuckDB agreed on a relative path and on `~`
  (macOS, with `HOME` pointed at a scratch directory). On Windows they
  can differ on `~`, which was read and not run: DuckDB 2.0.1 expands it
  to its `home_directory` setting, else `USERPROFILE`
  (`FileSystem::GetHomeDirectory()` in `src/common/file_system.cpp`), and
  R to `R_USER`, else `HOME`, else the Documents folder (R for Windows
  FAQ 2.13). `ensure_local_dir()` and `catalog_existed` have had the same
  exposure. Found on the way and not acted on:
  `catalog_connection_string = "sqlite:/path"` with the default backend
  attached a SQLite catalog (in a session that had the sqlite extension
  loaded) and made a `sqlite:` directory tree under the working
  directory. R never finds a file at that string, so the pin names 1.1
  on every such attach and the three non-creating calls now refuse it.
  The help page and `vignette("time-travel")` showed a pinned attach
  under a new name (`"lake_v12"`), which looks for `lake_v12.ducklake`
  and so never opened the lake; both now use the lake's own name.
  Another name works with `catalog_connection_string` when the lake is
  not attached under its own name in the session, and fails with "Unique
  file handle conflict" when it is.
- **`metadata_schema` on a SQLite catalog is refused in R unless it is
  `"main"`** (2026-12-23, approved with the entry above). Confirmed on
  DuckDB 2.0.1 with sqlite_scanner `ce0987fda4`: `METADATA_SCHEMA 'main'`
  attaches a new and an existing SQLite catalog, with the metadata tables
  at `__ducklake_metadata_<lake>.main` as without the option. Any other
  name fails with "SQLite databases do not support creating new schemas",
  and `'MAIN'` or `'Main'` with "SQLite databases only have a single
  schema - "main"", so the comparison in R is exact. With `'study_a'` on
  a catalog file that does not exist yet, the failed attach leaves a
  0-byte file, and the next `attach_ducklake()` skipped the label and the
  version as in the entry above. Other failed creating attaches were
  tried and leave nothing: an unknown option, `DUCKLAKE_VERSION '9.9'`,
  and a negative `DATA_INLINING_ROW_LIMIT`.
- **1.0.0 release decisions** (2026-12-23, approved by Travis with the
  release plan). *Experimental labels.* `create_check()` and
  `run_checks()` keep theirs: they date from September 2026, reach CRAN
  users for the first time in 1.0.0, and with the lifecycle at stable the
  label is what leaves room to change their interface without a
  deprecation cycle while the watch items in the validation-rules entry
  stay open (DuckLake `CHECK` constraints, a SQL surface for tags).
  `backend = "quack"` lost its label in `attach_ducklake()`, the README,
  `vignette("deployment")`, and `vignette("quack-remote-access")`. The
  label had come from DuckLake's docs, which dropped it on 2026-11-03;
  the package's own surface is two arguments (`backend = "quack"` and
  `quack_token`); and the live two-process test in `test-quack.R` passed
  that day on duckdb 2.0.1. Tests do not cover Windows, where that test
  is skipped, or several clients writing at once. A scratch probe the
  same day, not in the suite, had two R processes attach one served
  catalog on macOS and write together: each made a 2,000-row table, 20
  single-row inserts into a shared table (every second one inside
  `with_transaction()`), and a 500-row insert into it. No call failed,
  the 46 snapshots had unique ids with the two clients' commits
  interleaved inside 1.5 seconds, and all 1,043 shared rows were there.
  One run is not a stress test. The "experimental" on
  `write_deletion_vectors` in the `encrypted` documentation is DuckLake's
  own label and stays. *NEWS.* The 1.0.0 section has three headings where
  0.5.0 to 0.9.0 are flat lists: "Changes in behavior" first, then "New
  features" and "Fixes and documentation". A note under the first says
  those changes come without the deprecation cycle the 0.9.0 notes
  promised, and why. Of the thirteen, eight follow from DuckDB 2.0 and
  DuckLake 1.1, three refuse a call that used to leave something wrong
  behind (`replace_table()` on a missing table, and the two attach
  refusals DuckLake made only after writing an empty catalog file), and
  two guard against a later catalog format (the format check and the 1.1
  pin). Five development bullets were split across headings and the other
  sixteen moved unchanged; a word-by-word comparison of the old and new
  sections at that point found nothing dropped. One clause was added:
  `quack_serve()` used to return the server's URI, read from `R/quack.R`
  at `v0.9.0`, which ends in `invisible(uri)`. The cold read then changed
  several bullets and moved the `auto_compact` rule out of the
  documentation bullet, which made the thirteenth (see the next entry).
  The section opens by saying it is the
  first CRAN release since 0.6.0: 0.7.0 to 0.9.0 were GitHub releases,
  and CRAN listed 0.6.0 on that date. R's news reader takes the headings
  as categories and the opening lines as an entry
  (`tools:::.build_news_db_from_package_NEWS_md()` flagged nothing).
  *Checks.* `R CMD check --as-cran` on the 1.0.0 tarball gave 0 errors, 0
  warnings, and 1 note, with the extension (1,687 expectations passed,
  none skipped) and without it under `NOT_CRAN=false` (361 passed, 312
  skipped). The note is local: macOS ships an HTML Tidy from 2006, so R
  skips validating the HTML manual. win-builder and mac-builder were not
  run before the pull request; `cran-comments.md` lists only what was.
  *After #96 and #98.* Later that day `main` was merged into the branch
  with the PostgreSQL tests. Git put #96's fix bullet under "Changes in
  behavior", between the `metadata_schema` and time-travel bullets, as a
  `git merge-tree` trial had shown it would, and it was moved to the top
  of "Fixes and documentation". Both checks ran again on a tarball built
  from `652f144`, with the same 0 errors, 0 warnings, and 1 note: 1,687
  passed and 19 skipped with the extension, and 361 passed and 331
  skipped without it. The 19 are the tests of `test-postgres.R`, which
  need a server; none was run locally for this branch. A trial merge of
  #99 (password masking) with the branch was clean after that, and its
  NEWS bullet lands under "Changes in behavior", where the note's two
  groups ("follow from DuckDB 2.0", "refuse a call ... or guard") do not
  describe it, so the note wants a look when #99 merges.
  *After #99* (2026-12-24). #99 merged that day, and `main` was merged
  into the branch again at `246d588`, cleanly. The masking bullet kept
  the place its author gave it on `main`, after the bullet on catalog
  format 1.1, which here is under "Changes in behavior". It stays there:
  `get_ducklake_info()$catalog` no longer returns a connection string as
  given, and that comes without a deprecation cycle like the rest of the
  section. The note under the heading gained a clause for it ("or keep a
  password out of what the package returns and prints"), in a commit of
  its own (`f136145`). Moving the bullet to "Fixes and documentation" was
  the other choice, and splitting off the three parser errors it says now
  attach was considered too; both were left, because the bullet reads as
  one change. The section has 14, 10, and 5 bullets. On the tarball built
  from `f136145`, both `--as-cran` checks gave 0 errors, 0 warnings, and
  the HTML Tidy note: 1,894 expectations passed and 20 tests skipped with
  the extension, 554 passed and 337 skipped without it. The 193 that now
  pass without the extension are masking tests, which need no DuckDB
  extension. `devtools::test()`: 47 files, 455 tests, 1,894 expectations
  passed, none failed, and the 20 tests of `test-postgres.R` skipped for
  want of a server. The spell check, `urlchecker::url_check()`, and
  `pkgdown::check_pkgdown()` were clean. `devtools::build_readme()` gave
  `README.md` and its lineage image back byte for byte, and the built
  vignette pages match the earlier tarball's apart from the row order
  that varies from run to run in transactions. No README or vignette text
  describes what the merge changed.
  *After #100* (2026-12-24). #100 merged that day (see the entry on a lake
  name written as an identifier), and `main` was merged in at `7e6e171`,
  cleanly. Its NEWS bullet landed under "Changes in behavior", after the
  masking bullet. It describes a fix and was moved, text unchanged, to
  "Fixes and documentation", after the creation-snapshot entry
  (`10e7cce`). The bullet told the history of `main` between #99 and
  #100: a lake with such a name "attaches as of this version, but four
  functions still wrote the name unquoted". No released version attached
  such a lake at all. `build_attach_sql()` at `v0.6.0` and at `v0.9.0`
  writes `ATTACH '%s' AS %s` with the bare name, and 0.9.0, installed
  beside duckdb 2.0.1, stopped with "Parser Error: syntax error at or
  near" for `primary` and for `order`, while `data`, an unreserved
  keyword, and `trial` attached. So the entry was rewritten for a reader
  of the release, in a commit of its own (`04bb61b`): a lake can be named
  with a reserved word, why it could not before, and where the name is
  quoted. The masking bullet still lists such a name among its three
  parser errors that now attach, and the two agree. On the merged branch,
  lakes named `primary` and `order` went through an ordinary session
  with no error and no warning: a load and a rewrite with commit
  metadata, a read of the first version, a lake option, a table's
  inlining limit, a checkpoint, the table listing, and a detach. The
  section has 14, 10, and 6 bullets. On the tarball built from `04bb61b`,
  both `--as-cran` checks gave 0 errors, 0 warnings, and the HTML Tidy
  note: 1,947 expectations passed and 20 tests skipped with the
  extension, 555 passed and 340 skipped without it. `devtools::test()`:
  48 files, 459 tests, 1,947 expectations passed, none failed, and the 20
  tests of `test-postgres.R` skipped for want of a server. The spell
  check, `urlchecker::url_check()`, and `pkgdown::check_pkgdown()` were
  clean. `devtools::build_readme()` gave `README.md` and its lineage
  image back byte for byte, and the built vignette pages match the
  earlier tarball's apart from the two outputs that vary from run to run
  (a row order in transactions, a file size in visualizing-your-lake).
- **Cold read of the 1.0.0 release documents** (2026-12-23). A subagent
  read the rendered README, the Getting Started vignette, and the 1.0.0
  NEWS section, with no source files and no brief on what had changed. It
  was not fully blind: the harness loads this file into every subagent,
  which the reviewer said in its report. Of sixteen findings, each was
  checked against the code or DuckLake's docs before anything changed.
  Fixed: NEWS and README said lakes from earlier versions open as they
  are, which holds for 1.0 catalogs only (ducklake 0.6.0 allowed duckdb
  1.5.1, whose 0.4 catalogs need `automatic_migration`; DuckLake's
  upgrading page says "Catalogs from before 1.0 ... require migration even
  for read-only use"). "Table references are now sent to DuckDB fully
  qualified" has one exception, a table read by a bare name, and the
  sentence about shadowing had the schema and the database the wrong way
  round. The old three-part rule is stated (`split_table_name()` at
  `v0.9.0` kept the last two parts). The `auto_compact` rule covers
  `flush_inlined_data()`, `merge_adjacent_files()`, and
  `rewrite_data_files()`, not every maintenance call (DuckLake's
  checkpoint page), and it moved to "Changes in behavior". The NEWS says
  that adding a second to a fresh snapshot's time is now refused (probe:
  refused right after the commit, accepted 1.2 seconds later).
  `quack_serve()`'s returned data frame is named, and the deletion-vector
  clause names the experimental option. The README's several-clients
  claim linked DuckLake's specification introduction, which does not
  mention clients, and now links "Choosing a Catalog Database". The README
  says the lineage recipes are the pipelines that first built the layers,
  because the later rebuild's cast of `gear` is not in them. Getting
  Started linked the pkgdown-only clinical article by a relative path,
  dead on CRAN, and now uses the full URL. Left for Travis at first (the
  entry after this one has what became of them): the shown
  code uses a `vignette_temp_dir` that a hidden chunk defines (a
  convention in ten vignettes); "in a form suitable for regulated
  industries" beside commits that can carry no author; the Installation
  section's paragraphs sitting under the "Development version" heading,
  and `DUCKDB_R_HOME` given without an example value; the long sentence
  about the history columns in Getting Started; no way out offered for a
  schema whose own name contains a dot; and the user name and temp path
  that lazy-table headers print in built vignettes, which the 0.6.0
  vignette on CRAN has too. Checked and kept: "Quack is stable in DuckDB
  2.0" (DuckDB's 1.5 docs call the 1.5.3 Quack a "beta release", the May
  2026 post promised "a first production release together with DuckDB
  2.0", and the 2.0 docs carry no such warning) and "restricted at the
  schema level" (DuckLake's access control guide describes path policies
  at the schema level). Not run: migrating a 0.4 catalog on duckdb 2.0.1,
  which needs a catalog written by duckdb 1.5.1. Read instead, in
  `ducklake_initializer.cpp` on DuckLake's `v2.0-cyanoptera` branch:
  without `AUTOMATIC_MIGRATION` a catalog older than 1.0 is refused
  ("pre-1.0 and dev catalogs always require migration"), and with it
  `MigrateV04()` takes a 0.4 catalog to 1.0 and `MigrateV10()` on to 1.1
  when that is the target, which it is under the package's pin.
- **The cold-read items that were left, after Travis's "Fix them"**
  (2026-12-23). Asked whether to fix the Getting Started and README items
  the entry above lists as left, Travis answered "Fix them". *Getting
  Started.* The first call makes its directory in the shown code
  (`lake_dir <- file.path(tempdir(), "my_lake")`), and the text says R
  removes that directory when the session ends. `attach_ducklake()`
  creates a lake directory that is missing (`dir.exists()` was `FALSE`
  before the call and `TRUE` after). The hidden chunk still sets knitr's
  working directory. The other nine vignettes kept `vignette_temp_dir` in
  their code, fifteen uses outside the setup chunks with `file.path()` and
  `glob()` calls among them; that sweep was left as a follow-up and done
  the next day (the entry after this one). The
  history paragraph is split into short sentences and says what `changes`
  holds: `list_table_snapshots()$changes` is a list of data frames with a
  `key` and a `value` column, a created table's value is its qualified
  name (`main.cars`), and the other keys carry a table id (`"1"`, and
  `"2"` once `restore_table_version()` has rebuilt the table), read with
  `str()`. Snapshot 0 is absent from `list_table_snapshots("cars")` and
  present in `list_table_snapshots()`, under the author given to
  `attach_ducklake()`. "A one-argument change" for a SQLite or PostgreSQL
  catalog was wrong for both: `attach_ducklake()` aborts without a
  `catalog_connection_string` for every backend but `duckdb`.
  *`DUCKDB_R_HOME`.* The README and Getting Started give
  `DUCKDB_R_HOME=~/.duckdb` as an example, the value
  `vignette("deployment")` already used. duckdb-r 2.0.1 reads the variable
  in `fixed_storage_home()` and runs `path.expand()` on it, so the `~`
  works from `~/.Renviron`, where R does not expand it, and extensions go
  to `<value>/extensions`. *README Installation.* The three paragraphs
  after the development-version line have a heading of their own,
  "Requirements and setup". "which ships DuckDB 2.0 and DuckLake 1.1"
  became "That is DuckDB 2.0, whose DuckLake extension implements DuckLake
  1.1", and the next paragraph opens by saying the extension is not part
  of the duckdb package. The catalog is defined in the sentence before the
  word is first used. *README audit trails.* "Who changed what, when, and
  why, in a form suitable for regulated industries" became "Every commit
  records what changed and when, and who changed it and why when it is
  given an author and a message", with a pointer to the clinical article
  where the claim about regulated industries was. The recommendation had
  left this one to Travis's judgment, so it is a commit of its own
  (`652f144`) that can be dropped. "Complete audit trails" in the bullet's
  label and in two earlier README sentences was not touched. *Still
  open.* A way out for a schema whose own name contains a dot (a NEWS
  item, and none was tested), the user name and temp path in lazy-table
  headers, and an install line for dplyneage in the README (which version
  to name is open: the README entry above says the lineage chunk needs a
  dplyneage newer than CRAN's 0.3.1 to render without a warning, and that
  was not run again). The nine vignettes above were on this list until the
  entry after this one.
- **Every vignette's shown code sets the directory it uses** (2026-12-24,
  after Travis's "Fix the nine"). Nine vignettes attached their lake at
  `vignette_temp_dir`, a name only the hidden setup chunk set, so the
  printed code could not be run. The first shown chunk of each now has
  `lake_dir <- file.path(tempdir(), "<lake name>")`, and the later uses
  follow it (`25c1e9d`). In loading-data the CSV file and the legacy
  database go straight under `tempdir()`, and storage-and-backups, which
  already showed a `lake_dir`, starts it from `tempdir()`. The hidden
  chunks are unchanged and still set knitr's working directory. The
  directory names have to differ between vignettes, because `R CMD build`
  knits them all in one R process with one `tempdir()` (every page of the
  earlier tarball that prints a path shows the same `Rtmp` name). They are
  the lake names, which already differed. The count of nine came from a
  search for that one name. A scan of every Rmd for names assigned only
  in chunks with `include = FALSE` or `echo = FALSE` and used in shown
  ones found one more: the clinical article attached at `article_dir`.
  Its attach chunk now sets that name as well, to the value the hidden
  chunk uses, so the hidden chunk still empties and creates the directory
  before a build. That is a commit of its own (`480a1d8`), because Travis
  was asked about nine. The scan finds no such name in any Rmd now, the
  README included. *Confirmed on duckdb 2.0.1.* Each of the nine was
  rendered to markdown before and after, one R process each. The outputs
  differ in the edited lines, in the paths storage-and-backups prints,
  and in one number: `get_table_info()` in visualizing-your-lake gives
  the delete file as 1,272 bytes where it gave 1,358, in nine renders of
  each version. A delete file is a Parquet file of `file_path` and `pos`,
  and `file_path` holds the data file's full path (probe: a lake path 41
  characters longer made the delete file 218 bytes larger and left the
  data file's size alone), and the lake path here is 17 characters
  shorter. No sentence in the vignette quotes the number. Three other
  differences vary from run to run in both versions and are not from the
  edit: the order of the change-feed rows in modifying-tables, the order
  of a grouped result in transactions, and the size of the telemetry data
  file in visualizing-your-lake (65,640, 65,650, or 65,654 bytes over
  nine renders of each). The built pages of the new tarball differ from
  the earlier one's only in lines of those kinds. Then the shown,
  evaluated chunks alone, with every hidden chunk left out, ran to the
  end in a fresh R process and an empty working directory, for Getting
  Started and each of the nine; deployment and quack-remote-access
  evaluate nothing. The article was not rendered here, because admiral
  and pharmaversesdtm are not installed. Its first shown lines were run
  by hand (the attach creates the directory, and the transfer folder is
  then created inside it), its two definitions are the same line, and
  the pkgdown job builds it on the pull request. Both `--as-cran` checks
  on the tarball built from `25c1e9d` gave 0 errors, 0 warnings, and the
  HTML Tidy note: 1,687 expectations passed and 19 tests skipped with the
  extension, 361 passed and 331 skipped without. The spell check,
  `urlchecker::url_check()`, and `pkgdown::check_pkgdown()` were clean.
  `devtools::test()` was not run again, since nothing under `R/` or
  `tests/` changed, and there was no second cold read. Seen on the way
  and left alone: data-inlining has a hidden chunk that sets the inlining
  limit back to 10 after the shown `set_inlining_row_limit(0)`. No shown
  chunk after it writes rows, so a reader's results match the page.
- **dplyneage stitches lake tables on their lake-qualified names**
  (2026-12-23). `extract_lineage()` connects a source table to a model on
  an exact name match, and since the nested-schemas work a lake table read
  by a dotted name reaches DuckDB with the lake in front
  (`get_ducklake_table("silver.vehicles")` renders `FROM
  my_data_lake.silver.vehicles`). An undotted name still goes through
  `dplyr::tbl()` and renders `FROM cars`, while `table_sql("cars")`, which
  the package's own statements use, gives `<lake>.main.cars` (all three
  read with `sql_render()` and `table_sql()` that day).
  Rendered from `main` at `1fb52de` with dplyneage 0.3.1.9000, the README's
  lineage chunk, whose models were named `"silver.vehicles"` and
  `"gold.vehicle_efficiency"`, warned "Some source tables were not
  stitched to similarly named models", drew two separate graphs, and
  `lineage_upstream()` returned the silver column alone. With the models
  named `"my_data_lake.silver.vehicles"` and
  `"my_data_lake.gold.vehicle_efficiency"` the chunk gives one bronze to
  silver to gold graph and no warning, and the node titles carry the
  lake's name. The README does that, and every other printed result in it
  came out as before. Not acted on: the clinical article draws one model,
  which the live site still renders, but its sentence that the silver
  recipes stitch with `extract_lineage(silver_recipes)` was not run
  again; dplyneage's own ducklake articles were not rebuilt; and matching
  a short model name to a lake-qualified source would be a change in
  dplyneage. `devtools::build_readme()` (devtools 2.5.2) stops until
  every development dependency is installed, the `Config/Needs/website`
  packages and what they import included (carrier, lobstr, mirai, and
  nanonext on that date).
- **`codecov/project` compares line counts across covr versions**
  (2026-12-23). covr 4.1.0 reached CRAN on 2026-12-01 and counts 3,730
  lines in this package where 3.6.5 counted 4,370, with no change to the
  code. The first PR measured after such a release fails `codecov/project`
  against a base measured before it (94.07% against 94.59% for
  tgerke/ducklake-r#92, which touched no R code); the check is not
  required, and main's next push run sets a comparable base.
- **A password in a catalog connection string is masked in what the
  package shows** (2026-12-23; Travis approved the plan, with the error
  handling and the quoting fix in it; the rule for whole strings below
  is stricter than the one he approved, which went by key name, and came
  out of a review described further down). The code is in
  `R/connection_string_masking.R`. `mask_connection_string()` puts `***`
  in place of each password in a whole connection string, and takes too
  much sooner than too little, because the string of a failed `ATTACH` is
  often one libpq could not parse. A value is shown only when its key is
  one of `known_settings`: the 51 keywords the libpq in the postgres
  extension accepts (probed one by one against 127.0.0.1 port 1, where
  an unknown one comes back as "invalid connection option") and those of
  the mysql extension, without `password`, `passwd`, `sslpassword`,
  `oauth_client_secret`, `scram_client_key`, `scram_server_key`, and
  `passfile`. Every other value is masked, so a mistyped `pasword=` is,
  and a word that is no `key=value` pair (`password:x`) goes whole unless
  the string starts with it (`quack:` and an address, a `postgres:`
  prefix). A value may be bare, in single quotes (libpq), or in double
  quotes (the mysql extension); a quote that is never closed masks to
  the end, and a value runs on to the next key the package has a name
  for, known or secret, so the words after an unquoted password count as
  part of it, a word with an `=` in it too (`password=my pass=word`). A
  known setting is stepped over with its value only when that value is a
  closed quote or a bare word with no `=` in it, since a bare value with
  an `=` may be another pair (`dbname= pasword=x`, which libpq reads as a
  database name); `options` is let off, because `options=-csearch_path=x`
  is ordinary. A string is a URI when `://` comes before any `=`. There
  the user information is masked first, as libpq reads it (to the first
  `@` before any slash); then the query, by the same known settings plus
  `ssl` (libpq takes `ssl=true` in a query and nowhere else), where a key
  is whatever stands between `[?&]` and `=`, since libpq drops spaces
  around it and decodes percent escapes in it, and where a known
  parameter keeps its value only if that holds no `=`
  (`?sslmode=require;password=x`); then everything from the first colon
  to the last `@`, for a password with a slash or an `@` in it. A key
  right after a slash is a piece of a path, so
  `s3://bucket/env=prod/lake.ducklake` is shown as it is.
  `mask_passwords_in_text()` is
  the search for free text, the parts of a message outside an exact copy
  of the string. There a value stops at the next space, and a key counts
  when its name contains `pass`, `pwd`, `secret`, `token`, or `scram`
  (in a query also `sig`, or a percent escape). It runs last over every
  whole string too.
  `register_lake()` stores the masked form for every catalog that is not
  a local file (`is_local_catalog()`: a `duckdb` or `sqlite` backend
  whose string has no URI scheme and no server's prefix; DuckLake reads
  the catalog type from a `postgres:`, `mysql:`, `quack:`, or `md:`
  prefix and connects to that server whatever `backend` says, confirmed
  for `postgres:` under the default backend), so `get_ducklake_info()$catalog` shows
  it and the package holds no copy of the password once the attach
  returns. A local path is kept as given, because `backup_ducklake()`
  copies the catalog from it. Nothing else reads the stored string, and
  no test, vignette, or README passes `$catalog` back in. For the same
  catalogs `attach_ducklake()` catches the error from its `ATTACH` and
  raises it again through `mask_attach_error()`: in every piece of text
  in the condition, at any depth, each exact copy of the string is
  replaced by its masked form and the text in between is masked by
  pattern (`mask_in_text()`), a parent error included, and the backtrace
  is dropped. So is a `call` that holds text the masking would change;
  the one duckdb gives holds names only and stays. The attach of a local
  catalog file is not wrapped, so its
  errors are DuckDB's own, backtrace included. The package's own
  messages were read for the string as well. The refusal of a writable
  catalog on object storage ("The catalog would live at ...") masks a
  password in the URL. The warning from a failed creation label ("Could
  not label the lake's creation snapshot: ...") quotes DuckDB's error,
  which on a server catalog can quote the string, so `attach_ducklake()`
  hands the string to `label_creation_snapshot()` and the warning is
  masked. The other three messages that print a catalog path can only
  hold a local one or the registry's masked form. Masked and not
  dropped, because a string without its password looks complete and
  usable. If the regex engine gives up (PCRE's match limit, past about
  five million characters in one value), `gsub()` warns and returns its
  input, so `mask_or_hide()` returns `***` for the whole text instead.
  Confirmed on duckdb-r 2.0.1 with DuckLake `08089b16dc`, with a made-up
  password and no server (127.0.0.1 port 1 refuses the connection). A
  failed connection prints the string twice: `Failed to attach DuckLake
  MetaData "__ducklake_metadata_<lake>" at path +
  "postgres:<string>"Unable to connect to Postgres at "<string>": ...`.
  The first half is DuckLake's (`ducklake_initializer.cpp`) and the
  second the postgres extension's (`PGConnectInternal()`). A
  `postgresql://user:password@host/db` URI goes through
  `ducklake:postgres:` and prints the same way. So the message for a
  missing lake under `create = FALSE` ("Existing DuckLake at metadata
  catalog ... explicitly disabled", seen on a live server in
  tgerke/ducklake-r#96) is one case of several, and the common one is a
  server that is down. With the password in a DuckDB secret the same
  errors quote only the string that was given (`""`, or
  `"connect_timeout=3"`), and the secret is used: the attempt went to its
  host and port. libpq's environment variables reach the extension
  (`PGHOST` and `PGPORT` moved the attempt; `PGPASSWORD` was not tried).
  The condition duckdb-r raises for that failure holds the string twice
  in `message`, twice in `raw_message`, and four more times inside
  `trace`, where rlang inlines the error it wrapped into the call of one
  handler frame. Masking the two fields leaves those four, and dropping
  `trace` leaves none (counted by serializing the condition and each
  field; the test searches the binary form, because `serialize(ascii =
  TRUE)` writes a space as `\040` and so hides a password that has one).
  The message has no statement text unless DuckDB's own
  message quotes the statement, which a parser error does (`LINE 1:
  ...`). A pattern run over the whole message reads past the quote
  DuckLake puts after the string (`password=x"Unable` is one value to
  it), which is why the message is split at the exact string first.
  `build_attach_sql()` passes the connection string and `DATA_PATH`
  through `quote_sql()`. Until then a single quote in either was a parser
  error, so libpq's quoted form (`password='two words'`) could not be
  used, and the excerpt in the error showed that stretch of the
  statement. Confirmed after the change: the quoted password reaches the
  postgres extension, whose connection error comes back masked; a lake
  under a directory named `o'brien` writes a Parquet file, lists it,
  backs up, and re-attaches; and a SQLite catalog at `it's.sqlite` works.
  The lake's name goes through `quote_ident()` in the `ATTACH` (the
  `alias` argument of `build_attach_sql()`), which quotes a reserved
  word and leaves any other name bare, so no statement that worked
  before changes. Bare, a reserved word (`primary`, `left`, `order`) was
  a parser error, and DuckDB's parser error quotes the stretch of the
  statement around the fault: with the quotes of the string doubled in
  the statement, that excerpt held no exact copy of it, and a quoted
  password showed whole (`password=***two words''`). With a short
  `lake_path` the excerpt also reached `META_ENCRYPTION_KEY`. No other
  `ATTACH` error was found that quotes the statement. Confirmed with the
  name quoted: lakes named `primary`, `left`, and `order` attach, take
  tables, read, time travel, back up, and attach again. One thing they
  could not do: `commit_transaction()` wrote the name bare in `CALL
  <name>.set_commit_message(...)`, so the author and the commit message
  were dropped with a warning. That was left for a change of its own,
  which followed on 2026-12-24 and found three more functions that wrote
  the name bare; see the entry on a lake name written as an identifier.
  A connection string, a `meta_encryption_key`, or a `quack_token` with
  bytes that are not valid in its encoding (a password read from a
  latin1 file as if it were UTF-8, say) is refused at the top of
  `attach_ducklake()` by `check_valid_text()`, whose error does not
  quote the value. Confirmed on duckdb 2.0.1: DuckDB refuses every
  statement that holds such a byte ("Invalid UTF-8 in query (byte
  sequence mismatch)"), so the call could never attach, and R's regex
  functions warn about such a string with the whole of it in the warning
  (`unable to translate 'host=h password=sek<ff>rit' to a wide string`).
  On `main`, `is_remote_path()` raised that warning for a connection
  string and `quote_sql()` for the key and the token. `as_valid_utf8()`
  gives the masking functions the same protection for a string that
  reaches them another way.
  The first version of the masking went by key name alone, and an
  independent review (a subagent with parsers for libpq's two syntaxes,
  checked against libpq itself, and 30,000 fuzzed strings of each kind)
  found strings that libpq accepts and that kept the password. In a
  URI's query: spaces around the key (`?password =x`), a percent-encoded
  key (`?pass%77ord=x`), and a hyphenated one in a signed link
  (`?X-Amz-Security-Token=x`). A password that read like a query
  parameter (`u:Tr0ub4dor&secret=3@host`), because the query was masked
  before the user information and took the `@` with it. libpq 18's
  `scram_client_key`. An earlier value that ended in a key-shaped word
  (`application_name=token= password='a b'`). It also found the mistyped
  key, which is what moved the rule from key names to known settings: a
  typo in `password=` is the string libpq refuses with "invalid
  connection option", and DuckLake quotes the whole string in that
  error, so the typo that causes the error printed the password. And it
  found the `postgres:` string under the default backend, the label
  warning, the key and the token with invalid bytes, the reserved-word
  excerpt, and a search that took seconds on a few thousand word
  characters with an `=` after them (a lookbehind in front of the key
  fixed that). Each has a test.
  A second pass of the same fuzz, on the rule by known settings, found
  no URI that kept its password and 17 keyword strings of about 24,000,
  all with a key glued right after the closing quote of the value before
  it, which libpq reads as the next pair. It found the rule too wide
  where an ordinary string lost a value it should show (`?ssl=true`, and
  a path such as `s3://bucket/env=prod/lake.ducklake`), and one more
  slow search, a query key that could hold a `?`. Those are fixed as
  described above. On the code as it stands, 30,000 fuzzed strings of
  each kind leave 2 libpq keyword strings of the 17,148 with a secret, 0
  URIs of 18,458, and 1 mysql string of 6,812, and in each the secret is
  a lone quote or space character or the text `password=`. Of 68
  ordinary strings 65 come back with only the secret masked; the other
  three are the settings in an S3 URL's query (`?s3_region=`), a
  `?versionId=`, and a `#v=2` fragment. The slowest of 74 adversarial
  shapes takes 0.04 s at 16,000 characters. A first attempt at the glued
  key passed every test and made that family worse (34 strings, from
  13), which only the fuzz showed. The fuzz scripts are not in the
  repository; that session's hand-over note says where they are, and
  they are worth a run after any change to these patterns.
  Read and not run, because the mysql extension is not installed here
  (`src/mysql_utils.cpp` on main): it takes `password` or `passwd`,
  double-quoted values with `\\` and `\"`, reads `MYSQL_PWD` when the
  string has no password, and quotes the whole string in `Failed to
  connect to MySQL database with parameters "..."` and `Invalid dsn
  "..."`.
  Out of the package's reach, and the `attach_ducklake()` help says so.
  DuckDB lists a lake's catalog path as given in
  `duckdb_databases().path` and `PRAGMA database_list` (seen for a SQLite
  catalog as `sqlite:/path`; `DuckLakeCatalog::GetDBPath()` returns the
  metadata path for every backend, and PostgreSQL was not run). An error
  from a later statement can quote the string, since the connection pool
  of the postgres extension opens every connection through the same
  function (read, not run). A password typed inline is in the user's own
  call in a traceback. And a string libpq cannot parse is masked where
  DuckLake and the extension quote it, but libpq's own complaint quotes
  a piece of it. Confirmed: `unexpected spaces found in "two words"` for
  a space in a URI's password, `invalid integer value "sek" for
  connection option "port"` for a slash, `could not translate host name
  "rit@127.0.0.1"` for an `@`, and `missing "=" after "words"` for an
  unquoted space in a keyword string. A password with a space, a quote,
  and a backslash kept in a DuckDB secret raised none of these. Four
  malformed shapes come back as given, because no syntax marks the
  password in them: a URI with no `@` (`postgresql://u:pw/host/db`), one
  with no scheme (`u:pw@host/db`), a password as the first word of a
  keyword string, and one inside a known setting's value (`user=u:pw`).
  Considered for that and left for a decision: masking a quoted piece of
  the message that occurs in the string but not in its masked form. It
  would catch the four complaints, and it can give away that a known word, a host
  name supplied by `PGHOST` say, is part of the password.
  Three costs of the rules. libpq's `passfile`, which is a path, is
  masked, as the rule Travis approved had it. A setting the list does
  not know shows as `***`: one a later libpq adds, or every parameter of
  a signed link to a catalog file (`?X-Amz-Expires=***`). And a URI with
  a port, no password, and an `@` further on
  (`postgresql://host:5432/db?application_name=me@work`) shows as
  `postgresql://host:***@work`, the price of masking a password that
  holds a slash or an `@`.
  Rejected: showing only a handful of keys (host, port, dbname, user),
  which hides harmless settings that the longer list shows;
  replacing the password's value wherever it occurs in a message, since a
  short or common password would blank unrelated words and so give
  itself away; an argument to turn the masking off, when nothing reads
  the string back; masking inside the backtrace, a walk over inlined
  objects for frames nobody reads; and `rlang::abort()` for a fresh
  error, since rlang is not an import and the package re-raises DuckDB's
  errors with `stop(e)` elsewhere. No report of these messages was found
  in duckdb/ducklake, duckdb/duckdb-postgres, or duckdb/duckdb-mysql
  (searched 2026-12-23), and none was filed. The tests are in
  `test-connection-string-masking.R` and need no server: the error tests
  raise a real DuckDB error with `SELECT error(...)` through a mocked
  `db_execute()`, and the one that serializes the condition skips on
  CRAN, because it depends on how duckdb-r and rlang build it. One more,
  in `test-postgres.R`, attaches through the PostgreSQL workflow's server
  and looks for the password in DuckLake's refusal of a missing lake and
  in `get_ducklake_info()`. It was written with no server at hand, so the
  workflow is the only place it runs. On its first run there, on
  PostgreSQL 15 and 19, the refusal's message and the lake's information
  had the password masked, and a search of the serialized condition
  found one copy, which was the test's doing. It had taken the condition
  from `expect_error()`, which returns it with a backtrace that testthat
  adds, and the source references in a backtrace hold the text of the
  files its calls came from, the example string in the header of
  `helper-postgres.R` included. Reproduced with no server: four copies
  in the condition from `expect_error()`, all in source references, and
  none in the one `tryCatch()` returns, which is what the test searches
  now.
- **PostgreSQL catalogs are tested in a workflow of their own**
  (2026-12-23). No test had attached a lake through PostgreSQL, and
  neither the October nor the December review ran one.
  `tests/testthat/test-postgres.R` has 20 tests (19 from this work, and
  one for the masked password that came with the masking), and
  `.github/workflows/postgres.yaml` runs them on Ubuntu against a
  PostgreSQL service container, one job for 15, the oldest major version
  still supported, and one for 19, the newest. They skip everywhere else,
  CRAN included, because only that workflow and the coverage workflow set
  `DUCKLAKE_TEST_POSTGRES`, a libpq string for a server (`host=localhost
  port=5432 user=postgres password=postgres`). Each test creates a
  database of its own there and drops it again, so a lake sits in the
  default `public` schema of a clean database and nothing else on the
  server is touched. libpq takes the last of a repeated keyword, so a
  `dbname` in the variable is ignored. The
  helpers in `helper-postgres.R` run `CREATE DATABASE` and `DROP DATABASE
  ... WITH (FORCE)` through `postgres_execute(..., use_transaction =
  false)` on a DuckDB instance apart from the package connection: that
  needs no PostgreSQL package for R, and a transaction a failed test left
  open on the shared connection cannot block the cleanup. Only an unset
  variable skips a test for want of a server; with it set, a server that
  cannot be reached is a failure. The workflow fails when a test skips,
  because a skip there means the test never reached the server, and on an
  unexpected warning. It is separate from `R-CMD-check.yaml` so that a
  failure in it is about PostgreSQL, and `main` requires no status checks,
  so it blocks nothing. Thirteen mutations of the package in a scratch
  copy each made a test fail: no label, no pin guard, no read-only guard,
  a label inside a transaction, a failing table-id query, flat schema
  paths, as-of labels from the latest snapshot, a skipped metadata
  `UPDATE`, stale partition rows, a catalog copy attempted for
  PostgreSQL, a prefix without the metadata schema, lost sort keys, and a
  failing schema-history query. Local runs used a throwaway podman
  container of the `postgres:16` image that was already on the machine,
  which Travis approved. Two things were not done at first and were added
  the same day, a server for the coverage workflow and a CI run of the
  other test files on PostgreSQL; the entry on the whole suite in CI
  below has both.
- **The package works on a PostgreSQL catalog** (2026-12-23). Confirmed
  on DuckDB 2.0.1 with ducklake `08089b16dc` and postgres_scanner
  `8b9d0bbe8d`, against PostgreSQL 16.15 locally (macOS arm64, server in
  a podman VM) and 15.20 and 19.0 in CI (Ubuntu 26.04, R 4.6.2); the six
  entries after this one are from the same builds. The one change `R/`
  needed is the label order two entries down, and that one is about
  SQLite. DuckLake keeps its tables in the `public` schema of the catalog
  database, 29 of them for a new 1.1 lake.
  `__ducklake_metadata_<lake>.ducklake_snapshot`, the form
  `metadata_prefix()` gives, resolves there, and so do `.public.` and
  `.main.`, because DuckDB falls back from `main` to the default schema of
  a PostgreSQL attachment. With `METADATA_SCHEMA 'study_a'` that schema is
  the only one the metadata attachment loads and its default: the bare
  prefix and `.main.` resolve to it, and `.public.` fails with "schema
  "public" does not exist". Two lakes share one database that way, and
  each reader and writer stays in its lake's schema. A creating attach
  that leaves the schema out makes a new, empty lake in `public` beside
  them, and `create = FALSE` refuses in its place. A new lake is a 1.1
  catalog, which is DuckLake's default on this extension, since
  `attach_ducklake()` names no format for a server.
  `ducklake_version = "1.0"` creates a 1.0 catalog, where the readers take
  the flat schema-path query, and `automatic_migration = TRUE` moves it to
  1.1. The test that pins 1.1 is where an extension that defaults to a
  newer format shows first, as a refusal by the format check.
  `set_snapshot_metadata()` inside a transaction makes a later lake write
  in it fail, as its help page says, and `backup_ducklake()` warns that
  the catalog is left to `pg_dump` and copies the data files.
- **Remote pushdown and bound parameters on a PostgreSQL catalog**
  (2026-12-23). The postgres extension's remote pushdown is on by default
  (`pg_enable_remote_pushdown`): a statement that reads tables of one
  attached PostgreSQL database runs in PostgreSQL as a whole when every
  construct translates. `EXPLAIN` shows a `Postgres Query` for the
  recursive schema-path readers (one `WITH RECURSIVE` statement, its
  string `ORDER BY` rewritten to `COLLATE "C"`), for `SELECT
  max(snapshot_id)`, for a dbplyr pipeline over `get_metadata_table()`,
  and for the snapshot-0 label, which is one `UPDATE` whose `(SELECT
  count(*) ...) = 1` condition PostgreSQL evaluates. A plain filtered read
  of one table (`read_snapshot_metadata()`) stays a `Postgres Scan`. `SET
  pg_debug_show_queries = true` prints every statement sent. Bound
  parameters work against the catalog tables, which they do not on a
  Quack catalog: a filtered scan, a computed column, an aggregate, a
  join, `LIKE` with `ORDER BY`, an `UPDATE`, and SQL `PREPARE` with
  `EXECUTE` all took their values. The package does not depend on that.
  Its metadata-table queries write literals on every backend, and its six
  statements with `params =` (`list_ducklake_tables()`,
  `lake_object_type()`, `get_table_comments()`, `schema_exists()`, the
  comment read of `create_view(replace = TRUE)`, `run_checks()`) read
  DuckDB's catalog functions, not the catalog database; all six run on a
  PostgreSQL lake. A timestamp literal is folded in DuckDB before the
  statement leaves: the as-of pin of `column_comments_asof()` arrives as
  `TIMESTAMPTZ '2026-12-23 20:00:00+00'`, and DuckLake's own lookup for
  `AT (TIMESTAMP => ...)` carries the same explicit offset, so the
  server's time zone cannot move it. With the database set to
  `Asia/Kolkata`, snapshot times read back as the right instants, and
  time travel by `POSIXct`, by a character timestamp, by version, and by
  a `snapshot_time` pin, the change-feed time bounds, and
  `restore_table_version(timestamp = )` all found the right snapshot and
  the labels in force at it.
- **The snapshot-0 label is written before `USE`** (2026-12-23). With a
  PostgreSQL database attached to the session, plain or under a lake,
  read-only included, and a lake on a SQLite catalog as the database in
  use, an `UPDATE` with a subquery on that lake's metadata fails at commit
  with "TransactionContext Error: Failed to commit: Failed to execute
  query: database is locked". The label is such an `UPDATE`, so a lake
  created on a SQLite catalog in a session that had PostgreSQL attached
  got the warning "Could not label the lake's creation snapshot" and a
  blank snapshot 0. It reproduces with raw statements, without this
  package (sqlite_scanner `ce0987fda4`): `ATTACH '<libpq string>' AS o
  (TYPE postgres)`, `ATTACH 'ducklake:sqlite:...' AS lk (...)`, `USE lk`,
  then
  `UPDATE __ducklake_metadata_lk.main.ducklake_snapshot_changes SET author
  = 'A' WHERE snapshot_id = 0 AND (SELECT COUNT(*) FROM
  __ducklake_metadata_lk.main.ducklake_snapshot) = 1`. The same statement
  passes without the `USE`, without the PostgreSQL attachment, with
  `postgres` loaded and nothing attached, with another DuckDB or SQLite
  database attached in its place, on a DuckDB-file catalog, and after a
  `CREATE TABLE` in the lake. An `UPDATE` without a subquery passes, and
  so does a `SELECT` with one. `pg_enable_remote_pushdown = false` set
  before the PostgreSQL attach does not help. So `attach_ducklake()` now
  registers the lake, writes the label, and runs `USE` last.
  `set_snapshot_metadata()` was not affected, because its `UPDATE` has no
  subquery. With a PostgreSQL attachment live, a new SQLite lake is now
  labeled whether the database in use before the call was the session's
  own, a PostgreSQL lake, another SQLite lake, or a DuckDB-file lake.
  Still exposed: `label_creation_snapshot()` called with the lake in use,
  which nothing in the package does, and a user's own statement of that
  shape. It first showed as a lone warning from the SQLite lake of
  `test-transactions.R` in the run of the whole suite on PostgreSQL,
  where PostgreSQL lakes of earlier tests were still attached; 30 runs of
  that file alone never showed it. How it comes about, read from `SET
  sqlite_debug_show_queries = true`: the statement opens two SQLite
  transactions on the catalog file, DuckLake's own for the lake in use,
  which reads the latest snapshot, and one for the direct write. Without
  PostgreSQL the write's transaction begins first and both commit. With
  PostgreSQL attached DuckLake's begins first, and the first `COMMIT`
  fails, which fits DuckDB committing them in reverse order of their
  start: the write then commits while the reader still holds its lock. An
  `UPDATE` without a subquery starts no DuckLake transaction at all, and
  one with `IN (SELECT ...)` passed. Why a PostgreSQL attachment changes
  the order was not found; `SET threads = 1` does not change it. The same
  lock needs no PostgreSQL inside an explicit transaction: `BEGIN`, a read
  of the lake, an `UPDATE` of a metadata table, and `COMMIT` fails on a
  SQLite catalog, with or without `USE`, while the write before the read
  commits and a DuckDB-file catalog commits either way. Through the
  package that is `set_snapshot_metadata()` inside a transaction that has
  read a SQLite lake: the commit fails with "database is locked" and
  nothing is written. Its help page already says to call it outside a
  transaction. A report for duckdb/ducklake was drafted for Travis to
  file, with both reproductions and the traces; this session filed
  nothing. duckdb/ducklake#1309 and #1798, both closed, are about two
  DuckDB transactions that overlap on a SQLite catalog, where here the
  two SQLite transactions belong to one.
- **Attaches of a PostgreSQL catalog: the label, the refusals, and the
  password in the connection string** (2026-12-23). The snapshot-0 rules
  hold as documented for a server. A new lake is labeled. A lake whose
  only snapshot is a blank snapshot 0 is labeled by the next plain
  attach, whichever client created it, and a second snapshot or an
  existing label ends that. Read-only, `create = FALSE`, pinned, and
  in-transaction attaches write nothing. On a database that holds no
  lake, `create = FALSE` and `read_only = TRUE` fail with DuckLake's
  "Existing DuckLake at metadata catalog ... does not exist - and creating
  a new DuckLake is explicitly disabled", and a pinned attach with "Cannot
  write to ..., which is attached in read-only mode". None leaves a table
  on the server, where `create = FALSE` and a pin on a local catalog left
  an empty file until R refused them. Nothing stays attached or
  registered, and in autocommit the connection is usable afterwards; this
  was not tried inside a caller's transaction. The first message quotes
  the connection string, password included, and
  `get_ducklake_info()$catalog` returned the string as it was given, so a
  password written into it showed in both. Both are masked since the same
  day, see the entry on a password in a catalog connection string above;
  `test-postgres.R` has a test for it that the PostgreSQL workflow runs.
- **Several clients on one PostgreSQL catalog** (2026-12-23). A second
  DuckDB instance on the same catalog sees commits at once. The commit
  confirmation names this client's snapshot when a neighbor commits
  between `begin_transaction()` and the first lake statement. When two
  clients update one row, the second to commit gets "Transaction
  conflict" and is left with no open transaction. The postgres extension
  opens its transactions at `REPEATABLE READ`. An attached lake held two
  sessions on the server, one of them idle in transaction while a DuckDB
  transaction was open, and `detach_ducklake()` gave both back.
- **The whole suite ran once on PostgreSQL** (2026-12-23). In a scratch
  copy that was not kept, `create_temp_ducklake()` attached every helper
  lake through PostgreSQL: 400 tests and 1,656 expectations in 143 s,
  against about 60 s on DuckDB files, and 382 tests passed unchanged.
  Nine of the other 18 assume a DuckDB-file catalog: five re-attach the
  lake by hand, two assert the backend, and two expect a catalog copy in
  the backup. Eight are the clock difference of the next entry. The last
  was the SQLite warning of the label entry above. A CI job that runs the
  suite this way needed those nine tests told apart by backend. It was
  left as an option and built the same day; see the entry on the whole
  suite in CI below.
- **On a server catalog the snapshot times come from the server's clock**
  (2026-12-23, found on PostgreSQL). DuckLake stamps a snapshot inside
  the catalog database: the commit it sends to PostgreSQL reads `INSERT
  INTO ducklake_snapshot VALUES (2, clock_timestamp(), ...)`. The check
  for a future time-travel timestamp runs in DuckDB against the client's
  clock, and `check_not_future()` uses the client's clock too. Locally
  the server ran in a podman VM whose clock was 0.8 s ahead of the Mac's.
  For 0.8 s after a commit, `AT (TIMESTAMP => <that snapshot's own time>)`
  failed with "Cannot time travel to a future timestamp", as did
  `get_ducklake_table_asof()` with its R message, and `AT (TIMESTAMP =>
  <Sys.time()>)` read the snapshot before it, or failed with "Table with
  name t does not exist at timestamp ..." when the table was that new.
  Both worked once the client's clock had passed the snapshot's time. So
  the 2026-10-21 statements, that a snapshot's own time reads it and that
  `Sys.time()` works because it is past by the time the query runs, hold
  while the server's clock is not ahead of the client's. They always hold
  for a DuckDB or SQLite catalog file, which the client's own DuckDB
  stamps. A client ahead of the server was not tried; by the same
  arithmetic it sees neither failure. A Quack server was not probed. This
  is DuckLake's behavior, and the package's check adds no refusal that
  DuckLake would not make. Eight of the suite's time-travel and
  change-feed tests failed on it in the run above, because they travel to
  `Sys.time()` or to a snapshot's own time straight after a commit.
  `wait_until_past()` in `helper-postgres.R` keeps the PostgreSQL tests
  from depending on it, and in CI the server is a container on the runner
  and shares its clock. `vignette("deployment")` says in its catalog
  section to keep the clients and a PostgreSQL server on synchronized
  clocks (added 2026-12-23, when Travis asked for it). It names PostgreSQL
  only, because no other catalog server was probed.
- **The whole suite runs on PostgreSQL in CI** (2026-12-23, the option
  the entry on the one-off run left open; Travis approved the plan). With
  `DUCKLAKE_TEST_BACKEND=postgres`, `create_temp_ducklake()` gives each
  helper lake a database of its own on the server that
  `DUCKLAKE_TEST_POSTGRES` names, and `cleanup_temp_ducklake()` drops it.
  The helper is called from 269 places in 38 test files. Unset, it
  attaches as before and passes no `backend`. Any other value is an
  error, and so is `postgres` without a server, so that a mistyped value
  cannot pass on DuckDB files. The server keeps a variable of its own so
  that setting it alone still means "run the 20 dedicated tests", which
  is what the coverage workflow does. Nine tests assumed a DuckDB-file
  catalog. Five detach their lake and attach it again by hand, which
  names no backend (`test-attach-snapshot.R`, `test-catalog-version.R`,
  `test-checks.R`, `test-comments.R`, `test-views.R`); they now call
  `reattach_temp_ducklake(lake, ...)`, which attaches on the catalog the
  lake was created with, and run on both backends. Four are about the
  catalog file: the default backend in `test-multi-backend.R`, the
  catalog path in `test-lake-info.R`, the catalog copy in
  `test-maintenance.R`, and a backup test in `test-hardening.R` that
  would get the "Catalog backup is not included" warning. They ask for a
  file with `create_temp_ducklake(backend = "duckdb")`, which passes no
  `backend` to `attach_ducklake()`, and run on one in every mode. A new
  test that re-attaches a helper lake takes the first route, and one
  whose subject is the catalog file the second. A skip helper for the
  four was considered and declined: with no skips the new step keeps the
  rule that any skip fails the job, and the workflow needs no list of
  allowed reasons. Tests that call `attach_ducklake()` themselves stay on
  the catalog they name. `postgres.yaml` runs the suite this way in a
  second step, on PostgreSQL 15 and 19, after the `test-postgres.R` step
  and also when that step failed. A step was chosen over a job of its
  own: it reuses the service container and the setup, and the job page
  names the step that failed, where a job would have added two checks to
  every pull request and a second copy of the job definition. Before the
  suite the step creates one helper lake and fails unless its backend is
  `postgres`, because a helper that stopped reading the variable would
  leave every test passing on DuckDB files. It does that after
  `pkgload::load_all()`, and `test_local()` loading the package a second
  time in the same process raised no warning. In CI the step passed on
  PostgreSQL 15.20 and 19.0 at its first run (Ubuntu 26.04.1, R 4.6.2,
  the builds of the entries above): 419 tests and 1,810 expectations,
  none skipped, in 306 s and 280 s, where the suite takes 95 to 133 s on
  DuckDB files in the Ubuntu jobs of `R-CMD-check.yaml`. A PostgreSQL job
  takes seven to eight minutes with it, where it took under two; the plan
  had estimated four to six. The setup step prints the server's clock
  against the runner's, and both jobs read -0.001 s: the service
  container does share the runner's clock, and the eight tests of the
  clock entry above pass there unchanged. Locally, against PostgreSQL
  16.15 in the podman VM, the suite took 139 s where it takes about 55 s
  on DuckDB files (per lake: 0.04 s to create the database, 0.13 s to
  attach, 0.06 s to drop it, against 0.03 s for a DuckDB-file lake from
  creation to cleanup; `fsync`, `synchronous_commit`, and
  `full_page_writes` set to `off` on the server took a tenth off and were
  not kept). 1,794 expectations passed and none skipped, and those eight
  tests failed, because the VM's clock was 0.8 s ahead again, so a local
  run in this mode still shows them. With a 0.9 s wait after
  every statement, from `trace()` on `DBI::dbExecute` and
  `DBI::dbSendStatement` in a scratch script, `test-time_travel.R` and
  `test-table-changes.R` passed on PostgreSQL (32 tests, 240
  expectations), so nothing else in them depends on the backend. With the
  variable unset the counts did not move: 1,687 passing and 19 skipped
  without a server, 1,810 passing with one, and `R CMD check` on an
  export gave no error, warning, or note either way (the CRAN-like check
  kept its 361 passing, 331 skipped, and one note for the development
  version). The coverage workflow has a `postgres:19` service and sets
  `DUCKLAKE_TEST_POSTGRES` only, so its helper lakes keep their DuckDB
  files and no covered line is lost. Measured locally with covr 3.6.5,
  the server takes coverage from 94.92% to 95.10%, which is eight lines:
  the server-catalog warning of `backup_ducklake()` (six), the server
  branch of `get_metadata_table()`, and a title in
  `view_table_changes()`. The
  server branch of `metadata_prefix()` was reached without a server
  already, by the test in `test-multi-backend.R` that registers a lake by
  hand; this file first listed it among the uncovered branches, which was
  wrong. In CI, `codecov/project` read 94.56% where the pull request
  without the server read 94.40%.
- **A lake name is quoted wherever it is written as an identifier**
  (2026-12-24, the change the masking entry left open; Travis approved
  the plan with `checkpoint_ducklake()` in it and the Quack alias out).
  Four functions wrote the lake name bare, where a reserved word is a
  parser error: `commit_transaction()` in `CALL
  <lake>.set_commit_message(...)`, with and without `extra_info`;
  `set_ducklake_option()` at lake and schema scope and
  `set_inlining_row_limit()` at schema and table scope in `CALL
  <lake>.set_option(...)`; and `checkpoint_ducklake()` in `CHECKPOINT
  <lake>`. On a lake named `primary` the commit warned "Could not set
  commit metadata" and went through with no author, message, or extra
  info, which is also how `with_transaction()` and
  `restore_table_version()` commit. The other three calls stopped with
  the parser error. The name now goes through `quote_ident()` in all
  four. Confirmed on DuckDB 2.0.1 with duckdb-r 2.0.1 and extension
  `08089b16dc` (macOS arm64), by raw statements first. `CALL
  "primary".set_commit_message(...)` records the three fields, read back
  from `"primary".snapshots()`. `CALL "primary".set_option(...)` works
  at lake, schema, and table scope, and `CHECKPOINT "primary"` works.
  Each is a parser error with the name bare, and `left` and `order`
  behave the same. `duckdb_keywords()` lists 508 words. Written bare as
  a lake name in those three statements, in `USE`, and in `FROM
  <lake>.current_snapshot()`, the same 105 of them are parser errors:
  the 75 of category `reserved` and 30 of the 36 of category
  `type_function` (`columns`, `generated`, `map`, `struct`, `try_cast`,
  and `tuple` parse). duckdb-r's `dbQuoteIdentifier()` quotes a name
  that does not match `^[a-zA-Z_][a-zA-Z0-9_]*$` or whose lower-case
  form is one of the 508. So `quote_ident()` quotes every keyword and
  leaves any other name that passes `check_identifier()` bare, and none
  of the 508 fails once quoted. An unreserved keyword such as `data`
  worked bare and is now written `"data"`, as in the `ATTACH` since the
  masking change (that entry's "quotes a reserved word" is this rule).
  DuckDB matches a quoted name whatever its case (`"DATA"` reached the
  lake `data`), so the statement means the same.
  The four functions were found three ways, which agree. A `grep` of
  `R/`. The whole suite in a scratch copy with every helper lake named
  by one of the 105 keywords: on `main`, 455 tests gave 32 failures, 10
  errors, and 78 warnings. The warnings were all `set_commit_message`.
  The failures and errors were 7 `set_option` statements, 3 `CHECKPOINT`
  statements, the expectations that followed from those and from the
  dropped metadata, and 2 tests whose own SQL writes `USE <name>` bare
  (`test-maintenance.R`, `test-nested-schemas.R`). With the change, 459
  tests gave no failure, no warning, and those 2 errors. The third way
  was a log of every statement duckdb-r prepared during the suite, from
  a `trace()` on `duckdb:::rethrow_rapi_prepare`, with helper lakes
  named by 44 unreserved keywords. DuckDB reads those bare and R quotes
  them, so every code path runs to its end, and a name outside quotes
  marks a statement that did not go through `quote_ident()`. On `main`,
  3,686 of 12,096 statements named a helper lake and 95 held the name
  outside quotes: 80 `set_commit_message`, 9 `set_option`, 4
  `CHECKPOINT`, and the 2 `USE` of the tests. With the change, 12,428
  statements, and only those 2.
  `test-reserved-lake-names.R` attaches lakes named `primary`, `left`,
  `order`, and `trial`, which is no keyword, on DuckDB-file catalogs in
  every test mode. Each goes through a commit with metadata by both
  forms of the `CALL`, options at lake, schema, and table scope, and a
  checkpoint, and one more test pins the statement
  `set_ducklake_option()` writes for a keyword and for an ordinary name.
  Of eight mutations in a scratch copy, seven failed a test: each of
  the five changed lines undone, the name quoted as a string in the
  commit, and every name quoted in `set_ducklake_option()`. Every name
  quoted in `commit_transaction()` passed, because DuckDB reads
  `"trial"` and `trial` alike and no test pins that statement's text.
  Through the changed package and outside the suite, a lake named
  `primary` on a SQLite catalog committed with metadata, took the
  options, and checkpointed. With a second lake named `order` attached
  beside it and in use, `set_ducklake_option(ducklake_name =
  "primary")` and `checkpoint_ducklake("primary")` reached the first.
  Not run on a PostgreSQL or a Quack catalog. `devtools::test()` has
  1,947 passing and 20 skipped without a PostgreSQL server, where `main`
  had 1,894; the 53 more are the new file's. `R CMD check` on an export
  gave no error, warning, or note with the extensions (1,947 passing
  there too), and one note, for the development version, in the
  CRAN-like run (555 passing, 340 skipped).
  Left alone: `get_inlining_row_limit()` and `flush_inlined_data()` put
  the lake name inside a string literal (`ducklake_options('primary')`),
  where a keyword needs nothing. They do not escape it, so they depend
  on `check_identifier()` to keep a quote out of the name.
  `attach_quack("primary", ...)` is a parser error, because
  `build_quack_attach_sql()` writes the alias bare (confirmed with no
  server: the quoted alias parses and fails later, on the missing
  token). It is a Quack catalog alias and not a lake.
  `check_identifier()` still limits a lake name to letters, digits, and
  underscores. Its comment said these statements do not take a quoted
  name, which is not so on 2.0.1: `"my-lake"`, `"my lake"`, and `"a.b"`
  worked in all three. The limit stays for the reasons the comment
  gives now: the package reads a dot in a name as a path separator, and
  the two string-literal uses above. Seen on the way and not touched:
  `set_inlining_row_limit()` confirms a schema or table limit with
  `{.val main}` in the message, cli markup that arrives as text.
