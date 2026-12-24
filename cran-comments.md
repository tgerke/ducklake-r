# cran-comments

## R CMD check results

0 errors | 0 warnings | 1 note

`R CMD check --as-cran` ran on the built tarball twice: with the extension
present (all examples, tests, and vignettes execute) and with it absent
(everything gates itself off), since the latter is what the check farm will
see. Both runs gave the same result.

The note is about the local machine: its copy of HTML Tidy is too old for R
to validate the HTML manual, so that step was skipped ("Skipping checking
HTML validation: 'tidy' doesn't look like recent enough HTML Tidy").

## This release

This is the first CRAN update since 0.6.0. Versions 0.7.0 to 0.9.0 were
GitHub releases.

ducklake 1.0.0 requires duckdb >= 2.0.1. DuckDB 2.0 ships DuckLake 1.1, and
the package wraps features that exist only in that extension version (nested
schemas, table layout set in DDL, column defaults, catalog format migration).
DuckDB 2.0 also rewrites a DuckDB-file catalog in a storage format that DuckDB
1.5 cannot read, so a lower floor would leave users one write away from a lake
their other clients cannot open. The floor is 2.0.1 because 2.0.0 could miss
rows holding NULL when it read a database file written by DuckDB 1.x, a
DuckLake catalog included. The earlier release keeps working on duckdb 1.5.

One test starts a second R process as a Quack server and attaches a lake
through it. It is skipped on CRAN and on Windows, is gated on the extension
like the rest, and runs in the GitHub Actions matrix on macOS and Linux.

The tests in `test-postgres.R` attach a lake through a PostgreSQL catalog.
They need a server, and skip unless the environment variable
`DUCKLAKE_TEST_POSTGRES` names one. Only two GitHub Actions workflows set
it, each with a PostgreSQL service container.

## Reverse dependencies

ducklake has no reverse dependencies on CRAN.

## Test environments

* local macOS Tahoe 26.7.3 (aarch64), R 4.6.1
* GitHub Actions: macOS, Windows, Ubuntu (devel, release, oldrel-1)

## Notes for reviewers

ducklake wraps the `ducklake` DuckDB extension. That extension is not bundled
with the duckdb R package and is downloaded on first use, so nothing in the
package may assume it is present.

Everything that needs it is gated on `ducklake_extension_available()`, which
opens a throwaway in-memory DuckDB connection and asks `duckdb_extensions()`
whether the extension is already installed, loading it only if so. Reading the
catalog cannot download anything, and loading an already-installed extension
does not reach the network, so the probe never writes to the extension cache in
the user's home directory. Tests also call `skip_on_cran()`.

* Examples use `@examplesIf ducklake_extension_available()` and build their
  lakes under `tempdir()`. On a machine with the extension installed they all
  run; on the check farm they skip.
* `\dontrun{}` is used only where the example cannot run anywhere without
  external infrastructure: a running Quack server, a PostgreSQL or MySQL
  catalog, or a remote URL.
* Vignettes evaluate their chunks only when the same predicate returns `TRUE`.
* Extensions are installed only on the user's behalf and never silently:
  `attach_ducklake()` installs the extension the first time a lake is
  attached, and `install_ducklake()` does so ahead of time. Both print a
  message naming the extension and the destination before any download.
  Nothing is downloaded at package load or by the availability probe.
