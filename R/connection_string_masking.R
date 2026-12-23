# Pieces of the patterns that find a password in a connection string. A key
# holds a secret when its name contains one of four stems. A value may be
# quoted, in single quotes (libpq) or in double quotes (DuckDB's mysql
# extension), with backslash escapes, and a quote that is never closed runs
# to the end. A bare value has no space in it that a backslash does not
# escape.
secret_key <- "[A-Za-z0-9_]*(?:pass|pwd|secret|token)[A-Za-z0-9_]*"
quoted_value <- "'(?:[^'\\\\]|\\\\.)*(?:'|$)|\"(?:[^\"\\\\]|\\\\.)*(?:\"|$)"
bare_char <- "(?:\\\\.|[^\\s\\\\])"

#' Make text safe for the regex functions
#'
#' A string with bytes that are not valid in its encoding makes `gsub()`
#' warn, with the whole string quoted in the warning, and then stop. Such
#' bytes are written out as `<xx>` instead.
#'
#' @param x A character vector.
#' @returns `x` as valid UTF-8.
#' @noRd
as_valid_utf8 <- function(x) {
  x <- enc2utf8(x)
  invalid <- !is.na(x) & !validUTF8(x)
  x[invalid] <- iconv(x[invalid], "UTF-8", "UTF-8", sub = "byte")
  x
}

#' Mask the passwords in a catalog connection string
#'
#' `x` holds whole connection strings, so the masking can take too much
#' sooner than too little. The string that comes here after a failed
#' `ATTACH` is often one libpq could not parse, with a space or a slash in
#' the password that should have been quoted or percent-encoded.
#'
#' In a URI, a string that starts with a scheme, everything from the first
#' colon after `://` to the last `@` is the password, and the value of a
#' query parameter whose key holds a secret runs to the next `&`. In a
#' keyword string the value of such a key runs to the next `key =`, so
#' words that follow a password with no key of their own are part of it.
#'
#' @param x A character vector of connection strings.
#' @returns `x` with `***` in place of each password.
#' @noRd
mask_connection_string <- function(x) {
  x <- as_valid_utf8(x)
  uri <- !is.na(x) & grepl("^\\s*[A-Za-z][A-Za-z0-9+.-]*://", x)

  # The query before the user information: a password in the query may
  # hold an @, which would then pass for the end of the user information
  x[uri] <- gsub(
    sprintf("(?is)([?&]%s=)[^&]*", secret_key),
    "\\1***", x[uri], perl = TRUE
  )
  x[uri] <- sub("(?s)^([^:]*://[^/:]*):.*@", "\\1:***@", x[uri], perl = TRUE)

  value <- sprintf(
    "(?:%s)?%s*(?:\\s+(?![A-Za-z0-9_]+\\s*=)%s+)*\\\\?",
    quoted_value, bare_char, bare_char
  )
  x[!uri] <- gsub(
    sprintf("(?is)(%s\\s*=\\s*)%s", secret_key, value),
    "\\1***", x[!uri], perl = TRUE
  )
  x
}

#' Mask what looks like a password in free text
#'
#' For the parts of a message outside an exact copy of the connection
#' string, where nothing says where a string ends: a value stops at the
#' next space, so the words of the message after it are left alone.
#'
#' @param x A character vector.
#' @returns `x` with `***` in place of each password found.
#' @noRd
mask_passwords_in_text <- function(x) {
  x <- as_valid_utf8(x)
  x <- gsub(
    sprintf("(?i)([?&]%s=)[^&\\s]*", secret_key),
    "\\1***", x, perl = TRUE
  )
  x <- gsub("(://[^/:@\\s]*):[^/\\s]*@", "\\1:***@", x, perl = TRUE)
  gsub(
    sprintf(
      "(?is)(?<![A-Za-z0-9_?&])(%s\\s*=\\s*)(?:%s|%s*\\\\?)",
      secret_key, quoted_value, bare_char
    ),
    "\\1***", x, perl = TRUE
  )
}

#' Mask a connection string, and any other password, in text
#'
#' For messages that quote the string. The text is split at each exact copy
#' of the string, which is replaced by its masked form, and the pieces in
#' between are masked by pattern. Masking the whole text by pattern would
#' read past the quote that closes the string: in `password=x"Unable`, the
#' value runs to the next space.
#'
#' @param text A character vector.
#' @param connection_string The string to look for.
#' @returns `text` with the values masked.
#' @noRd
mask_in_text <- function(text, connection_string) {
  exact <- is.character(connection_string) && length(connection_string) == 1 &&
    !is.na(connection_string) && nzchar(connection_string)
  if (!exact) {
    return(mask_passwords_in_text(text))
  }
  connection_string <- as_valid_utf8(connection_string)
  masked <- mask_connection_string(connection_string)
  vapply(as_valid_utf8(text), function(one) {
    if (is.na(one)) {
      return(one)
    }
    pieces <- regmatches(
      one, gregexpr(connection_string, one, fixed = TRUE),
      invert = TRUE
    )[[1]]
    paste(mask_passwords_in_text(pieces), collapse = masked)
  }, character(1), USE.NAMES = FALSE)
}

#' Mask the connection string in an error from the ATTACH
#'
#' @param e The condition DuckDB raised.
#' @param connection_string The catalog connection string of the attach.
#' @returns `e` with `mask_in_text()` applied to its text fields, and to
#'   those of a parent error, and without its backtrace: rlang keeps the
#'   error it wrapped, unmasked, inside the backtrace.
#' @noRd
mask_attach_error <- function(e, connection_string) {
  for (field in names(e)) {
    if (is.character(e[[field]])) {
      e[[field]][] <- mask_in_text(e[[field]], connection_string)
    }
  }
  if (inherits(e$parent, "condition")) {
    e$parent <- mask_attach_error(e$parent, connection_string)
  }
  e$trace <- NULL
  e
}
