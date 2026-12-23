# Pieces of the patterns that find a password in a connection string. In
# free text a key holds a secret when its name contains one of these stems;
# `scram` is for the `scram_client_key` and `scram_server_key` of libpq 18.
# In the query of a URL, `sig` adds the signature of a signed link to an
# object store. A whole connection string goes by the known settings
# further down instead. A value may be quoted, in single quotes (libpq) or in double quotes (DuckDB's
# mysql extension), with backslash escapes, and a quote that is never closed
# runs to the end. A bare value has no space in it that a backslash does not
# escape. In a whole connection string a value runs on to the next `key =`,
# so the words after a password that was not quoted are part of it. A key
# may hold hyphens, which no keyword of libpq does, so that the search does
# not start again in the middle of one (after `X-Amz-Security-`, say).
secret_stem <- "(?:pass|pwd|secret|token|scram)"
secret_key <- sprintf("[A-Za-z0-9_-]*%s[A-Za-z0-9_-]*", secret_stem)
query_stem <- "(?:pass|pwd|secret|token|scram|sig|%[0-9a-f]{2})"
quoted_value <- "'(?:[^'\\\\]|\\\\.)*(?:'|\\\\?$)|\"(?:[^\"\\\\]|\\\\.)*(?:\"|\\\\?$)"
bare_char <- "(?:\\\\.|[^\\s\\\\])"
# One parameter of a query, whatever its key: the search for keyword syntax
# steps over these, which the query's own rule has dealt with
query_pair <- "[?&]\\s*[^=&\\s]*\\s*=\\s*[^&\\s]*"
whole_value <- sprintf(
  "(?:%s)?%s*(?:\\s+(?![A-Za-z0-9_-]+\\s*=)%s+)*(?:\\s*\\\\$)?",
  quoted_value, bare_char, bare_char
)

# The settings of libpq and of DuckDB's mysql extension that hold no secret.
# In a whole connection string the value of every other key is masked, so
# that a mistyped `pasword=` is, and a setting a later libpq adds. The
# libpq names are the ones its build in the postgres extension accepts
# (probed 2026-12-23), without `password`, `sslpassword`,
# `oauth_client_secret`, `scram_client_key`, `scram_server_key`, and
# `passfile`. The mysql names are from `src/mysql_utils.cpp`.
known_settings <- c(
  "host", "hostaddr", "port", "dbname", "user", "require_auth",
  "channel_binding", "connect_timeout", "client_encoding", "options",
  "application_name", "fallback_application_name", "keepalives",
  "keepalives_idle", "keepalives_interval", "keepalives_count",
  "tcp_user_timeout", "replication", "gssencmode", "sslmode", "requiressl",
  "sslnegotiation", "sslcompression", "sslcert", "sslkey", "sslkeylogfile",
  "sslcertmode", "sslrootcert", "sslcrl", "sslcrldir", "sslsni",
  "requirepeer", "ssl_min_protocol_version", "ssl_max_protocol_version",
  "min_protocol_version", "max_protocol_version", "krbsrvname", "gsslib",
  "gssdelegation", "service", "target_session_attrs", "load_balance_hosts",
  "oauth_issuer", "oauth_client_id", "oauth_scope",
  "db", "database", "socket", "unix_socket", "compress", "compression",
  "ssl_mode", "ssl_ca", "ssl_capath", "ssl_cert", "ssl_cipher", "ssl_crl",
  "ssl_crlpath", "ssl_key"
)
known_key <- sprintf("(?:%s)", paste(known_settings, collapse = "|"))
# A known setting with its value, which ends at its closing quote or at the
# next space: a quote that is never closed does not make the rest of the
# string part of it
known_pair <- sprintf(
  "(?<![A-Za-z0-9_-])%s\\s*=\\s*(?:'(?:[^'\\\\]|\\\\.)*'|\"(?:[^\"\\\\]|\\\\.)*\"|%s*)",
  known_key, bare_char
)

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

#' Mask everything when the regex engine gives up
#'
#' Past its match limit, which a value of several million characters
#' reaches, PCRE warns and `gsub()` returns the text as it was.
#'
#' @param x A character vector.
#' @param mask A function that masks `x`.
#' @returns `mask(x)`, or `***` for every element when `mask()` warned.
#' @noRd
mask_or_hide <- function(x, mask) {
  tryCatch(mask(x), warning = function(w) rep_len("***", length(x)))
}

#' Mask the passwords in a catalog connection string
#'
#' `x` holds whole connection strings, so the masking can take too much
#' sooner than too little. The string that comes here after a failed
#' `ATTACH` is often one libpq could not parse, with a space or a slash in
#' the password that should have been quoted or percent-encoded.
#'
#' libpq takes a string for a URI by its first characters. Here `://` before
#' any `=` makes one, so that a URI with a prefix or a quote in front of it,
#' which libpq refuses, is read the same way.
#'
#' @param x A character vector of connection strings.
#' @returns `x` with `***` in place of each password.
#' @noRd
mask_connection_string <- function(x) {
  mask_or_hide(as_valid_utf8(x), function(x) {
    uri <- !is.na(x) & grepl("^[^=]*://", x, perl = TRUE)
    x[uri] <- mask_uri(x[uri])
    x[!uri] <- mask_keywords(x[!uri])
    # Whatever the two readers do not look at, a URL inside a keyword
    # string for one
    mask_passwords_in_text(x)
  })
}

#' Mask the passwords in a URI
#'
#' @param x A character vector of URIs, valid UTF-8.
#' @returns `x` with `***` in place of each password.
#' @noRd
mask_uri <- function(x) {
  # The user information as libpq reads it: it ends at the first @ before
  # any slash. Before the query, so that a password that holds "&token="
  # is masked in one piece.
  x <- sub("(?s)^(.*?://[^/:@]*):[^/@]*@", "\\1:***@", x, perl = TRUE)
  # In the query a key is whatever stands between [?&] and =. libpq drops
  # the spaces around it and decodes percent escapes in it, and object
  # stores write hyphens (X-Amz-Security-Token). A value runs to the next
  # &, and is masked unless its key is a known setting.
  x <- gsub(
    sprintf("(?is)[?&]\\s*%s\\s*=[^&]*(*SKIP)(*FAIL)|([?&][^=&]*=)[^&]*", known_key),
    "\\1***", x, perl = TRUE
  )
  # A password with a slash or an @ in it, which libpq does not read as
  # one: everything from the first colon to the last @
  x <- sub("(?s)^(.*?://[^/:]*):.*@", "\\1:***@", x, perl = TRUE)
  # Keyword syntax mixed into a URI
  gsub(
    sprintf(
      "(?is)(?:%s|%s)(*SKIP)(*FAIL)|(?<![A-Za-z0-9_-])([\"']?[A-Za-z0-9_-]+[\"']?\\s*=\\s*)%s",
      query_pair, known_pair, whole_value
    ),
    "\\1***", x, perl = TRUE
  )
}

#' Mask the passwords in a keyword string
#'
#' @param x A character vector of `key=value` strings, valid UTF-8.
#' @returns `x` with `***` in place of each password.
#' @noRd
mask_keywords <- function(x) {
  # A known setting is stepped over with its value. Of what is left, a
  # `key=value` pair loses its value, and a word that is no pair at all
  # (`password:x`) goes whole, unless the string starts with it (`quack:`
  # and an address, or a prefix such as `postgres:`). The quote after the
  # key is for the mysql extension, which reads a quoted key. The
  # lookbehind keeps the search from starting again at every letter of a
  # long word.
  gsub(
    sprintf(
      "(?is)%s(*SKIP)(*FAIL)|(?<![A-Za-z0-9_-])([\"']?[A-Za-z0-9_-]+[\"']?\\s*=\\s*)%s|(?<=\\s)%s+",
      known_pair, whole_value, bare_char
    ),
    "\\1***", x, perl = TRUE
  )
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
  mask_or_hide(as_valid_utf8(x), function(x) {
    # In the order mask_uri() works in, and for the same reasons
    x <- gsub("(://[^/:@\\s]*):[^/@\\s]*@", "\\1:***@", x, perl = TRUE)
    x <- gsub(
      sprintf("(?i)([?&]\\s*[^=&\\s]*%s[^=&\\s]*\\s*=\\s*)[^&\\s]*", query_stem),
      "\\1***", x, perl = TRUE
    )
    x <- gsub("(://[^/:@\\s]*):[^/\\s]*@", "\\1:***@", x, perl = TRUE)
    gsub(
      sprintf(
        "(?is)%s(*SKIP)(*FAIL)|(?<![A-Za-z0-9_-])(%s[\"']?\\s*=\\s*)(?:%s|%s*\\\\?)",
        query_pair, secret_key, quoted_value, bare_char
      ),
      "\\1***", x, perl = TRUE
    )
  })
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
#' @returns `e` with `mask_in_text()` applied to every piece of text in it,
#'   at any depth, a parent error included, and without a backtrace: rlang
#'   keeps the error it wrapped, unmasked, inside the backtrace.
#' @noRd
mask_attach_error <- function(e, connection_string) {
  mask <- function(x) {
    if (inherits(x, "condition")) {
      x$trace <- NULL
    }
    if (is.character(x)) {
      x[] <- mask_in_text(x, connection_string)
    } else if (is.list(x)) {
      x[] <- lapply(x, mask)
    }
    x
  }
  mask(e)
}
