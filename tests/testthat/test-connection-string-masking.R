# A password in a catalog connection string stays out of what the package
# shows: the lake registry, get_ducklake_info(), and the error DuckDB raises
# for a failed ATTACH. Nothing here needs a catalog server or the postgres
# extension. The error tests raise a real DuckDB error that carries the text
# DuckLake and the postgres extension produce, so the condition has the
# shape duckdb gives it.

refused_connection <- function(dsn) {
  sprintf(
    paste0(
      "Failed to attach DuckLake MetaData \"__ducklake_metadata_lk\" at path + ",
      "\"postgres:%s\"Unable to connect to Postgres at \"%s\": connection to ",
      "server at \"db.example.org\", port 5432 failed: Connection refused"
    ),
    dsn, dsn
  )
}

# The condition attach_ducklake() raises when its ATTACH fails with `text`
failed_attach <- function(text, ...) {
  lake_dir <- tempfile("masked_attach_")
  on.exit(unlink(lake_dir, recursive = TRUE), add = TRUE)
  conn <- get_ducklake_connection()
  local_mocked_bindings(
    ensure_extensions = function(...) invisible(NULL),
    db_execute = function(sql, ...) {
      DBI::dbExecute(conn, sprintf("SELECT error(%s)", quote_sql(text)))
    }
  )
  tryCatch(
    attach_ducklake("lk", lake_path = lake_dir, ...),
    error = function(e) e
  )
}

test_that("a password in a keyword string is masked", {
  cases <- c(
    "host=db.example.org user=analyst password=sekrit dbname=lakes" =
      "host=db.example.org user=analyst password=*** dbname=lakes",
    "password=sekrit" = "password=***",
    "host=h password=sekrit" = "host=h password=***",
    "host=h password = sekrit dbname=d" = "host=h password = *** dbname=d",
    "host=h password=sekrit dbname = d" = "host=h password=*** dbname = d",
    "host=h PASSWORD=sekrit dbname=d" = "host=h PASSWORD=*** dbname=d",
    "host=h password=p=a=s dbname=d" = "host=h password=*** dbname=d",
    "host=h password=***abc dbname=d" = "host=h password=*** dbname=d",
    # The mysql extension's alias
    "host=h user=u passwd=sekrit db=d" = "host=h user=u passwd=*** db=d",
    # Other keys that hold a secret; sslkey is a path and is left alone
    "host=h sslpassword=sekrit password=sekrit sslkey=/k.pem" =
      "host=h sslpassword=*** password=*** sslkey=/k.pem",
    "host=h oauth_client_secret=sekrit oauth_client_id=me" =
      "host=h oauth_client_secret=*** oauth_client_id=me",
    # The keys libpq 18 added for passing SCRAM through: a client key signs in
    "host=h scram_client_key=c2Vrcml0 scram_server_key=c2VydmVy dbname=d" =
      "host=h scram_client_key=*** scram_server_key=*** dbname=d",
    # The mysql extension reads a quoted key
    "host=h user=u \"password\"=sekrit db=d" = "host=h user=u \"password\"=*** db=d",
    "host=h ssl-password=sekrit dbname=d" = "host=h ssl-password=*** dbname=d",
    # A missing space before the key leaves it inside another value, and a
    # bare value with an = in it is not shown
    "host=hpassword=sekrit" = "host=***",
    "host=hpasword=sekrit dbname=d" = "host=*** dbname=d",
    # The rule goes by the key's name, so libpq's password file is masked too
    "host=h passfile=/home/me/.pgpass dbname=d" = "host=h passfile=*** dbname=d"
  )
  for (given in names(cases)) {
    expect_equal(mask_connection_string(given), cases[[given]])
  }
})

test_that("the value of a setting that is not a known one is masked", {
  cases <- c(
    # A mistyped key: libpq refuses the string, and DuckLake quotes it whole
    "host=h user=u pasword=sekrit dbname=d" = "host=h user=u pasword=*** dbname=d",
    "host=h user=u pw=sekrit dbname=d" = "host=h user=u pw=*** dbname=d",
    "postgresql://u@h/d?pasword=sekrit&sslmode=require" =
      "postgresql://u@h/d?pasword=***&sslmode=require",
    # A word that is no pair at all
    "host=h user=u password:sekrit dbname=d" = "host=h user=u *** dbname=d",
    "host=h user=u sekrit dbname=d" = "host=h user=u *** dbname=d",
    # An earlier value that ends in a key-shaped word does not hide the pair
    # after it
    "host=h application_name=token= password='abc dbname=x def'" =
      "host=h application_name=*** password=***",
    # libpq reads the next word as the value of a setting left empty
    "host=h dbname= pasword=sekrit" = "host=h dbname= pasword=***",
    # A value runs on to the next key the package has a name for, so a word
    # with an = in it does not end a password that was not quoted
    "host=h password=my pass=word dbname=d" = "host=h password=*** dbname=d",
    "host=h password=sek rit=x" = "host=h password=***",
    "host=h password=sekrit sslpassword=sekrit dbname=d" =
      "host=h password=*** sslpassword=*** dbname=d",
    # libpq reads a key right after a closing quote as the next pair, and
    # the word after that key as its value, whatever it looks like
    "host=h password=''sslpassword= user=" = "host=h password=*** ***",
    "host=h dbname=''password = user=" = "host=h dbname=''password = ***",
    "host=h dbname='lakes'password=sekrit" = "host=h dbname='lakes'password=***",
    "host=h user=\"\"password=\" \" db=d" = "host=h user=\"\"password=*** db=d",
    "postgresql://u@h/d?sslmode=disable;password=sekrit" = "postgresql://u@h/d?sslmode=***",
    # A quote that is never closed on a known setting: its value is not
    # shown, and neither is the rest of the string
    "host=h application_name='my app password=sekrit" =
      "host=h application_name=***"
  )
  for (given in names(cases)) {
    expect_equal(mask_connection_string(given), cases[[given]])
  }
})

test_that("the settings libpq and the mysql extension know are shown", {
  shown <- c(
    paste(
      "host=db.example.org hostaddr=10.0.0.5 port=5432 dbname=lakes user=analyst",
      "connect_timeout=10 application_name='trial lake' sslmode=verify-full",
      "sslrootcert=/etc/ssl/ca.pem sslcert=/etc/ssl/c.pem sslkey=/etc/ssl/c.key",
      "target_session_attrs=read-write options='-c search_path=lake' keepalives = 1"
    ),
    "host=db.example.org user=analyst db=lakes port=3306 ssl_mode=required ssl_ca=/etc/ssl/ca.pem",
    # The one setting whose bare value holds an = as a matter of course
    "host=db.example.org dbname=lakes options=-csearch_path=lake user=analyst",
    "host=db.example.org dbname=lakes options=-c\\ search_path=lake user=analyst",
    "postgresql://analyst@db.example.org:5432/lakes?sslmode=require&connect_timeout=10&application_name=trial",
    "quack:catalog.example.org:9494",
    "postgres:host=db.example.org dbname=lakes"
  )
  expect_equal(mask_connection_string(shown), shown)
})

test_that("a quoted or escaped password is masked whole", {
  cases <- c(
    # libpq: single quotes, backslash escapes inside them and in bare values
    "host=h password='sek rit' dbname=d" = "host=h password=*** dbname=d",
    "host=h password='it\\'s a \\\\ sekrit' dbname=d" = "host=h password=*** dbname=d",
    "host=h password='' dbname=d" = "host=h password=*** dbname=d",
    "host=h password=sek\\ rit dbname=d" = "host=h password=*** dbname=d",
    # An escaped space before something shaped like a key
    "host=h password=ab\\ cd=ef dbname=d" = "host=h password=*** dbname=d",
    "host=h password=sek'rit dbname=d" = "host=h password=*** dbname=d",
    # The mysql extension: double quotes
    "host=h user=u password=\"sek rit\" db=d" = "host=h user=u password=*** db=d",
    "host=h user=u password=\"a \\\" b\" db=d" = "host=h user=u password=*** db=d",
    # A quote that is never closed masks to the end
    "host=h password='sek rit dbname=d" = "host=h password=***",
    "host=h user=u password=\"sek rit db=d" = "host=h user=u password=***"
  )
  for (given in names(cases)) {
    expect_equal(mask_connection_string(given), cases[[given]])
  }
})

test_that("a password in a URI is masked", {
  cases <- c(
    "postgresql://analyst:sekrit@db.example.org:5432/lakes" =
      "postgresql://analyst:***@db.example.org:5432/lakes",
    "postgres://analyst:sekrit@db.example.org/lakes?sslmode=require" =
      "postgres://analyst:***@db.example.org/lakes?sslmode=require",
    "postgresql://:sekrit@h/d" = "postgresql://:***@h/d",
    "postgresql://u:@h/d" = "postgresql://u:***@h/d",
    "postgresql://u:sek:rit@h/d" = "postgresql://u:***@h/d",
    # An @ that should have been percent-encoded: mask to the last one
    "postgresql://u:sek@rit@h/d" = "postgresql://u:***@h/d",
    "postgresql://u:sekrit@[::1]:5432/d" = "postgresql://u:***@[::1]:5432/d",
    "postgresql://u:sekrit@h1:5432,h2:5432/d" = "postgresql://u:***@h1:5432,h2:5432/d",
    # Query parameters end at the next one
    "postgresql://u@h/d?password=sekrit&connect_timeout=3" =
      "postgresql://u@h/d?password=***&connect_timeout=3",
    "postgresql://u@h/d?connect_timeout=3&sslpassword=sekrit" =
      "postgresql://u@h/d?connect_timeout=3&sslpassword=***",
    "postgresql://u@h/d?sslpassword=sekrit&connect_timeout=3" =
      "postgresql://u@h/d?sslpassword=***&connect_timeout=3",
    # A catalog file read over HTTP or from object storage
    "https://u:sekrit@files.example.org/lake.ducklake" =
      "https://u:***@files.example.org/lake.ducklake",
    "s3://b/lake.ducklake?s3_access_key_id=AK&s3_secret_access_key=sekrit" =
      "s3://b/lake.ducklake?s3_access_key_id=***&s3_secret_access_key=***"
  )
  for (given in names(cases)) {
    expect_equal(mask_connection_string(given), cases[[given]])
  }
})

test_that("a URI is masked as libpq reads it", {
  # Each of these parses: the connection is attempted
  cases <- c(
    # libpq drops the spaces around a key in the query
    "postgresql://u@h/d?password =sekrit" = "postgresql://u@h/d?password =***",
    "postgresql://u@h/d? password=sekrit" = "postgresql://u@h/d? password=***",
    "postgresql://u@h/d?connect_timeout=2& password=sekrit&sslmode=require" =
      "postgresql://u@h/d?connect_timeout=2& password=***&sslmode=require",
    # and decodes percent escapes in it
    "postgresql://u@h/d?pass%77ord=sekrit&connect_timeout=3" =
      "postgresql://u@h/d?pass%77ord=***&connect_timeout=3",
    # A password that reads like a query parameter is still the user
    # information, up to the first @
    "postgresql://u:Tr0ub4dor&secret=3@h/d" = "postgresql://u:***@h/d",
    "postgresql://u:abc?password=def@h/d" = "postgresql://u:***@h/d"
  )
  for (given in names(cases)) {
    expect_equal(mask_connection_string(given), cases[[given]])
  }
})

test_that("the credentials in a signed link to a catalog file are masked", {
  cases <- c(
    "https://files.example.org/lake.ducklake?X-Amz-Security-Token=sekrit&X-Amz-Signature=sekrit&X-Amz-Expires=60" =
      "https://files.example.org/lake.ducklake?X-Amz-Security-Token=***&X-Amz-Signature=***&X-Amz-Expires=***",
    "https://acct.blob.core.windows.net/c/lake.ducklake?sv=2022&se=2027&sig=sekrit" =
      "https://acct.blob.core.windows.net/c/lake.ducklake?sv=***&se=***&sig=***"
  )
  for (given in names(cases)) {
    expect_equal(mask_connection_string(given), cases[[given]])
  }
})

test_that("a password libpq could not have parsed is masked whole", {
  # The string of a failed ATTACH is often one with a space, a slash, or a
  # quote in the password that was not quoted, escaped, or percent-encoded
  cases <- c(
    "host=h password=two words dbname=d" = "host=h password=*** dbname=d",
    "host=h password=two words" = "host=h password=***",
    "host=h password='it's sekrit' dbname=d" = "host=h password=*** dbname=d",
    "postgresql://u:two words@h/d" = "postgresql://u:***@h/d",
    "postgresql://u:sek/rit@h/d" = "postgresql://u:***@h/d",
    "postgresql://u:sek?rit@h/d" = "postgresql://u:***@h/d",
    "postgresql://user@server:sekrit@h/d" = "postgresql://user@server:***@h/d",
    "postgresql://u@h/d?password=two words" = "postgresql://u@h/d?password=***",
    "postgresql://u@h/d?password=sek#rit&connect_timeout=3" =
      "postgresql://u@h/d?password=***&connect_timeout=3",
    # A password in the query that holds an @ is not the end of the user
    # information
    "postgresql://u:sekrit@h/d?password=sek@rit" = "postgresql://u:***@h/d?password=***",
    "postgresql://u@h/d?Password=sekrit" = "postgresql://u@h/d?Password=***",
    " postgresql://u:sekrit@h/d" = " postgresql://u:***@h/d",
    "POSTGRESQL://u:sekrit@h/d" = "POSTGRESQL://u:***@h/d",
    # A URI with something in front of it, and with keyword syntax after it
    "postgres:postgresql://u:sekrit@h/d" = "postgres:postgresql://u:***@h/d",
    "jdbc:postgresql://u:sekrit@h/d" = "jdbc:postgresql://u:***@h/d",
    "'postgresql://u:sekrit@h/d'" = "'postgresql://u:***@h/d'",
    "postgresql://u@h/d password=two words" = "postgresql://u@h/d password=***",
    # A quote that is never closed, with a backslash at the very end
    "host=h password='sek rit sslmode=disable\\" = "host=h password=***",
    # A URL with credentials inside a keyword string
    "host=h sslrootcert=https://u:sekrit@ca.example.org/ca.pem dbname=d" =
      "host=h sslrootcert=https://u:***@ca.example.org/ca.pem dbname=d"
  )
  for (given in names(cases)) {
    expect_equal(mask_connection_string(given), cases[[given]])
  }
})

test_that("an @ after a colon in a URI is read as the end of a password", {
  # The price of masking a password that holds a slash or an @: a URI with
  # a port, no password, and an @ further on loses what lies between them
  expect_equal(
    mask_connection_string("postgresql://db.example.org:5432/lakes?application_name=me@work"),
    "postgresql://db.example.org:***@work"
  )
})

test_that("a string with no password comes back as it was", {
  unchanged <- c(
    "dbname=ducklake_catalog host=localhost",
    "db=ducklake_catalog host=localhost",
    "host=h user=u dbname=d sslkey=/k.pem connect_timeout=3",
    "postgresql://analyst@db.example.org:5432/lakes",
    "postgresql://db.example.org:5432/lakes",
    "postgresql://[::1]:5432/lakes",
    "postgresql://db.example.org/lakes?application_name=me@work",
    "postgresql:///lakes?host=/var/run/postgresql",
    # libpq takes ssl=true in a query and nowhere else
    "postgresql://analyst@db.example.org/lakes?ssl=true&sslmode=require",
    # A raw & in the user name does not start the query
    "postgresql://a&b@db.example.org/lakes?sslmode=require",
    # A key after a slash is a piece of a path
    "s3://bucket/env=prod/study=a1/lake.ducklake",
    "quack:catalog.example.org:9494",
    "s3://my-trial-lake/trial_lake.ducklake",
    ""
  )
  expect_equal(mask_connection_string(unchanged), unchanged)
  expect_equal(mask_connection_string(c("password=sekrit", NA)), c("password=***", NA))
})

test_that("a string with bytes that are not valid text is masked without a warning", {
  # gsub() warns about such a string, quotes it in the warning, and stops
  given <- c(
    "host=h password=sek\xffrit dbname=d",
    "postgresql://u:sek\xffrit@h/d"
  )
  expect_no_warning(shown <- mask_connection_string(given))
  expect_equal(shown, c("host=h password=*** dbname=d", "postgresql://u:***@h/d"))

  marked <- given[1]
  Encoding(marked) <- "bytes"
  expect_equal(mask_connection_string(marked), "host=h password=*** dbname=d")

  latin1 <- iconv("host=h password=caf\u00e9 dbname=d", "UTF-8", "latin1")
  expect_equal(mask_connection_string(latin1), "host=h password=*** dbname=d")

  expect_no_warning(
    in_text <- mask_in_text("at \"host=h password=sek?rit\": refused", given[1])
  )
  expect_equal(in_text, "at \"host=h password=*** refused")
  expect_no_warning(mask_passwords_in_text("near password=sek\xffrit and on"))
})

test_that("a connection string that is not valid text is refused without being shown", {
  lake_dir <- tempfile("invalid_text_")
  # Before the check, is_remote_path() warned here with the string quoted
  expect_no_warning(
    e <- tryCatch(
      attach_ducklake(
        "lk",
        lake_path = lake_dir,
        backend = "postgres",
        catalog_connection_string = "host=h user=u password=sek\xffrit"
      ),
      error = function(e) e
    )
  )

  msg <- conditionMessage(e)
  expect_match(msg, "not valid text", fixed = TRUE)
  expect_no_match(msg, "sek", fixed = TRUE)
  expect_false(dir.exists(lake_dir))

  # A string in another encoding that R knows about is valid text
  latin1 <- iconv("caf\u00e9.ducklake", "UTF-8", "latin1")
  expect_true(all(validUTF8(enc2utf8(latin1))))
})

test_that("text the regex engine gives up on is hidden whole", {
  # Past PCRE's match limit gsub() warns and returns its input unmasked
  gave_up <- function(x) {
    warning("PCRE error\n\t'match limit exceeded'")
    x
  }
  expect_equal(mask_or_hide(c("password=sekrit", "host=h"), gave_up), c("***", "***"))
  expect_equal(mask_or_hide("host=h", toupper), "HOST=H")
})

test_that("a long run of word characters does not slow the search down", {
  # Timing: without the lookbehind in front of the key these took seconds
  skip_on_cran()
  long <- c(
    paste0(strrep("pass", 2000), " x=1"),
    paste0(strrep("a", 8000), " x=1"),
    paste0(strrep("token", 1600), "!="),
    # and without "?" shut out of a query key, so did these
    paste0(strrep("?", 8000), "&x=1"),
    paste0(strrep("?pass", 1600), "&=")
  )
  elapsed <- system.time({
    mask_connection_string(long)
    mask_passwords_in_text(long)
  })[["elapsed"]]
  expect_lt(elapsed, 1)
})

test_that("masking a masked string changes nothing", {
  masked <- mask_connection_string(c(
    "host=h user=u password='sek rit' dbname=d",
    "postgresql://u:sekrit@h/d?sslpassword=sekrit&connect_timeout=3"
  ))
  expect_equal(mask_connection_string(masked), masked)
})

test_that("a message that quotes the string keeps the text around it", {
  dsn <- "host=db.example.org user=analyst password=sekrit"
  shown <- "host=db.example.org user=analyst password=***"

  # The string ends at its password, right before the quote DuckLake closes
  # it with: a pattern over the whole message would take `"Unable` as part
  # of the value
  expect_equal(mask_in_text(refused_connection(dsn), dsn), refused_connection(shown))

  uri <- "postgresql://analyst:sekrit@db.example.org/lakes?sslpassword=sekrit"
  missing_lake <- paste0(
    "Existing DuckLake at metadata catalog \"postgres:%s\" does not exist - ",
    "and creating a new DuckLake is explicitly disabled"
  )
  expect_equal(
    mask_in_text(sprintf(missing_lake, uri), uri),
    sprintf(missing_lake, "postgresql://analyst:***@db.example.org/lakes?sslpassword=***")
  )

  mysql <- "host=h user=u password=\"sek rit\" db=d"
  expect_equal(
    mask_in_text(sprintf("Failed to connect to MySQL database with parameters \"%s\": refused", mysql), mysql),
    "Failed to connect to MySQL database with parameters \"host=h user=u password=*** db=d\": refused"
  )

  # The string at the very end of the text, and text without it
  expect_equal(mask_in_text(paste("could not use", dsn), dsn), paste("could not use", shown))
  expect_equal(mask_in_text("Connection refused", dsn), "Connection refused")

  # A string libpq cannot parse is masked as a whole where it is quoted
  unparsed <- "postgresql://analyst:two words@db.example.org/lakes"
  expect_equal(
    mask_in_text(refused_connection(unparsed), unparsed),
    refused_connection("postgresql://analyst:***@db.example.org/lakes")
  )
})

test_that("a password outside an exact copy of the string is masked by pattern", {
  dsn <- "host=db.example.org port=5432 user=analyst password=sekrit dbname=lakes"

  # A parser error quotes a stretch of the statement, not the whole string
  excerpt <- "LINE 1: ... user=analyst password=sekrit dbname=lakes' AS left (DATA_PATH '/lakes/tri..."
  expect_equal(
    mask_in_text(excerpt, dsn),
    "LINE 1: ... user=analyst password=*** dbname=lakes' AS left (DATA_PATH '/lakes/tri..."
  )

  # The words of the message after a password stay, where a whole string
  # would take them for part of it
  last <- "LINE 1: ... user=analyst password=sekrit' AS left (DATA_PATH '/lakes/tri..."
  expect_equal(
    mask_in_text(last, dsn),
    "LINE 1: ... user=analyst password=*** AS left (DATA_PATH '/lakes/tri..."
  )

  # No string to look for: an attach that takes everything from a secret
  expect_equal(
    mask_in_text("at \"host=h password=sekrit dbname=d\": refused", ""),
    "at \"host=h password=*** dbname=d\": refused"
  )
  expect_equal(mask_in_text(character(), dsn), character())
  expect_equal(mask_in_text(c("password=sekrit", NA), dsn), c("password=***", NA))
})

test_that("in free text a value ends at the next space", {
  # Where a whole string takes the words after a password for part of it,
  # the words of a message are left alone
  text <- "option password=sekrit was not accepted"
  expect_equal(mask_passwords_in_text(text), "option password=*** was not accepted")
  expect_equal(mask_connection_string(text), "option password=***")

  cases <- c(
    "at 'postgresql://u:sekrit@h/d' and on" = "at 'postgresql://u:***@h/d' and on",
    "near d?connect_timeout=3&password=sek#rit and on" =
      "near d?connect_timeout=3&password=*** and on",
    # A parameter after the masked one is not taken for part of its value
    "near d?sslpassword=sekrit&connect_timeout=3 and on" =
      "near d?sslpassword=***&connect_timeout=3 and on",
    "near password=sek\\ rit and on" = "near password=*** and on",
    "near d?password =sekrit and on" = "near d?password =*** and on",
    "to https://f.example.org/l?X-Amz-Security-Token=sekrit&X-Amz-Expires=60 and on" =
      "to https://f.example.org/l?X-Amz-Security-Token=***&X-Amz-Expires=60 and on",
    "at postgresql://u:Tr0ub4dor&secret=3@h/d and on" = "at postgresql://u:***@h/d and on",
    "at postgresql://u:sek@rit@h/d and on" = "at postgresql://u:***@h/d and on",
    "option ssl-password=sekrit was not accepted" = "option ssl-password=*** was not accepted",
    "near oauth_client_secret=sekrit and on" = "near oauth_client_secret=*** and on",
    "near motherduck_token=sekrit and on" = "near motherduck_token=*** and on",
    # The stems that only free text goes by
    "near scram_client_key=c2Vrcml0 and on" = "near scram_client_key=*** and on",
    "to https://a.example.org/c/l?sv=2022&sig=sekrit and on" =
      "to https://a.example.org/c/l?sv=2022&sig=*** and on",
    "near d?p%61ssword=sekrit and on" = "near d?p%61ssword=*** and on",
    # The query is masked first here too
    "at postgresql://u:sekrit@h?password=sek@rit and on" =
      "at postgresql://u:***@h?password=*** and on",
    "to 'http://127.0.0.1:1/quack' for user@example.org" =
      "to 'http://127.0.0.1:1/quack' for user@example.org",
    "password authentication failed for user \"analyst\"" =
      "password authentication failed for user \"analyst\""
  )
  for (given in names(cases)) {
    expect_equal(mask_passwords_in_text(given), cases[[given]])
  }
})

test_that("the registry keeps a server's connection string with its password masked", {
  on.exit(unregister_lake("masked_lake"), add = TRUE)
  stored <- function() get_ducklake_env()$lakes$masked_lake$catalog_connection_string

  register_lake("masked_lake", "postgres", "host=h user=u password=sekrit dbname=d")
  expect_equal(stored(), "host=h user=u password=*** dbname=d")

  register_lake("masked_lake", "postgres", "postgresql://u:sekrit@h/d")
  expect_equal(stored(), "postgresql://u:***@h/d")

  register_lake("masked_lake", "mysql", "host=h user=u passwd=sekrit db=d")
  expect_equal(stored(), "host=h user=u passwd=*** db=d")

  register_lake("masked_lake", "quack", "quack:catalog.example.org:9494")
  expect_equal(stored(), "quack:catalog.example.org:9494")

  # A catalog file read from a URL is not a local path
  register_lake("masked_lake", "duckdb", "https://u:sekrit@files.example.org/lake.ducklake")
  expect_equal(stored(), "https://u:***@files.example.org/lake.ducklake")
})

test_that("a string with a server's prefix is not a local catalog, whatever the backend", {
  # DuckLake reads the catalog type from the prefix: the default backend
  # with "postgres:..." connects to that server
  dsn <- "postgres:host=h user=u password=sekrit dbname=d"
  expect_false(is_local_catalog("duckdb", dsn))
  expect_false(is_local_catalog("duckdb", "mysql:host=h user=u password=sekrit"))
  expect_false(is_local_catalog("duckdb", "md:lake?motherduck_token=sekrit"))
  expect_true(is_local_catalog("duckdb", NULL))
  expect_true(is_local_catalog("duckdb", "/lakes/trial.ducklake"))
  expect_true(is_local_catalog("duckdb", "C:/lakes/trial.ducklake"))
  expect_true(is_local_catalog("sqlite", "catalog.sqlite"))
  expect_false(is_local_catalog("postgres", "host=h"))

  on.exit(unregister_lake("prefixed_lake"), add = TRUE)
  register_lake("prefixed_lake", "duckdb", dsn)
  expect_equal(
    get_ducklake_env()$lakes$prefixed_lake$catalog_connection_string,
    "postgres:host=h user=u password=*** dbname=d"
  )

  e <- failed_attach(refused_connection("host=h user=u password=sekrit dbname=d"), catalog_connection_string = dsn)
  msg <- conditionMessage(e)
  expect_match(msg, "password=*** dbname=d", fixed = TRUE)
  expect_no_match(msg, "sekrit", fixed = TRUE)
})

test_that("the registry keeps the path of a local catalog file as it was given", {
  on.exit(unregister_lake("local_lake"), add = TRUE)
  stored <- function() get_ducklake_env()$lakes$local_lake$catalog_connection_string

  # backup_ducklake() copies the catalog from this path
  register_lake("local_lake", "duckdb", "/lakes/password=1/trial.ducklake")
  expect_equal(stored(), "/lakes/password=1/trial.ducklake")

  register_lake("local_lake", "sqlite", "/lakes/token=x/catalog.sqlite")
  expect_equal(stored(), "/lakes/token=x/catalog.sqlite")

  register_lake("local_lake", "duckdb")
  expect_null(stored())
})

test_that("get_ducklake_info() shows a connection string with its password masked", {
  lake <- create_temp_ducklake()
  on.exit(cleanup_temp_ducklake(lake), add = TRUE)

  # No server here: a lake on a local catalog, registered as a PostgreSQL one
  register_lake(
    lake$ducklake_name, "postgres",
    "host=db.example.org user=analyst password=sekrit dbname=lakes"
  )
  expect_equal(
    get_ducklake_info(lake$ducklake_name)$catalog,
    "host=db.example.org user=analyst password=*** dbname=lakes"
  )
})

test_that("the refusal of a writable remote catalog masks a password in its URL", {
  e <- tryCatch(
    attach_ducklake(
      "lk",
      lake_path = "s3://bucket/data",
      catalog_connection_string = "https://u:sekrit@files.example.org/lk.ducklake"
    ),
    error = function(e) e
  )

  msg <- conditionMessage(e)
  expect_match(msg, "cannot write its catalog file", fixed = TRUE)
  expect_match(msg, "https://u:***@files.example.org/lk.ducklake", fixed = TRUE)
  expect_no_match(msg, "sekrit", fixed = TRUE)
})

test_that("attach_ducklake() masks the connection string in the error from the ATTACH", {
  skip_if_not_installed("duckdb")
  dsn <- "host=db.example.org user=analyst password=sekrit"

  e <- failed_attach(
    refused_connection(dsn),
    backend = "postgres", catalog_connection_string = dsn
  )

  expect_s3_class(e, "error")
  msg <- conditionMessage(e)
  expect_match(
    msg,
    refused_connection("host=db.example.org user=analyst password=***"),
    fixed = TRUE
  )
  expect_no_match(msg, "sekrit", fixed = TRUE)
  expect_null(get_ducklake_env()$lakes$lk)
})

test_that("the masked error is duckdb's own, with no other copy of the password", {
  skip_if_not_installed("duckdb")
  # Depends on how duckdb and rlang build the condition
  skip_on_cran()
  dsn <- "postgresql://analyst:sekrit@db.example.org/lakes"
  # The binary form: serialize(ascii = TRUE) writes a space as \040, which
  # would hide a password with a space in it from the search
  copies <- function(x) {
    length(grepRaw("sekrit", serialize(x, NULL), fixed = TRUE, all = TRUE))
  }

  # As duckdb raises it, the error has the text in its backtrace as well,
  # where rlang keeps the error it wrapped
  conn <- get_ducklake_connection()
  unmasked <- tryCatch(
    DBI::dbExecute(conn, sprintf("SELECT error(%s)", quote_sql(refused_connection(dsn)))),
    error = function(e) e
  )
  expect_gt(copies(unmasked$trace), 0)

  e <- failed_attach(
    refused_connection(dsn),
    backend = "postgres", catalog_connection_string = dsn
  )
  expect_s3_class(e, "duckdb_error")
  expect_equal(e$error_type, unmasked$error_type)
  expect_equal(
    e$raw_message,
    refused_connection("postgresql://analyst:***@db.example.org/lakes")
  )
  expect_null(e$trace)
  expect_equal(copies(e), 0)

  # The attach of a local catalog is not wrapped, so the backtrace stays
  local_catalog <- failed_attach(refused_connection(dsn))
  expect_false(is.null(local_catalog$trace))
})

test_that("the warning from a failed creation label masks the connection string", {
  skip_if_not_installed("duckdb")
  dsn <- "host=db.example.org user=analyst password=sekrit"
  text <- sprintf("Unable to connect to Postgres at \"%s\": FATAL:  sorry, too many clients already", dsn)
  conn <- get_ducklake_connection()
  local_mocked_bindings(
    update_snapshot_metadata = function(...) {
      DBI::dbExecute(conn, sprintf("SELECT error(%s)", quote_sql(text)))
    }
  )
  warned <- function(...) {
    tryCatch(
      label_creation_snapshot("lk", "Data Engineer", "Create lake", conn, ...),
      warning = function(w) conditionMessage(w)
    )
  }

  masked <- warned(mask = dsn)
  expect_match(masked, "Could not label", fixed = TRUE)
  expect_match(masked, "at \"host=db.example.org user=analyst password=***\": FATAL", fixed = TRUE)
  expect_no_match(masked, "sekrit", fixed = TRUE)

  # A local catalog passes no string, and its message is left alone
  as_given <- warned()
  expect_match(as_given, "password=sekrit", fixed = TRUE)
})

test_that("attach_ducklake() hands a server's connection string to the creation label", {
  skip_if_not_installed("duckdb")
  dsn <- "host=db.example.org user=analyst password=sekrit"
  lake_dir <- tempfile("label_mask_")
  on.exit({
    unregister_lake("lk")
    unlink(lake_dir, recursive = TRUE)
  }, add = TRUE)
  handed <- list()
  local_mocked_bindings(
    ensure_extensions = function(...) invisible(NULL),
    db_execute = function(sql, ...) invisible(0),
    check_catalog_format = function(...) invisible("1.1"),
    label_creation_snapshot = function(..., mask = NULL) {
      handed <<- list(mask = mask)
      invisible(TRUE)
    }
  )

  attach_ducklake("lk", lake_path = lake_dir, backend = "postgres", catalog_connection_string = dsn)
  expect_equal(handed$mask, dsn)
  expect_equal(
    get_ducklake_env()$lakes$lk$catalog_connection_string,
    "host=db.example.org user=analyst password=***"
  )

  # The path of a local catalog file is not masked anywhere
  attach_ducklake("lk", lake_path = lake_dir)
  expect_null(handed$mask)
})

test_that("an encryption key or a token that is not valid text is refused without being shown", {
  lake_dir <- tempfile("invalid_key_")
  refused <- function(...) {
    tryCatch(attach_ducklake("lk", lake_path = lake_dir, ...), error = function(e) conditionMessage(e))
  }

  # Before the check, quote_sql() warned here with the key quoted
  expect_no_warning(msg <- refused(meta_encryption_key = "sek\xffrit-key"))
  expect_match(msg, "meta_encryption_key", fixed = TRUE)
  expect_match(msg, "not valid text", fixed = TRUE)
  expect_no_match(msg, "sek", fixed = TRUE)

  expect_no_warning(
    msg <- refused(
      backend = "quack", catalog_connection_string = "quack:localhost:1",
      quack_token = "sek\xffrit"
    )
  )
  expect_match(msg, "quack_token", fixed = TRUE)
  expect_no_match(msg, "sek", fixed = TRUE)
  expect_false(dir.exists(lake_dir))
})

test_that("text at any depth of the error is masked", {
  dsn <- "host=h user=u password=sekrit"
  cnd <- structure(
    class = c("duckdb_error", "error", "condition"),
    list(
      message = "refused",
      extra_info = list(path = dsn, more = list(c(statement = paste("ATTACH", dsn)), 7L)),
      dsn,
      call = NULL
    )
  )

  masked <- mask_attach_error(cnd, dsn)

  expect_s3_class(masked, "duckdb_error")
  expect_equal(masked$extra_info$path, "host=h user=u password=***")
  expect_equal(
    masked$extra_info$more,
    list(c(statement = "ATTACH host=h user=u password=***"), 7L)
  )
  expect_equal(masked[[3]], "host=h user=u password=***")
  expect_length(grepRaw("sekrit", serialize(masked, NULL), fixed = TRUE, all = TRUE), 0)

  # A call cannot be masked in place: one that holds the statement goes,
  # and one that holds names only, as duckdb's does, stays
  cnd$call <- quote(dbExecute(conn, "ATTACH 'ducklake:postgres:host=h user=u password=sekrit' AS lk"))
  expect_null(mask_attach_error(cnd, dsn)$call)
  cnd$call <- quote(duckdb_result(connection = conn, stmt_lst = stmt_lst, arrow = arrow))
  expect_equal(mask_attach_error(cnd, dsn)$call, cnd$call)
})

test_that("a parent error is masked with the error that carries it", {
  dsn <- "host=h user=u password=sekrit"
  inner <- simpleError(sprintf("Unable to connect to Postgres at \"%s\"", dsn))
  outer <- structure(
    class = c("duckdb_error", "error", "condition"),
    list(
      message = sprintf("at path + \"postgres:%s\"", dsn),
      extra_info = c(path = dsn, position = "7"),
      trace = list(inner),
      parent = inner,
      call = NULL
    )
  )

  masked <- mask_attach_error(outer, dsn)

  expect_s3_class(masked, "duckdb_error")
  expect_equal(conditionMessage(masked), "at path + \"postgres:host=h user=u password=***\"")
  expect_equal(masked$extra_info, c(path = "host=h user=u password=***", position = "7"))
  expect_equal(
    conditionMessage(masked$parent),
    "Unable to connect to Postgres at \"host=h user=u password=***\""
  )
  expect_null(masked$trace)
})

test_that("an error from the ATTACH of a local catalog is raised as DuckDB gave it", {
  skip_if_not_installed("duckdb")
  text <- "Cannot open file \"/lakes/password=1/lk.ducklake\""

  e <- failed_attach(text)

  expect_s3_class(e, "error")
  msg <- conditionMessage(e)
  expect_match(msg, text, fixed = TRUE)
})

test_that("build_attach_sql() escapes single quotes in the connection string and the data path", {
  expect_equal(
    build_attach_sql(
      "lk", "/lakes/o'brien", "postgres",
      "host=h user=u password='two words' dbname=d",
      read_only = FALSE
    ),
    "ATTACH 'ducklake:postgres:host=h user=u password=''two words'' dbname=d' AS lk (DATA_PATH '/lakes/o''brien');"
  )
  expect_equal(
    build_attach_sql("lk", "/lakes/o'brien", "duckdb", NULL, read_only = FALSE),
    "ATTACH 'ducklake:/lakes/o''brien/lk.ducklake' AS lk (DATA_PATH '/lakes/o''brien');"
  )
  expect_equal(
    build_attach_sql("lk", "/lakes/data", "sqlite", "/lakes/it's.sqlite", read_only = FALSE),
    "ATTACH 'ducklake:sqlite:/lakes/it''s.sqlite' AS lk (DATA_PATH '/lakes/data');"
  )
})

test_that("a lake name that is a reserved word is quoted in the ATTACH", {
  skip_if_not_installed("duckdb")
  # Written bare, the name is a parser error, and DuckDB's parser error
  # quotes the statement: the excerpt showed a quoted password in full
  expect_equal(
    build_attach_sql("primary", "/lakes/x", "duckdb", NULL, read_only = FALSE, alias = "\"primary\""),
    "ATTACH 'ducklake:/lakes/x/primary.ducklake' AS \"primary\" (DATA_PATH '/lakes/x');"
  )

  lake_dir <- tempfile("reserved_name_")
  on.exit({
    unregister_lake("primary")
    unregister_lake("trial")
    unlink(lake_dir, recursive = TRUE)
  }, add = TRUE)
  statements <- character()
  local_mocked_bindings(
    ensure_extensions = function(...) invisible(NULL),
    db_execute = function(sql, ...) {
      statements <<- c(statements, sql)
      invisible(0)
    },
    check_catalog_format = function(...) invisible("1.1"),
    label_creation_snapshot = function(...) invisible(TRUE)
  )
  attach_for <- function(name) {
    statements <<- character()
    attach_ducklake(
      name,
      lake_path = lake_dir, backend = "postgres",
      catalog_connection_string = "host=h user=u password='two words' dbname=d",
      ducklake_version = "1.1"
    )
    grep("^ATTACH", statements, value = TRUE)
  }

  expect_equal(
    attach_for("primary"),
    sprintf(
      "ATTACH 'ducklake:postgres:host=h user=u password=''two words'' dbname=d' AS \"primary\" (DATA_PATH '%s', DUCKLAKE_VERSION '1.1');",
      normalize_lake_path(lake_dir)
    )
  )
  # Any other name is written as it was
  expect_match(attach_for("trial"), "' AS trial (DATA_PATH", fixed = TRUE)
})

test_that("a lake named with a reserved word attaches and round-trips", {
  skip_if_no_ducklake()
  skip_if_not_installed("dplyr")
  lake_dir <- tempfile("reserved_lake_")
  on.exit({
    detach_ducklake("primary")
    unlink(lake_dir, recursive = TRUE)
  }, add = TRUE)

  attach_ducklake("primary", lake_path = lake_dir)
  create_table(mtcars, "cars")
  expect_equal(get_ducklake_info()$ducklake_name, "primary")
  expect_equal(nrow(dplyr::collect(get_ducklake_table("cars"))), nrow(mtcars))

  detach_ducklake("primary")
  attach_ducklake("primary", lake_path = lake_dir, create = FALSE)
  expect_equal(nrow(dplyr::collect(get_ducklake_table("cars"))), nrow(mtcars))
})

test_that("a lake under a path that holds a single quote attaches and round-trips", {
  skip_if_no_ducklake()
  skip_if_not_installed("dplyr")
  root <- tempfile("quoted_path_")
  lake_dir <- file.path(root, "o'brien")
  on.exit({
    detach_ducklake("quoted_lake")
    unlink(root, recursive = TRUE)
  }, add = TRUE)

  # Past the inlining limit, so a Parquet file is written under the path
  attach_ducklake("quoted_lake", lake_path = lake_dir, data_inlining_row_limit = 0)
  create_table(mtcars, "cars")
  expect_length(list.files(lake_dir, pattern = "\\.parquet$", recursive = TRUE), 1)

  detach_ducklake("quoted_lake")
  attach_ducklake("quoted_lake", lake_path = lake_dir, create = FALSE)
  expect_equal(nrow(dplyr::collect(get_ducklake_table("cars"))), nrow(mtcars))
})
