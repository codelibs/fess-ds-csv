CSV Data Store for Fess
[![Java CI with Maven](https://github.com/codelibs/fess-ds-csv/actions/workflows/maven.yml/badge.svg)](https://github.com/codelibs/fess-ds-csv/actions/workflows/maven.yml)
==========================

## Overview

CSV Data Store is an extension for Fess Data Store Crawling.

## Installation

Install it from the Fess admin UI, under System > Plugin, or place the jar
manually:

1. Download `fess-ds-csv-X.X.X.jar` from the
   [CodeLibs repository](https://maven.codelibs.org/release/org/codelibs/fess/fess-ds-csv/)
   (15.7.0 and earlier are on
   [Maven Central](https://repo1.maven.org/maven2/org/codelibs/fess/fess-ds-csv/)).
2. Copy it to `$FESS_HOME/app/WEB-INF/plugin` (`/usr/share/fess/app/WEB-INF/plugin`
   for a package install).
3. Restart Fess.

## Setting Example

With Fess 15.11 or later, the data store screen can insert an example into the
Parameters and Script fields.

For `CsvListDataStore`, what the Permissions field holds is added to the
permissions read from a listed file (`file:`, `smb:`, `ftp:`). Remove
`{role}guest` there if only the file's own permissions should apply. A listed
URL without such permissions, such as `http:` or `s3:`, has only what the field
holds.

## Documents of CsvListDataStore

`delete_processed_file` also decides how long the documents are kept.

`delete_processed_file=true` (default): the CSV files are event files, and each
event is read only once.

- The documents have no expiration date, so "Delete old documents" does not
  remove them. A `delete` row removes a document. To remove all documents of a
  configuration, delete them in the administration screen.
- Fess does not remove the documents of older runs: `delete_old_docs` is always
  `false`, and `delete_old_docs=true` is ignored with a warning.
- With `time_to_live` in the data store configuration, the documents expire as
  configured. An `expires` value set by the script is kept too.

`delete_processed_file=false`: the CSV files list all the files, and every crawl
reads them again. Expiration dates and `delete_old_docs` work as with other data
stores, so a row has to stay in the files for its document to stay.

See [UPGRADING.md](UPGRADING.md) when you upgrade from 15.10 or earlier.
