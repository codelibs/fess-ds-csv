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

For `CsvListDataStore`, inserting it also empties the Permissions field, because
what that field holds is added to the permissions read from a file (`file:`,
`smb:`, `ftp:`). A listed URL without such permissions, such as `http:` or
`s3:`, then has none: enter the Permissions yourself, or searches do not find
its documents.
