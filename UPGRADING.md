# Upgrading

## 15.11 (from 15.10 or earlier)

### CsvListDataStore with `delete_processed_file=true` (the default)

The documents no longer get an expiration date, and Fess no longer removes the
documents of older runs (`delete_old_docs` is always `false`). See
[Documents of CsvListDataStore](README.md#documents-of-csvlistdatastore).

- Documents indexed before the upgrade still have an expiration date. Fess
  removes them when it passes, unless their `create` or `modify` rows are sent
  again before that. Send the rows again for the documents you want to keep,
  including the ones which have already been removed.
- If you relied on the expiration to remove documents for which no `delete` row
  is sent, set `time_to_live` (in minutes) in the parameters.
- If each list file is a full listing and you relied on `delete_old_docs` to
  remove the documents which are no longer listed, set
  `delete_processed_file=false` and replace the file instead of adding a new one.

A configuration with `delete_processed_file=false` needs no change.
