### Added

- More formats beside `csv`: `fixed_width`, `json_lines`, `json_array` and `lines`. Each notices that a file is another
  one than before, refuses a pipe, sets a bad record aside with its place in the file, and goes on in the middle of a
  large file without reading what comes before that. A JSON array can be larger than the memory. Only `fixed_width`
  needs the feature `csv`.
- `files(paths, |path| csv::<Order>(path))` reads several files one after the other, and goes on in the one where it
  was.
- `.unpack(|file| Ok(MultiGzDecoder::new(file)))` reads a compressed file of any format, with a crate of your choice. If
  that stops before the end of the file, the step ends with an error instead of losing the rest.
- `.pieces(8)` and `.piece(&piece)` let the parts of a step read one large file at the same time. The order of the rows
  only holds inside of a piece.
- `csv` says in the log which columns of the file the type has no field for, and which fields have no column. With
  `.exact_columns()` a column without a field is an error before a row is read.
- `csv_line(&record)` and `json_line(&record)` make the bytes of a record with its line end. `csv` and `json_lines` read
  back the same values.

### Changed

- The error of a field in a file of `csv` begins with the name of its column, and says at which byte its row begins.
- A file that is written anew while a step reads it is noticed before more of it is used, and not only at its end.
