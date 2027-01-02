### Added

- `.write_to(OutFile::new("out/orders.csv"))`: a step that writes a file, and goes on with it after a crash. Every item
  is in there once. The file gets its name when it is whole, and one that had the name before stays until then. In a
  container the disk needs a volume.
- `.header(..)`, `.between(..)` and `.footer(|counts| ..)` of `OutFile` make a CSV file with the names of its columns, a
  JSON array, or a last line with the number of rows. `.pack(|bytes| ..)` compresses the file while it is written, with
  a crate of your choice.
