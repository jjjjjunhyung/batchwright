### Added

- `.write_to(OutFile::new("out/orders.csv"))`: a step that writes a file, and goes on with it after a crash. Every item is in there once. The
  file gets its name when it is whole, so nobody sees the half of it, and one that had the name before stays until then. An input without
  items makes a file as well. Before, a file had to be written by hand in `.send`, where the rows of the last chunk are in there twice after a
  crash, or in `.run`, which begins anew.
- `.header(..)`, `.between(..)` and `.footer(|counts| ..)` of `OutFile` make a CSV file with the names of its columns, a JSON array, or a last
  line with the number of rows. `.pack(|bytes| ..)` packs the file while it is written, with a crate of your choice such as `flate2` or `zstd`.
- Several processes can write the files of a step with parts, each on a disk that all of them share. In a container the disk needs a volume: if
  the half written file is gone, every start says so until the run is given up.
- A process with 0.1.0 leaves a part alone that writes a file.
