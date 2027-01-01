### Changed

- A panic of a function of the job is an error of that function now. The other parts are finished, the start is noted as failed with
  the text of the panic, and the next start goes on at once. After that the panic goes on, so the program ends as before. In 0.1.0 the
  start looked as if its process had been killed: the next ones waited for the lease, longer each time, and after five of them the part
  was given up.
- An error or a `mask` whose own code panics does not end anything any more. The text says that it cannot be shown.
