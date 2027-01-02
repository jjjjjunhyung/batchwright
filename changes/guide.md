### Added

- [A guide](https://docs.rs/batchwright/latest/batchwright/guide/) in six chapters. It begins with an empty folder and a
  first job that is killed in the middle and goes on. Then it is about tables, about mails and other things that leave
  the database, about the choice of the settings, and about the nights in production. The last chapter shows a typical
  job of Spring Batch in Java and here.
- [A page for production](https://github.com/jjjjjunhyung/batchwright/blob/main/docs/production.md), for whoever looks
  after the jobs or their database: the rights of a role, PgBouncer and other proxies, TLS, connections, alarms,
  backups, a failover and wrong clocks. It says with which versions it was tried.
- The examples of the README, of the guide and of the functions are run on real databases by the tests, so they work.
