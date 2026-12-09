# SQLite support

dmut applies mutations to SQLite databases as it does to Postgres. The main use is a Go program that embeds its mutations and upgrades its own database at startup; the command line works too. The planner and the mutation format are the same for both databases.

Words are those of `CONTEXT.md`. "Emulated alter" is the only new one: an `ALTER TABLE` that SQLite lacks and that dmut performs by copying the table.

## Dialect

A run has one dialect, Postgres or SQLite. YAML files never name it. It is found from the database argument, in this order:

1. `postgres://` or `postgresql://`: Postgres.
2. `sqlite:<path>` (and `:memory:`): SQLite.
3. A `name=value` connection string, such as `host=x dbname=app.db`, that is not an existing file: Postgres.
4. An existing file that starts with the 16 bytes `SQLite format 3\0`: SQLite.
5. A path ending in `.db`, `.db3`, `.sqlite`, `.sqlite3`, `.s3db` or `.sl3`, in any case: SQLite.
6. Anything else: Postgres, as today.

The dialect is known before the SQL is interpreted: statement splitting, inferred downs, the list of what a default mutation may hold, doc comments. `collect` and `explode` read files with no dialect: they write statements as written, doc comments included, and report no SQL error. `collect -r` from a database accepts SQLite databases.

## Packages

- `mutations/model` takes a dialect when it loads. Its existing functions keep their signatures and mean Postgres.
- A new package that does not import pgx holds what both databases share: planning a run, executing it, the test phase, records, logging, collect. It talks to the database through an interface.
- `mutations` stays the Postgres entry point. **Its exported v3 API does not break**: what moved stays available through aliases and thin functions.
- `mutations/sqlite` is the SQLite entry point. It must not import pgx, directly or not; a test checks that with `go list -deps`.

The digests recorded in existing Postgres databases must not change: upgrading dmut must not make a mutation look edited.

### `mutations/sqlite`

It offers a run on a path, opened with `modernc.org/sqlite`, or on a `*sql.Conn` of the caller, from any SQLite driver. Mutations come from paths or from an `fs.FS`, so that a program can use `go:embed`.

A caller's connection is refused if it is in a transaction. dmut does not close it, does not change its busy timeout, and puts its `foreign_keys` setting back at the end, on success and on failure, even if the context was cancelled.

The shared options gain `SkipTests`, off by default, which skips the test phase. It is for SQLite: a Postgres run that sets it fails. There is no such flag on the command line.

## A run

1. On a path, dmut sets a busy timeout of 5 seconds. A missing file is created, with a log line; a dry run of a missing file happens in memory and creates nothing; `down` of a missing file is an error.
2. `pragma foreign_keys=off`. It has no effect inside a transaction, so it comes first. With it on, `drop table` deletes the rows first, which fires `on delete cascade` and `set null` in child tables and silently destroys data.
3. `begin immediate`, so that two runs cannot plan from the same state. A locked database is reported as such.
4. Baseline of the verification below; what is already broken is logged as a warning.
5. The run, as on Postgres: one transaction, savepoints for the mode `force` and for the test phase.
6. Commit or rollback, then the `foreign_keys` setting is put back.

### Verification

SQLite lets a table be dropped under its views, triggers and child tables. Postgres would refuse, and dmut relies on that refusal: it is what makes `force` fall back and what makes the test phase useful. So after **every** execution of a plan (a real run, each attempt of `force`, each step of the test phase before its rollback), dmut verifies:

- **Foreign keys**: `pragma foreign_key_check`. A violation is identified by child table, rowid, parent table and child columns (by count when there is no rowid), not by the position of the constraint, which an emulated alter can change. A failure of the pragma itself, such as a foreign key mismatch, is a problem too.
- **Views**: `explain select * from <view>`.
- **Triggers**: for each table or view that has triggers, `explain` of an insert, an update of every writable column (for `update of` triggers) and a delete, according to the events its triggers are for. `explain` compiles the triggers and runs nothing.

A problem that is in the baseline is ignored. A new one is an error that names the object, and fails that execution exactly as an SQL error would.

A view or trigger may use an SQL function that only the program defines. The command line then reports it as broken; such a program must pass its own connection. The docs say so.

## Records

Tables `__dmut_mutations`, `__dmut_statements` and `__dmut_deps`, created by a SQLite version of dmut's own definition, in the namespace `__dmut__`. Lists and maps are JSON text; the difference between no list and an empty list is kept. Foreign key checking is off, so dmut deletes the statements and deps of a mutation itself and never relies on a cascade.

## Statements

- `settings:` is a load error. SQLite has no `current_setting`, and a function registered by dmut would not exist in the program that uses the database.
- Doc comments are ordinary comments. `COMMENT ON` is a load error.
- `check:` returns one row of one column, the integer 0 or 1. Anything else, null included, is an error.
- `data:` uses `$1`, `$2`, ... as on Postgres. SQLite would number those by order of appearance, so dmut turns `$n` into `?n` with the lexer, never inside a string or a comment. Rows are bound as text, and null as null. SQLite converts them with the affinity of the column, so they stay text in a column with no type or of type `blob`.
- Transaction control stays refused. The `begin ... end` body of a trigger is not transaction control and does not split the statement; `case ... end` inside it does not close it. This holds for hand-written `up` and `down` too.

### Grammar

The combinators, the lexer and every rule that is the same are shared with Postgres. SQLite adds or changes:

- identifiers between backticks and `x'00'` blob literals
- `create [temp] trigger [if not exists] name [before|after|instead of] event on t`, whose down is `drop trigger name`, without `on t`
- `create virtual table`, whose down is `drop table`
- tables (`strict`, `without rowid`), views and indexes
- `alter table`: the downs that Postgres has, for what SQLite supports or dmut emulates

Objects that SQLite lacks (functions, roles, grants, ...) have no inferred down.

### Default mutations

A default mutation may hold `create` and `drop` of views and triggers, and statements that read or write rows (`insert`, `replace`, `update`, `delete`, `select`, `with`). Everything else is structural: tables, virtual tables, indexes, every `alter table`.

## Emulated alters

Changing a `create table` still drops the table, as on Postgres. Separately, dmut accepts the Postgres `ALTER TABLE` statements that SQLite lacks, in plain strings and in hand-written `up`, `down` and `seed`, alone or among several statements.

| `alter table t ...` | |
|---|---|
| rename table or column, plain `add column`, `drop column` | SQLite |
| `add constraint ... check`, `set not null`, `drop not null` | SQLite |
| `drop constraint` of anything but `unique` | SQLite |
| `add constraint ... foreign key` | emulated |
| `add constraint ... unique` | emulated |
| `drop constraint` of a `unique` | emulated |
| `alter column ... set default`, `drop default` | emulated |
| `alter column ... type ... [using ...]` | emulated |
| `add column` with a computed default | emulated |
| several comma-separated actions | one copy if any is emulated, otherwise one statement each |
| `add constraint ... primary key`, dropping a primary key or unique column | error |

Inferred downs are those of Postgres. A type change has none.

How, for a table `t`:

1. Read its `create table` text in `sqlite_schema` and edit it with the lexer, changing only what the action needs. An edit that cannot be made with certainty is an error, never a guess.
2. Read the SQL of its indexes and triggers, and its row in `sqlite_sequence`.
3. Copy its rows to a temp table, with an explicit list of the columns that are not generated, and with the rowid when the table has an implicit one. `rowid`, `_rowid_` and `oid` can each be hidden by a real column.
4. Drop `t`, create it from the new text, copy the rows back (`using` applies here), drop the temp table.
5. Recreate the indexes, put `sqlite_sequence` back with an `update` (an `insert` would make a second row), and recreate the triggers last so that the copy does not fire them.

`t` is never renamed: `alter table ... rename` fails while a view or trigger mentions a missing table, and it rewrites references in other objects. `writable_schema` is never used.

Virtual tables cannot be altered this way: error.

## Revisions, on both databases

A database at a higher revision than the files for that namespace is an error. Today dmut silently does nothing.

## Command line

`apply`, `down` and `collect -r` accept SQLite. `dmut test --sqlite <paths>` uses a temporary file that is deleted at the end, and needs no Docker. `legacy` stays Postgres only.

## Work

- [x] 1. Dialects in the model, shared package without pgx, neutral `collect` and `explode`, the revision error. No SQLite yet.
- [x] 2. SQLite: connection, records, grammar, run, verification, command line.
- [x] 3. Emulated alters.

Each step comes with tests and docs (`README.md`, `docs/content`, `CONTEXT.md`, `TODO.md`), and leaves `go vet ./...` and the whole test suite passing.
