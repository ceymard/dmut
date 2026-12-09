---
icon: material/database
---

# SQLite

Dmut applies mutations to SQLite databases as it does to Postgres. The main use is a Go program that carries its mutations inside its binary and upgrades its own database when it starts. The command line works too. The mutation format, the planner, the revisions and the test phase are the same for both databases; this page lists what is different.

The mutation files never say which database they are for. Dmut knows it from the database you give it, and reads the SQL of the files accordingly: how statements are cut, how the down of a plain string is worked out, and what a default mutation may hold.

## Which database an argument stands for

`apply`, `down` and `collect -r` look at their database argument in this order, and stop at the first rule that fits.

1. `postgres://` or `postgresql://` is Postgres.
2. `sqlite:<path>` and `:memory:` are SQLite.
3. A `name=value` connection string, such as `host=x dbname=app.db`, that is not the name of an existing file is Postgres. A path that looks like that, such as `data=2/app.db`, needs a `./` in front of it (`./data=2/app.db`) or `sqlite:`.
4. An existing file that starts with the 16 bytes `SQLite format 3` and a zero byte is SQLite.
5. A path ending in `.db`, `.db3`, `.sqlite`, `.sqlite3`, `.s3db` or `.sl3`, in any case, is SQLite.
6. Anything else is Postgres.

## On the command line

```sh
dmut apply app.db ./mutations
dmut apply -d app.db ./mutations          # dry run
dmut down app.db ""                       # take the default namespace down
dmut collect -r 2 next.yml app.db         # a revision shell, from what the file records
dmut test --sqlite ./mutations            # no Docker needed
```

- A file that does not exist is created, and dmut says so. A dry run of a file that does not exist happens in memory and creates nothing. `down` and `collect -r` of a file that does not exist are errors.
- `dmut test --sqlite` applies the mutations to a temporary file, runs the test phase, and deletes the file. The options `--test-image`, `--test-database`, `--test-username` and `--test-password` do not apply to it.
- `--set` is refused: SQLite has no settings.
- `legacy` is for Postgres only.
- Dmut waits 5 seconds for a lock held by another connection or process, and then says that the database is locked.
- A view or trigger that calls an SQL function that only your program defines is reported as broken by the command line, which does not have the function. See [Verification](#verification).

## From a Go program

Package `github.com/ceymard/dmut/v3/mutations/sqlite` does not depend on pgx. It opens databases with `modernc.org/sqlite`, which needs no C compiler.

```go
//go:embed mutations
var embedded embed.FS

func upgrade(ctx context.Context, db *sql.DB) error {
	mutations, err := fs.Sub(embedded, "mutations")
	if err != nil {
		return err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return sqlite.ApplyConnFS(ctx, conn, mutations, sqlite.Options{Commit: true})
}
```

A complete program is in [`examples/sqlite-app`](https://github.com/ceymard/dmut/tree/main/examples/sqlite-app).

A run is either on a path, which dmut opens itself, or on a `*sql.Conn` that you hold, from any SQLite driver.

```go
// On a path. dmut opens the file, waits for locks, and closes it.
func Apply(ctx context.Context, path string, mutations []string, opts Options) error
func ApplyFS(ctx context.Context, path string, fsys fs.FS, opts Options) error
func ApplyProjectPath(ctx context.Context, path string, project *model.Project, opts Options) error
func Down(ctx context.Context, path, namespace string, opts Options) error

// On a connection of yours.
func ApplyConn(ctx context.Context, conn *sql.Conn, mutations []string, opts Options) error
func ApplyConnFS(ctx context.Context, conn *sql.Conn, fsys fs.FS, opts Options) error
func ApplyProject(ctx context.Context, conn *sql.Conn, project *model.Project, opts Options) error
func DownConn(ctx context.Context, conn *sql.Conn, namespace string, opts Options) error

// Loading, for a program that wants to read the files before it applies them.
func LoadProject(paths ...string) (*model.Project, error)
func LoadProjectFS(fsyss ...fs.FS) (*model.Project, error)

func CollectRevisionFromDatabase(ctx context.Context, path string, revision int, opts Options) ([]*Shell, []string, error)
```

`mutations` are files and directories; `fsys` is any `fs.FS`, such as a `go:embed` directory, read from its root. `Options` is the same type as in package `mutations`: `Commit` keeps the changes (without it the run is rolled back), `Mode`, `Override`, `All`, `Logger`, and two that matter here.

- `SkipTests` skips the test phase. It is off by default. A program that applies its mutations at every start can turn it off, and run `dmut test --sqlite` where the mutations are written. A Postgres run that sets it fails.
- `BusyTimeout` is how long a run on a path waits for another connection's lock. Zero means 5 seconds.

On a path, a file that does not exist is created when `Commit` is set, and a run without `Commit` happens in memory and creates nothing. `:memory:` is an empty memory database.

### Your own connection

- The connection must not be in a transaction. If it is, dmut refuses, and does not touch your transaction.
- Dmut does not close it and does not change its busy timeout. `BusyTimeout` is ignored.
- Dmut turns `foreign_keys` off for the run and puts the value you had back at the end, on success, on failure and when the context is cancelled. It reads the setting back to be sure, because SQLite ignores `pragma foreign_keys` while a transaction is open.
- When the context is cancelled, the transaction is rolled back and the connection is usable afterwards.
- SQL functions your program registered on the connection are there for the views and triggers that dmut [verifies](#verification). This is the way to use dmut when your views or triggers call such functions.

## A run

1. On a path, dmut sets a busy timeout of 5 seconds.
2. `pragma foreign_keys=off`. With it on, dropping a table deletes its rows first, which fires `on delete cascade` and `set null` in the child tables and silently destroys data.
3. `begin immediate`, so that two runs cannot plan from the same state. A database locked by someone else is reported as locked.
4. The state of the database is looked at (see below). What is already broken is logged as a warning.
5. The run, as on Postgres: one transaction, with savepoints for the mode `force` and for the test phase.
6. Commit or rollback, then `foreign_keys` is put back.

## Verification

SQLite lets a table be dropped under its views, triggers and child tables. Postgres refuses, and dmut relies on that refusal: it is what makes the mode `force` fall back to reapplying, and what makes the test phase useful. So SQLite is checked by dmut itself, after **every** execution of a plan: the run, each attempt of the mode `force`, `down`, and each step of the test phase before its rollback.

- **Foreign keys**: `pragma foreign_key_check`. A violation is identified by the child table, the row, the parent table and the child columns, not by the position of the constraint in the table. Rows of a `without rowid` table have no number and are counted. If the pragma itself fails, because of a foreign key mismatch for instance, that is a problem.
- **Views**: `explain select * from <view>`.
- **Triggers**: for each table or view that has triggers, an `explain` of an insert, of an update of every writable column, and of a delete, according to the events its triggers are for. `explain` compiles the triggers and runs nothing.

What is broken before the run began is ignored. A new problem is an error that names the object, and it fails the execution as an SQL error would.

A view or trigger may use an SQL function that only your program defines. The command line does not have it and reports the view as broken. A program that has such functions must run dmut on its own connection (`ApplyConn` and the others), where the functions exist.

## What is different from Postgres

### Statements

- `settings:` is a load error: SQLite has no `current_setting`, and a function registered by dmut would not exist in the program that uses the database.
- Doc comments (`--?`) are ordinary comments, and `COMMENT ON` is a load error.
- `check:` returns one row of one column, the integer 0 or 1. Anything else, null included, is an error.
- `data:` uses `$1`, `$2`, and so on, as on Postgres: `values ($2, $1)` binds the second value of a row first. The values are bound as text, and null as null. SQLite converts text with the affinity of the column, so a value stays text in a column that has no type or has the type `blob`.
- Transaction control (`begin`, `commit`, `end`, `rollback`, `savepoint`, `release`) is refused, as on Postgres. The `begin ... end` body of a trigger is not transaction control and does not split the statement; neither does a `case ... end` inside it. This holds for hand-written `up` and `down` with several statements as well.
- Statements of a text run one at a time, so an error names the one that failed.

### Automatic downs

The downs that dmut works out for a plain string are those of Postgres, for what SQLite has.

| You write | The down |
|---|---|
| `create [temp] table`, `view`, `index` | `drop table`, `drop view`, `drop index` |
| `create [temp] trigger [if not exists] name ...` | `drop trigger name` |
| `create virtual table` | `drop table` |
| `alter table t add [column] c ...` | `alter table t drop column c` |
| `alter table t rename column a to b` | `alter table t rename column b to a` |
| `alter table t add constraint k check (...)`, `foreign key`, `unique` | `alter table t drop constraint k` |
| `alter table t alter column c set default ...` | `alter table t alter column c drop default` |
| several actions of the above | the reverse of each, in the reverse order |

Objects that SQLite does not have (functions, roles, grants, schemas, types, sequences) have no inferred down. Identifiers can sit between double quotes, backticks or square brackets.

### Default mutations

A default mutation may hold `create` and `drop` of views and triggers, and statements that read or write rows (`insert`, `replace`, `update`, `delete`, `select`, `with`). Everything else is structural: tables, virtual tables, indexes, every `alter table`.

### Records

Dmut keeps its state in the tables `__dmut_mutations`, `__dmut_statements` and `__dmut_deps` of the database, which the mutations of the namespace `__dmut__` create. Lists and maps are JSON text. Foreign keys are off during a run, so dmut deletes the statements and dependencies of a mutation itself and never relies on a cascade.

### Requirements

SQLite 3.35 or later, for `drop column`. The driver `modernc.org/sqlite` that dmut opens paths with bundles one.

### Emulated alters

SQLite lacks several `alter table` actions that Postgres has. Dmut accepts them in plain strings and in hand-written `up`, `down` and `seed`, alone or in a list of comma-separated actions, and does them by making the table again.

| `alter table t ...` | Done by |
|---|---|
| `rename`, `add column` with a constant default, `drop column` | SQLite |
| `add constraint ... check`, `set not null`, `drop not null` | SQLite |
| `drop constraint` of anything but a `unique` | SQLite |
| `add constraint ... foreign key` | a copy of the table |
| `add constraint ... unique` | a copy of the table |
| `drop constraint` of a `unique`, in the table or on a column | a copy of the table |
| `alter column ... set default`, `drop default` | a copy of the table |
| `alter column ... [set data] type ... [using ...]` | a copy of the table |
| `add column` with a computed default, a generated stored column or a `unique` | a copy of the table |
| `if exists` / `if not exists` on an action | a copy of the table |

A list of actions runs in the order written, which differs from Postgres, so a list in which two actions concern the same column or constraint (other than setting two different properties of a column) is refused: write separate statements. A list is done with one copy of the table for each run of emulated actions; the native actions run one at a time between them. `drop column if exists`, `add column if not exists` and `drop constraint if exists` do nothing when there is nothing to do.

How a copy goes, for a table `t` of the main schema:

1. The text of its `create table` is read from `sqlite_schema` and edited with the lexer, changing only what the action needs. If the edit cannot be made with certainty the alter is refused.
2. Its rows go to a temporary table (generated columns are recomputed, and the rowid is kept when the table has an implicit one), `t` is dropped and created again from the new text, and the rows come back with `insert or abort`. A `using` expression is computed from the old rows.
3. Indexes, triggers (temp triggers included), the `sqlite_sequence` counter and the other objects that mention `t` are put back. `t` is never renamed.
4. Row counts are compared before and after, and so are the columns, foreign keys and indexes (only what the action changed may differ).

The copy runs under a savepoint, with the settings `recursive_triggers`, `legacy_alter_table`, `ignore_check_constraints`, `case_sensitive_like` and `trusted_schema` set to known values and put back afterwards. If the rows do not fit the new definition (a duplicate under a new unique key, a null under a not null, a value a strict column refuses), the error names the alter and everything is undone.

Things that are refused, with a message that says why:

- `add constraint ... primary key`, and dropping a primary key.
- A type change of an `integer primary key` column, in either direction, because the column is the rowid.
- `collate` in a type change, `set data type` with anything that is not a type, `match` and `not valid` on a foreign key, `cascade` on a drop constraint, and `alter table if exists`.
- A virtual table, a view, a table of another schema (`temp`, an attached database) and a table of `sqlite_`.
- A table whose `create table` text cannot be read with certainty, or whose rows cannot be read because the columns hide `rowid`, `_rowid_` and `oid`.
- Running while foreign keys are on, which dmut does not do on its own.
- Actions that Postgres has and SQLite has no equivalent of, such as `add generated ... as identity`.

Dropping a unique constraint that another table's foreign key points to is caught by the verification of the run, which refuses it as it would any other newly broken foreign key. `add column ... unique` works, but SQLite cannot drop such a column again, so its inferred down fails and the mutation needs a written `down`. Adding a unique constraint identical to one that exists shares the same index, as SQLite does.

The inferred downs of the emulated alters follow those of Postgres: `add constraint` becomes `drop constraint`, `add column` becomes `drop column`, and `set default` becomes `drop default`. That last one does not bring back an earlier default, so a column that had one needs a written `down`. A type change, `drop default` and `drop constraint` have no inferred down. On SQLite a plain string with several actions gets a down with the reverse of each action, in the reverse order; if one of them has no reverse, there is no inferred down at all. Postgres does the same.
