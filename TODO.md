# Mutation model rewrite (v3)

Branch `mutation-model`. The model (types, loader, planner, SQL knowledge) is `mutations/model`; the database side (runner, storage, executor) is `mutations`. The root commands do not build until stage 6. The module path becomes v3 in stage 7. `command_legacy.go` reads the v1 format and stays.

- [x] 1. Types and loader: file layout, statements, default-list checks, settings parsing, dependency patterns and cycles, statement fingerprints. No database.
- [x] 2. Planner: pure function from recorded state, new definitions and mode to an ordered list of actions. Triggers, tails, ordering, modes.
- [x] 3. Storage: new `__dmut__` definition (three tables), single read query, tail replace and append.
- [x] 4. Executor: settings resolution and `set_config`, seeds, checks, `data` rows, `force` retry, logging fields.
- [x] 5. Test phase: three steps in a rolled-back transaction.
- [x] 6. Commands and API: `-s`/`-f`/`--set`, `Values`/`Settings` options, `collect`, `explode`, `down`, `overwrite`, revision documents (`mode`, `delete`, `override`).
- [x] 7. Swap and docs: delete the old package, module path to v3, replace the docs pages (structural mutations, dependencies and reapply triggers, seeds, settings), add a page that migrates v2 source files (`core`/`glue`) to the new format, update examples and README.

## Notes for later stages

- Stage 4: the executor must hold back `begin`... (none). Setting names are checked at load time against what Postgres accepts (tested: a hyphen and a leading digit are refused).
- Stage 2: `override:` entries are recorded, never run; their `deps` patterns still need matched lists at record time.
- Stage 1 follow-ups: `DROP TYPE` cannot be checked for composite-only at load time, so it is accepted in default mutations.
- Stage 1 decisions to confirm: `*` and `**` only match whole name segments (`a*` is a load error); a plain string with several SQL statements keeps the old behaviour (the down is inferred from the first); an empty yaml file is ignored; a file without `namespace` is in the namespace named "".
- Stage 5 decision to confirm: test step 2 reapplies each mutation with all its dependents (as `force` does), not only those whose triggers would fire, because a schema cannot go down under structural children that do not reapply.
- Stage 4: `--override` no longer breaks on an empty database; the `__dmut__` namespace always runs for real.
- Done in stage 7: module path is v3, `sprig` and its dependencies are gone (the old template helper was dead code), docs and README are rewritten, `test/` fixtures are gone, examples are converted.
- Left for the author: delete `specs/mutation-model.md` once reviewed, decide what to do with `report.md` (a review of the old model), merge or tag the branch.

## Doc comments

- [x] Rename the `ensure:` statement key to `check:`.
- [x] Lexer token for `--?` and `/*?`, kept out of the grammar for downs and out of the hash.
- [x] Read doc comments before CREATE, columns, named constraints and ADD COLUMN; generate `COMMENT ON` doc statements after the mutation's statements.
- [x] Kind `doc` (bootstrap table check constraint, planner tail rules, `safe` mode, dependents).
- [x] Tests on postgres 14 and 18 (`just test-db-18`), docs page `mutation-format/doc-comments.md`.
- Not done: doc comments on `ALTER TABLE ... ADD CONSTRAINT` and on domain constraints; unnamed constraints are refused on purpose.

## SQLite support, step 1 (branch `sqlite`, see `specs/sqlite.md`)

- [x] `model.Dialect`: the loader takes a dialect (`model.LoadDialect`); `Load`, `LoadPaths`, `LoadFS` and `Infer` mean `model.Postgres`. `model.Neutral` reads files as written (kind `KindAuto`), for `collect` and `explode`.
- [x] `collect` and `explode` read with no dialect; the written files load to the same project as the originals (round trip tested on the examples and on random text).
- [x] `mutations/engine`: applying a project, plan execution, test phase, logging and capture, collect/explode, options. It imports no pgx (tested). It talks to the database through `engine.Backend`, which the Postgres `Runner` implements (`pgBackend`).
- [x] `mutations` keeps its v3 API through aliases and thin wrappers (`mutations/api_test.go` locks the signatures).
- [x] `Options.SkipTests`, refused on Postgres.
- [x] `engine.DetectDialect` and `engine.IsSQLiteFile`; the CLI says SQLite is not supported yet.
- [x] A database at a higher revision than the files of its namespace is an error.
- [x] Regression test with literal digests (`mutations/model/digest_regression_test.go`).
- Not done on purpose: no SQLite driver, no SQLite dialect, no `mutations/sqlite` (steps 2 and 3).
- Decisions to confirm: `Backend.Verify` does its comparison with a baseline that the backend takes itself in `Begin`; `Backend.Prepare` and `Finish` surround the transaction; `Shell` and `Options` gained a field each.

## SQLite support, step 2 (branch `sqlite`, see `specs/sqlite.md`)

- [x] `model.SQLite`: its lexer (backticks, `x'..'` blobs, `$n`/`?n` parameters, no dollar quoting, block comments that do not nest) hands the shared grammar the token types of the Postgres lexer. Inference rules that both dialects have (table, view, index, add column, set default, add constraint, rename) are shared variables; SQLite adds triggers (`drop trigger name`) and virtual tables.
- [x] Trigger bodies: the statement splitter runs the state machine of `sqlite3_complete()`, so `begin ... end`, `case ... end`, columns named `end` and statements after the trigger all work, in plain strings and in `up`/`down`. `Dialect.Split` gives the source text and offsets of each statement.
- [x] `mutations/sqlite` (no pgx, checked by `go list -deps`): `Apply`, `ApplyFS`, `ApplyConn`, `ApplyConnFS`, `ApplyProject`, `ApplyProjectPath`, `Down`, `DownConn`, `LoadProject`, `LoadProjectFS`, `CollectRevisionFromDatabase`; records in `__dmut_*` tables; verification after every execution.
- [x] CLI: `apply`, `down`, `collect -r` on SQLite files; `dmut test --sqlite`.
- [x] `engine.DetectDialect` takes a `Files` (exists + header) for rule 3 of the spec; `checkProject` treats a nil dialect as Postgres; `transact` rolls back a failed `Begin`.
- [x] Example `examples/sqlite-app`, docs page `docs/content/sqlite.md`.
- Decisions to confirm: `go.mod` went from `go 1.25` to `go 1.26.0` (needed by `modernc.org/sqlite` v1.64.0, which also raised `golang.org/x/sys` and `go-isatty`). `Options` gained `BusyTimeout` (refused on Postgres, like `SkipTests`). A name=value string is a connection string when the whole argument is made of `key=value` pairs; a path of that shape needs `./` or `sqlite:`. A foreign key whose parent table is missing is reported by `foreign_key_check` when child rows exist, so it is a problem (tested). `foreign_key_check` runs per table, because a mismatch stops a whole-database check and would hide the other tables. Known limit: one `explain` per table and event stops at the first trigger that fails to compile, so an already broken trigger hides a newly broken one on the same table and event. A file that dmut creates stays if the run fails (removing it could delete the journal of a concurrent run).
- [x] Step 3 (emulated alters): `model.ParseAlterTable` and `model.TableEditor` (pure text edit, no database) in `mutations/model/sqlite_alter.go`, `sqlite_edit.go`, `sqlite_table.go`; the copy in `mutations/sqlite/alter.go` and `alter_schema.go`, plugged in at `backend.execPart`. Tests: model tables, database tests, CLI test, and `TestRandomEmulatedAlters` (seeded; `DMUT_RANDOM_CASES` sets its length).
- Decisions to confirm: the inferred down of a multi-action plain string on SQLite reverses every action in reverse order, or is refused, as on Postgres. `set default` keeps `drop default` as its down. A list of actions in which two actions concern the same column is refused, as Postgres would not run them in written order. `add column ... unique` works but its inferred down fails in SQLite. The edited `create table` text may lose a space before a comma after a type change.
- Not done: dropping a unique column (SQLite refuses it), `alter table if exists`, tables outside `main`.
