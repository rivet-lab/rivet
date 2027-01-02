# ADR-0047: An Engine's Answer Carries Its Evidence

- **Status:** Proposed
- **Date:** 2027-01-01
- **Context:** Shared code asks every engine the same questions through `Catalog`, `EngineInterface`, `EngineTypes`, `ChangeStream` and `Warehouse` (ADR-0042). The signatures make each engine answer and do not make it answer truthfully. `Ok(())`, `None` and an empty list each mean three things: "checked, all is well", "not checked" and "does not apply here". Shared code reads all three as permission. A review of 2027-01-01 found more than 40 defects, most of which lose or change rows with exit code 0. For 13 of them the engine could not say, or said yes without a check, and nothing in the types told the caller.

---

## Decision

`crates/rivet-core/src/answer.rs` holds the types. An engine that cannot say has its own answer, a yes cannot be built without its evidence, and what an answer says is read in one way, which makes the caller write the error for a no and for "nobody knows".

| ID | Name | Statement |
|----|------|-----------|
| **EA1** | Three answers | A question about a user's object returns `Result<Answer<P, C>>`, made by `Answer::proven(value, evidence)`, `Answer::refuted(cause)` or `Answer::unknown(why)`. `C` is an enum of the question's own, so a caller names each cause and gives it its code. Where every caller only hands the no on, `C` is `Refusal`, the engine's own error: `Answer::of_check` makes one only of an error that names a code the engine listed, and every other error stays a failure to ask. |
| **EA2** | One way out | `Answer` is opaque: it cannot be matched. `settle(refuse)` gives the `Proven` value, or the error `refuse` makes of `No::Cause(cause)` or of `No::NotKnown(why)`. |
| **EA3** | A second question | `or_ask` puts another question, usually about the rows, only when the first is not known. It gets the `Why`, so the second question can differ by reason. What is still unknown after it is settled like a no. |
| **EA4** | Asked again on every run | An answer about the rows is true of the rows that were read. It is put again on each run and is never stored as an answer about the table. |
| **EA5** | Unknown does not refuse by itself | A server often does not know a harmless case. Of 52 harmless cursor queries on four SQL engines 8 had no nullability answer, such as `id + 0` on three of them. |
| **EA6** | A question that only refuses | It returns `Result<Answer<(), C>>`, not `Result<()>`, because it too can be unable to say. A question about a list gives one answer for each element. |
| **EA7** | A failure is no answer | A question that failed is an `Err` and keeps its code and its retry class. `Why` has no case for it. |
| **EA8** | The evidence is of the object asked about | The catalog's word on a table is no proof for a query over it. A list names the forms that keep the proof, never the ones that break it: a form nobody thought of is unknown and costs one more question. |
| **EA9** | A variant comes with its first user | `Evidence` has `Catalog` and `Rows`, `Why` has `NotSaid` and `NotListed`. A step adds what it needs: `Asked(Question, &[Question])` for the other checks that refuse the object, `Fact` for what holds of a whole engine, a record of an earlier run, a warning that lets the run go on, or a reason a caller acts on. Each is an enum, so a test can walk every one. |
| **EA10** | One live test per question | One test body puts the question itself to real servers on every engine and holds the answer against what the server counts in the rows. The objects are put together from parts, not listed by hand. |

`rivet_config::config::capability::Answer` is another type: it says whether an engine has a capability at all, which the code knows without a server. `rivet_core::answer::Answer` is about one object of the user.

### The first question: `Catalog::column_nullable`

An incremental export never delivers a row whose cursor becomes NULL after the first run, so a cursor must be free of NULL. Three engines called a column NOT NULL where the query makes NULL of it, and shared code read "does not say" as permission.

| Engine | Proven | Refuted | Not known |
|---|---|---|---|
| PostgreSQL | NOT NULL of a table whose rows the query returns as they are, also through such views | the column of the table is nullable | every other query; a parent table whose children can drop the constraint; a constraint added with `NOT VALID` |
| SQL Server, Oracle | NOT NULL of a table whose rows the query returns as they are | the catalog, and for a view or another query the description too, call it nullable | every other query, every view that is called NOT NULL |
| MySQL | the description of the query says NOT NULL | it says nullable | the query has no such column |
| MongoDB | never asked: it has no cursor column | | |

Where it is not known, `or_ask` looks for one row with a NULL cursor, on every `check`, `doctor`, `plan` and `run`, within the export's statement timeout. A source that cannot be asked, or does not answer in time, leaves the warning "was not checked", as before this ADR.

Under `incremental_cursor_mode: coalesce` the question is put to the fallback column. Where the catalog does not prove it, the rows are asked for one with NULL in both columns, and only such a row refuses: a fallback that is merely declared nullable does not. This reaches all four SQL engines, MySQL included.

### `Catalog::same_table`

Progress belongs to a table, not to its name. The question is put when the number the catalog gives the table is not the one the last run was told; on MySQL that is the time the table was last altered, which an `ALTER` moves too and which two tables made in one second share.

| Engine | Proven | Refuted | Not known |
|---|---|---|---|
| PostgreSQL, SQL Server, Oracle, MongoDB | the number is the same | it is another one | |
| MySQL | the time is the same and no other table with its columns had it, or the binary log holds the statement that altered the table in that second, or at the same time none that took it away | the log holds a statement that took the table away from the name | the log cannot be read from where it stood then (`LogUnread`), holds nothing about the table (`NotLogged`), or shows a table take the name from the name of a schema-change tool's copy and neither the tool nor where the copy came from (`CopyUntold`) |

The name of a copy is no evidence: a person names a refilled table `_t_new` too. gh-ost writes itself into its statements, and pt-online-schema-change puts triggers of its own name on the table and takes them off after the swap. Another table with fewer columns is not taken for a twin, so a swap with it in one second is told only by the schema change.

An incremental or chunked run goes on with a warning where it is not known, since a stop there would stop every healthy export after an `ALTER`. A CDC stream reads the log itself, so it leaves a statement to the stream, goes on with a warning at `LogUnread` and `CopyUntold`, and refuses `NotLogged`: the table was changed with the log turned off. `rivet state accept` takes it.

### `EngineInterface::refuse_a_removed_cdc_table`

| Engine | What a yes rests on |
|---|---|
| MySQL, MongoDB | the log was read from the saved position to its end; with no position, `CdcPrerequisites` |
| PostgreSQL, `pgoutput` slot | `CdcPrerequisites` refuses a table that is gone, the publication one it no longer carries; `SameTable` refuses one that was created again and is carried under its name |
| PostgreSQL, text slot; Oracle | `CdcPrerequisites` refuses a table that is gone, `SameTable` one that was created again |
| SQL Server | `CdcPrerequisites` refuses a table that is gone or whose capture follows another one, `LostCdcPosition` one captured again under the same name |

The live test takes the table away in each of these ways, and where the answer names other questions, it puts them and expects a refusal of each on at least one of the ways.

### How the next steps fit

Each was written on these types before they were published.

| Step | Answer | What takes the proof |
|---|---|---|
| A key that is switched off | `refuted(Off)`; a state of the index nobody listed is `unknown(NotListed)` | the merge, which takes a key only a proof gives |
| The end of a change stream | `proven(ReadTo)` only at the end of the log, `refuted` when the reading was cut | the store saves a `ReadTo` and nothing else |
| A column of a run that kept no record | `unknown`, then `or_ask` reads the file of that run; with no file it is settled as not known | `load` and `--resume` take the column's type from the proof |

## Order

1. These types and `column_nullable`.
2. Keys: `primary_key`, `introspect_for_chunking`, and the refusals of `keyset_key.rs` and `cursor_admission.rs`.
3. The constant answers of the engine traits, `refuse_*` first.
4. The end of a change stream: one `next()` in place of `next_change`, `waiting` and `drained_frontier`, so a position exists only where the stream was read to its end.
5. One record of what a run delivered, read by `load`, `validate` and `--resume`. Its design is added to this ADR before its code.

A step that refuses what an earlier release accepted lists each such refusal in its PR, with a changelog line. This ADR approves none of them.

## Consequences

- **What the types do not catch.** An engine may be sure and wrong, and an engine crate can write `Evidence::Catalog` without asking the catalog. Only the test of EA10 finds these.
- **What a caller can still do.** `Answer` has no `==` and no `{:?}`, so it can be neither compared nor printed. These ways around it compile: proving a made-up value with `Answer::proven`, doing so in `or_ask`, `.map(drop)` on a result, `.is_ok()` on it, `.ok()` on the answer or after `settle`, and a `refuse` whose error the caller then ignores, or that treats `NotKnown` as fine. `let _ =` compiles and `clippy::let_underscore_must_use` refuses it in the product crates. Each is visible as such in a review, and none is the plain way to write the code. Where a yes leads to an action, the action takes the proven value as its argument, and then there is no way around it.
- **Cost.** A second question costs a query on each run where the first has no answer. Over one million PostgreSQL rows the search for a NULL took under 1 ms with an index, 50 to 60 ms on an expression and about 170 ms over a `LEFT JOIN`; over a grouped `LEFT JOIN` of two million rows it took 3.2 s, because the server groups before it can look. The search is bounded by the export's statement timeout. A table read as it is costs Oracle one more read of its catalog and the other engines nothing.
- **Signatures change question by question.** A question moves on all its engines in one PR, and no question has an old and a new form side by side.
