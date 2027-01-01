# ADR-0047: An Engine's Answer Carries Its Evidence

- **Status:** Proposed
- **Date:** 2027-01-01
- **Context:** Shared code asks every engine the same questions through `Catalog`, `EngineInterface`, `EngineTypes`, `ChangeStream` and `Warehouse` (ADR-0042). The signatures make each engine answer and do not make it answer truthfully. `Ok(())`, `None` and an empty list each mean three things: "checked, all is well", "not checked" and "does not apply here". Shared code reads all three as permission. A review of 2027-01-01 found 37 defects, 25 of which lose or change rows with exit code 0. For 13 of them the engine could not say, or said yes without a check, and nothing in the types told the caller.

---

## Decision

`crates/rivet-core/src/answer.rs` holds the types. An engine that cannot say has its own arm, and a yes cannot be built without its evidence.

| ID | Name | Statement |
|----|------|-----------|
| **EA1** | Three arms | A question about a user's object returns `Answer<P, C>`: `Proven(Proven<P>)`, `Refuted(C)` or `Unknown(Why)`. `C` is an enum of the question's own, so a caller names each cause and gives it its code. |
| **EA2** | A yes has evidence | `Proven<P>` has private fields and one constructor, which takes an `Evidence`: `Catalog`, `Rows`, `Asked(questions)` or `Fact(fact)`. Questions and facts are enums, so a test can walk every one. |
| **EA3** | Unknown is no permission | No method turns `Unknown` into a value or an `Option`. The caller matches it, or asks a second question with `or_ask`, usually about the rows. An object that is still unknown after that is refused. |
| **EA4** | Asked again on every run | An answer about the rows is true of the rows that were read. It is put again on each run and is never stored as an answer about the table. |
| **EA5** | Unknown does not refuse by itself | A server often does not know a harmless case. Of 52 harmless cursor queries on four SQL engines 8 had no nullability answer, such as `id + 0` on three of them. |
| **EA6** | A question without a no | One that only refuses, or only lists, returns `Result<Proven<T>>`: the error stays the refusal, and an empty list or an `Ok` names what it rests on. |
| **EA7** | "Another check does it" is named | An engine that leaves an object to another check answers `Evidence::Asked` with that check as a `Question`. It is not a comment. |
| **EA8** | Read once, stopped later | A type that the first run reads and the second run stops on is `Refuted`. `Unknown` is for a case the engine's table does not list. |
| **EA9** | A warning is a yes | Where Rivet goes on with a warning, the answer is `Proven` and the warning is printed beside it. |
| **EA10** | One live test per question | One test body puts each question to real servers on every engine and compares the answer with what the rows do. `Evidence::Asked` is tested by giving the object to the named question and seeing it refused, and `Evidence::Fact` by showing the fact on the server. |

The first question on the types is `Catalog::captured_relations`: which table each captured name of a stream stands for now, so that a table dropped and created again is noticed. MySQL, SQL Server and MongoDB answered with a bare empty list. They now prove it:

| Engine | Answer | Evidence |
|---|---|---|
| PostgreSQL | the relation the server resolves | `Catalog` |
| Oracle | the name as the catalog spells it | `Fact(UnquotedNamesFoldToUpperCase)` |
| MySQL, MongoDB | none to watch | `Asked([RefuseARemovedCdcTable])` |
| SQL Server | none to watch | `Asked([RefuseALostCdcPosition])` |

`a_replaced_cdc_table_is_refused_by_code` in `tests/live/live_operator_contract.rs` is its test of EA10: one body replaces a captured table on all five engines and expects the refusal.

## Order

1. These types and the first question, with no change of output.
2. Keys and cursor columns: `primary_key`, `column_nullable`, and the refusals of `keyset_key.rs` and `cursor_admission.rs`.
3. The constant answers of the engine traits, `refuse_*` first.
4. The end of a change stream: one `next()` in place of `next_change`, `waiting` and `drained_frontier`, so a position exists only where the stream was read to its end.
5. One record of what a run delivered, read by `load`, `validate` and `--resume`. Its design is added to this ADR before its code.

A step that refuses what an earlier release accepted lists each such refusal in its PR, with a changelog line. This ADR approves none of them.

## Consequences

- **What the types do not catch.** An engine may be sure and wrong. PostgreSQL describes the nullable side of a `LEFT JOIN` as `NOT NULL`, and so do SQL Server and Oracle for a `UNION` with a `NULL` branch. An engine crate can also write `Evidence::Catalog` without asking the catalog. Only the test of EA10 finds these.
- **Cost.** A second question costs a query on each run where the first has no answer. Over one million PostgreSQL rows the search for a `NULL` took under 1 ms with an index, 50 to 60 ms on an expression and about 170 ms over a `LEFT JOIN`.
- **Signatures change question by question.** A question moves on all its engines in one PR, and no question has an old and a new form side by side.
