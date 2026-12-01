# Loan tape import: idempotent upsert with an append-only audit

Item one of four in a contractor trial brief. The brief was for a servicing tool used by private
mortgage lenders; this is the import layer, built to its stated constraints: multi-tenant by
`lender_id`, idempotent CSV imports, append-only event log, Postgres.

Not the whole trial. The other three items - a case detail screen, an LLM call with structured output,
and an activity log driven by case events - are not here.

## The property that matters

Not "the upsert works". It is that **importing the same file twice changes nothing and appends
nothing**, while importing a corrected file appends exactly one event per changed row and preserves
the old values.

A pipeline that cannot tell those apart reports success while corrupting its own audit. That is the
failure this design exists to avoid, and it is the thing the tests check first.

```
9 tests, all passing
the same tape twice     -> 0 inserts, 0 updates, 3 unchanged, 0 new events
a corrected tape        -> 1 insert, 1 update, 1 unchanged, exactly 2 events
state at a past date    -> reconstructed from events, not the current table
two lenders, same ref   -> two rows; a write to one does not touch the other
one bad row in a tape   -> the whole tape is rejected
```

## The design question, and the answer taken here

A lender corrects a tape and re-sends it. The natural key says "already imported"; an append-only log
says "this is a new fact". Which wins?

Both, in separate places:

```
loans          current state. natural-key upsert; the row reflects what is true now.
loan_events    append-only. every accepted change with before and after, never updated.
```

`state_at(lender_id, loan_ref, when)` answers "what was true on that date" by reading the log, so a
correction does not destroy the ability to reconstruct the past. The key decides the present row; the
log decides history. Neither can do the other's job, which is why storing only one of them produces a
system that can be fast or auditable but not both.

## Run it

```
python3 test_loantape.py
```

No dependencies, no server. It uses SQLite so the tests run anywhere; Postgres is the target and the
SQL is written for it.

## Where Postgres and SQLite differ

Three places, all in `_sql`-level code rather than scattered:

```
RETURNING          same syntax; SQLite needs 3.35+
JSON column type   JSONB in Postgres, TEXT in SQLite
timestamps         TIMESTAMPTZ vs ISO text
```

Everything else is the same statement on both backends, which is why this is portable rather than two
implementations.

## Deliberate refusals

- **A tape with any bad row is rejected entirely.** Partial imports make later reconciliation
  impossible, and a silent zero on a bad balance looks like data.
- **An unquoted thousands separator is detected, not repaired.** `12,345.67` unquoted splits into two
  columns. Rejoining it would silently accept a tape whose columns might genuinely be shifted, and a
  shifted tape is worse than a rejected one because the numbers still look plausible.
- **A duplicate `loan_ref` inside one tape is an error**, not a last-write-wins.

## What is not here, and why

No ORM. No migrations framework. No HTTP layer. The brief asked for a working import with an audit,
and each of those would add surface without answering the question being tested: does a retry
corrupt the record.

---

Written by Chengjiao Long - longjiao1986@vip.qq.com
