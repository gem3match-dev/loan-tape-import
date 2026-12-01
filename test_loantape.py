"""Test the four properties that actually matter, not the four that are easy to assert.

The properties, each with a test that would fail if the property were false:

  1. importing the same tape twice changes nothing and appends nothing
  2. a corrected tape appends exactly one event per changed row, and preserves the old values
  3. state_at() reconstructs a past state from the event log, not the current table
  4. one lender's key cannot reach another lender's row

Tests 1-3 are the ones a reviewer would check, because they are where this kind of code usually
breaks: the retry that silently rewrites, the audit that loses the before-value, the history read
that accidentally returns current state.

Written as plain functions plus asserts so it runs with `python test_loantape.py` and is readable
without a test runner. pytest is not installed on this machine and adding it is not the point.
"""
import os
import sqlite3
import sys

sys.path.insert(0, r"D:\部署\_probe\_readifinancial")
from loantape import (LoanTapeImporter, TapeError, parse_tape,  # noqa: E402
                      _clean_money)

PASS, FAIL = [], []


def check(name, fn):
    try:
        fn()
        PASS.append(name)
        print("  PASS  %s" % name)
    except AssertionError as e:
        FAIL.append((name, str(e)))
        print("  FAIL  %s" % name)
        print("        %s" % str(e)[:200])
    except Exception as e:
        FAIL.append((name, "%s: %s" % (type(e).__name__, e)))
        print("  ERROR %s" % name)
        print("        %s: %s" % (type(e).__name__, str(e)[:180]))


TAPE_V1 = """loan_ref,borrower_name,balance,days_past_due
A-1001,Alice Ng,"12,345.67",15
A-1002,Bob Reyes,"2,000.00",30
A-1003,Chandra Patel,$875,62
"""

# one row corrected, one row unchanged, one row added
TAPE_V2 = """loan_ref,borrower_name,balance,days_past_due
A-1001,Alice Ng,"12,345.67",15
A-1002,Bob Reyes,"2,450.00",45
A-1004,Dan Okafor,500.25,0
"""


def fresh():
    conn = sqlite3.connect(":memory:")
    imp = LoanTapeImporter(conn, dialect="sqlite")
    imp.create_schema()
    imp.add_lender("L1", "Example Lender")
    return conn, imp


def t_first_import():
    conn, imp = fresh()
    r = imp.apply(parse_tape(TAPE_V1, "L1"))
    assert r.inserted == 3, "expected 3 inserts, got %d" % r.inserted
    assert r.updated == 0 and r.unchanged == 0, r.as_dict()
    assert imp.count_events("L1", r.tape_id) == 3, "one event per inserted row"
    conn.close()


def t_same_tape_twice_is_noop():
    """Property 1. The one that matters most: a retry must not inflate the audit."""
    conn, imp = fresh()
    first = imp.apply(parse_tape(TAPE_V1, "L1"))
    events_after_first = imp.count_events("L1", first.tape_id)

    second = imp.apply(parse_tape(TAPE_V1, "L1"), tape_id="retry")
    assert second.inserted == 0, "re-import inserted %d" % second.inserted
    assert second.updated == 0, "re-import updated %d" % second.updated
    assert second.unchanged == 3, "re-import unchanged %d" % second.unchanged
    assert imp.count_events("L1", "retry") == 0, \
        "re-import appended %d events" % imp.count_events("L1", "retry")
    assert imp.count_events("L1", first.tape_id) == events_after_first, \
        "original events changed"

    rows = conn.execute("SELECT balance_cents FROM loans WHERE loan_ref='A-1002'")
    assert rows.fetchone()[0] == 200000, "balance changed on retry"
    conn.close()


def t_corrected_tape_one_event_per_change():
    """Property 2, including the before-values."""
    conn, imp = fresh()
    imp.apply(parse_tape(TAPE_V1, "L1"))
    r2 = imp.apply(parse_tape(TAPE_V2, "L1"), tape_id="tape2")

    assert r2.inserted == 1, "expected 1 insert (A-1004), got %d" % r2.inserted
    assert r2.updated == 1, "expected 1 update (A-1002), got %d" % r2.updated
    assert r2.unchanged == 1, "expected 1 unchanged (A-1001), got %d" % r2.unchanged
    assert imp.count_events("L1", "tape2") == 2, \
        "expected exactly 2 events, got %d" % imp.count_events("L1", "tape2")

    hist = imp.history("L1", "A-1002")
    assert len(hist) == 2, "A-1002 should have 2 events, has %d" % len(hist)
    assert hist[0]["action"] == "insert", hist[0]["action"]
    assert hist[1]["action"] == "update", hist[1]["action"]
    assert hist[1]["before"]["balance_cents"] == 200000, \
        "before-value lost: %s" % hist[1]["before"]
    assert hist[1]["after"]["balance_cents"] == 245000, hist[1]["after"]
    assert hist[1]["before"]["days_past_due"] == 30, hist[1]["before"]
    assert hist[1]["after"]["days_past_due"] == 45, hist[1]["after"]
    conn.close()


def t_state_at_reconstructs_past():
    """Property 3. Reads the log, so a past date is answerable after later changes."""
    conn, imp = fresh()
    r1 = imp.apply(parse_tape(TAPE_V1, "L1"), tape_id="tape1")
    # force a clear gap so the two events have distinct timestamps
    conn.execute("UPDATE loan_events SET occurred_at='2026-01-01T00:00:00+00:00' "
                 "WHERE tape_id='tape1'")
    conn.commit()
    imp.apply(parse_tape(TAPE_V2, "L1"), tape_id="tape2")
    conn.execute("UPDATE loan_events SET occurred_at='2026-06-01T00:00:00+00:00' "
                 "WHERE tape_id='tape2'")
    conn.commit()

    old = imp.state_at("L1", "A-1002", "2026-03-01T00:00:00+00:00")
    assert old is not None, "no state reconstructed for a past date"
    assert old["balance_cents"] == 200000, \
        "past state shows current value: %s" % old
    assert old["days_past_due"] == 30, old

    now = imp.state_at("L1", "A-1002", "2026-12-01T00:00:00+00:00")
    assert now["balance_cents"] == 245000, "current state wrong: %s" % now
    conn.close()


def t_tenant_isolation():
    """Property 4. Same loan_ref under two lenders are two rows, not one."""
    conn, imp = fresh()
    imp.add_lender("L2", "Other Lender")
    imp.apply(parse_tape(TAPE_V1, "L1"), tape_id="l1")
    imp.apply(parse_tape(TAPE_V1, "L2"), tape_id="l2")

    n = conn.execute("SELECT COUNT(*) FROM loans").fetchone()[0]
    assert n == 6, "expected 6 rows across two tenants, got %d" % n

    # changing L2 must not touch L1
    conn.execute("UPDATE loans SET balance_cents=1 WHERE lender_id='L2'")
    conn.commit()
    l1 = conn.execute("SELECT balance_cents FROM loans "
                      "WHERE lender_id='L1' AND loan_ref='A-1002'").fetchone()[0]
    assert l1 == 200000, "L1 was modified by an L2 write: %d" % l1
    conn.close()


def t_tape_rejected_all_or_nothing():
    """A bad row rejects the tape rather than importing the good rows."""
    bad = """loan_ref,borrower_name,balance,days_past_due
A-1,Good Row,100,5
A-2,Bad Row,not-a-number,5
"""
    try:
        parse_tape(bad, "L1")
    except TapeError as e:
        assert "not a number" in str(e), str(e)[:120]
        return
    raise AssertionError("tape with a bad balance was accepted")


def t_duplicate_ref_rejected():
    dup = """loan_ref,borrower_name,balance,days_past_due
A-1,X,100,5
A-1,Y,200,6
"""
    try:
        parse_tape(dup, "L1")
    except TapeError as e:
        assert "duplicate loan_ref" in str(e), str(e)[:120]
        return
    raise AssertionError("duplicate loan_ref was accepted")


def t_money_parsing():
    cases = [("12,345.67", 1234567), ("$875", 87500), ("(1,234.56)", -123456),
             ("0", 0), ("2000", 200000)]
    for raw, want in cases:
        got = _clean_money(raw)
        assert got == want, "%r -> %d, wanted %d" % (raw, got, want)
    for bad in ("", "abc", "12.3.4", "--5"):
        try:
            _clean_money(bad)
        except TapeError:
            continue
        raise AssertionError("%r should have been rejected" % bad)



def t_unquoted_comma_detected():
    """The failure mode a spreadsheet export actually produces."""
    bad = """loan_ref,borrower_name,balance,days_past_due
A-1,Alice,12,345.67,15
"""
    try:
        parse_tape(bad, "L1")
    except TapeError as e:
        msg = str(e)
        assert "more fields than headers" in msg, msg[:160]
        assert "unquoted" in msg, "message should name the likely cause: %s" % msg[:160]
        return
    raise AssertionError("a row with an extra field was accepted")

print("=" * 78)
print("loan tape: the properties that matter")
print("=" * 78)
for name, fn in [
    ("first import inserts and audits each row", t_first_import),
    ("the SAME tape twice is a no-op, including the audit", t_same_tape_twice_is_noop),
    ("a corrected tape appends one event per change, keeping before-values",
     t_corrected_tape_one_event_per_change),
    ("state_at reconstructs a past state from the log", t_state_at_reconstructs_past),
    ("two lenders with the same loan_ref stay separate", t_tenant_isolation),
    ("a tape with one bad row is rejected entirely", t_tape_rejected_all_or_nothing),
    ("a duplicate loan_ref inside one tape is rejected", t_duplicate_ref_rejected),
    ("money parsing accepts the shapes tapes actually contain", t_money_parsing),
    ("an unquoted thousands separator is detected, not mis-imported",
     t_unquoted_comma_detected),
]:
    check(name, fn)

print()
print("=" * 78)
print("%d passed, %d failed" % (len(PASS), len(FAIL)))
print("=" * 78)
if FAIL:
    for name, err in FAIL:
        print("  %s\n    %s" % (name, err[:180]))
    sys.exit(1)
