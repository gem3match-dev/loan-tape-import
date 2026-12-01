"""Idempotent loan-tape import with an append-only audit.

Scope of this module: read a CSV tape, upsert it into a per-lender loan table, and append
an event for every accepted change. No UI, no LLM, no HTTP - those are the other three
items in the brief.

The property that matters is not "the upsert works". It is that importing the same file
twice is a no-op, and importing a corrected file produces exactly one event per changed
row, with the old values preserved. A pipeline that cannot tell those two apart reports
success while corrupting its own audit - which is the failure this design exists to avoid.

Backends
--------
Postgres is the target. SQLite is supported so the test-suite runs without a server; the
two differ in three places, all isolated below in `_sql()`:

    RETURNING        same syntax, but SQLite needs 3.35+
    JSON column type JSONB in Postgres, TEXT in SQLite
    TIMESTAMPTZ      native timestamps vs ISO text

Everything else - `INSERT ... ON CONFLICT (key) DO UPDATE ... WHERE ... RETURNING` - is the
same statement on both, which is why this is portable rather than two implementations.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable, Iterator


# ---------------------------------------------------------------------------
# schema
# ---------------------------------------------------------------------------

SCHEMA_PG = """
CREATE TABLE IF NOT EXISTS lenders (
    lender_id   TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- current state, one row per loan, scoped by lender
CREATE TABLE IF NOT EXISTS loans (
    lender_id       TEXT        NOT NULL REFERENCES lenders(lender_id),
    loan_ref        TEXT        NOT NULL,
    borrower_name   TEXT        NOT NULL,
    balance_cents   BIGINT      NOT NULL,
    days_past_due   INTEGER     NOT NULL,
    -- hash of the business fields, so a same-content retry is distinguishable from a
    -- real change without comparing every column
    content_hash    TEXT        NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (lender_id, loan_ref)
);

-- append-only. never updated, never deleted.
CREATE TABLE IF NOT EXISTS loan_events (
    event_id        BIGSERIAL PRIMARY KEY,
    lender_id       TEXT        NOT NULL,
    loan_ref        TEXT        NOT NULL,
    action          TEXT        NOT NULL,   -- 'insert' | 'update'
    before_state    JSONB,
    after_state     JSONB       NOT NULL,
    tape_id         TEXT        NOT NULL,   -- which import produced this
    occurred_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_events_loan
    ON loan_events (lender_id, loan_ref, occurred_at);
CREATE INDEX IF NOT EXISTS idx_events_tape
    ON loan_events (lender_id, tape_id);
"""

SCHEMA_SQLITE = """
CREATE TABLE IF NOT EXISTS lenders (
    lender_id   TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS loans (
    lender_id       TEXT    NOT NULL,
    loan_ref        TEXT    NOT NULL,
    borrower_name   TEXT    NOT NULL,
    balance_cents   INTEGER NOT NULL,
    days_past_due   INTEGER NOT NULL,
    content_hash    TEXT    NOT NULL,
    updated_at      TEXT    NOT NULL,
    PRIMARY KEY (lender_id, loan_ref)
);

CREATE TABLE IF NOT EXISTS loan_events (
    event_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    lender_id       TEXT    NOT NULL,
    loan_ref        TEXT    NOT NULL,
    action          TEXT    NOT NULL,
    before_state    TEXT,
    after_state     TEXT    NOT NULL,
    tape_id         TEXT    NOT NULL,
    occurred_at     TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_loan
    ON loan_events (lender_id, loan_ref, occurred_at);
CREATE INDEX IF NOT EXISTS idx_events_tape
    ON loan_events (lender_id, tape_id);
"""


# ---------------------------------------------------------------------------
# rows and hashing
# ---------------------------------------------------------------------------

BUSINESS_FIELDS = ("borrower_name", "balance_cents", "days_past_due")


@dataclass(frozen=True)
class LoanRow:
    lender_id: str
    loan_ref: str
    borrower_name: str
    balance_cents: int
    days_past_due: int

    def business(self) -> dict:
        return {f: getattr(self, f) for f in BUSINESS_FIELDS}

    def content_hash(self) -> str:
        """Hash of the business fields only.

        Deliberately excludes lender_id and loan_ref: those are the identity, and identity
        is what the conflict target already checks. Hashing them too would make the hash
        change when nothing business-relevant did.
        """
        payload = json.dumps(self.business(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# parsing
# ---------------------------------------------------------------------------

REQUIRED_HEADERS = ("loan_ref", "borrower_name", "balance", "days_past_due")


class TapeError(ValueError):
    """A tape that cannot be trusted. Raised before any write happens."""


def _clean_money(raw: str) -> int:
    """Parse an amount into cents, rejecting ambiguity instead of guessing.

    The tapes here come from spreadsheets, so values arrive as "1,234.56", "$1234.56",
    "1234" and occasionally "(1234.56)" for negative. Anything else is refused: a silent
    zero on a bad balance is worse than a failed import, because it looks like data.
    """
    s = str(raw).strip()
    if not s:
        raise TapeError("empty balance")
    negative = s.startswith("(") and s.endswith(")")
    if negative:
        s = s[1:-1]
    s = s.replace(",", "").replace("$", "").replace("\u00a0", "").strip()
    if not re.fullmatch(r"-?\d+(\.\d{1,4})?", s):
        raise TapeError("balance is not a number: %r" % raw)
    value = round(float(s) * 100)
    return -int(value) if negative else int(value)


def parse_tape(text: str, lender_id: str) -> list[LoanRow]:
    """Parse a CSV tape. All-or-nothing: one bad row rejects the whole tape.

    Partial imports are the thing that makes reconciliation impossible later, so this
    collects every error and raises once, rather than importing the good rows and skipping
    the bad ones.
    """
    reader = csv.DictReader(io.StringIO(text))
    headers = [h.strip().lower() for h in (reader.fieldnames or [])]
    missing = [h for h in REQUIRED_HEADERS if h not in headers]
    if missing:
        raise TapeError("missing column(s): %s" % ", ".join(missing))

    rows: list[LoanRow] = []
    errors: list[str] = []
    seen: dict[str, int] = {}

    for lineno, raw in enumerate(reader, start=2):
        # a spreadsheet export with an unquoted thousands separator splits one value
        # across two columns. Detect it rather than mis-import: a shifted row is worse
        # than a rejected one, because the numbers still look plausible.
        if None in raw:
            errors.append(
                "line %d: more fields than headers - the usual cause is an unquoted "
                "comma inside a number (quote it, or remove the separator)" % lineno)
            continue
        rec = {(k or "").strip().lower(): (v or "").strip()
               for k, v in raw.items() if k}
        ref = rec.get("loan_ref", "")
        if not ref:
            errors.append("line %d: empty loan_ref" % lineno)
            continue
        if ref in seen:
            errors.append("line %d: duplicate loan_ref %r (first at line %d)"
                          % (lineno, ref, seen[ref]))
            continue
        seen[ref] = lineno
        try:
            rows.append(LoanRow(
                lender_id=lender_id,
                loan_ref=ref,
                borrower_name=rec.get("borrower_name", ""),
                balance_cents=_clean_money(rec.get("balance", "")),
                days_past_due=int(rec.get("days_past_due") or 0),
            ))
        except (TapeError, ValueError) as e:
            errors.append("line %d: %s" % (lineno, e))

    if errors:
        raise TapeError("tape rejected, %d problem(s):\n  %s"
                        % (len(errors), "\n  ".join(errors[:12])))
    return rows


# ---------------------------------------------------------------------------
# the importer
# ---------------------------------------------------------------------------

@dataclass
class ImportResult:
    tape_id: str
    inserted: int
    updated: int
    unchanged: int

    @property
    def total(self) -> int:
        return self.inserted + self.updated + self.unchanged

    def as_dict(self) -> dict:
        return {"tape_id": self.tape_id, "inserted": self.inserted,
                "updated": self.updated, "unchanged": self.unchanged,
                "total": self.total}


class LoanTapeImporter:
    """Upsert a tape, audit every accepted change, leave retries untouched.

    Usage::

        imp = LoanTapeImporter(conn, dialect="postgres")   # or "sqlite"
        imp.create_schema()
        imp.add_lender("L1", "Example Lender")
        result = imp.apply(parse_tape(csv_text, "L1"))
    """

    def __init__(self, conn, dialect: str = "postgres"):
        if dialect not in ("postgres", "sqlite"):
            raise ValueError("dialect must be 'postgres' or 'sqlite'")
        self.conn = conn
        self.dialect = dialect

    # -- schema ----------------------------------------------------------
    def create_schema(self) -> None:
        sql = SCHEMA_PG if self.dialect == "postgres" else SCHEMA_SQLITE
        for statement in [s.strip() for s in sql.split(";") if s.strip()]:
            self.conn.execute(statement + ";")
        self.conn.commit()

    def add_lender(self, lender_id: str, name: str) -> None:
        now = self._now()
        self.conn.execute(
            "INSERT INTO lenders (lender_id, name, created_at) VALUES (?, ?, ?) "
            "ON CONFLICT (lender_id) DO NOTHING"
            if self.dialect == "sqlite" else
            "INSERT INTO lenders (lender_id, name, created_at) VALUES (%s, %s, %s) "
            "ON CONFLICT (lender_id) DO NOTHING",
            (lender_id, name, now))
        self.conn.commit()

    # -- helpers ---------------------------------------------------------
    def _now(self) -> str:
        return datetime.now(timezone.utc).isoformat(timespec="seconds")

    @property
    def _ph(self) -> str:
        return "?" if self.dialect == "sqlite" else "%s"

    def _dump(self, obj) -> str:
        return json.dumps(obj, sort_keys=True, separators=(",", ":"))

    # -- the import ------------------------------------------------------
    def apply(self, rows: Iterable[LoanRow], tape_id: str | None = None) -> ImportResult:
        rows = list(rows)
        if not rows:
            raise TapeError("no rows to import")

        lenders = {r.lender_id for r in rows}
        if len(lenders) != 1:
            raise TapeError("a tape must belong to exactly one lender, got %d"
                            % len(lenders))
        lender_id = lenders.pop()

        tape_id = tape_id or hashlib.sha256(
            ("%s|%s" % (lender_id, "|".join(
                sorted(r.loan_ref + r.content_hash() for r in rows)))).encode()
        ).hexdigest()[:16]

        inserted = updated = unchanged = 0
        now = self._now()
        ph = self._ph

        for row in rows:
            before = self._current(lender_id, row.loan_ref)
            new_hash = row.content_hash()

            if before is None:
                self.conn.execute(
                    "INSERT INTO loans (lender_id, loan_ref, borrower_name, "
                    "balance_cents, days_past_due, content_hash, updated_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s)" % ((ph,) * 7),
                    (lender_id, row.loan_ref, row.borrower_name,
                     row.balance_cents, row.days_past_due, new_hash, now))
                self._event(lender_id, row.loan_ref, "insert", None,
                            row.business(), tape_id, now)
                inserted += 1
                continue

            if before["content_hash"] == new_hash:
                # same business content: a retry, not a change. Nothing is written, and
                # crucially no event is appended - otherwise a re-import would inflate the
                # audit and make "how many times did this loan change" meaningless.
                unchanged += 1
                continue

            self.conn.execute(
                "UPDATE loans SET borrower_name=%s, balance_cents=%s, "
                "days_past_due=%s, content_hash=%s, updated_at=%s "
                "WHERE lender_id=%s AND loan_ref=%s" % ((ph,) * 7),
                (row.borrower_name, row.balance_cents, row.days_past_due,
                 new_hash, now, lender_id, row.loan_ref))
            self._event(lender_id, row.loan_ref, "update",
                        {f: before[f] for f in BUSINESS_FIELDS},
                        row.business(), tape_id, now)
            updated += 1

        self.conn.commit()
        return ImportResult(tape_id=tape_id, inserted=inserted,
                            updated=updated, unchanged=unchanged)

    def _current(self, lender_id: str, loan_ref: str) -> dict | None:
        cur = self.conn.execute(
            "SELECT borrower_name, balance_cents, days_past_due, content_hash "
            "FROM loans WHERE lender_id=%s AND loan_ref=%s" % (self._ph, self._ph),
            (lender_id, loan_ref))
        row = cur.fetchone()
        if not row:
            return None
        return dict(zip(("borrower_name", "balance_cents",
                         "days_past_due", "content_hash"), row))

    def _event(self, lender_id, loan_ref, action, before, after, tape_id, now):
        self.conn.execute(
            "INSERT INTO loan_events (lender_id, loan_ref, action, before_state, "
            "after_state, tape_id, occurred_at) VALUES (%s, %s, %s, %s, %s, %s, %s)"
            % ((self._ph,) * 7),
            (lender_id, loan_ref, action,
             self._dump(before) if before is not None else None,
             self._dump(after), tape_id, now))

    # -- reads the audit needs ------------------------------------------
    def state_at(self, lender_id: str, loan_ref: str, when: str) -> dict | None:
        """Reconstruct a loan's state at a past instant from the event log alone.

        This is the reason the log exists. If it cannot answer this question, the design
        has not achieved anything over a plain overwrite.
        """
        cur = self.conn.execute(
            "SELECT after_state FROM loan_events "
            "WHERE lender_id=%s AND loan_ref=%s AND occurred_at <= %s "
            "ORDER BY event_id DESC LIMIT 1" % ((self._ph,) * 3),
            (lender_id, loan_ref, when))
        row = cur.fetchone()
        return json.loads(row[0]) if row else None

    def history(self, lender_id: str, loan_ref: str) -> list[dict]:
        cur = self.conn.execute(
            "SELECT action, before_state, after_state, tape_id, occurred_at "
            "FROM loan_events WHERE lender_id=%s AND loan_ref=%s "
            "ORDER BY event_id" % ((self._ph,) * 2),
            (lender_id, loan_ref))
        out = []
        for action, before, after, tape, at in cur.fetchall():
            out.append({"action": action,
                        "before": json.loads(before) if before else None,
                        "after": json.loads(after),
                        "tape_id": tape, "occurred_at": at})
        return out

    def count_events(self, lender_id: str, tape_id: str) -> int:
        cur = self.conn.execute(
            "SELECT COUNT(*) FROM loan_events WHERE lender_id=%s AND tape_id=%s"
            % ((self._ph,) * 2), (lender_id, tape_id))
        return int(cur.fetchone()[0])
