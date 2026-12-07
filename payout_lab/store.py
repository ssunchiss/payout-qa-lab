import sqlite3
from contextlib import contextmanager
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

DEMO_BALANCES = {"demo-wallet": 10000, "load-wallet": 100_000_000}


class PayoutEvent(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    version: Literal[1]
    type: Literal["payout.accepted"]
    event_id: str
    payout_id: str
    wallet_id: str
    amount_minor: int = Field(gt=0)
    currency: Literal["RUB"]


class Rejection(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status = status
        self.code = code


class Store:
    def __init__(self, path):
        self.path = path
        with self.connection() as db:
            db.execute("PRAGMA journal_mode = WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS wallets (
                    id TEXT PRIMARY KEY,
                    available INTEGER NOT NULL CHECK (available >= 0),
                    reserved INTEGER NOT NULL CHECK (reserved >= 0),
                    paid INTEGER NOT NULL CHECK (paid >= 0)
                );
                CREATE TABLE IF NOT EXISTS payouts (
                    id TEXT PRIMARY KEY,
                    request_key TEXT NOT NULL UNIQUE,
                    wallet_id TEXT NOT NULL REFERENCES wallets(id),
                    amount_minor INTEGER NOT NULL CHECK (amount_minor > 0),
                    currency TEXT NOT NULL CHECK (currency = 'RUB'),
                    status TEXT NOT NULL CHECK (status IN ('accepted', 'settled'))
                );
                CREATE TABLE IF NOT EXISTS outbox (
                    event_id TEXT PRIMARY KEY,
                    payout_id TEXT NOT NULL UNIQUE REFERENCES payouts(id),
                    payload TEXT NOT NULL,
                    published INTEGER NOT NULL DEFAULT 0 CHECK (published IN (0, 1))
                );
                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id TEXT PRIMARY KEY REFERENCES outbox(event_id)
                );
            """)
            db.executemany(
                "INSERT OR IGNORE INTO wallets VALUES (?, ?, 0, 0)", DEMO_BALANCES.items()
            )

    @contextmanager
    def connection(self, write=False):
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            with db:
                db.execute("PRAGMA foreign_keys = ON")
                if write:
                    db.execute("BEGIN IMMEDIATE")
                yield db
        finally:
            db.close()

    def get(self, payout_id):
        with self.connection() as db:
            payout = db.execute(
                """SELECT id, wallet_id, amount_minor, currency, status FROM payouts
                   WHERE id = ?""",
                (payout_id,),
            ).fetchone()
            if payout is None:
                raise Rejection(404, "payout_not_found")
            return dict(payout)

    @staticmethod
    def lookup(db, key, fingerprint):
        payout = db.execute(
            """SELECT id, wallet_id, amount_minor, currency, status FROM payouts
               WHERE request_key = ?""",
            (key,),
        ).fetchone()
        if payout is not None:
            if tuple(payout)[1:4] != fingerprint:
                raise Rejection(409, "idempotency_conflict")
            return dict(payout)
        return None

    def replay(self, key, fingerprint):
        with self.connection() as db:
            return self.lookup(db, key, fingerprint)

    def accept(self, key, fingerprint):
        wallet_id, amount_minor, currency = fingerprint
        with self.connection(write=True) as db:
            replay = self.lookup(db, key, fingerprint)
            if replay is not None:
                return False, replay
            wallet = db.execute(
                "SELECT available FROM wallets WHERE id = ?", (wallet_id,)
            ).fetchone()
            if wallet is None:
                raise Rejection(404, "wallet_not_found")
            if wallet["available"] < amount_minor:
                raise Rejection(409, "insufficient_funds")
            payout_id = uuid4().hex
            event_id = uuid4().hex
            db.execute(
                """UPDATE wallets SET available = available - ?, reserved = reserved + ?
                   WHERE id = ?""",
                (amount_minor, amount_minor, wallet_id),
            )
            db.execute(
                """INSERT INTO payouts (id, request_key, wallet_id, amount_minor, currency, status)
                   VALUES (?, ?, ?, ?, ?, 'accepted')""",
                (payout_id, key, wallet_id, amount_minor, currency),
            )
            event = PayoutEvent(
                version=1, type="payout.accepted", event_id=event_id,
                payout_id=payout_id, wallet_id=wallet_id,
                amount_minor=amount_minor, currency=currency,
            )
            db.execute(
                "INSERT INTO outbox (event_id, payout_id, payload) VALUES (?, ?, ?)",
                (event_id, payout_id, event.model_dump_json()),
            )
        return True, {
            "id": payout_id, "wallet_id": wallet_id, "amount_minor": amount_minor,
            "currency": currency, "status": "accepted",
        }

    def next_event(self):
        with self.connection() as db:
            return db.execute(
                "SELECT event_id, payload FROM outbox WHERE published = 0 ORDER BY rowid LIMIT 1"
            ).fetchone()

    def mark_published(self, event_id):
        with self.connection(write=True) as db:
            db.execute("UPDATE outbox SET published = 1 WHERE event_id = ?", (event_id,))

    def settle(self, payload):
        event = PayoutEvent.model_validate_json(payload)
        with self.connection(write=True) as db:
            original = db.execute(
                "SELECT payload FROM outbox WHERE event_id = ?", (event.event_id,)
            ).fetchone()
            if original is None or PayoutEvent.model_validate_json(original["payload"]) != event:
                raise ValueError("event does not match the outbox")
            result = db.execute(
                "INSERT OR IGNORE INTO processed_events VALUES (?)", (event.event_id,)
            )
            if result.rowcount == 0:
                return False
            db.execute(
                """UPDATE wallets SET reserved = reserved - ?, paid = paid + ?
                   WHERE id = ?""",
                (event.amount_minor, event.amount_minor, event.wallet_id),
            )
            db.execute("UPDATE payouts SET status = 'settled' WHERE id = ?", (event.payout_id,))
        return True
