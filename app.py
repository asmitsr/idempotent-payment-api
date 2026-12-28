#!/usr/bin/env python3
"""Idempotent Payment API (simulated processor, SQLite persistence).

The core idea: clients retry. Networks time out *after* the server may have
already charged, so a naive retry can double-charge. The client sends an
``Idempotency-Key`` with each logical operation; the server stores the first
completed response under that key and replays it for retries instead of
charging again. A SHA-256 fingerprint of the canonical request detects the
same key being reused for a *different* operation (409 Conflict).

Python 3 standard library only. Run: ``python3 app.py`` (PORT, DB_PATH env).
"""

import hashlib
import json
import os
import re
import sqlite3
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

MAX_BODY_BYTES = 16 * 1024
MAX_AMOUNT_MINOR = 100_000_000          # 1,000,000.00 in major units
DEFAULT_TTL_SECONDS = 24 * 60 * 60      # idempotency keys live 24h
CURRENCY_RE = re.compile(r"^[A-Z]{3}$")
PAYMENT_FIELDS = {"amount_minor", "currency", "payer", "payee",
                  "payment_method_token", "description"}


def _error(status, code, message):
    return status, {"error": {"code": code, "message": message}}, False


def _fingerprint(canonical):
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _valid_amount(value):
    return (isinstance(value, int) and not isinstance(value, bool)
            and 1 <= value <= MAX_AMOUNT_MINOR)


def _valid_name(value):
    return isinstance(value, str) and 1 <= len(value.strip()) <= 100


class PaymentService:
    """All business logic. ``clock`` is injectable for TTL tests."""

    def __init__(self, db_path=":memory:", clock=time.time,
                 ttl_seconds=DEFAULT_TTL_SECONDS):
        self.clock = clock
        self.ttl = ttl_seconds
        self.lock = threading.Lock()
        self.db = sqlite3.connect(db_path, check_same_thread=False,
                                  isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA busy_timeout=5000")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS payments (
                id TEXT PRIMARY KEY,
                amount_minor INTEGER NOT NULL,
                currency TEXT NOT NULL,
                payer TEXT NOT NULL,
                payee TEXT NOT NULL,
                status TEXT NOT NULL,
                decline_reason TEXT,
                description TEXT NOT NULL DEFAULT '',
                refunded_minor INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS refunds (
                id TEXT PRIMARY KEY,
                payment_id TEXT NOT NULL REFERENCES payments(id),
                amount_minor INTEGER NOT NULL,
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                scope TEXT NOT NULL,
                key TEXT NOT NULL,
                fingerprint TEXT NOT NULL,
                state TEXT NOT NULL,
                status_code INTEGER,
                response_json TEXT,
                created_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                PRIMARY KEY (scope, key)
            );
        """)

    # -- idempotency plumbing -------------------------------------------------
    # Caller must hold self.lock inside a BEGIN IMMEDIATE transaction, so the
    # check-then-insert below cannot race: a concurrent duplicate blocks on
    # the lock, then sees the completed row and replays it. The PRIMARY KEY
    # (scope, key) is the second line of defence.
    def _lookup_key(self, scope, key, fingerprint):
        """Return a finished (status, body, replayed) tuple, or None to proceed."""
        row = self.db.execute(
            "SELECT * FROM idempotency_keys WHERE scope=? AND key=?",
            (scope, key)).fetchone()
        if row is None:
            return None
        if row["expires_at"] <= self.clock():
            self.db.execute(
                "DELETE FROM idempotency_keys WHERE scope=? AND key=?",
                (scope, key))
            return None                     # expired: key is reusable
        if row["fingerprint"] != fingerprint:
            return _error(409, "idempotency_key_reused",
                          "Idempotency-Key was already used with a different payload")
        if row["state"] != "completed":
            # Unreachable while the lock serialises execution, but this is the
            # answer a multi-node deployment would give an in-flight duplicate.
            return _error(409, "request_in_progress",
                          "A request with this Idempotency-Key is still in progress")
        body = json.loads(row["response_json"])
        body["replayed"] = True
        return row["status_code"], body, True

    def _store_key(self, scope, key, fingerprint, status, body):
        now = self.clock()
        self.db.execute(
            "INSERT INTO idempotency_keys VALUES (?,?,?,'completed',?,?,?,?)",
            (scope, key, fingerprint, status,
             json.dumps(body), now, now + self.ttl))

    @staticmethod
    def _check_key(key):
        if not isinstance(key, str) or not key.strip():
            return _error(400, "missing_idempotency_key",
                          "Idempotency-Key header is required")
        if len(key) > 255 or any(c.isspace() for c in key):
            return _error(400, "invalid_idempotency_key",
                          "Idempotency-Key must be <=255 chars with no whitespace")
        return None

    # -- payments -------------------------------------------------------------
    def create_payment(self, key, payload):
        if (bad := self._check_key(key)):
            return bad
        canonical, bad = self._validate_payment(payload)
        if bad:
            return bad                      # validation errors are not stored
        fingerprint = _fingerprint(canonical)
        scope = "POST /payments"
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                hit = self._lookup_key(scope, key, fingerprint)
                if hit:
                    self.db.execute("COMMIT")
                    return hit
                body, status = self._charge(canonical)
                self._store_key(scope, key, fingerprint, status, body)
                self.db.execute("COMMIT")
                return status, {**body, "replayed": False}, False
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    @staticmethod
    def _validate_payment(payload):
        if not isinstance(payload, dict):
            return None, _error(400, "invalid_body", "JSON object body required")
        unknown = set(payload) - PAYMENT_FIELDS
        if unknown:
            return None, _error(400, "unknown_field",
                                f"Unknown field(s): {', '.join(sorted(unknown))}")
        amount = payload.get("amount_minor")
        if not _valid_amount(amount):
            return None, _error(400, "invalid_amount",
                                f"amount_minor must be an integer 1..{MAX_AMOUNT_MINOR}")
        currency = payload.get("currency")
        if not isinstance(currency, str) or not CURRENCY_RE.match(currency.upper()):
            return None, _error(400, "invalid_currency",
                                "currency must be a 3-letter code, e.g. USD")
        payer, payee = payload.get("payer"), payload.get("payee")
        if not _valid_name(payer) or not _valid_name(payee):
            return None, _error(400, "invalid_party",
                                "payer and payee must be non-empty strings <=100 chars")
        if payer.strip() == payee.strip():
            return None, _error(400, "invalid_party", "payer and payee must differ")
        token = payload.get("payment_method_token")
        if not isinstance(token, str) or not 1 <= len(token) <= 100:
            return None, _error(400, "invalid_payment_method",
                                "payment_method_token is required (simulated token)")
        description = payload.get("description", "")
        if not isinstance(description, str) or len(description) > 200:
            return None, _error(400, "invalid_description",
                                "description must be a string <=200 chars")
        # Canonical form: normalised values only, so key order / currency case
        # in the raw JSON cannot cause a false fingerprint conflict.
        return {"amount_minor": amount, "currency": currency.upper(),
                "payer": payer.strip(), "payee": payee.strip(),
                "payment_method_token": token,
                "description": description}, None

    def _charge(self, c):
        """Deterministic simulated processor: tok_declined declines, else succeeds."""
        declined = c["payment_method_token"] == "tok_declined"
        payment = {
            "id": "pay_" + uuid.uuid4().hex[:24],
            "amount_minor": c["amount_minor"],
            "currency": c["currency"],
            "payer": c["payer"],
            "payee": c["payee"],
            "description": c["description"],
            "status": "declined" if declined else "succeeded",
            "decline_reason": "card_declined" if declined else None,
            "refunded_minor": 0,
            "remaining_minor": 0 if declined else c["amount_minor"],
            "created_at": self.clock(),
        }
        self.db.execute(
            "INSERT INTO payments VALUES (?,?,?,?,?,?,?,?,0,?)",
            (payment["id"], c["amount_minor"], c["currency"], c["payer"],
             c["payee"], payment["status"], payment["decline_reason"],
             c["description"], payment["created_at"]))
        # A decline is a completed operation: it is stored and replayed, so a
        # retry never re-attempts (and possibly double-holds) the charge.
        return payment, 402 if declined else 201

    def get_payment(self, payment_id):
        with self.lock:
            row = self.db.execute("SELECT * FROM payments WHERE id=?",
                                  (payment_id,)).fetchone()
        if row is None:
            return _error(404, "payment_not_found", "No such payment")
        return 200, self._payment_dict(row), False

    @staticmethod
    def _payment_dict(row):
        remaining = (row["amount_minor"] - row["refunded_minor"]
                     if row["status"] == "succeeded" else 0)
        return {"id": row["id"], "amount_minor": row["amount_minor"],
                "currency": row["currency"], "payer": row["payer"],
                "payee": row["payee"], "status": row["status"],
                "decline_reason": row["decline_reason"],
                "description": row["description"],
                "refunded_minor": row["refunded_minor"],
                "remaining_minor": remaining,
                "created_at": row["created_at"]}

    # -- refunds --------------------------------------------------------------
    def refund(self, payment_id, key, payload):
        if (bad := self._check_key(key)):
            return bad
        if payload is None:
            payload = {}
        if not isinstance(payload, dict) or set(payload) - {"amount_minor"}:
            return _error(400, "invalid_body",
                          "Body must be {} or {\"amount_minor\": <int>}")
        amount = payload.get("amount_minor")        # None = refund the rest
        if amount is not None and not _valid_amount(amount):
            return _error(400, "invalid_amount",
                          f"amount_minor must be an integer 1..{MAX_AMOUNT_MINOR}")
        fingerprint = _fingerprint({"amount_minor": amount})
        scope = f"POST /payments/{payment_id}/refund"
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                hit = self._lookup_key(scope, key, fingerprint)
                if hit:
                    self.db.execute("COMMIT")
                    return hit
                row = self.db.execute("SELECT * FROM payments WHERE id=?",
                                      (payment_id,)).fetchone()
                if row is None:
                    self.db.execute("ROLLBACK")
                    return _error(404, "payment_not_found", "No such payment")
                remaining = row["amount_minor"] - row["refunded_minor"]
                if row["status"] != "succeeded":
                    self.db.execute("ROLLBACK")
                    return _error(422, "payment_not_refundable",
                                  "Only a succeeded payment can be refunded")
                refund_amount = remaining if amount is None else amount
                if refund_amount > remaining or remaining == 0:
                    self.db.execute("ROLLBACK")
                    return _error(422, "refund_exceeds_captured",
                                  f"Refund exceeds remaining {remaining} minor units")
                refund = {"id": "ref_" + uuid.uuid4().hex[:24],
                          "payment_id": payment_id,
                          "amount_minor": refund_amount,
                          "currency": row["currency"],
                          "refunded_total_minor": row["refunded_minor"] + refund_amount,
                          "remaining_minor": remaining - refund_amount,
                          "status": "succeeded",
                          "created_at": self.clock()}
                self.db.execute("INSERT INTO refunds VALUES (?,?,?,?)",
                                (refund["id"], payment_id, refund_amount,
                                 refund["created_at"]))
                self.db.execute(
                    "UPDATE payments SET refunded_minor=refunded_minor+? WHERE id=?",
                    (refund_amount, payment_id))
                self._store_key(scope, key, fingerprint, 201, refund)
                self.db.execute("COMMIT")
                return 201, {**refund, "replayed": False}, False
            except BaseException:
                if self.db.in_transaction:
                    self.db.execute("ROLLBACK")
                raise

    # -- stats ----------------------------------------------------------------
    def stats(self):
        with self.lock:
            counts = dict(self.db.execute(
                "SELECT status, COUNT(*) FROM payments GROUP BY status"))
            captured = dict(self.db.execute(
                "SELECT currency, SUM(amount_minor) FROM payments "
                "WHERE status='succeeded' GROUP BY currency"))
            refunded = dict(self.db.execute(
                "SELECT p.currency, SUM(r.amount_minor) FROM refunds r "
                "JOIN payments p ON p.id=r.payment_id GROUP BY p.currency"))
            keys = self.db.execute(
                "SELECT COUNT(*) FROM idempotency_keys WHERE expires_at>?",
                (self.clock(),)).fetchone()[0]
            refund_count = self.db.execute(
                "SELECT COUNT(*) FROM refunds").fetchone()[0]
        return 200, {
            "payments_total": sum(counts.values()),
            "payments_succeeded": counts.get("succeeded", 0),
            "payments_declined": counts.get("declined", 0),
            "captured_minor_by_currency": captured,
            "refunds_total": refund_count,
            "refunded_minor_by_currency": refunded,
            "active_idempotency_keys": keys,
        }, False


# -- HTTP layer ---------------------------------------------------------------
def make_handler(service):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, body, replayed=False):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            if replayed:
                self.send_header("Idempotency-Replayed", "true")
            self.end_headers()
            self.wfile.write(data)

        def _read_json(self, allow_empty=False):
            length = int(self.headers.get("Content-Length") or 0)
            if length > MAX_BODY_BYTES:
                return None, _error(413, "body_too_large",
                                    f"Body exceeds {MAX_BODY_BYTES} bytes")
            raw = self.rfile.read(length) if length else b""
            if not raw and allow_empty:
                return {}, None
            try:
                return json.loads(raw), None
            except (ValueError, UnicodeDecodeError):
                return None, _error(400, "invalid_json", "Body is not valid JSON")

        def do_GET(self):
            path = urlparse(self.path).path.rstrip("/") or "/"
            if path == "/health":
                return self._send(200, {"status": "ok"})
            if path == "/stats":
                return self._send(*_unpack(service.stats()))
            m = re.fullmatch(r"/payments/([\w-]+)", path)
            if m:
                return self._send(*_unpack(service.get_payment(m.group(1))))
            return self._send(*_unpack(_error(404, "not_found", "Unknown route")))

        def do_POST(self):
            path = urlparse(self.path).path.rstrip("/") or "/"
            key = self.headers.get("Idempotency-Key")
            if path == "/payments":
                payload, bad = self._read_json()
                if bad:
                    return self._send(*_unpack(bad))
                return self._send(*_unpack(service.create_payment(key, payload)))
            m = re.fullmatch(r"/payments/([\w-]+)/refund", path)
            if m:
                payload, bad = self._read_json(allow_empty=True)
                if bad:
                    return self._send(*_unpack(bad))
                return self._send(*_unpack(
                    service.refund(m.group(1), key, payload)))
            return self._send(*_unpack(_error(404, "not_found", "Unknown route")))

        def do_PUT(self):
            self._send(*_unpack(_error(405, "method_not_allowed", "Use GET or POST")))

        do_DELETE = do_PATCH = do_PUT

    def _unpack(result):
        status, body, replayed = result
        return status, body, replayed

    return Handler


def make_server(host, port, service):
    return ThreadingHTTPServer((host, port), make_handler(service))


def main():
    port = int(os.environ.get("PORT", "8016"))
    db_path = os.environ.get("DB_PATH", "payments.db")
    server = make_server("0.0.0.0", port, PaymentService(db_path))
    print(f"Idempotent Payment API on :{port} (db={db_path})", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
