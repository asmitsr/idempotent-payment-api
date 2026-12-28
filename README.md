# Idempotent Payment API

A payment API that can be safely retried. The client attaches an
`Idempotency-Key` to each logical payment; if the request is retried — same
key, same payload — the server replays the stored first response instead of
charging a second time. Refunds are idempotent the same way.

The processor is **simulated** (deterministic, no real money, no card
network): token `tok_declined` declines, every other token succeeds.
Python 3 standard library only, SQLite persistence.

## The lesson

- **Retries are at-least-once.** A timeout does not mean "not charged" — it
  often means "charged, but the response was lost". Without idempotency the
  client's only choices are double-charge or give up. Idempotency keys make
  retrying the safe default.
- **The key names the operation, not the request.** The client generates one
  key per logical payment (e.g. a UUID per checkout) and reuses it on every
  retry. A new payment gets a new key — the same payload under a different
  key is a second, legitimate charge.
- **Fingerprint the payload.** The server stores a SHA-256 hash of the
  canonicalised request next to the key. Same key + same fingerprint =
  replay. Same key + different fingerprint = the client is reusing a key for
  a different operation: `409 Conflict`, nothing charged.
- **Store the response, not just the fact.** A replay returns the original
  status code and body (same payment id), including a decline (`402`) — a
  retry must never re-attempt a declined charge and place a second hold.
  Validation errors (`400`) are *not* stored, so a client can fix the payload
  and reuse the key.
- **Concurrent duplicates must collapse to one.** Two retries can arrive at
  the same moment. Here a lock + `BEGIN IMMEDIATE` transaction + the
  `PRIMARY KEY (scope, key)` constraint serialise them: one executes, the
  rest block briefly and then replay. Exactly one payment row exists.
- **Keys expire (TTL).** Stored keys live 24 hours by default; after expiry
  the key may be reused for a new operation. The clock is injectable, which
  is how the tests exercise expiry without sleeping.
- **Refunds need the same protection.** A retried refund replays instead of
  refunding twice, and cumulative refunds can never exceed the captured
  amount (`422`), so a double refund is impossible even with fresh keys.

## Architecture

```
  client ──POST /payments──▶  HTTP layer (stdlib ThreadingHTTPServer)
            Idempotency-Key      │  body-size limit, JSON parsing
                                 ▼
                          PaymentService
                            │  validate → canonicalise → SHA-256 fingerprint
                            │  lock + BEGIN IMMEDIATE
                            ▼
                          SQLite (WAL, busy_timeout)
                            ├─ payments          (charge records)
                            ├─ refunds           (refund records)
                            └─ idempotency_keys  (scope, key) PK,
                                                  fingerprint, stored response,
                                                  expiry
                                 │
                                 ▼
                          simulated processor
                            tok_declined → declined, else succeeded
```

Keys are scoped per endpoint (`POST /payments`,
`POST /payments/{id}/refund`), so the same key string can be used once for a
payment and once for its refund without colliding.

## API

| Method | Path | Idempotency-Key | Description |
|--------|------|-----------------|-------------|
| POST | `/payments` | required | Create a payment. `201` succeeded, `402` declined, `409` key reused with different payload, `400` validation |
| GET | `/payments/{id}` | – | Fetch one payment (`404` if unknown) |
| POST | `/payments/{id}/refund` | required | Refund `{"amount_minor": n}`, or `{}`/empty body for the full remaining amount. `201`, `422` over-refund / declined payment |
| GET | `/stats` | – | Counts, captured/refunded totals per currency, active keys |
| GET | `/health` | – | `{"status": "ok"}` |

Payment fields: `amount_minor` (integer minor units, 1–100,000,000 — money is
never a float), `currency` (3-letter code), `payer`, `payee` (must differ),
`payment_method_token`, optional `description`. Unknown fields are rejected.
Replays carry `"replayed": true` in the body and an
`Idempotency-Replayed: true` header. Errors are
`{"error": {"code": ..., "message": ...}}`.

## Examples

```bash
# Create a payment ($25.00)
curl -X POST localhost:8016/payments \
  -H 'Idempotency-Key: checkout-9f2c' \
  -H 'Content-Type: application/json' \
  -d '{"amount_minor":2500,"currency":"USD","payer":"cust_1",
       "payee":"shop_1","payment_method_token":"tok_visa"}'
# → 201 {"id":"pay_...","status":"succeeded",...,"replayed":false}

# Retry after a timeout — SAME key, SAME payload: no second charge
curl -i -X POST localhost:8016/payments \
  -H 'Idempotency-Key: checkout-9f2c' \
  -H 'Content-Type: application/json' \
  -d '{"amount_minor":2500,"currency":"USD","payer":"cust_1",
       "payee":"shop_1","payment_method_token":"tok_visa"}'
# → 201, same payment id, header Idempotency-Replayed: true

# Same key, different amount → 409 idempotency_key_reused
# Declined card → 402 {"status":"declined","decline_reason":"card_declined"}
#   (use "payment_method_token":"tok_declined"; the decline also replays)

# Partial refund, safely retryable with its own key
curl -X POST localhost:8016/payments/pay_.../refund \
  -H 'Idempotency-Key: refund-9f2c-1' \
  -H 'Content-Type: application/json' \
  -d '{"amount_minor":1000}'

curl localhost:8016/payments/pay_...
curl localhost:8016/stats
curl localhost:8016/health
```

## Run / test

```bash
python3 app.py            # PORT env (default 8016), DB_PATH env (default payments.db)
python3 -m unittest       # 13 tests
```

Tests cover: success, replay without double charge, fingerprint conflict,
different keys charging twice, missing/invalid key, validation errors (and
that they don't burn the key), decline stored + replayed, 10 concurrent
same-key requests creating exactly one payment, TTL expiry making a key
reusable (fake clock), refund + refund replay, over-refund and double-refund
rejection, refund error cases, and a full HTTP flow including the replay
header, malformed JSON, and the body-size limit. Tests use in-memory SQLite
and an ephemeral port; no network or files needed.

## Production scaling — honest notes

This is a single-node teaching implementation. It uses **SQLite only** — no
Redis, no PostgreSQL, and no real payment processor; the charge step is a
deterministic simulation. What would change in production:

- **Database:** PostgreSQL with a unique constraint on `(scope, key)`; the
  claim-execute-store sequence becomes an `INSERT ... ON CONFLICT` claim row
  in `in_progress` state, so a duplicate arriving mid-charge on another node
  gets `409 request_in_progress` (or waits) instead of blocking on a local
  lock. The stored response is written in the same transaction as the
  payment record.
- **Processor:** a real PSP (Stripe/Adyen/…) call sits between claim and
  completion, itself given the same idempotency key so the PSP also dedupes;
  webhooks reconcile final state, and a crash between "PSP charged" and
  "response stored" is recovered by querying the PSP with that key.
- **Key hygiene:** keys are typically scoped per API account, expired by a
  background sweeper after the TTL, and the fingerprint covers method + path
  + canonical body.
- **Money/ledger:** amounts stay integer minor units; a real system adds a
  double-entry ledger, per-currency exponent handling (JPY has 0 decimals),
  auth on every endpoint, and rate limiting — none of which exist here.
