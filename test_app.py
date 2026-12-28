import json
import threading
import unittest
import urllib.error
import urllib.request

from app import PaymentService, make_server

PAYLOAD = {"amount_minor": 2500, "currency": "USD", "payer": "cust_1",
           "payee": "shop_1", "payment_method_token": "tok_visa"}


class FakeClock:
    def __init__(self):
        self.now = 1_700_000_000.0

    def __call__(self):
        return self.now


class ServiceTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.svc = PaymentService(":memory:", clock=self.clock, ttl_seconds=3600)

    def pay(self, key="key-1", **overrides):
        return self.svc.create_payment(key, {**PAYLOAD, **overrides})

    def test_successful_payment(self):
        status, body, replayed = self.pay()
        self.assertEqual(status, 201)
        self.assertFalse(replayed)
        self.assertTrue(body["id"].startswith("pay_"))
        self.assertEqual(body["status"], "succeeded")
        self.assertEqual(body["amount_minor"], 2500)
        self.assertEqual(body["remaining_minor"], 2500)

    def test_replay_same_key_no_double_charge(self):
        _, first, _ = self.pay()
        status, second, replayed = self.pay()
        self.assertEqual(status, 201)
        self.assertTrue(replayed)
        self.assertTrue(second["replayed"])
        self.assertEqual(second["id"], first["id"])
        _, stats, _ = self.svc.stats()
        self.assertEqual(stats["payments_total"], 1)
        self.assertEqual(stats["captured_minor_by_currency"], {"USD": 2500})

    def test_same_key_different_payload_conflicts(self):
        self.pay()
        status, body, _ = self.pay(amount_minor=9999)
        self.assertEqual(status, 409)
        self.assertEqual(body["error"]["code"], "idempotency_key_reused")
        _, stats, _ = self.svc.stats()
        self.assertEqual(stats["payments_total"], 1)

    def test_different_keys_same_payload_charge_twice(self):
        _, a, _ = self.pay(key="key-a")
        _, b, replayed = self.pay(key="key-b")
        self.assertNotEqual(a["id"], b["id"])
        self.assertFalse(replayed)

    def test_missing_or_bad_key_rejected(self):
        for key in (None, "", "   ", "has space", "x" * 256):
            status, body, _ = self.svc.create_payment(key, PAYLOAD)
            self.assertEqual(status, 400, key)
            self.assertIn("idempotency_key", body["error"]["code"])

    def test_validation_errors(self):
        cases = [
            {"amount_minor": 0}, {"amount_minor": -5},
            {"amount_minor": 25.5}, {"amount_minor": True},
            {"amount_minor": 100_000_001}, {"currency": "US"},
            {"currency": "US1"}, {"currency": 840}, {"payer": ""},
            {"payee": "cust_1"},                      # payer == payee
            {"payment_method_token": ""}, {"surprise": 1},
        ]
        for i, override in enumerate(cases):
            status, body, _ = self.pay(key=f"bad-{i}", **override)
            self.assertEqual(status, 400, override)
            self.assertIn("error", body)
        # Validation failures are not stored: the key stays usable.
        status, _, replayed = self.pay(key="bad-0")
        self.assertEqual((status, replayed), (201, False))

    def test_decline_is_stored_and_replayed(self):
        status, first, _ = self.pay(payment_method_token="tok_declined")
        self.assertEqual(status, 402)
        self.assertEqual(first["status"], "declined")
        status, second, replayed = self.pay(payment_method_token="tok_declined")
        self.assertEqual(status, 402)
        self.assertTrue(replayed)
        self.assertEqual(second["id"], first["id"])
        _, stats, _ = self.svc.stats()
        self.assertEqual(stats["payments_declined"], 1)
        self.assertEqual(stats["captured_minor_by_currency"], {})

    def test_concurrent_same_key_creates_exactly_one_payment(self):
        results, barrier = [], threading.Barrier(10)

        def worker():
            barrier.wait()
            results.append(self.pay())

        threads = [threading.Thread(target=worker) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len({body["id"] for _, body, _ in results}), 1)
        self.assertEqual(sum(1 for _, _, r in results if not r), 1)
        self.assertTrue(all(s == 201 for s, _, _ in results))
        _, stats, _ = self.svc.stats()
        self.assertEqual(stats["payments_total"], 1)

    def test_expired_key_is_reusable(self):
        _, first, _ = self.pay()
        self.clock.now += 3599                       # still within TTL
        status, _, _ = self.pay(amount_minor=100)
        self.assertEqual(status, 409)
        self.clock.now += 2                          # past the 3600s TTL
        status, second, replayed = self.pay(amount_minor=100)
        self.assertEqual(status, 201)
        self.assertFalse(replayed)
        self.assertNotEqual(second["id"], first["id"])

    def test_refund_and_refund_replay(self):
        _, payment, _ = self.pay()
        status, refund, replayed = self.svc.refund(
            payment["id"], "ref-1", {"amount_minor": 1000})
        self.assertEqual((status, replayed), (201, False))
        self.assertEqual(refund["remaining_minor"], 1500)
        status, again, replayed = self.svc.refund(
            payment["id"], "ref-1", {"amount_minor": 1000})
        self.assertTrue(replayed)
        self.assertEqual(again["id"], refund["id"])
        _, fetched, _ = self.svc.get_payment(payment["id"])
        self.assertEqual(fetched["refunded_minor"], 1000)   # not 2000

    def test_over_refund_and_double_refund_rejected(self):
        _, payment, _ = self.pay()
        status, body, _ = self.svc.refund(
            payment["id"], "ref-big", {"amount_minor": 2501})
        self.assertEqual(status, 422)
        self.assertEqual(body["error"]["code"], "refund_exceeds_captured")
        # Refund everything (empty body = remaining), then try again.
        status, refund, _ = self.svc.refund(payment["id"], "ref-all", {})
        self.assertEqual((status, refund["remaining_minor"]), (201, 0))
        status, _, _ = self.svc.refund(
            payment["id"], "ref-again", {"amount_minor": 1})
        self.assertEqual(status, 422)

    def test_refund_errors(self):
        _, declined, _ = self.pay(key="k-dec",
                                  payment_method_token="tok_declined")
        self.assertEqual(
            self.svc.refund(declined["id"], "r1", {})[0], 422)
        self.assertEqual(self.svc.refund("pay_nope", "r2", {})[0], 404)
        _, payment, _ = self.pay(key="k-ok")
        self.assertEqual(self.svc.refund(payment["id"], None, {})[0], 400)
        self.assertEqual(
            self.svc.refund(payment["id"], "r3", {"amount_minor": -1})[0], 400)
        self.assertEqual(self.svc.get_payment("pay_nope")[0], 404)


class HttpTests(unittest.TestCase):
    def setUp(self):
        self.server = make_server("127.0.0.1", 0, PaymentService(":memory:"))
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def request(self, method, path, body=None, headers=None, raw=None):
        data = raw if raw is not None else (
            json.dumps(body).encode() if body is not None else None)
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, method=method,
            headers={"Content-Type": "application/json", **(headers or {})})
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status, json.loads(resp.read()), resp.headers
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read()), e.headers

    def test_http_flow_with_replay_header(self):
        status, body, _ = self.request("GET", "/health")
        self.assertEqual((status, body), (200, {"status": "ok"}))

        headers = {"Idempotency-Key": "http-key-1"}
        status, first, hdrs = self.request("POST", "/payments", PAYLOAD, headers)
        self.assertEqual(status, 201)
        self.assertIsNone(hdrs.get("Idempotency-Replayed"))

        status, second, hdrs = self.request("POST", "/payments", PAYLOAD, headers)
        self.assertEqual(status, 201)
        self.assertEqual(second["id"], first["id"])
        self.assertEqual(hdrs.get("Idempotency-Replayed"), "true")

        status, fetched, _ = self.request("GET", f"/payments/{first['id']}")
        self.assertEqual((status, fetched["id"]), (200, first["id"]))

        status, stats, _ = self.request("GET", "/stats")
        self.assertEqual(stats["payments_total"], 1)

        # Missing key, malformed JSON, unknown route, oversized body.
        self.assertEqual(self.request("POST", "/payments", PAYLOAD)[0], 400)
        self.assertEqual(self.request(
            "POST", "/payments", headers=headers, raw=b"{nope")[0], 400)
        self.assertEqual(self.request("GET", "/nope")[0], 404)
        self.assertEqual(self.request(
            "POST", "/payments", headers=headers, raw=b"x" * 20000)[0], 413)


if __name__ == "__main__":
    unittest.main()
