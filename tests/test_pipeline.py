from pathlib import Path
import http.cookiejar
from http.server import ThreadingHTTPServer
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from config import (
    INVENTORY_GROUP,
    INVENTORY_REJECTED_TOPIC,
    INVENTORY_RESERVED_TOPIC,
    ORDERS_DLQ_TOPIC,
    ORDERS_RISK_SCORED_TOPIC,
    PAYMENT_GROUP,
    PAYMENTS_COMPLETED_TOPIC,
    PAYMENTS_FAILED_TOPIC,
    RISK_GROUP,
    deserialize_json_safe,
    serialize_json,
)
from dashboard_server import DashboardBackend, SecurityManager, make_handler
from producer import build_sample_orders
from risk_model import (
    FEATURE_NAMES,
    extract_order_features,
    load_or_train_risk_model,
    save_risk_model,
    score_order,
    train_risk_model,
)
from schemas import (
    DEFAULT_INVENTORY,
    build_dlq_event,
    evaluate_inventory,
    evaluate_payment,
    format_notification,
    validate_inventory_order,
    validate_order,
    validate_payment_order,
    validate_risk_order,
)
from state_store import StateStore


class TestPipelineSchemas(unittest.TestCase):
    def test_valid_order_enrichment(self) -> None:
        raw = {
            "order_id": "ord-123",
            "customer_id": "customer-001",
            "item": "coffee",
            "quantity": 3,
            "unit_price": 4.5,
        }
        enriched, errors = validate_order(raw)
        self.assertEqual(errors, [])
        self.assertIsNotNone(enriched)
        assert enriched is not None
        self.assertEqual(enriched["total_amount"], 13.5)
        self.assertIn("validated_at", enriched)

    def test_decimal_money_calculation_precision(self) -> None:
        raw = {
            "order_id": "ord-dec",
            "customer_id": "customer-001",
            "item": "coffee",
            "quantity": 3,
            "unit_price": 0.1,
        }
        enriched, errors = validate_order(raw)
        self.assertEqual(errors, [])
        assert enriched is not None
        self.assertEqual(enriched["total_amount"], 0.3)

    def test_invalid_order_collects_all_errors(self) -> None:
        raw = {
            "order_id": "",
            "customer_id": "   ",
            "item": "rocket",
            "quantity": -1,
            "unit_price": 0,
        }
        enriched, errors = validate_order(raw)
        self.assertIsNone(enriched)
        self.assertEqual(len(errors), 5)

    def test_boolean_and_non_finite_values_rejected(self) -> None:
        for bad_price in (True, float("nan"), float("inf"), float("-inf")):
            raw = {
                "order_id": "ord-bad",
                "customer_id": "customer-001",
                "item": "tea",
                "quantity": 1,
                "unit_price": bad_price,
            }
            enriched, errors = validate_order(raw)
            self.assertIsNone(enriched)
            self.assertEqual(len(errors), 1, f"Expected error for unit_price={bad_price!r}")

        with self.assertRaises(ValueError):
            serialize_json({"bad": float("nan")})

    def test_downstream_order_validators_reject_poison_pills(self) -> None:
        bad_payload = deserialize_json_safe(b"{not valid json")
        self.assertTrue(validate_payment_order(bad_payload)[0].startswith("Malformed JSON"))
        self.assertTrue(validate_inventory_order(bad_payload)[0].startswith("Malformed JSON"))
        self.assertTrue(validate_payment_order(["not", "a", "dict"]))
        self.assertTrue(validate_inventory_order({"order_id": "ord-1", "customer_id": "c-1"}))
        self.assertEqual(format_notification(PAYMENTS_COMPLETED_TOPIC, "raw"), f"[{PAYMENTS_COMPLETED_TOPIC}] raw")

    def test_malformed_json_deserializer_and_dlq(self) -> None:
        decoded = deserialize_json_safe(b"{not valid json")
        enriched, errors = validate_order(decoded)
        self.assertIsNone(enriched)
        self.assertTrue(errors[0].startswith("Malformed JSON payload"))

        dlq = build_dlq_event(decoded, errors, "orders", 1, 42)
        self.assertEqual(dlq["source_topic"], "orders")
        self.assertEqual(dlq["source_partition"], 1)
        self.assertEqual(dlq["source_offset"], 42)
        self.assertEqual(dlq["errors"], errors)

    def test_payment_approval_and_decline(self) -> None:
        ok_topic, ok_event = evaluate_payment(
            {"order_id": "ord-1", "customer_id": "c-1", "total_amount": 25.00}
        )
        self.assertEqual(ok_topic, PAYMENTS_COMPLETED_TOPIC)
        self.assertEqual(ok_event["status"], "completed")

        fail_topic, fail_event = evaluate_payment(
            {"order_id": "ord-2", "customer_id": "c-2", "total_amount": 150.00},
            max_amount=100.00,
        )
        self.assertEqual(fail_topic, PAYMENTS_FAILED_TOPIC)
        self.assertEqual(fail_event["status"], "failed")
        self.assertIn("exceeds limit", fail_event["reason"])

    def test_inventory_reservation_and_rejection(self) -> None:
        stock = {"coffee": 5}
        ok_topic, ok_event = evaluate_inventory(
            {"order_id": "ord-1", "customer_id": "c-1", "item": "coffee", "quantity": 3},
            stock,
        )
        self.assertEqual(ok_topic, INVENTORY_RESERVED_TOPIC)
        self.assertEqual(ok_event["remaining"], 2)
        self.assertEqual(stock["coffee"], 2)

        reject_topic, reject_event = evaluate_inventory(
            {"order_id": "ord-2", "customer_id": "c-2", "item": "coffee", "quantity": 4},
            stock,
        )
        self.assertEqual(reject_topic, INVENTORY_REJECTED_TOPIC)
        self.assertEqual(reject_event["available"], 2)
        self.assertEqual(stock["coffee"], 2)

    def test_sample_batch_covers_all_pipeline_outcomes(self) -> None:
        stock = dict(DEFAULT_INVENTORY)
        outcomes: set[str] = set()
        for raw in build_sample_orders():
            roundtripped = deserialize_json_safe(serialize_json(raw))
            enriched, errors = validate_order(roundtripped)
            if errors:
                outcomes.add("orders.dlq")
                continue
            assert enriched is not None
            pay_topic, pay_event = evaluate_payment(enriched)
            inv_topic, inv_event = evaluate_inventory(enriched, stock)
            outcomes.add(pay_topic)
            outcomes.add(inv_topic)
            self.assertTrue(format_notification(pay_topic, pay_event))
            self.assertTrue(format_notification(inv_topic, inv_event))

        self.assertEqual(
            outcomes,
            {
                "orders.dlq",
                PAYMENTS_COMPLETED_TOPIC,
                PAYMENTS_FAILED_TOPIC,
                INVENTORY_RESERVED_TOPIC,
                INVENTORY_REJECTED_TOPIC,
            },
        )


class TestStateStore(unittest.TestCase):
    def test_inventory_persists_across_reopen_without_reseeding_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "nested" / "pipeline_state.db"

            with StateStore(db_path) as store:
                store.seed_inventory({"coffee": 5, "tea": 3})
                topic, event, is_dup = store.process_inventory(
                    {
                        "order_id": "ord-1",
                        "customer_id": "c-1",
                        "item": "coffee",
                        "quantity": 2,
                    }
                )
                self.assertEqual(topic, INVENTORY_RESERVED_TOPIC)
                self.assertEqual(event["remaining"], 3)
                self.assertFalse(is_dup)
                store.mark_published(INVENTORY_GROUP, "ord-1")

            with StateStore(db_path) as reopened:
                reopened.seed_inventory({"coffee": 50, "tea": 40, "muffin": 10})
                self.assertEqual(
                    reopened.get_inventory(),
                    {"coffee": 3, "muffin": 10, "tea": 3},
                )

    def test_unpublished_outcome_replays_safely_without_double_decrement(self) -> None:
        with StateStore(":memory:") as store:
            store.seed_inventory({"coffee": 5})
            order = {
                "order_id": "ord-crash",
                "customer_id": "c-1",
                "item": "coffee",
                "quantity": 3,
            }
            first_topic, first_event, first_dup = store.process_inventory(order)
            self.assertEqual(first_topic, INVENTORY_RESERVED_TOPIC)
            self.assertFalse(first_dup)
            self.assertEqual(store.get_inventory()["coffee"], 2)
            self.assertEqual(store.get_pending_count(INVENTORY_GROUP), 1)

            # Simulate crash before mark_published/commit and replay
            retry_topic, retry_event, retry_dup = store.process_inventory(order)
            self.assertEqual(retry_topic, first_topic)
            self.assertEqual(retry_event, first_event)
            self.assertFalse(retry_dup)
            self.assertEqual(store.get_inventory()["coffee"], 2)

            store.mark_published(INVENTORY_GROUP, "ord-crash")
            self.assertEqual(store.get_pending_count(INVENTORY_GROUP), 0)

            dup_topic, dup_event, is_dup = store.process_inventory(order)
            self.assertEqual(dup_topic, first_topic)
            self.assertEqual(dup_event, first_event)
            self.assertTrue(is_dup)
            self.assertEqual(store.get_inventory()["coffee"], 2)

    def test_rejection_and_unknown_item_leave_stock_unchanged(self) -> None:
        with StateStore(":memory:") as store:
            store.seed_inventory({"muffin": 2})

            topic, event, is_dup = store.process_inventory(
                {"order_id": "ord-over", "customer_id": "c-1", "item": "muffin", "quantity": 5}
            )
            self.assertEqual(topic, INVENTORY_REJECTED_TOPIC)
            self.assertEqual(event["available"], 2)
            self.assertFalse(is_dup)
            self.assertEqual(store.get_inventory()["muffin"], 2)

            unknown_topic, unknown_event, _ = store.process_inventory(
                {"order_id": "ord-unk", "customer_id": "c-1", "item": "donut", "quantity": 1}
            )
            self.assertEqual(unknown_topic, INVENTORY_REJECTED_TOPIC)
            self.assertEqual(unknown_event["available"], 0)

    def test_payment_and_inventory_share_db_independently(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "shared.db"
            order = {
                "order_id": "ord-shared",
                "customer_id": "c-1",
                "item": "tea",
                "quantity": 2,
                "total_amount": 7.00,
            }
            with StateStore(db_path) as pay_store, StateStore(db_path) as inv_store:
                inv_store.seed_inventory({"tea": 10})

                pay_topic, pay_event, pay_dup = pay_store.process_payment(order)
                self.assertEqual(pay_topic, PAYMENTS_COMPLETED_TOPIC)
                self.assertEqual(pay_event["status"], "completed")
                self.assertFalse(pay_dup)
                pay_store.mark_published(PAYMENT_GROUP, "ord-shared")

                # Same order_id is still new to inventory-service
                inv_topic, inv_event, inv_dup = inv_store.process_inventory(order)
                self.assertEqual(inv_topic, INVENTORY_RESERVED_TOPIC)
                self.assertEqual(inv_event["remaining"], 8)
                self.assertFalse(inv_dup)
                inv_store.mark_published(INVENTORY_GROUP, "ord-shared")

                # Replaying payment returns duplicate; inventory stays at 8
                _, _, pay_dup_again = pay_store.process_payment(order)
                self.assertTrue(pay_dup_again)
                self.assertEqual(inv_store.get_inventory()["tea"], 8)

    def test_sample_batch_persisted_end_to_end(self) -> None:
        with StateStore(":memory:") as store:
            store.seed_inventory(DEFAULT_INVENTORY)
            outcomes: set[str] = set()
            for raw in build_sample_orders():
                enriched, errors = validate_order(deserialize_json_safe(serialize_json(raw)))
                if errors:
                    outcomes.add("orders.dlq")
                    continue
                assert enriched is not None
                pay_topic, _, pay_dup = store.process_payment(enriched)
                self.assertFalse(pay_dup)
                store.mark_published(PAYMENT_GROUP, enriched["order_id"])

                inv_topic, _, inv_dup = store.process_inventory(enriched)
                self.assertFalse(inv_dup)
                store.mark_published(INVENTORY_GROUP, enriched["order_id"])

                outcomes.add(pay_topic)
                outcomes.add(inv_topic)

            self.assertEqual(
                outcomes,
                {
                    "orders.dlq",
                    PAYMENTS_COMPLETED_TOPIC,
                    PAYMENTS_FAILED_TOPIC,
                    INVENTORY_RESERVED_TOPIC,
                    INVENTORY_REJECTED_TOPIC,
                },
            )
            self.assertEqual(store.get_pending_count(PAYMENT_GROUP), 0)
            self.assertEqual(store.get_pending_count(INVENTORY_GROUP), 0)
            self.assertEqual(store.get_inventory()["coffee"], 48)
            self.assertEqual(store.get_inventory()["croissant"], 17)
            self.assertEqual(store.get_inventory()["sandwich"], 3)
            self.assertEqual(store.get_inventory()["tea"], 39)
            self.assertEqual(store.get_inventory()["muffin"], 10)


class TestRiskModel(unittest.TestCase):
    def test_feature_vector_length_and_deterministic_order(self) -> None:
        order = {
            "order_id": "ord-feat",
            "customer_id": "c-1",
            "item": "coffee",
            "quantity": 2,
            "unit_price": 4.5,
            "total_amount": 9.0,
            "created_at": "2026-01-01T10:00:00+00:00",
        }
        features = extract_order_features(order, customer_order_count=3)
        self.assertEqual(len(features), len(FEATURE_NAMES))
        self.assertEqual(features[0], 2.0)
        self.assertEqual(features[6], 3.0)

    def test_model_scores_normal_lower_risk_than_extreme_outlier(self) -> None:
        model = train_risk_model()
        normal = {
            "order_id": "ord-norm",
            "customer_id": "c-1",
            "item": "coffee",
            "quantity": 2,
            "unit_price": 4.5,
            "total_amount": 9.0,
            "created_at": "2026-01-01T10:00:00+00:00",
        }
        outlier = {
            "order_id": "ord-out",
            "customer_id": "c-2",
            "item": "sandwich",
            "quantity": 12,
            "unit_price": 9.5,
            "total_amount": 114.0,
            "created_at": "2026-01-01T03:00:00+00:00",
        }
        normal_scored = score_order(model, normal, customer_order_count=1)
        outlier_scored = score_order(model, outlier, customer_order_count=0)

        self.assertLess(normal_scored["risk_score"], outlier_scored["risk_score"])
        self.assertTrue(outlier_scored["is_anomaly"])
        self.assertEqual(outlier_scored["risk_level"], "high")
        self.assertIn("[RISK ", format_notification(ORDERS_RISK_SCORED_TOPIC, outlier_scored))

    def test_model_save_load_and_risk_store_idempotency(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            model_path = Path(tmpdir) / "risk.joblib"
            model, loaded = load_or_train_risk_model(model_path)
            self.assertFalse(loaded)
            self.assertTrue(model_path.exists())

            reloaded, loaded_again = load_or_train_risk_model(model_path)
            self.assertTrue(loaded_again)
            save_risk_model(reloaded, model_path)

            order = {
                "order_id": "ord-ml-1",
                "customer_id": "c-ml",
                "item": "tea",
                "quantity": 1,
                "unit_price": 3.5,
                "total_amount": 3.5,
                "created_at": "2026-01-01T11:00:00+00:00",
            }
            self.assertEqual(validate_risk_order(order), [])
            self.assertTrue(validate_risk_order({"order_id": "x"}))

            with StateStore(":memory:") as store:
                topic, first_event, is_dup = store.process_risk_score(
                    order,
                    lambda o, count: score_order(reloaded, o, customer_order_count=count),
                )
                self.assertEqual(topic, ORDERS_RISK_SCORED_TOPIC)
                self.assertFalse(is_dup)
                self.assertEqual(first_event["customer_order_count"], 0)

                # Replay before mark_published returns same event without incrementing count
                _, retry_event, retry_dup = store.process_risk_score(
                    order,
                    lambda o, count: score_order(reloaded, o, customer_order_count=count),
                )
                self.assertFalse(retry_dup)
                self.assertEqual(retry_event, first_event)

                store.mark_published(RISK_GROUP, "ord-ml-1")
                _, dup_event, final_dup = store.process_risk_score(
                    order,
                    lambda o, count: score_order(reloaded, o, customer_order_count=count),
                )
                self.assertTrue(final_dup)
                self.assertEqual(dup_event, first_event)

                # Next order for same customer sees incremented velocity count=1
                next_order = {**order, "order_id": "ord-ml-2"}
                _, second_event, _ = store.process_risk_score(
                    next_order,
                    lambda o, count: score_order(reloaded, o, customer_order_count=count),
                )
                self.assertEqual(second_event["customer_order_count"], 1)


class TestDashboardServer(unittest.TestCase):
    def test_dashboard_auth_csrf_rate_limit_and_simulation(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "dash.db")
            model_path = str(Path(tmpdir) / "dash_model.joblib")
            backend = DashboardBackend(db_path=db_path, model_path=model_path)
            security = SecurityManager(username="admin", password="secret-password")
            server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(backend, security))
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()

            try:
                base = f"http://127.0.0.1:{port}"
                jar = http.cookiejar.CookieJar()
                opener = urllib.request.build_opener(
                    urllib.request.ProxyHandler({}),
                    urllib.request.HTTPCookieProcessor(jar),
                )

                # Unauthenticated /api/state -> 401
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    opener.open(f"{base}/api/state")
                self.assertEqual(ctx.exception.code, 401)
                ctx.exception.close()

                # Login page is public
                with opener.open(f"{base}/login") as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertEqual(resp.headers.get("X-Frame-Options"), "DENY")
                    self.assertEqual(resp.headers.get("X-Content-Type-Options"), "nosniff")
                    self.assertIn("Sign in", resp.read().decode("utf-8"))

                # Wrong password -> 401, and 6th attempt -> 429 rate limited
                for attempt in range(6):
                    bad_req = urllib.request.Request(
                        f"{base}/api/login",
                        data=json.dumps({"username": "admin", "password": "wrong"}).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with self.assertRaises(urllib.error.HTTPError) as bad_ctx:
                        opener.open(bad_req)
                    expected_code = 429 if attempt == 5 else 401
                    self.assertEqual(bad_ctx.exception.code, expected_code)
                    bad_ctx.exception.close()

                # Clear rate limit for valid login test
                security.clear_login_failures("127.0.0.1")

                login_req = urllib.request.Request(
                    f"{base}/api/login",
                    data=json.dumps({"username": "admin", "password": "secret-password"}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with opener.open(login_req) as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertTrue(json.loads(resp.read().decode("utf-8"))["authenticated"])

                with opener.open(f"{base}/") as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertIn("Kafka Orders Pipeline", resp.read().decode("utf-8"))

                with opener.open(f"{base}/api/state") as resp:
                    initial_state = json.loads(resp.read().decode("utf-8"))
                    csrf_token = initial_state["csrf_token"]
                    self.assertTrue(csrf_token)

                # POST without CSRF token -> 403
                no_csrf_req = urllib.request.Request(
                    f"{base}/api/reset",
                    data=b"{}",
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as csrf_ctx:
                    opener.open(no_csrf_req)
                self.assertEqual(csrf_ctx.exception.code, 403)
                csrf_ctx.exception.close()

                # Submit sample batch in simulation mode
                req = urllib.request.Request(
                    f"{base}/api/orders/sample-batch",
                    data=json.dumps({"mode": "simulate"}).encode("utf-8"),
                    headers={"Content-Type": "application/json", "X-CSRF-Token": csrf_token},
                    method="POST",
                )
                with opener.open(req) as resp:
                    batch_res = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(batch_res["submitted"], 7)

                # Submit raw poison pill
                poison_req = urllib.request.Request(
                    f"{base}/api/orders",
                    data=json.dumps({"mode": "simulate", "raw_payload": "{bad json"}).encode("utf-8"),
                    headers={"Content-Type": "application/json", "X-CSRF-Token": csrf_token},
                    method="POST",
                )
                with opener.open(poison_req) as resp:
                    poison_res = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(poison_res["outcomes"], [ORDERS_DLQ_TOPIC])

                with opener.open(f"{base}/api/state") as resp:
                    state = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(state["stats"]["dlq_count"], 3)
                    self.assertEqual(state["inventory"]["coffee"], 48)
                    self.assertGreater(state["stats"]["risk_high"], 0)

                # Reset state
                reset_req = urllib.request.Request(
                    f"{base}/api/reset",
                    data=b"{}",
                    headers={"Content-Type": "application/json", "X-CSRF-Token": csrf_token},
                    method="POST",
                )
                with opener.open(reset_req) as resp:
                    self.assertTrue(json.loads(resp.read().decode("utf-8"))["reset"])

                # Logout clears session
                logout_req = urllib.request.Request(
                    f"{base}/api/logout",
                    data=b"{}",
                    headers={"Content-Type": "application/json", "X-CSRF-Token": csrf_token},
                    method="POST",
                )
                with opener.open(logout_req) as resp:
                    self.assertFalse(json.loads(resp.read().decode("utf-8"))["authenticated"])

                with self.assertRaises(urllib.error.HTTPError) as post_logout:
                    opener.open(f"{base}/api/state")
                self.assertEqual(post_logout.exception.code, 401)
                post_logout.exception.close()
            finally:
                server.shutdown()
                server.server_close()
                backend.close()


if __name__ == "__main__":
    unittest.main()
