"""Machine-learning anomaly/risk scoring model for validated order events.

Uses a scikit-learn ``Pipeline`` (``StandardScaler`` + ``IsolationForest``)
trained on normal cafe order patterns to score incoming orders in real time
without blocking the payment or inventory branches.
"""

from datetime import datetime
import math
from pathlib import Path
import random
from typing import Any

import joblib
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from config import RISK_MODEL_PATH
from schemas import CATALOG_ITEMS, utc_now_iso

MODEL_VERSION = "isolation-forest-v1"
SORTED_CATALOG_ITEMS: tuple[str, ...] = tuple(sorted(CATALOG_ITEMS))
FEATURE_NAMES: tuple[str, ...] = (
    "quantity",
    "unit_price",
    "total_amount",
    "log_total_amount",
    "hour_sin",
    "hour_cos",
    "customer_order_count",
    *(f"item_{name}" for name in SORTED_CATALOG_ITEMS),
)

_BASELINE_CATALOG: dict[str, tuple[float, float, int, int]] = {
    # item: (min_price, max_price, min_qty, max_qty)
    "coffee": (3.50, 5.50, 1, 4),
    "tea": (3.00, 4.50, 1, 3),
    "croissant": (3.25, 4.75, 1, 4),
    "sandwich": (8.00, 11.00, 1, 3),
    "muffin": (2.75, 4.25, 1, 4),
}


def _parse_hour(created_at: Any) -> float:
    if isinstance(created_at, str) and created_at.strip():
        try:
            return float(datetime.fromisoformat(created_at.replace("Z", "+00:00")).hour)
        except ValueError:
            pass
    return 12.0


def extract_order_features(
    order: dict[str, Any],
    customer_order_count: int = 0,
) -> list[float]:
    """Convert a validated order dict into a fixed-order numeric feature vector."""
    quantity = float(order["quantity"])
    unit_price = float(order["unit_price"])
    total_amount = float(order["total_amount"])
    hour = _parse_hour(order.get("created_at"))
    angle = 2.0 * math.pi * (hour / 24.0)
    item = str(order.get("item", ""))

    return [
        quantity,
        unit_price,
        total_amount,
        math.log1p(max(0.0, total_amount)),
        math.sin(angle),
        math.cos(angle),
        float(max(0, customer_order_count)),
        *(1.0 if item == catalog_item else 0.0 for catalog_item in SORTED_CATALOG_ITEMS),
    ]


def generate_training_orders(
    n_samples: int = 600,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """Generate synthetic baseline cafe orders for training the anomaly detector."""
    rng = random.Random(seed)
    items = list(SORTED_CATALOG_ITEMS)
    orders: list[dict[str, Any]] = []
    for idx in range(n_samples):
        item = rng.choice(items)
        min_p, max_p, min_q, max_q = _BASELINE_CATALOG[item]
        quantity = rng.randint(min_q, max_q)
        unit_price = round(rng.uniform(min_p, max_p), 2)
        hour = rng.randint(7, 20)
        orders.append(
            {
                "order_id": f"train-{idx:04d}",
                "customer_id": f"customer-{rng.randint(1, 50):03d}",
                "item": item,
                "quantity": quantity,
                "unit_price": unit_price,
                "total_amount": round(quantity * unit_price, 2),
                "created_at": f"2026-01-01T{hour:02d}:00:00+00:00",
                "customer_order_count": rng.randint(0, 6),
            }
        )
    return orders


def train_risk_model(
    orders: list[dict[str, Any]] | None = None,
    contamination: float = 0.03,
    random_state: int = 42,
) -> Pipeline:
    """Fit a StandardScaler + IsolationForest pipeline on order feature vectors."""
    training_orders = orders if orders is not None else generate_training_orders()
    features = [
        extract_order_features(
            order,
            customer_order_count=int(order.get("customer_order_count", 0)),
        )
        for order in training_orders
    ]
    pipeline = Pipeline(
        steps=[
            ("scaler", StandardScaler()),
            (
                "model",
                IsolationForest(
                    n_estimators=150,
                    contamination=contamination,
                    random_state=random_state,
                ),
            ),
        ]
    )
    pipeline.fit(features)
    return pipeline


def save_risk_model(model: Pipeline, path: str | Path = RISK_MODEL_PATH) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, target)
    return target


def load_risk_model(path: str | Path = RISK_MODEL_PATH) -> Pipeline:
    return joblib.load(Path(path))


def load_or_train_risk_model(path: str | Path = RISK_MODEL_PATH) -> tuple[Pipeline, bool]:
    """Load an existing model artifact, or train and persist one if missing."""
    target = Path(path)
    if target.exists():
        return load_risk_model(target), True
    model = train_risk_model()
    save_risk_model(model, target)
    return model, False


def score_order(
    model: Pipeline,
    order: dict[str, Any],
    customer_order_count: int = 0,
) -> dict[str, Any]:
    """Score a validated order and return an `orders.risk_scored` event payload."""
    features = [extract_order_features(order, customer_order_count=customer_order_count)]
    raw_decision = float(model.decision_function(features)[0])
    is_anomaly = int(model.predict(features)[0]) == -1

    # IsolationForest decision_function is positive for inliers and negative for outliers.
    exponent = max(-30.0, min(30.0, 5.0 * raw_decision))
    risk_score = 1.0 / (1.0 + math.exp(exponent))

    if is_anomaly or risk_score >= 0.70:
        risk_level = "high"
    elif risk_score >= 0.45:
        risk_level = "medium"
    else:
        risk_level = "low"

    return {
        "order_id": order["order_id"],
        "customer_id": order["customer_id"],
        "total_amount": round(float(order["total_amount"]), 2),
        "risk_score": round(risk_score, 4),
        "risk_level": risk_level,
        "is_anomaly": is_anomaly,
        "customer_order_count": customer_order_count,
        "model_version": MODEL_VERSION,
        "scored_at": utc_now_iso(),
    }
