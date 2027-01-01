"""Train and persist the order anomaly-detection model."""

import argparse

from config import RISK_MODEL_PATH, configure_logging
from producer import build_sample_orders
from risk_model import generate_training_orders, save_risk_model, score_order, train_risk_model
from schemas import validate_order


def main() -> None:
    parser = argparse.ArgumentParser(description="Train the IsolationForest order risk model.")
    parser.add_argument(
        "--samples",
        type=int,
        default=600,
        help="Number of synthetic baseline orders to generate (default: 600)",
    )
    parser.add_argument(
        "--output",
        default=RISK_MODEL_PATH,
        help=f"Output path for the trained joblib artifact (default: {RISK_MODEL_PATH})",
    )
    args = parser.parse_args()

    logger = configure_logging("train-model")
    training_orders = generate_training_orders(n_samples=args.samples)
    model = train_risk_model(training_orders)
    saved_path = save_risk_model(model, args.output)
    logger.info("Trained IsolationForest on %d orders -> %s", len(training_orders), saved_path)

    for raw in build_sample_orders():
        enriched, errors = validate_order(raw)
        if errors or enriched is None:
            continue
        scored = score_order(model, enriched)
        logger.info(
            "Sample check order=%s item=%s qty=%d total=$%.2f -> risk=%s score=%.4f anomaly=%s",
            scored["order_id"],
            enriched["item"],
            enriched["quantity"],
            scored["total_amount"],
            scored["risk_level"].upper(),
            scored["risk_score"],
            scored["is_anomaly"],
        )


if __name__ == "__main__":
    main()
