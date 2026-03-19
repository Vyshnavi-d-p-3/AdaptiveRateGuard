"""
AdaptiveRateGuard — ML Prediction Layer
----------------------------------------
Uses a gradient boosting model (scikit-learn GradientBoostingRegressor)
to predict request traffic for the next window based on historical patterns.

The predictor runs as a sidecar process and writes adjusted thresholds
to Redis, which the Go gRPC server reads before each rate limit decision.
This allows thresholds to adapt before a spike hits — reducing false
rejections compared to static baselines.

Usage:
    python predictor.py --redis-url redis://localhost:6379 \
                        --history-file data/traffic_history.json \
                        --poll-interval 30
"""

import argparse
import json
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

import numpy as np
import redis
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.preprocessing import StandardScaler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [predictor] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)


@dataclass
class TrafficWindow:
    """A single observation: request count in a time window."""
    timestamp: float   # Unix seconds, start of window
    endpoint: str
    count: int


class TrafficPredictor:
    """
    Trains a per-endpoint GradientBoostingRegressor on historical
    traffic windows and predicts the next window's request count.

    Features used:
        - hour of day (0–23)          captures daily patterns
        - day of week (0–6)           captures weekly patterns
        - rolling mean (last 5 windows)
        - rolling std  (last 5 windows)
        - last window count           short-term momentum

    If predicted count exceeds the static limit by a configurable
    multiplier, the threshold is raised preemptively.
    """

    MULTIPLIER_THRESHOLD = 0.80  # raise limit if predicted > 80% of static
    SCALE_FACTOR = 1.35          # multiply static limit by this on predicted spike

    def __init__(self):
        self.models: Dict[str, GradientBoostingRegressor] = {}
        self.scalers: Dict[str, StandardScaler] = {}
        self.history: Dict[str, List[TrafficWindow]] = {}

    def ingest(self, windows: List[TrafficWindow]) -> None:
        """Add new observations to the history buffer."""
        for w in windows:
            self.history.setdefault(w.endpoint, []).append(w)

    def _features(self, endpoint: str) -> np.ndarray:
        """Build feature matrix from the history for a single endpoint."""
        series = sorted(self.history[endpoint], key=lambda x: x.timestamp)
        counts = np.array([w.count for w in series], dtype=float)
        rows = []

        for i in range(5, len(counts)):
            ts = series[i].timestamp
            dt = time.gmtime(ts)
            window_slice = counts[i-5:i]
            rows.append([
                dt.tm_hour,
                dt.tm_wday,
                window_slice.mean(),
                window_slice.std(),
                counts[i-1],
                counts[i],   # target (last column)
            ])

        return np.array(rows)

    def train(self) -> None:
        """(Re-)train a model for each endpoint with sufficient history."""
        for endpoint, _ in self.history.items():
            data = self._features(endpoint)
            if len(data) < 10:
                log.info(f"Skipping {endpoint}: insufficient history ({len(data)} samples)")
                continue

            X, y = data[:, :-1], data[:, -1]
            scaler = StandardScaler()
            X_scaled = scaler.fit_transform(X)

            model = GradientBoostingRegressor(
                n_estimators=100,
                learning_rate=0.1,
                max_depth=3,
                random_state=42,
            )
            model.fit(X_scaled, y)

            self.models[endpoint] = model
            self.scalers[endpoint] = scaler
            log.info(f"Trained model for {endpoint} on {len(y)} samples")

    def predict_next(self, endpoint: str) -> float:
        """
        Predict the request count for the next window.
        Returns -1 if no model is available for this endpoint.
        """
        if endpoint not in self.models:
            return -1.0

        series = sorted(self.history[endpoint], key=lambda x: x.timestamp)
        if len(series) < 5:
            return -1.0

        counts = np.array([w.count for w in series[-5:]], dtype=float)
        now = time.time()
        dt = time.gmtime(now)
        features = np.array([[
            dt.tm_hour,
            dt.tm_wday,
            counts.mean(),
            counts.std(),
            counts[-1],
        ]])

        scaled = self.scalers[endpoint].transform(features)
        prediction = float(self.models[endpoint].predict(scaled)[0])
        return max(0.0, prediction)

    def adjusted_limit(self, endpoint: str, static_limit: int) -> int:
        """
        Return the rate limit to use for the next window.
        If predicted traffic exceeds MULTIPLIER_THRESHOLD * static_limit,
        scale up the limit to reduce false rejections.
        """
        predicted = self.predict_next(endpoint)
        if predicted < 0:
            return static_limit  # no model yet, use static

        threshold = self.MULTIPLIER_THRESHOLD * static_limit
        if predicted > threshold:
            adjusted = int(static_limit * self.SCALE_FACTOR)
            log.info(
                f"{endpoint}: predicted={predicted:.0f} > threshold={threshold:.0f}, "
                f"raising limit {static_limit} → {adjusted}"
            )
            return adjusted

        return static_limit


def load_history(path: Path) -> List[TrafficWindow]:
    """Load historical traffic windows from a JSON file."""
    if not path.exists():
        log.warning(f"History file {path} not found, starting fresh")
        return []

    with open(path) as f:
        raw = json.load(f)

    return [
        TrafficWindow(
            timestamp=r["timestamp"],
            endpoint=r["endpoint"],
            count=r["count"],
        )
        for r in raw
    ]


def push_thresholds(rdb: redis.Redis, predictor: TrafficPredictor, static_limits: Dict[str, int]) -> None:
    """Write adjusted thresholds to Redis for the Go server to read."""
    for endpoint, static_limit in static_limits.items():
        adjusted = predictor.adjusted_limit(endpoint, static_limit)
        key = f"rl:threshold:{endpoint}"
        rdb.setex(key, 120, adjusted)  # TTL 2 minutes — refreshed every poll cycle
        log.info(f"Pushed threshold for {endpoint}: {adjusted} (static: {static_limit})")


def main():
    parser = argparse.ArgumentParser(description="AdaptiveRateGuard ML Predictor")
    parser.add_argument("--redis-url",      default="redis://localhost:6379")
    parser.add_argument("--history-file",   default="data/traffic_history.json")
    parser.add_argument("--poll-interval",  type=int, default=30, help="seconds between prediction cycles")
    parser.add_argument("--retrain-every",  type=int, default=10, help="retrain every N poll cycles")
    args = parser.parse_args()

    rdb = redis.from_url(args.redis_url)
    predictor = TrafficPredictor()

    # Static limits (could also be read from Redis/config)
    static_limits = {
        "/api/v1/search":   500,
        "/api/v1/checkout": 100,
        "/api/v1/auth":     200,
    }

    history = load_history(Path(args.history_file))
    predictor.ingest(history)
    predictor.train()

    cycle = 0
    log.info(f"Starting prediction loop (poll every {args.poll_interval}s)")

    while True:
        time.sleep(args.poll_interval)
        cycle += 1

        # Collect recent traffic from Redis (set by the Go server)
        for endpoint in static_limits:
            key = f"rl:traffic:{endpoint}"
            count = rdb.get(key)
            if count:
                predictor.ingest([TrafficWindow(
                    timestamp=time.time(),
                    endpoint=endpoint,
                    count=int(count),
                )])

        if cycle % args.retrain_every == 0:
            predictor.train()

        push_thresholds(rdb, predictor, static_limits)


if __name__ == "__main__":
    main()
