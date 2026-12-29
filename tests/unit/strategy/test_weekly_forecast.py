from datetime import date, timedelta

import numpy as np
import pytest

from amazingdata_service.strategy.public_bars import DailyBar
from amazingdata_service.strategy.weekly_forecast import (
    FEATURE_NAMES,
    TrainingData,
    align_training,
    auc_score,
    block_bootstrap_interval,
    build_features,
    build_labels,
    calibration_bins,
    evaluate,
    fit_logistic,
    fit_platt,
    forecast,
    walk_forward,
)


def _bars(count: int, *, seed: int = 7, drift: float = 0.0004) -> tuple[DailyBar, ...]:
    rng = np.random.default_rng(seed)
    bars: list[DailyBar] = []
    price = 10.0
    day = date(2015, 1, 5)
    for _ in range(count):
        daily = drift + 0.012 * rng.standard_normal()
        open_price = price
        close = max(0.1, price * (1 + daily))
        high = max(open_price, close) * (1 + 0.004)
        low = min(open_price, close) * (1 - 0.004)
        volume = 1_000_000 * (1 + 0.3 * abs(rng.standard_normal()))
        bars.append(DailyBar(day, open_price, close, high, low, volume))
        price = close
        day += timedelta(days=1)
    return tuple(bars)


def _training_data(count: int = 900, features: int = 3, seed: int = 11) -> TrainingData:
    rng = np.random.default_rng(seed)
    matrix = rng.standard_normal((count, features))
    logits = 0.9 * matrix[:, 0] - 0.4 * matrix[:, 1]
    labels = (rng.random(count) < 1 / (1 + np.exp(-logits))).astype(float)
    return TrainingData(
        features=matrix,
        labels=labels,
        dates=tuple(date(2015, 1, 5) + timedelta(days=index) for index in range(count)),
        bar_indices=tuple(range(count)),
    )


def test_build_labels_uses_only_the_close_after_the_horizon() -> None:
    closes = [10, 11, 12, 11, 13, 14, 15]
    bars = tuple(
        DailyBar(date(2024, 1, 1) + timedelta(days=index), value, value, value, value, 1)
        for index, value in enumerate(closes)
    )

    labels = build_labels(bars, horizon=2)

    assert labels[:5].tolist() == [1.0, 0.0, 1.0, 1.0, 1.0]
    assert np.isnan(labels[5:]).all()


def test_build_features_is_causal() -> None:
    bars = _bars(320)
    market = _bars(320, seed=19, drift=0.0002)
    panel = build_features(bars, market)
    changed = list(bars)
    for index in range(200, len(changed)):
        bar = changed[index]
        changed[index] = DailyBar(
            bar.trade_date, bar.open * 3, bar.close * 3, bar.high * 3, bar.low * 3, bar.volume
        )
    changed_panel = build_features(tuple(changed), market)

    cutoff = bars[199].trade_date
    original = {
        day: row for day, row in zip(panel.dates, panel.values, strict=True) if day <= cutoff
    }
    altered = {
        day: row
        for day, row in zip(changed_panel.dates, changed_panel.values, strict=True)
        if day <= cutoff
    }
    assert original.keys() == altered.keys()
    for day, row in original.items():
        assert np.allclose(row, altered[day])


def test_build_features_returns_the_registered_columns() -> None:
    panel = build_features(_bars(200), _bars(200, seed=19))

    assert panel.values.shape[1] == len(FEATURE_NAMES)
    assert np.isfinite(panel.values).all()
    assert len(panel.dates) == len(panel.bar_indices)


def test_align_training_drops_rows_without_a_known_label() -> None:
    bars = _bars(200)
    panel = build_features(bars, _bars(200, seed=19))
    labels = build_labels(bars, horizon=5)

    data = align_training(panel, labels)

    assert len(data.labels) == len(panel.dates) - 5
    assert data.bar_indices[-1] == panel.bar_indices[-1] - 5


def test_fit_logistic_learns_a_separable_signal() -> None:
    rng = np.random.default_rng(11)
    features = rng.standard_normal((900, 2))
    labels = (features[:, 0] > 0).astype(float)

    model = fit_logistic(features, labels)
    probability = model.predict_proba(features)

    assert probability.shape == (900,)
    assert np.all((probability > 0) & (probability < 1))
    accuracy = np.mean((probability >= 0.5) == labels)
    assert accuracy > 0.90


def test_fit_logistic_handles_a_single_class() -> None:
    rng = np.random.default_rng(3)
    features = rng.standard_normal((40, 2))
    labels = np.ones(40)

    probability = fit_logistic(features, labels).predict_proba(features)

    assert np.all((probability >= 0) & (probability <= 1))


def test_walk_forward_keeps_an_embargo_between_train_and_test() -> None:
    data = _training_data(1000)

    result = walk_forward(data, min_train=300, test_size=20, embargo=5)

    assert result.folds
    assert all(fold.train_end == fold.test_start - 5 for fold in result.folds)
    assert all(fold.train_end < fold.test_start for fold in result.folds)
    assert len(result.probabilities) == 700
    assert result.probabilities.shape == result.labels.shape


def test_walk_forward_rejects_a_short_history() -> None:
    data = _training_data(100)

    with pytest.raises(ValueError, match="too few"):
        walk_forward(data, min_train=300, test_size=20, embargo=5)


def test_auc_score_handles_ties_and_majority_classes() -> None:
    assert auc_score([0.1, 0.2, 0.8, 0.9], [0, 0, 1, 1]) == 1.0
    assert auc_score([0.5, 0.5, 0.5, 0.5], [0, 0, 1, 1]) == 0.5
    assert auc_score([0.3, 0.3], [1, 1]) == 0.5


def test_evaluate_reports_discrimination_and_thresholds() -> None:
    probabilities = np.array([0.05, 0.20, 0.80, 0.95])
    labels = np.array([0.0, 0.0, 1.0, 1.0])

    metrics = evaluate(probabilities, labels)

    assert metrics.auc == 1.0
    assert metrics.accuracy == 1.0
    assert metrics.brier == pytest.approx(0.02125)
    assert metrics.base_rate == 0.5
    high = next(item for item in metrics.thresholds if item.threshold == 0.60)
    assert high.count == 2
    assert high.hit_rate == 1.0


def test_evaluate_scores_an_inverted_model_below_half() -> None:
    probabilities = np.array([0.9, 0.8, 0.2, 0.1])
    labels = np.array([0.0, 0.0, 1.0, 1.0])

    assert evaluate(probabilities, labels).auc == 0.0


def test_calibration_bins_cover_every_prediction() -> None:
    rng = np.random.default_rng(5)
    probabilities = rng.random(200)
    labels = (rng.random(200) < probabilities).astype(float)

    rows = calibration_bins(probabilities, labels, bins=6)

    assert sum(row.count for row in rows) == 200
    assert all(0 <= row.mean_probability <= 1 for row in rows)


def test_fit_platt_activates_for_a_positive_oos_signal() -> None:
    rng = np.random.default_rng(8)
    logits = np.linspace(-2, 2, 600)
    labels = (rng.random(600) < 1 / (1 + np.exp(-logits))).astype(float)

    calibrator = fit_platt(logits, labels, base_rate=float(labels.mean()))

    assert calibrator.status == "active"
    assert calibrator.slope > 0
    calibrated = calibrator.predict(np.array([-2.0, 0.0, 2.0]))
    assert calibrated[0] < calibrated[1] < calibrated[2]


def test_fit_platt_shrinks_to_the_base_rate_without_skill() -> None:
    rng = np.random.default_rng(9)
    logits = np.linspace(-2, 2, 600)
    labels = (rng.random(600) < 1 / (1 + np.exp(logits))).astype(float)

    calibrator = fit_platt(logits, labels, base_rate=float(labels.mean()))

    assert calibrator.status == "base_rate"
    assert calibrator.predict(np.array([-3.0, 3.0])).tolist() == pytest.approx(
        [float(labels.mean()), float(labels.mean())]
    )


def test_block_bootstrap_is_reproducible_and_bounded() -> None:
    data = _training_data(400)
    rng = np.random.default_rng(8)
    logits = np.linspace(-2, 2, 600)
    calibrator = fit_platt(
        logits,
        (rng.random(600) < 1 / (1 + np.exp(-logits))).astype(float),
        base_rate=0.5,
    )

    first = block_bootstrap_interval(
        data, data.features[-1], calibrator, replicates=30, seed=7
    )
    second = block_bootstrap_interval(
        data, data.features[-1], calibrator, replicates=30, seed=7
    )

    assert first == second
    assert 0 <= first[0] <= first[1] <= 1


def test_forecast_produces_a_calibrated_probability_and_interval() -> None:
    bars = _bars(1100)
    market = _bars(1100, seed=19, drift=0.0002)

    result = forecast(bars, market, horizon=5, min_train=750, bootstrap=20)

    assert result.as_of == bars[-1].trade_date
    assert result.history_end == bars[-1].trade_date
    assert 0 <= result.probability <= 1
    assert 0 <= result.raw_probability <= 1
    assert 0 <= result.interval_low <= result.interval_high <= 1
    assert result.fold_count > 0
    assert result.oos_count > 0
    assert 0 <= result.metrics.auc <= 1
    assert result.calibration_status in {"active", "base_rate"}
    assert result.conclusion


def test_forecast_rejects_a_history_too_short_for_validation() -> None:
    bars = _bars(120)
    market = _bars(120, seed=19)

    with pytest.raises(ValueError, match="too few"):
        forecast(bars, market, horizon=5, min_train=100)
