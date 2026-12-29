from datetime import date, timedelta

import numpy as np
import pytest

from amazingdata_service.strategy.pooled_forecast import (
    POOLED_FEATURE_NAMES,
    UniverseRow,
    build_pooled_dataset,
    cluster_robust_covariance,
    evaluate_pooled,
    fit_logistic_with_prior,
    forecast_pooled,
    parse_screener_payload,
    percentile_ranks,
    sample_universe,
    walk_forward_pooled,
)
from amazingdata_service.strategy.public_bars import DailyBar
from amazingdata_service.strategy.weekly_forecast import (
    FEATURE_NAMES,
    build_features,
    fit_logistic,
)


def _market_bars(count: int, seed: int = 3) -> tuple[DailyBar, ...]:
    rng = np.random.default_rng(seed)
    bars: list[DailyBar] = []
    price = 100.0
    day = date(2018, 1, 2)
    for _ in range(count):
        change = 0.0002 + 0.008 * rng.standard_normal()
        close = max(1.0, price * (1 + change))
        bars.append(DailyBar(day, price, close, max(price, close) * 1.003, min(price, close) * 0.997, 1e7))
        price = close
        day += timedelta(days=1)
    return tuple(bars)


def _stock_bars(count: int, market: tuple[DailyBar, ...], seed: int) -> tuple[DailyBar, ...]:
    rng = np.random.default_rng(seed)
    bars: list[DailyBar] = []
    price = 20.0
    for index in range(count):
        market_return = market[index].close / market[index - 1].close - 1 if index else 0.0
        change = 1.1 * market_return + 0.014 * rng.standard_normal()
        close = max(0.5, price * (1 + change))
        bars.append(
            DailyBar(
                market[index].trade_date,
                price,
                close,
                max(price, close) * 1.004,
                min(price, close) * 0.996,
                1e6 * (1 + 0.4 * abs(rng.standard_normal())),
            )
        )
        price = close
    return tuple(bars)


def _panels(stocks: int = 40, bars_count: int = 320):
    market = _market_bars(bars_count)
    panels = {}
    bars_by_code = {}
    for index in range(stocks):
        code = f"{300000 + index:06d}.SZ"
        bars = _stock_bars(bars_count, market, seed=100 + index)
        bars_by_code[code] = bars
        panels[code] = build_features(bars, market)
    return panels, bars_by_code


def test_pooled_dataset_adds_cross_sectional_and_breadth_columns() -> None:
    panels, bars_by_code = _panels()

    dataset = build_pooled_dataset(panels, bars_by_code, horizon=5)

    assert dataset.features.shape[1] == len(POOLED_FEATURE_NAMES)
    assert dataset.universe_size == 40
    assert len(dataset.unique_dates) > 200
    position = 50
    mask = dataset.date_positions == position
    ranks = dataset.features[mask, len(FEATURE_NAMES) : len(FEATURE_NAMES) + 6]
    breadth = dataset.features[mask, -4:]
    assert np.allclose(ranks.mean(axis=0), 0.0, atol=1e-9)
    assert np.allclose(breadth, breadth[0])
    assert 0.0 <= breadth[0, 0] <= 1.0
    assert 0.0 <= breadth[0, 1] <= 1.0
    assert breadth[0, 2] >= 0.0


def test_pooled_dataset_marks_the_last_horizon_rows_as_unlabelled() -> None:
    panels, bars_by_code = _panels(stocks=30, bars_count=200)

    dataset = build_pooled_dataset(panels, bars_by_code, horizon=5)

    assert int(np.isnan(dataset.labels).sum()) == 30 * 5
    assert sum(day is None for day in dataset.label_ends) == 30 * 5
    labelled = np.isfinite(dataset.labels)
    assert all(
        label_end is not None and label_end > day
        for day, label_end, keep in zip(
            dataset.dates, dataset.label_ends, labelled, strict=True
        )
        if keep
    )


def test_pooled_dataset_requires_enough_cross_sectional_members() -> None:
    panels, bars_by_code = _panels(stocks=10, bars_count=120)

    with pytest.raises(ValueError, match="cross-sectional"):
        build_pooled_dataset(panels, bars_by_code, horizon=5, min_cross_section=20)


def test_percentile_ranks_are_centered_and_tie_aware() -> None:
    ranks = percentile_ranks(np.array([1.0, 2.0, 3.0, 4.0]))
    tied = percentile_ranks(np.array([1.0, 1.0, 2.0]))

    assert ranks.tolist() == pytest.approx([-0.375, -0.125, 0.125, 0.375])
    assert tied[0] == tied[1]
    assert tied[2] > tied[0]


def test_pooled_walk_forward_uses_later_test_blocks() -> None:
    panels, bars_by_code = _panels()
    dataset = build_pooled_dataset(panels, bars_by_code, horizon=5)

    oos = walk_forward_pooled(
        dataset, min_train_dates=120, test_dates=20, embargo_dates=5
    )

    assert oos.folds
    assert all(fold.train_end < fold.test_start for fold in oos.folds)
    assert len(oos.labels) == sum(fold.test_rows for fold in oos.folds)
    assert len(oos.row_indices) == len(oos.labels)
    assert np.isfinite(oos.labels).all()


def test_pooled_walk_forward_rejects_a_short_history() -> None:
    panels, bars_by_code = _panels(stocks=25, bars_count=120)
    dataset = build_pooled_dataset(panels, bars_by_code, horizon=5)

    with pytest.raises(ValueError, match="too few"):
        walk_forward_pooled(dataset, min_train_dates=200, test_dates=20, embargo_dates=5)


def test_pooled_metrics_include_daily_and_regime_views() -> None:
    panels, bars_by_code = _panels()
    dataset = build_pooled_dataset(panels, bars_by_code, horizon=5)
    oos = walk_forward_pooled(
        dataset, min_train_dates=120, test_dates=20, embargo_dates=5
    )

    metrics = evaluate_pooled(dataset, oos, "300000.SZ")

    assert metrics.pooled.count == len(oos.labels)
    assert metrics.daily_dates > 0
    assert 0.0 <= metrics.daily_auc_mean <= 1.0
    assert metrics.target is not None
    assert len(metrics.regimes) == 2


def test_cluster_robust_covariance_is_symmetric_and_finite() -> None:
    rng = np.random.default_rng(4)
    features = rng.standard_normal((500, 3))
    labels = (features[:, 0] + 0.4 * rng.standard_normal(500) > 0).astype(float)
    model = fit_logistic(features, labels)

    covariance = cluster_robust_covariance(
        model, features, labels, np.arange(500) // 10
    )

    assert covariance.shape == (4, 4)
    assert np.allclose(covariance, covariance.T)
    assert np.isfinite(covariance).all()


def test_fit_logistic_with_prior_shrinks_toward_the_prior() -> None:
    rng = np.random.default_rng(12)
    features = rng.standard_normal((600, 3))
    labels = (features[:, 0] > 0).astype(float)
    base = fit_logistic(features, labels)
    prior = np.array([-5.0, 0.0, 0.0])

    strong = fit_logistic_with_prior(
        features, labels, base.mean, base.scale, prior, 0.0, prior_strength=1000.0
    )
    weak = fit_logistic_with_prior(
        features, labels, base.mean, base.scale, prior, 0.0, prior_strength=0.01
    )

    assert strong.coef[0] < 0.0
    assert weak.coef[0] > 0.0
    assert np.all((strong.predict_proba(features) > 0) & (strong.predict_proba(features) < 1))


def test_fit_logistic_with_prior_handles_a_single_class() -> None:
    rng = np.random.default_rng(13)
    features = rng.standard_normal((40, 2))
    labels = np.ones(40)
    mean = features.mean(axis=0)
    scale = features.std(axis=0)

    model = fit_logistic_with_prior(
        features, labels, mean, scale, np.zeros(2), 0.0, prior_strength=50.0
    )

    probability = model.predict_proba(features)
    assert np.all((probability >= 0) & (probability <= 1))


def test_pooled_forecast_returns_a_bounded_calibrated_probability() -> None:
    panels, bars_by_code = _panels(stocks=40, bars_count=500)
    dataset = build_pooled_dataset(panels, bars_by_code, horizon=5)

    result = forecast_pooled(
        dataset,
        "300000.SZ",
        horizon=5,
        min_train_dates=120,
        test_dates=20,
        embargo_dates=5,
    )

    assert 0.0 <= result.probability <= 1.0
    assert 0.0 <= result.raw_probability <= 1.0
    assert 0.0 <= result.interval_low <= result.interval_high <= 1.0
    assert result.feature_count == len(POOLED_FEATURE_NAMES)
    assert len(result.latest_features) == len(POOLED_FEATURE_NAMES)
    assert result.metrics.daily_dates > 0
    assert result.calibration_scope in {"target", "pooled", "transfer"}
    assert result.calibration_status in {"active", "base_rate"}
    assert 0.0 <= result.baseline_probability <= 1.0
    assert result.current_regime in {"low_vol", "high_vol"}
    assert result.conclusion


def test_pooled_forecast_rejects_an_unknown_target() -> None:
    panels, bars_by_code = _panels(stocks=25, bars_count=200)
    dataset = build_pooled_dataset(panels, bars_by_code, horizon=5)

    with pytest.raises(ValueError, match="not in the pooled dataset"):
        forecast_pooled(dataset, "999999.SZ", horizon=5, min_train_dates=80)


def test_parse_screener_payload_filters_non_a_shares_and_st() -> None:
    payload = {
        "data": {
            "list": [
                {"symbol": "SH600000", "name": "浦发银行", "market_capital": 10},
                {"symbol": "SZ000001", "name": "ST平安", "market_capital": 9},
                {"symbol": "SZ200001", "name": "B股样本", "market_capital": 8},
                {"symbol": "SZ300450", "name": "先导智能", "market_capital": 7},
                {"symbol": "SH688001", "name": "N新股", "market_capital": 6},
                {"symbol": "BJ830799", "name": "北交所样本", "market_capital": 5},
            ]
        }
    }

    rows = parse_screener_payload(payload)

    assert [row.code for row in rows] == ["600000.SH", "300450.SZ"]
    assert [row.rank for row in rows] == [1, 4]


def test_parse_screener_payload_keeps_size_and_listing_fields() -> None:
    payload = {
        "data": {
            "list": [
                {
                    "symbol": "SH600000",
                    "name": "浦发银行",
                    "market_capital": 10,
                    "float_market_capital": 8,
                    "amount": 3,
                    "issue_date_ts": "1600000000000",
                }
            ]
        }
    }

    row = parse_screener_payload(payload)[0]

    assert row.float_market_cap == pytest.approx(8.0)
    assert row.amount == pytest.approx(3.0)
    assert row.issue_date_ts == 1600000000000


def test_sample_universe_top_and_stratified_include_the_target() -> None:
    rows = tuple(
        UniverseRow(code=f"{index:06d}.SZ", name=f"股票{index}", rank=index, market_cap=0)
        for index in range(1, 21)
    )

    top = sample_universe(rows, 5, "999999.SZ")
    stratified = sample_universe(rows, 5, "999999.SZ", mode="stratified")

    assert [row.code for row in top[:5]] == [
        "000001.SZ",
        "000002.SZ",
        "000003.SZ",
        "000004.SZ",
        "000005.SZ",
    ]
    assert top[-1].code == "999999.SZ"
    assert stratified[0].code == "000001.SZ"
    assert stratified[-1].code == "999999.SZ"
    assert len(stratified) == 6
