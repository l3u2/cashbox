"""Cross-sectional pooled model for the weekly up-probability research tool.

The single-stock model in :mod:`weekly_forecast` is limited to roughly 500
independent weekly observations. This module pools a size-stratified A-share
universe, adds cross-sectional rank and breadth features, and validates by
date so that every test block starts strictly after its training labels end.

The pooled model is deliberately still a regularized logistic regression. With
hundreds of thousands of rows it is well identified, and it keeps the output
calibratable and explainable. It is research output, not an order.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from math import ceil, log, sqrt
from typing import Any

import numpy as np

from amazingdata_service.strategy.public_bars import DailyBar
from amazingdata_service.strategy.weekly_forecast import (
    FEATURE_NAMES,
    FeaturePanel,
    LogisticModel,
    Metrics,
    PlattCalibrator,
    auc_score,
    build_labels,
    evaluate,
    fit_logistic,
    fit_platt,
)

_RANK_SOURCES = (
    ("cs_ret_5", "ret_5"),
    ("cs_ret_20", "ret_20"),
    ("cs_ret_60", "ret_60"),
    ("cs_vol_20", "vol_20"),
    ("cs_volume_ratio_5_20", "volume_ratio_5_20"),
    ("cs_range_pos_20", "range_pos_20"),
)
_BREADTH_NAMES = (
    "breadth_up_5",
    "breadth_above_ma20",
    "dispersion_ret_20",
    "mean_ret_5",
)
POOLED_FEATURE_NAMES = FEATURE_NAMES + tuple(name for name, _ in _RANK_SOURCES) + _BREADTH_NAMES
_BASE_INDEX = {name: index for index, name in enumerate(FEATURE_NAMES)}
_MARKET_VOL_INDEX = FEATURE_NAMES.index("market_vol_20")
_RET_5_INDEX = FEATURE_NAMES.index("ret_5")
_RET_20_INDEX = FEATURE_NAMES.index("ret_20")
_MA20_GAP_INDEX = FEATURE_NAMES.index("ma20_gap")

DEFAULT_MIN_TRAIN_DATES = 750
DEFAULT_TEST_DATES = 20
DEFAULT_EMBARGO_DATES = 5
DEFAULT_MIN_CROSS_SECTION = 20


@dataclass(frozen=True, slots=True)
class PooledDataset:
    codes: tuple[str, ...]
    dates: tuple[date, ...]
    date_positions: np.ndarray
    label_ends: tuple[date | None, ...]
    features: np.ndarray
    labels: np.ndarray
    unique_dates: tuple[date, ...]
    feature_names: tuple[str, ...]
    universe_size: int


@dataclass(frozen=True, slots=True)
class PooledFold:
    train_end: date
    test_start: date
    test_end: date
    train_rows: int
    test_rows: int


@dataclass(frozen=True, slots=True)
class PooledOOS:
    row_indices: np.ndarray
    logits: np.ndarray
    probabilities: np.ndarray
    labels: np.ndarray
    folds: tuple[PooledFold, ...]
    transfer_row_indices: np.ndarray | None = None
    transfer_logits: np.ndarray | None = None
    transfer_probabilities: np.ndarray | None = None
    transfer_labels: np.ndarray | None = None


@dataclass(frozen=True, slots=True)
class RegimeMetrics:
    label: str
    count: int
    auc: float
    base_rate: float


@dataclass(frozen=True, slots=True)
class PooledMetrics:
    pooled: Metrics
    daily_auc_mean: float
    daily_auc_std: float
    daily_auc_positive_rate: float
    daily_dates: int
    target: Metrics | None
    transfer: Metrics | None
    recent: Metrics | None
    recent_target: Metrics | None
    recent_transfer: Metrics | None
    volatility_median: float
    transfer_volatility_median: float | None
    regimes: tuple[RegimeMetrics, ...]
    transfer_regimes: tuple[RegimeMetrics, ...]


@dataclass(frozen=True, slots=True)
class PooledForecast:
    target_code: str
    as_of: date
    history_start: date
    history_end: date
    universe_size: int
    training_rows: int
    feature_count: int
    horizon: int
    oos_count: int
    fold_count: int
    metrics: PooledMetrics
    calibration_scope: str
    calibration_status: str
    raw_probability: float
    probability: float
    interval_low: float
    interval_high: float
    baseline_probability: float
    baseline_interval_low: float
    baseline_interval_high: float
    baseline_calibration_status: str
    transfer_available: bool
    prior_strength: float
    transfer_feature_count: int
    latest_features: dict[str, float]
    feature_drift: tuple[tuple[str, float], ...]
    current_regime: str
    current_regime_auc: float | None
    current_regime_count: int
    conclusion: str


def build_pooled_dataset(
    panels: Mapping[str, FeaturePanel],
    bars_by_code: Mapping[str, Sequence[DailyBar]],
    horizon: int,
    *,
    min_cross_section: int = DEFAULT_MIN_CROSS_SECTION,
) -> PooledDataset:
    """Join stock panels by date and add rank, breadth, and dispersion features."""

    if min_cross_section < 2:
        raise ValueError("min_cross_section must be at least 2")
    grouped: dict[date, list[tuple[str, np.ndarray, float, date | None]]] = {}
    codes = sorted(panels)
    for code in codes:
        panel = panels[code]
        bars = bars_by_code[code]
        labels = build_labels(bars, horizon)
        for position, bar_index in enumerate(panel.bar_indices):
            value = labels[bar_index]
            label = float(value) if np.isfinite(value) else float("nan")
            label_end = bars[bar_index + horizon].trade_date if np.isfinite(value) else None
            grouped.setdefault(panel.dates[position], []).append(
                (code, panel.values[position], label, label_end)
            )
    unique_dates = tuple(sorted(day for day, rows in grouped.items() if len(rows) >= min_cross_section))
    if not unique_dates:
        raise ValueError("no date has enough cross-sectional members")
    all_features: list[np.ndarray] = []
    row_codes: list[str] = []
    row_dates: list[date] = []
    row_date_positions: list[int] = []
    row_label_ends: list[date | None] = []
    labels: list[float] = []
    for date_position, day in enumerate(unique_dates):
        rows = sorted(grouped[day], key=lambda item: item[0])
        base = np.vstack([row[1] for row in rows])
        rank_columns = [
            percentile_ranks(base[:, _BASE_INDEX[source]]) for _, source in _RANK_SOURCES
        ]
        ret_5 = base[:, _RET_5_INDEX]
        ret_20 = base[:, _RET_20_INDEX]
        ma20_gap = base[:, _MA20_GAP_INDEX]
        breadth = np.column_stack(
            [
                np.full(len(rows), float(np.mean(ret_5 > 0))),
                np.full(len(rows), float(np.mean(ma20_gap > 0))),
                np.full(len(rows), float(np.std(ret_20, ddof=0))),
                np.full(len(rows), float(np.mean(ret_5))),
            ]
        )
        extended = np.column_stack([base, *rank_columns, breadth])
        if extended.shape[1] != len(POOLED_FEATURE_NAMES):
            raise ValueError("pooled feature width does not match the registered names")
        for row_index, (code, _features, label, label_end) in enumerate(rows):
            all_features.append(extended[row_index])
            row_codes.append(code)
            row_dates.append(day)
            row_date_positions.append(date_position)
            row_label_ends.append(label_end)
            labels.append(label)
    return PooledDataset(
        codes=tuple(row_codes),
        dates=tuple(row_dates),
        date_positions=np.array(row_date_positions, dtype=np.int64),
        label_ends=tuple(row_label_ends),
        features=np.vstack(all_features),
        labels=np.array(labels, dtype=float),
        unique_dates=unique_dates,
        feature_names=POOLED_FEATURE_NAMES,
        universe_size=len(set(row_codes)),
    )


def percentile_ranks(values: np.ndarray) -> np.ndarray:
    """Return tie-aware percentile ranks centered on zero."""

    array = np.asarray(values, dtype=float)
    count = array.size
    if count == 0:
        return array.copy()
    order = np.argsort(array, kind="mergesort")
    ordered = array[order]
    ranks = np.empty(count, dtype=float)
    start = 0
    while start < count:
        end = start
        while end + 1 < count and ordered[end + 1] == ordered[start]:
            end += 1
        average = (start + end) / 2
        ranks[order[start : end + 1]] = average
        start = end + 1
    return (ranks + 0.5) / count - 0.5


def walk_forward_pooled(
    dataset: PooledDataset,
    *,
    min_train_dates: int = DEFAULT_MIN_TRAIN_DATES,
    test_dates: int = DEFAULT_TEST_DATES,
    embargo_dates: int = DEFAULT_EMBARGO_DATES,
    l2: float = 1.0,
    transfer_code: str | None = None,
    prior_strength: float = 50.0,
) -> PooledOOS:
    """Train by date and test only on later dates with fully known labels."""

    if min_train_dates < 60:
        raise ValueError("min_train_dates must be at least 60")
    if test_dates < 1 or embargo_dates < 1:
        raise ValueError("test_dates and embargo_dates must be positive")
    unique = dataset.unique_dates
    if len(unique) < min_train_dates + test_dates + embargo_dates:
        raise ValueError(
            f"{len(unique)} cross-sectional dates are too few for "
            f"min_train_dates={min_train_dates}, test_dates={test_dates} "
            f"and embargo_dates={embargo_dates}"
        )
    row_ordinals = np.array([day.toordinal() for day in dataset.dates], dtype=np.int64)
    label_ordinals = np.array(
        [day.toordinal() if day is not None else 10**9 for day in dataset.label_ends],
        dtype=np.int64,
    )
    labels = dataset.labels
    finite = np.isfinite(labels)
    codes = np.array(dataset.codes)
    collected: list[int] = []
    logits: list[np.ndarray] = []
    probabilities: list[np.ndarray] = []
    folded_labels: list[np.ndarray] = []
    transfer_rows: list[int] = []
    transfer_logits: list[np.ndarray] = []
    transfer_probabilities: list[np.ndarray] = []
    transfer_labels: list[np.ndarray] = []
    folds: list[PooledFold] = []
    for test_start_position in range(min_train_dates, len(unique), test_dates):
        train_end_position = test_start_position - embargo_dates
        train_end_ordinal = unique[train_end_position].toordinal()
        test_start_ordinal = unique[test_start_position].toordinal()
        test_end_position = min(test_start_position + test_dates, len(unique)) - 1
        test_end_ordinal = unique[test_end_position].toordinal()
        train_mask = (
            (row_ordinals <= train_end_ordinal)
            & (label_ordinals <= train_end_ordinal)
            & finite
        )
        test_mask = (
            (row_ordinals >= test_start_ordinal)
            & (row_ordinals <= test_end_ordinal)
            & finite
        )
        train_count = int(train_mask.sum())
        test_count = int(test_mask.sum())
        if train_count < 500 or test_count == 0:
            continue
        train_labels = labels[train_mask]
        if np.unique(train_labels).size < 2:
            continue
        model = fit_logistic(dataset.features[train_mask], train_labels, l2)
        block_logits = model.logit(dataset.features[test_mask])
        collected.extend(np.flatnonzero(test_mask).tolist())
        logits.append(block_logits)
        probabilities.append(_sigmoid(block_logits))
        folded_labels.append(labels[test_mask])
        if transfer_code is not None:
            target_train = train_mask & (codes == transfer_code)
            target_test = test_mask & (codes == transfer_code)
            target_train_labels = labels[target_train]
            if (
                int(target_train.sum()) >= 300
                and int(target_test.sum()) > 0
                and np.unique(target_train_labels).size == 2
            ):
                base_count = len(FEATURE_NAMES)
                base_model = fit_logistic(
                    dataset.features[train_mask][:, :base_count],
                    train_labels,
                    l2,
                )
                target_model = fit_logistic_with_prior(
                    dataset.features[target_train][:, :base_count],
                    target_train_labels,
                    base_model.mean,
                    base_model.scale,
                    base_model.coef,
                    base_model.intercept,
                    l2=l2,
                    prior_strength=prior_strength,
                )
                target_logits = target_model.logit(
                    dataset.features[target_test][:, :base_count]
                )
                transfer_rows.extend(np.flatnonzero(target_test).tolist())
                transfer_logits.append(target_logits)
                transfer_probabilities.append(_sigmoid(target_logits))
                transfer_labels.append(labels[target_test])
        folds.append(
            PooledFold(
                train_end=unique[train_end_position],
                test_start=unique[test_start_position],
                test_end=unique[test_end_position],
                train_rows=train_count,
                test_rows=test_count,
            )
        )
    if not folds:
        raise ValueError("pooled walk-forward produced no test folds")
    return PooledOOS(
        row_indices=np.array(collected, dtype=np.int64),
        logits=np.concatenate(logits),
        probabilities=np.concatenate(probabilities),
        labels=np.concatenate(folded_labels),
        folds=tuple(folds),
        transfer_row_indices=(
            np.array(transfer_rows, dtype=np.int64) if transfer_rows else None
        ),
        transfer_logits=np.concatenate(transfer_logits) if transfer_logits else None,
        transfer_probabilities=(
            np.concatenate(transfer_probabilities) if transfer_probabilities else None
        ),
        transfer_labels=np.concatenate(transfer_labels) if transfer_labels else None,
    )


def evaluate_pooled(
    dataset: PooledDataset,
    oos: PooledOOS,
    target_code: str,
    *,
    recent_dates: int = 250,
) -> PooledMetrics:
    """Evaluate pooled, daily cross-sectional, target, and volatility-regime skill."""

    probabilities = oos.probabilities
    labels = oos.labels
    pooled = evaluate(probabilities, labels)
    row_dates = [dataset.dates[index] for index in oos.row_indices]
    daily_auc: list[float] = []
    for day in sorted(set(row_dates)):
        mask = np.array([value == day for value in row_dates])
        if int(mask.sum()) >= 20 and np.unique(labels[mask]).size == 2:
            daily_auc.append(auc_score(probabilities[mask], labels[mask]))
    daily_mean = float(np.mean(daily_auc)) if daily_auc else 0.5
    daily_std = float(np.std(daily_auc, ddof=1)) if len(daily_auc) > 1 else 0.0
    daily_positive = float(np.mean(np.array(daily_auc) > 0.5)) if daily_auc else 0.0
    codes = np.array([dataset.codes[index] for index in oos.row_indices])
    target_mask = codes == target_code
    target = _safe_evaluate(probabilities[target_mask], labels[target_mask])
    unique = sorted(set(row_dates))
    recent_set = set(unique[-recent_dates:]) if recent_dates > 0 else set()
    recent_mask = np.array([day in recent_set for day in row_dates])
    recent = _safe_evaluate(probabilities[recent_mask], labels[recent_mask])
    recent_target = _safe_evaluate(
        probabilities[recent_mask & target_mask],
        labels[recent_mask & target_mask],
    )
    transfer: Metrics | None = None
    recent_transfer: Metrics | None = None
    transfer_median: float | None = None
    transfer_regimes: list[RegimeMetrics] = []
    if oos.transfer_labels is not None and oos.transfer_labels.size:
        transfer = evaluate(oos.transfer_probabilities, oos.transfer_labels)
        transfer_dates = [dataset.dates[index] for index in oos.transfer_row_indices]
        transfer_recent = set(sorted(set(transfer_dates))[-recent_dates:])
        transfer_recent_mask = np.array([day in transfer_recent for day in transfer_dates])
        recent_transfer = _safe_evaluate(
            oos.transfer_probabilities[transfer_recent_mask],
            oos.transfer_labels[transfer_recent_mask],
        )
        transfer_volatility = dataset.features[
            oos.transfer_row_indices, _MARKET_VOL_INDEX
        ]
        transfer_median = float(np.median(transfer_volatility))
        for label, mask in (
            ("low_vol", transfer_volatility <= transfer_median),
            ("high_vol", transfer_volatility > transfer_median),
        ):
            if int(mask.sum()) == 0:
                continue
            transfer_regimes.append(
                RegimeMetrics(
                    label=label,
                    count=int(mask.sum()),
                    auc=auc_score(
                        oos.transfer_probabilities[mask], oos.transfer_labels[mask]
                    ),
                    base_rate=float(oos.transfer_labels[mask].mean()),
                )
            )
    volatility = dataset.features[oos.row_indices, _MARKET_VOL_INDEX]
    median = float(np.median(volatility))
    regimes: list[RegimeMetrics] = []
    for label, mask in (
        ("low_vol", volatility <= median),
        ("high_vol", volatility > median),
    ):
        if int(mask.sum()) == 0:
            continue
        regimes.append(
            RegimeMetrics(
                label=label,
                count=int(mask.sum()),
                auc=auc_score(probabilities[mask], labels[mask]),
                base_rate=float(labels[mask].mean()),
            )
        )
    return PooledMetrics(
        pooled=pooled,
        daily_auc_mean=daily_mean,
        daily_auc_std=daily_std,
        daily_auc_positive_rate=daily_positive,
        daily_dates=len(daily_auc),
        target=target,
        transfer=transfer,
        recent=recent,
        recent_target=recent_target,
        recent_transfer=recent_transfer,
        volatility_median=median,
        transfer_volatility_median=transfer_median,
        regimes=tuple(regimes),
        transfer_regimes=tuple(transfer_regimes),
    )


def cluster_robust_covariance(
    model: LogisticModel,
    features: np.ndarray,
    labels: np.ndarray,
    groups: np.ndarray,
    l2: float = 1.0,
    *,
    intercept_l2: float = 0.0,
    prior_strength: float = 0.0,
    intercept_prior_strength: float = 0.0,
) -> np.ndarray:
    """Cluster-robust sandwich covariance in the model's standardized design space."""

    matrix = np.asarray(features, dtype=float)
    targets = np.asarray(labels, dtype=float)
    standardized = (matrix - model.mean) / model.scale
    design = np.column_stack([np.ones(len(standardized)), standardized])
    probability = model.predict_proba(matrix)
    weight = np.clip(probability * (1 - probability), 1e-9, None)
    penalty = np.full(design.shape[1], float(l2) + float(prior_strength))
    penalty[0] = float(intercept_l2) + float(intercept_prior_strength)
    hessian = (design.T * weight) @ design + np.diag(penalty + 1e-9)
    try:
        inverse = np.linalg.inv(hessian)
    except np.linalg.LinAlgError:
        inverse = np.linalg.pinv(hessian)
    scores = design * (targets - probability)[:, None]
    _, group_ids = np.unique(np.asarray(groups), return_inverse=True)
    grouped_scores = np.zeros((int(group_ids.max()) + 1, design.shape[1]), dtype=float)
    np.add.at(grouped_scores, group_ids, scores)
    meat = grouped_scores.T @ grouped_scores
    return inverse @ meat @ inverse


def fit_logistic_with_prior(
    features: np.ndarray,
    labels: np.ndarray,
    mean: np.ndarray,
    scale: np.ndarray,
    prior_coef: np.ndarray,
    prior_intercept: float,
    *,
    l2: float = 1.0,
    prior_strength: float = 20.0,
) -> LogisticModel:
    """Fit a target model penalized toward a pooled coefficient vector."""

    matrix = np.asarray(features, dtype=float)
    targets = np.asarray(labels, dtype=float)
    if matrix.ndim != 2 or matrix.shape[0] != targets.shape[0]:
        raise ValueError("features and labels have incompatible shapes")
    if matrix.shape[0] == 0 or matrix.shape[1] != len(prior_coef):
        raise ValueError("features and prior coefficients have incompatible shapes")
    base_rate = float(np.clip(targets.mean(), 1e-6, 1 - 1e-6))
    if np.unique(targets).size < 2:
        return LogisticModel(
            mean=np.asarray(mean, dtype=float),
            scale=np.asarray(scale, dtype=float),
            coef=np.zeros(matrix.shape[1], dtype=float),
            intercept=float(log(base_rate / (1 - base_rate))),
        )
    standardized = (matrix - mean) / scale
    design = np.column_stack([np.ones(len(standardized)), standardized])
    prior = np.concatenate([[float(prior_intercept)], np.asarray(prior_coef, dtype=float)])
    intercept_prior_strength = max(float(prior_strength) / 10.0, 1e-6)
    beta = prior.copy()
    for _ in range(30):
        probability = _sigmoid(design @ beta)
        weight = np.clip(probability * (1 - probability), 1e-9, None)
        gradient = design.T @ (probability - targets) + float(l2) * beta
        gradient[1:] += float(prior_strength) * (beta[1:] - prior[1:])
        gradient[0] += intercept_prior_strength * (beta[0] - prior[0])
        hessian = (design.T * weight) @ design
        hessian[1:, 1:] += np.diag(
            np.full(matrix.shape[1], float(l2) + float(prior_strength))
        )
        hessian[0, 0] += float(l2) + intercept_prior_strength
        hessian += np.eye(hessian.shape[0]) * 1e-9
        try:
            step = np.linalg.solve(hessian, gradient)
        except np.linalg.LinAlgError:
            hessian += np.eye(hessian.shape[0]) * 1e-6
            try:
                step = np.linalg.solve(hessian, gradient)
            except np.linalg.LinAlgError:
                break
        beta -= step
        if np.max(np.abs(step)) < 1e-6:
            break
    if not np.all(np.isfinite(beta)):
        beta = prior
    return LogisticModel(
        mean=np.asarray(mean, dtype=float),
        scale=np.asarray(scale, dtype=float),
        coef=beta[1:].copy(),
        intercept=float(beta[0]),
    )


def forecast_pooled(
    dataset: PooledDataset,
    target_code: str,
    *,
    horizon: int,
    min_train_dates: int = DEFAULT_MIN_TRAIN_DATES,
    test_dates: int = DEFAULT_TEST_DATES,
    embargo_dates: int = DEFAULT_EMBARGO_DATES,
    l2: float = 1.0,
    recent_dates: int = 250,
    prior_strength: float = 50.0,
) -> PooledForecast:
    """Run pooled walk-forward validation and score the target's latest row."""

    codes_all = np.array(dataset.codes)
    positions = np.flatnonzero(codes_all == target_code)
    if positions.size == 0:
        raise ValueError(f"target {target_code} is not in the pooled dataset")
    latest_position = int(positions[-1])
    target_features = dataset.features[latest_position]
    target_date = dataset.dates[latest_position]
    oos = walk_forward_pooled(
        dataset,
        min_train_dates=min_train_dates,
        test_dates=test_dates,
        embargo_dates=embargo_dates,
        l2=l2,
        transfer_code=target_code,
        prior_strength=prior_strength,
    )
    metrics = evaluate_pooled(dataset, oos, target_code, recent_dates=recent_dates)
    finite = np.isfinite(dataset.labels)
    train_features = dataset.features[finite]
    train_labels = dataset.labels[finite]
    if np.unique(train_labels).size < 2:
        raise ValueError("pooled training labels contain only one class")
    target_labelled = finite & (codes_all == target_code)
    target_train_features = dataset.features[target_labelled]
    target_train_labels = dataset.labels[target_labelled]
    target_train_groups = dataset.date_positions[target_labelled] // max(1, horizon)
    all_groups = dataset.date_positions[finite] // max(1, horizon)
    final_model = fit_logistic(train_features, train_labels, l2)
    pooled_calibrator = fit_platt(oos.logits, oos.labels, metrics.pooled.base_rate)
    codes_oos = np.array([dataset.codes[index] for index in oos.row_indices])
    target_rows = codes_oos == target_code
    target_logits = oos.logits[target_rows]
    target_labels = oos.labels[target_rows]
    if target_labels.size >= 200 and np.unique(target_labels).size == 2:
        baseline_calibrator = fit_platt(
            target_logits, target_labels, float(target_labels.mean())
        )
        baseline_scope = "target"
        baseline_effective_rows = target_labels.size
    else:
        baseline_calibrator = pooled_calibrator
        baseline_scope = "pooled"
        baseline_effective_rows = oos.labels.size
    baseline_logit = float(final_model.logit(target_features)[0])
    baseline_raw_probability = float(_sigmoid(np.array([baseline_logit]))[0])
    baseline_probability = float(baseline_calibrator.predict(np.array([baseline_logit]))[0])
    baseline_interval_low, baseline_interval_high = _calibrated_interval(
        final_model,
        baseline_calibrator,
        target_features,
        train_features,
        train_labels,
        all_groups,
        baseline_effective_rows,
        horizon,
        l2,
    )
    transfer_available = (
        oos.transfer_labels is not None
        and oos.transfer_labels.size >= 200
        and target_train_labels.size >= 300
        and np.unique(target_train_labels).size == 2
    )
    base_count = len(FEATURE_NAMES)
    target_base_features = target_features[:base_count]
    if transfer_available:
        assert oos.transfer_logits is not None
        assert oos.transfer_labels is not None
        final_base_model = fit_logistic(train_features[:, :base_count], train_labels, l2)
        target_train_base = target_train_features[:, :base_count]
        transfer_model = fit_logistic_with_prior(
            target_train_base,
            target_train_labels,
            final_base_model.mean,
            final_base_model.scale,
            final_base_model.coef,
            final_base_model.intercept,
            l2=l2,
            prior_strength=prior_strength,
        )
        transfer_calibrator = fit_platt(
            oos.transfer_logits,
            oos.transfer_labels,
            float(oos.transfer_labels.mean()),
        )
        transfer_logit = float(transfer_model.logit(target_base_features)[0])
        raw_probability = float(_sigmoid(np.array([transfer_logit]))[0])
        probability = float(transfer_calibrator.predict(np.array([transfer_logit]))[0])
        interval_low, interval_high = _calibrated_interval(
            transfer_model,
            transfer_calibrator,
            target_base_features,
            target_train_base,
            target_train_labels,
            target_train_groups,
            oos.transfer_labels.size,
            horizon,
            l2,
            prior_strength=prior_strength,
        )
        calibrator = transfer_calibrator
        calibration_scope = "transfer"
        drift = _feature_drift(target_base_features, transfer_model, FEATURE_NAMES)
        regime_median = metrics.transfer_volatility_median
        regime_pool = metrics.transfer_regimes
    else:
        raw_probability = baseline_raw_probability
        probability = baseline_probability
        interval_low = baseline_interval_low
        interval_high = baseline_interval_high
        calibrator = baseline_calibrator
        calibration_scope = baseline_scope
        drift = _feature_drift(target_features, final_model, POOLED_FEATURE_NAMES)
        regime_median = metrics.volatility_median
        regime_pool = metrics.regimes
    merged = dict(zip(POOLED_FEATURE_NAMES, target_features.tolist(), strict=True))
    volatility = float(target_features[_MARKET_VOL_INDEX])
    current_regime = (
        "high_vol"
        if regime_median is not None and volatility > regime_median
        else "low_vol"
    )
    regime = next((item for item in regime_pool if item.label == current_regime), None)
    regime_auc = regime.auc if regime is not None else None
    regime_count = regime.count if regime is not None else 0
    conclusion = _conclusion(
        probability,
        interval_low,
        calibrator.status,
        regime_auc,
        regime_count,
    )
    return PooledForecast(
        target_code=target_code,
        as_of=target_date,
        history_start=dataset.unique_dates[0],
        history_end=dataset.unique_dates[-1],
        universe_size=dataset.universe_size,
        training_rows=int(finite.sum()),
        feature_count=len(POOLED_FEATURE_NAMES),
        horizon=horizon,
        oos_count=int(oos.labels.size),
        fold_count=len(oos.folds),
        metrics=metrics,
        calibration_scope=calibration_scope,
        calibration_status=calibrator.status,
        raw_probability=raw_probability,
        probability=probability,
        interval_low=interval_low,
        interval_high=interval_high,
        baseline_probability=baseline_probability,
        baseline_interval_low=baseline_interval_low,
        baseline_interval_high=baseline_interval_high,
        baseline_calibration_status=baseline_calibrator.status,
        transfer_available=transfer_available,
        prior_strength=prior_strength if transfer_available else 0.0,
        transfer_feature_count=base_count if transfer_available else 0,
        latest_features=merged,
        feature_drift=drift,
        current_regime=current_regime,
        current_regime_auc=regime_auc,
        current_regime_count=regime_count,
        conclusion=conclusion,
    )


def _calibrated_interval(
    model: LogisticModel,
    calibrator: PlattCalibrator,
    target_features: np.ndarray,
    covariance_features: np.ndarray,
    covariance_labels: np.ndarray,
    covariance_groups: np.ndarray,
    effective_rows: int,
    horizon: int,
    l2: float,
    *,
    prior_strength: float = 0.0,
) -> tuple[float, float]:
    if calibrator.status != "active":
        count = max(1, ceil(max(1, effective_rows) / max(1, horizon)))
        return _wilson_interval(float(calibrator.base_rate), count)
    covariance = cluster_robust_covariance(
        model,
        covariance_features,
        covariance_labels,
        covariance_groups,
        l2,
        prior_strength=prior_strength,
        intercept_prior_strength=(prior_strength / 10.0 if prior_strength else 0.0),
    )
    standardized = np.concatenate(
        [[1.0], (target_features - model.mean) / model.scale]
    )
    variance = max(float(standardized @ covariance @ standardized), 0.0)
    logit = float(model.logit(target_features)[0])
    probability = float(calibrator.predict(np.array([logit]))[0])
    standard_error = (
        abs(calibrator.slope) * probability * (1 - probability) * sqrt(variance)
    )
    return (
        float(np.clip(probability - 1.96 * standard_error, 0, 1)),
        float(np.clip(probability + 1.96 * standard_error, 0, 1)),
    )


def _safe_evaluate(
    probabilities: np.ndarray, labels: np.ndarray
) -> Metrics | None:
    if probabilities.size == 0:
        return None
    return evaluate(probabilities, labels)


def _feature_drift(
    features: np.ndarray,
    model: LogisticModel,
    names: tuple[str, ...] = POOLED_FEATURE_NAMES,
) -> tuple[tuple[str, float], ...]:
    standardized = (features - model.mean) / model.scale
    rows = [
        (name, float(value))
        for name, value in zip(names, standardized, strict=True)
        if abs(value) > 3
    ]
    rows.sort(key=lambda item: abs(item[1]), reverse=True)
    return tuple(rows)


def _conclusion(
    probability: float,
    interval_low: float,
    status: str,
    regime_auc: float | None,
    regime_count: int,
) -> str:
    regime_weak = regime_auc is not None and regime_count >= 100 and regime_auc < 0.5
    if probability > 0.60 and interval_low > 0.60 and not regime_weak:
        return "样本外证据支持一周上涨概率高于60%"
    if probability > 0.60:
        if regime_weak:
            return "点估计高于60%，但当前波动区间样本外AUC<0.5，证据不足"
        return "点估计高于60%，但95%区间跨过60%，证据不足"
    if status == "base_rate":
        return "未达到60%，且模型样本外无稳定优势，概率已收缩到基准上涨率附近"
    if regime_weak:
        return "未达到60%，且当前波动区间样本外AUC<0.5"
    return "未达到60%"


def _sigmoid(values: np.ndarray) -> np.ndarray:
    result = np.empty_like(values, dtype=float)
    positive = values >= 0
    result[positive] = 1 / (1 + np.exp(-values[positive]))
    exponent = np.exp(values[~positive])
    result[~positive] = exponent / (1 + exponent)
    return result


def _wilson_interval(successes: float, count: int, z: float = 1.96) -> tuple[float, float]:
    if count <= 0:
        return 0.0, 1.0
    proportion = float(np.clip(successes, 0, 1))
    denominator = 1 + z * z / count
    center = (proportion + z * z / (2 * count)) / denominator
    margin = z * sqrt(proportion * (1 - proportion) / count + z * z / (4 * count * count))
    margin /= denominator
    return float(np.clip(center - margin, 0, 1)), float(np.clip(center + margin, 0, 1))


@dataclass(frozen=True, slots=True)
class UniverseRow:
    code: str
    name: str
    rank: int
    market_cap: float
    float_market_cap: float = 0.0
    amount: float = 0.0
    issue_date_ts: int = 0


def parse_screener_payload(
    payload: dict[str, Any], *, start_rank: int = 1
) -> tuple[UniverseRow, ...]:
    """Read A-share rows from a Xueqiu screener page and filter ST/new listings."""

    data = payload.get("data")
    rows = None if not isinstance(data, dict) else data.get("list")
    if not isinstance(rows, list):
        return ()
    parsed: list[UniverseRow] = []
    for offset, row in enumerate(rows):
        if not isinstance(row, dict):
            continue
        symbol = str(row.get("symbol") or "").strip().upper()
        name = str(row.get("name") or "").strip()
        if not symbol or not name:
            continue
        if not symbol.startswith(("SH6", "SZ0", "SZ3")):
            continue
        if "ST" in name or "退" in name or name.startswith(("N", "C")):
            continue
        market = symbol[:2]
        code = f"{symbol[2:]}.{market}"
        parsed.append(
            UniverseRow(
                code=code,
                name=name,
                rank=start_rank + offset,
                market_cap=float(row.get("market_capital") or 0.0),
                float_market_cap=float(row.get("float_market_capital") or 0.0),
                amount=float(row.get("amount") or 0.0),
                issue_date_ts=_issue_timestamp(row.get("issue_date_ts")),
            )
        )
    return tuple(parsed)


def _issue_timestamp(raw: object) -> int:
    """Read Xueqiu's listing timestamp, tolerating strings and float seconds."""

    if raw in (None, ""):
        return 0
    try:
        return int(float(raw))
    except (TypeError, ValueError):
        return 0


def sample_universe(
    rows: Sequence[UniverseRow],
    size: int,
    target_code: str,
    *,
    mode: str = "top",
) -> tuple[UniverseRow, ...]:
    """Take a deterministic top or stratified sample and always include the target."""

    if size < 2:
        raise ValueError("universe size must be at least 2")
    if mode not in {"top", "stratified"}:
        raise ValueError(f"unsupported universe mode: {mode}")
    unique: list[UniverseRow] = []
    seen: set[str] = set()
    for row in sorted(rows, key=lambda item: item.rank):
        if row.code in seen:
            continue
        seen.add(row.code)
        unique.append(row)
    if not unique:
        raise ValueError("universe is empty")
    if mode == "top":
        sample = unique[:size]
    else:
        step = max(1, len(unique) // size)
        sample = unique[::step][:size]
    if target_code not in {row.code for row in sample}:
        sample.append(UniverseRow(target_code, target_code, 0, 0.0))
    return tuple(sample)
