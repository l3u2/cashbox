"""Walk-forward probability that a stock closes higher after a fixed horizon.

The model is a fixed, pre-registered logistic regression on scale-free
technical and market-context features. It is evaluated only out of sample with
an embargo between the end of training labels and the start of the test block.
The reported probability is calibrated on those out-of-sample predictions and
accompanied by a block bootstrap interval. This is research output, not an
order and not a guarantee.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from math import ceil, log, sqrt

import numpy as np

from amazingdata_service.strategy.public_bars import DailyBar

FEATURE_NAMES = (
    "ret_1",
    "ret_5",
    "ret_20",
    "ret_60",
    "ma5_gap",
    "ma20_gap",
    "ma60_gap",
    "rsi_14",
    "vol_20",
    "volume_ratio_5_20",
    "range_pos_20",
    "macd_hist",
    "market_ret_5",
    "market_ret_20",
    "market_vol_20",
    "excess_ret_20",
    "beta_60",
)

DEFAULT_HORIZON = 5
DEFAULT_MIN_TRAIN = 750
DEFAULT_TEST_SIZE = 20
DEFAULT_EMBARGO = 5
DEFAULT_L2 = 1.0
DEFAULT_BOOTSTRAP = 200
WARMUP_BARS = 61
THRESHOLDS = (0.55, 0.60, 0.65)


@dataclass(frozen=True, slots=True)
class FeaturePanel:
    dates: tuple[date, ...]
    bar_indices: tuple[int, ...]
    values: np.ndarray


@dataclass(frozen=True, slots=True)
class TrainingData:
    features: np.ndarray
    labels: np.ndarray
    dates: tuple[date, ...]
    bar_indices: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class LogisticModel:
    mean: np.ndarray
    scale: np.ndarray
    coef: np.ndarray
    intercept: float

    def logit(self, features: np.ndarray) -> np.ndarray:
        matrix = np.asarray(features, dtype=float)
        if matrix.ndim == 1:
            matrix = matrix.reshape(1, -1)
        standardized = (matrix - self.mean) / self.scale
        return standardized @ self.coef + self.intercept

    def predict_proba(self, features: np.ndarray) -> np.ndarray:
        return _sigmoid(self.logit(features))


@dataclass(frozen=True, slots=True)
class Fold:
    train_end: int
    test_start: int
    test_end: int


@dataclass(frozen=True, slots=True)
class WalkForwardResult:
    dates: tuple[date, ...]
    logits: np.ndarray
    probabilities: np.ndarray
    labels: np.ndarray
    folds: tuple[Fold, ...]


@dataclass(frozen=True, slots=True)
class ThresholdStat:
    threshold: float
    count: int
    hit_rate: float
    base_rate: float


@dataclass(frozen=True, slots=True)
class CalibrationBin:
    lower: float
    upper: float
    count: int
    mean_probability: float
    observed_rate: float


@dataclass(frozen=True, slots=True)
class Metrics:
    count: int
    base_rate: float
    accuracy: float
    auc: float
    brier: float
    log_loss: float
    thresholds: tuple[ThresholdStat, ...]


@dataclass(frozen=True, slots=True)
class PlattCalibrator:
    slope: float
    intercept: float
    status: str
    base_rate: float

    def predict(self, logits: np.ndarray) -> np.ndarray:
        values = np.asarray(logits, dtype=float)
        if self.status != "active":
            return np.full(values.shape, self.base_rate, dtype=float)
        return _sigmoid(self.slope * values + self.intercept)


@dataclass(frozen=True, slots=True)
class Forecast:
    as_of: date
    history_start: date
    history_end: date
    bar_count: int
    horizon: int
    sample_count: int
    effective_samples: int
    base_rate: float
    oos_count: int
    oos_start: date
    oos_end: date
    fold_count: int
    metrics: Metrics
    calibration: tuple[CalibrationBin, ...]
    raw_probability: float
    probability: float
    interval_low: float
    interval_high: float
    calibration_status: str
    latest_features: dict[str, float]
    conclusion: str


def build_labels(bars: Sequence[DailyBar], horizon: int = DEFAULT_HORIZON) -> np.ndarray:
    """Label each bar with whether the close rises after ``horizon`` bars."""

    if horizon < 1:
        raise ValueError("horizon must be positive")
    count = len(bars)
    if count <= horizon:
        raise ValueError("not enough bars for the requested horizon")
    labels = np.full(count, np.nan, dtype=float)
    for index in range(count - horizon):
        labels[index] = 1.0 if bars[index + horizon].close > bars[index].close else 0.0
    return labels


def build_features(
    bars: Sequence[DailyBar],
    market_bars: Sequence[DailyBar],
    warmup: int = WARMUP_BARS,
) -> FeaturePanel:
    """Build causal features for every bar with enough history."""

    _validate_bars(bars)
    _validate_bars(market_bars)
    count = len(bars)
    if count <= warmup:
        raise ValueError(f"at least {warmup + 1} bars are required")
    close = np.array([bar.close for bar in bars], dtype=float)
    high = np.array([bar.high for bar in bars], dtype=float)
    low = np.array([bar.low for bar in bars], dtype=float)
    volume = np.array([bar.volume for bar in bars], dtype=float)
    market_close = _align_market_closes(bars, market_bars)
    returns = _returns(close)
    market_returns = _returns(market_close)
    ema12 = _ema(close, 12)
    ema26 = _ema(close, 26)
    macd_signal = _ema(ema12 - ema26, 9)

    dates: list[date] = []
    indices: list[int] = []
    rows: list[list[float]] = []
    for index in range(warmup, count):
        row = _feature_row(
            index,
            close,
            high,
            low,
            volume,
            returns,
            market_close,
            market_returns,
            ema12,
            ema26,
            macd_signal,
        )
        if row is None:
            continue
        dates.append(bars[index].trade_date)
        indices.append(index)
        rows.append(row)
    if not rows:
        raise ValueError("no feature rows could be built")
    return FeaturePanel(
        dates=tuple(dates),
        bar_indices=tuple(indices),
        values=np.array(rows, dtype=float),
    )


def align_training(panel: FeaturePanel, labels: np.ndarray) -> TrainingData:
    """Keep feature rows whose forward label is already known."""

    features: list[list[float]] = []
    targets: list[float] = []
    dates: list[date] = []
    indices: list[int] = []
    for position, bar_index in enumerate(panel.bar_indices):
        value = labels[bar_index]
        if not np.isfinite(value):
            continue
        features.append(panel.values[position].tolist())
        targets.append(float(value))
        dates.append(panel.dates[position])
        indices.append(bar_index)
    if not features:
        raise ValueError("no labelled feature rows are available")
    return TrainingData(
        features=np.array(features, dtype=float),
        labels=np.array(targets, dtype=float),
        dates=tuple(dates),
        bar_indices=tuple(indices),
    )


def fit_logistic(features: np.ndarray, labels: np.ndarray, l2: float = DEFAULT_L2) -> LogisticModel:
    """Fit a standardized, L2-regularized logistic regression with IRLS."""

    matrix = np.asarray(features, dtype=float)
    targets = np.asarray(labels, dtype=float)
    if matrix.ndim != 2 or matrix.shape[0] != targets.shape[0]:
        raise ValueError("features and labels have incompatible shapes")
    if matrix.shape[0] == 0 or matrix.shape[1] == 0:
        raise ValueError("features must be non-empty")
    if not np.all(np.isfinite(matrix)):
        raise ValueError("features must be finite")
    mean = matrix.mean(axis=0)
    scale = matrix.std(axis=0)
    scale = np.where(scale < 1e-12, 1.0, scale)
    standardized = (matrix - mean) / scale
    design = np.column_stack([np.ones(len(standardized)), standardized])
    base_rate = float(np.clip(targets.mean(), 1e-6, 1 - 1e-6))
    beta = np.zeros(design.shape[1], dtype=float)
    beta[0] = log(base_rate / (1 - base_rate))
    penalty = np.full(design.shape[1], float(l2))
    penalty[0] = 0.0
    for _ in range(30):
        probability = _sigmoid(design @ beta)
        weight = np.clip(probability * (1 - probability), 1e-9, None)
        gradient = design.T @ (probability - targets) + penalty * beta
        hessian = (design.T * weight) @ design + np.diag(penalty + 1e-9)
        try:
            step = np.linalg.solve(hessian, gradient)
        except np.linalg.LinAlgError:
            hessian = hessian + np.eye(hessian.shape[0]) * 1e-6
            try:
                step = np.linalg.solve(hessian, gradient)
            except np.linalg.LinAlgError:
                return _constant_model(mean, scale, base_rate)
        beta -= step
        if np.max(np.abs(step)) < 1e-6:
            break
    if not np.all(np.isfinite(beta)):
        return _constant_model(mean, scale, base_rate)
    return LogisticModel(mean=mean, scale=scale, coef=beta[1:].copy(), intercept=float(beta[0]))


def walk_forward(
    data: TrainingData,
    min_train: int = DEFAULT_MIN_TRAIN,
    test_size: int = DEFAULT_TEST_SIZE,
    embargo: int = DEFAULT_EMBARGO,
    l2: float = DEFAULT_L2,
) -> WalkForwardResult:
    """Predict each test block using only earlier, embargoed training rows."""

    if min_train < 60:
        raise ValueError("min_train must be at least 60 rows")
    if test_size < 1 or embargo < 1:
        raise ValueError("test_size and embargo must be positive")
    count = len(data.labels)
    if count < min_train + test_size + embargo:
        raise ValueError(
            f"{count} labelled rows are too few for min_train={min_train}, "
            f"test_size={test_size} and embargo={embargo}"
        )
    dates: list[date] = []
    logits: list[float] = []
    probabilities: list[float] = []
    labels: list[float] = []
    folds: list[Fold] = []
    for test_start in range(min_train, count, test_size):
        train_end = test_start - embargo
        test_end = min(test_start + test_size, count)
        model = fit_logistic(
            data.features[:train_end],
            data.labels[:train_end],
            l2,
        )
        block = data.features[test_start:test_end]
        block_logits = model.logit(block)
        logits.extend(block_logits.tolist())
        probabilities.extend(_sigmoid(block_logits).tolist())
        labels.extend(data.labels[test_start:test_end].tolist())
        dates.extend(data.dates[test_start:test_end])
        folds.append(Fold(train_end, test_start, test_end))
    if not folds:
        raise ValueError("walk-forward produced no test folds")
    return WalkForwardResult(
        dates=tuple(dates),
        logits=np.array(logits, dtype=float),
        probabilities=np.array(probabilities, dtype=float),
        labels=np.array(labels, dtype=float),
        folds=tuple(folds),
    )


def auc_score(probabilities: Sequence[float], labels: Sequence[float]) -> float:
    """Rank-based ROC AUC with average ranks for tied probabilities."""

    scores = np.asarray(probabilities, dtype=float)
    targets = np.asarray(labels, dtype=float)
    if scores.shape != targets.shape or scores.size == 0:
        raise ValueError("probabilities and labels must be non-empty and aligned")
    positive = targets == 1
    positive_count = int(positive.sum())
    negative_count = int(targets.size - positive_count)
    if positive_count == 0 or negative_count == 0:
        return 0.5
    order = np.argsort(scores, kind="mergesort")
    ordered = scores[order]
    ranks = np.empty(scores.size, dtype=float)
    start = 0
    while start < scores.size:
        end = start
        while end + 1 < scores.size and ordered[end + 1] == ordered[start]:
            end += 1
        ranks[order[start : end + 1]] = (start + end) / 2 + 1
        start = end + 1
    rank_sum = float(ranks[positive].sum())
    return (rank_sum - positive_count * (positive_count + 1) / 2) / (
        positive_count * negative_count
    )


def evaluate(
    probabilities: Sequence[float],
    labels: Sequence[float],
    thresholds: Sequence[float] = THRESHOLDS,
) -> Metrics:
    """Summarize out-of-sample probabilities against realized labels."""

    predictions = np.asarray(probabilities, dtype=float)
    targets = np.asarray(labels, dtype=float)
    if predictions.shape != targets.shape or predictions.size == 0:
        raise ValueError("probabilities and labels must be non-empty and aligned")
    base_rate = float(targets.mean())
    clipped = np.clip(predictions, 1e-6, 1 - 1e-6)
    accuracy = float(np.mean((predictions >= 0.5) == targets))
    brier = float(np.mean((predictions - targets) ** 2))
    log_loss = float(-np.mean(targets * np.log(clipped) + (1 - targets) * np.log(1 - clipped)))
    stats = []
    for threshold in thresholds:
        selected = predictions >= threshold
        count = int(selected.sum())
        hit_rate = float(targets[selected].mean()) if count else float("nan")
        stats.append(ThresholdStat(float(threshold), count, hit_rate, base_rate))
    return Metrics(
        count=int(predictions.size),
        base_rate=base_rate,
        accuracy=accuracy,
        auc=auc_score(predictions, targets),
        brier=brier,
        log_loss=log_loss,
        thresholds=tuple(stats),
    )


def calibration_bins(
    probabilities: Sequence[float],
    labels: Sequence[float],
    bins: int = 10,
) -> tuple[CalibrationBin, ...]:
    """Build a quantile reliability table for out-of-sample predictions."""

    predictions = np.asarray(probabilities, dtype=float)
    targets = np.asarray(labels, dtype=float)
    if predictions.shape != targets.shape or predictions.size == 0:
        raise ValueError("probabilities and labels must be non-empty and aligned")
    edges = np.unique(np.quantile(predictions, np.linspace(0, 1, bins + 1)))
    if edges.size < 2:
        return (
            CalibrationBin(
                float(predictions.min()),
                float(predictions.max()),
                int(predictions.size),
                float(predictions.mean()),
                float(targets.mean()),
            ),
        )
    rows: list[CalibrationBin] = []
    for index in range(len(edges) - 1):
        lower, upper = float(edges[index]), float(edges[index + 1])
        if index == len(edges) - 2:
            selected = (predictions >= lower) & (predictions <= upper)
        else:
            selected = (predictions >= lower) & (predictions < upper)
        count = int(selected.sum())
        if not count:
            continue
        rows.append(
            CalibrationBin(
                lower,
                upper,
                count,
                float(predictions[selected].mean()),
                float(targets[selected].mean()),
            )
        )
    return tuple(rows)


def fit_platt(
    out_of_sample_logits: Sequence[float],
    labels: Sequence[float],
    base_rate: float,
    l2: float = 1e-6,
    min_samples: int = 100,
) -> PlattCalibrator:
    """Fit Platt scaling, shrinking to the base rate when OOS skill is absent."""

    logits = np.asarray(out_of_sample_logits, dtype=float).reshape(-1, 1)
    targets = np.asarray(labels, dtype=float)
    prior = float(np.clip(base_rate, 1e-6, 1 - 1e-6))
    if logits.shape[0] != targets.shape[0] or logits.shape[0] < min_samples:
        return PlattCalibrator(0.0, log(prior / (1 - prior)), "base_rate", prior)
    if np.unique(targets).size < 2 or np.unique(logits).size < 2:
        return PlattCalibrator(0.0, log(prior / (1 - prior)), "base_rate", prior)
    model = fit_logistic(logits, targets, l2)
    slope = float(model.coef[0] / model.scale[0])
    intercept = float(model.intercept - model.coef[0] * model.mean[0] / model.scale[0])
    if slope <= 0:
        return PlattCalibrator(0.0, log(prior / (1 - prior)), "base_rate", prior)
    return PlattCalibrator(slope, intercept, "active", prior)


def block_bootstrap_interval(
    data: TrainingData,
    current_features: np.ndarray,
    calibrator: PlattCalibrator,
    *,
    l2: float = DEFAULT_L2,
    block_size: int = 5,
    replicates: int = DEFAULT_BOOTSTRAP,
    seed: int = 42,
) -> tuple[float, float]:
    """Resample contiguous label blocks, refit, and return a 95% interval."""

    if replicates < 1:
        raise ValueError("replicates must be positive")
    count = len(data.labels)
    block = max(1, min(block_size, count))
    starts_range = count - block + 1
    rng = np.random.default_rng(seed)
    samples: list[float] = []
    for _ in range(replicates):
        starts = rng.integers(0, starts_range, size=ceil(count / block))
        indices = np.concatenate([np.arange(start, start + block) for start in starts])[:count]
        model = fit_logistic(data.features[indices], data.labels[indices], l2)
        logit = float(model.logit(current_features)[0])
        samples.append(float(calibrator.predict(np.array([logit]))[0]))
    if not samples:
        raise ValueError("bootstrap produced no samples")
    low, high = np.percentile(np.array(samples), [2.5, 97.5])
    return float(np.clip(low, 0, 1)), float(np.clip(high, 0, 1))


def forecast(
    bars: Sequence[DailyBar],
    market_bars: Sequence[DailyBar],
    *,
    horizon: int = DEFAULT_HORIZON,
    min_train: int = DEFAULT_MIN_TRAIN,
    test_size: int = DEFAULT_TEST_SIZE,
    embargo: int = DEFAULT_EMBARGO,
    l2: float = DEFAULT_L2,
    bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = 42,
) -> Forecast:
    """Train, validate, calibrate, and score the latest bar."""

    panel = build_features(bars, market_bars)
    labels = build_labels(bars, horizon)
    data = align_training(panel, labels)
    result = walk_forward(data, min_train, test_size, embargo, l2)
    metrics = evaluate(result.probabilities, result.labels)
    calibrator = fit_platt(result.logits, result.labels, metrics.base_rate, l2=1e-6)
    final_model = fit_logistic(data.features, data.labels, l2)
    current = panel.values[-1]
    raw_logit = float(final_model.logit(current)[0])
    raw_probability = float(_sigmoid(np.array([raw_logit]))[0])
    probability = float(calibrator.predict(np.array([raw_logit]))[0])
    if calibrator.status == "active":
        interval_low, interval_high = block_bootstrap_interval(
            data,
            current,
            calibrator,
            l2=l2,
            block_size=horizon,
            replicates=bootstrap,
            seed=seed,
        )
    else:
        effective = max(1, ceil(len(result.labels) / horizon))
        interval_low, interval_high = _wilson_interval(metrics.base_rate, effective)
    conclusion = _conclusion(probability, interval_low, calibrator.status)
    return Forecast(
        as_of=panel.dates[-1],
        history_start=bars[0].trade_date,
        history_end=bars[-1].trade_date,
        bar_count=len(bars),
        horizon=horizon,
        sample_count=len(data.labels),
        effective_samples=max(1, ceil(len(data.labels) / horizon)),
        base_rate=metrics.base_rate,
        oos_count=metrics.count,
        oos_start=result.dates[0],
        oos_end=result.dates[-1],
        fold_count=len(result.folds),
        metrics=metrics,
        calibration=calibration_bins(result.probabilities, result.labels),
        raw_probability=raw_probability,
        probability=probability,
        interval_low=interval_low,
        interval_high=interval_high,
        calibration_status=calibrator.status,
        latest_features={
            name: float(value) for name, value in zip(FEATURE_NAMES, current, strict=True)
        },
        conclusion=conclusion,
    )


def _feature_row(
    index: int,
    close: np.ndarray,
    high: np.ndarray,
    low: np.ndarray,
    volume: np.ndarray,
    returns: np.ndarray,
    market_close: np.ndarray,
    market_returns: np.ndarray,
    ema12: np.ndarray,
    ema26: np.ndarray,
    macd_signal: np.ndarray,
) -> list[float] | None:
    if index < 60:
        return None
    values: list[float] = []
    ret1 = returns[index]
    ret5 = _ratio(close[index], close[index - 5])
    ret20 = _ratio(close[index], close[index - 20])
    ret60 = _ratio(close[index], close[index - 60])
    ma5 = float(close[index - 4 : index + 1].mean())
    ma20 = float(close[index - 19 : index + 1].mean())
    ma60 = float(close[index - 59 : index + 1].mean())
    values.extend(
        [
            ret1,
            ret5,
            ret20,
            ret60,
            _ratio(close[index], ma5),
            _ratio(close[index], ma20),
            _ratio(close[index], ma60),
            _rsi(returns[index - 13 : index + 1]),
            float(returns[index - 19 : index + 1].std(ddof=1)),
        ]
    )
    volume_short = float(volume[index - 4 : index + 1].mean())
    volume_long = float(volume[index - 19 : index + 1].mean())
    values.append(volume_short / volume_long if volume_long > 0 else 1.0)
    window_high = float(high[index - 19 : index + 1].max())
    window_low = float(low[index - 19 : index + 1].min())
    span = window_high - window_low
    values.append((close[index] - window_low) / span - 0.5 if span > 0 else 0.0)
    values.append(float(macd_signal[index]) / close[index])
    market_ret5 = _ratio(market_close[index], market_close[index - 5])
    market_ret20 = _ratio(market_close[index], market_close[index - 20])
    values.append(market_ret5)
    values.append(market_ret20)
    values.append(float(market_returns[index - 19 : index + 1].std(ddof=1)))
    values.append(ret20 - market_ret20)
    values.append(_beta(returns[index - 59 : index + 1], market_returns[index - 59 : index + 1]))
    row = np.array(values, dtype=float)
    if not np.all(np.isfinite(row)):
        return None
    return row.tolist()


def _align_market_closes(
    bars: Sequence[DailyBar], market_bars: Sequence[DailyBar]
) -> np.ndarray:
    market_dates = np.array([bar.trade_date.toordinal() for bar in market_bars], dtype=np.int64)
    market_close = np.array([bar.close for bar in market_bars], dtype=float)
    aligned = np.full(len(bars), np.nan, dtype=float)
    for index, bar in enumerate(bars):
        position = int(np.searchsorted(market_dates, bar.trade_date.toordinal(), side="right")) - 1
        if position >= 0:
            aligned[index] = market_close[position]
    return aligned


def _returns(closes: np.ndarray) -> np.ndarray:
    result = np.full(len(closes), np.nan, dtype=float)
    if len(closes) > 1:
        previous = closes[:-1]
        with np.errstate(invalid="ignore", divide="ignore"):
            result[1:] = closes[1:] / previous - 1
    result[0] = 0.0
    return result


def _ema(values: np.ndarray, span: int) -> np.ndarray:
    alpha = 2.0 / (span + 1)
    result = np.empty(len(values), dtype=float)
    result[0] = values[0]
    for index in range(1, len(values)):
        result[index] = alpha * values[index] + (1 - alpha) * result[index - 1]
    return result


def _ratio(current: float, base: float) -> float:
    if not np.isfinite(base) or base <= 0 or not np.isfinite(current):
        return float("nan")
    return float(current / base - 1)


def _rsi(returns: np.ndarray) -> float:
    gains = np.clip(returns, 0, None).mean()
    losses = np.clip(-returns, 0, None).mean()
    total = gains + losses
    if total <= 0:
        return 50.0
    return float(100 * gains / total)


def _beta(stock_returns: np.ndarray, market_returns: np.ndarray) -> float:
    if len(stock_returns) != len(market_returns) or len(stock_returns) < 2:
        return 1.0
    mask = np.isfinite(stock_returns) & np.isfinite(market_returns)
    if mask.sum() < 2:
        return 1.0
    stock = stock_returns[mask]
    market = market_returns[mask]
    variance = float(market.var(ddof=1))
    if variance <= 1e-12:
        return 1.0
    covariance = float(np.cov(stock, market, ddof=1)[0, 1])
    return float(np.clip(covariance / variance, -5, 5))


def _sigmoid(values: np.ndarray) -> np.ndarray:
    result = np.empty_like(values, dtype=float)
    positive = values >= 0
    result[positive] = 1 / (1 + np.exp(-values[positive]))
    exponent = np.exp(values[~positive])
    result[~positive] = exponent / (1 + exponent)
    return result


def _constant_model(mean: np.ndarray, scale: np.ndarray, base_rate: float) -> LogisticModel:
    prior = float(np.clip(base_rate, 1e-6, 1 - 1e-6))
    return LogisticModel(
        mean=mean,
        scale=scale,
        coef=np.zeros(len(mean), dtype=float),
        intercept=float(log(prior / (1 - prior))),
    )


def _wilson_interval(successes: float, count: int, z: float = 1.96) -> tuple[float, float]:
    if count <= 0:
        return 0.0, 1.0
    proportion = float(np.clip(successes, 0, 1))
    denominator = 1 + z * z / count
    center = (proportion + z * z / (2 * count)) / denominator
    margin = z * sqrt(proportion * (1 - proportion) / count + z * z / (4 * count * count))
    margin /= denominator
    return float(np.clip(center - margin, 0, 1)), float(np.clip(center + margin, 0, 1))


def _conclusion(probability: float, interval_low: float, status: str) -> str:
    if probability > 0.60 and interval_low > 0.60:
        return "样本外证据支持一周上涨概率高于60%"
    if probability > 0.60:
        return "点估计高于60%，但95%区间跨过60%，证据不足"
    if status == "base_rate":
        return "未达到60%，且模型样本外无稳定优势，概率已收缩到基准上涨率附近"
    return "未达到60%"


def _validate_bars(bars: Sequence[DailyBar]) -> None:
    if not bars:
        raise ValueError("bars must be non-empty")
    previous: date | None = None
    for bar in bars:
        if bar.trade_date == previous:
            raise ValueError(f"duplicate bar date: {bar.trade_date.isoformat()}")
        if previous is not None and bar.trade_date < previous:
            raise ValueError("bars must be sorted by trade date")
        if min(bar.open, bar.close, bar.high, bar.low) <= 0:
            raise ValueError("bar prices must be positive")
        if bar.volume < 0:
            raise ValueError("bar volume must not be negative")
        previous = bar.trade_date
