"""Pre-registered combo used by the research backtest.

The weights and lookbacks are fixed. They are not searched against a return
target. Core assets are tradable A-share ETFs. The sector sleeve is the
implementable stand-in for Shenwan industry rotation until stock-level history
is stored in Parquet.
"""

from __future__ import annotations

from amazingdata_service.strategy.combo import ComboSpec, Sleeve

_CORE = ("510300.SH", "510500.SH", "511010.SH", "518880.SH")
_SECTORS = ("512010.SH", "159928.SZ", "512880.SH", "512660.SH", "512400.SH", "512800.SH")


def cashbox_combo_v1() -> ComboSpec:
    """50% Faber timing, 30% dual momentum, 20% sector momentum."""

    return ComboSpec(
        sleeves=(
            Sleeve("faber_trend", 0.50, _CORE, "trend", months=10),
            Sleeve("dual_momentum", 0.30, _CORE, "momentum", months=12, top_n=1),
            Sleeve("sector_momentum", 0.20, _SECTORS, "momentum", months=6, top_n=1),
        ),
        cash_annual_rate=0.015,
        commission_rate=0.0002,
        screen_weight=0.0,
        min_years=5.0,
        hurdle=0.05,
    )
