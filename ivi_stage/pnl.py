"""Per quarter-hour PnL of the stage positions and of the backtest positions, on the same deliveries and prices."""
from __future__ import annotations

import pandas as pd

from . import config as C


def build(stage: pd.DataFrame, bt: pd.DataFrame, px: pd.DataFrame) -> pd.DataFrame:
    """Rows = the stage quarter-hours whose exit price is published and whose delivery day's trades are loaded. The
    stage line (cum_stage) covers every one. The backtest line (cum_bt) covers the ones it has a position for and
    starts at the stage line's level just before its first one, so both lines share the history up to there. Same
    entry for both; the exit is the one of each position's side (CZ: one imbalance price, FR: brp_long for a long,
    brp_short for a short); no print in the entry window = no fill = 0. A model with entry limit (config.LIMIT_MODELS:
    stage's limit_price, the backtest's limit) fills only at its limit or better, as Dany's backtest.attach_margins: a
    long when the entry <= its limit, a short when the entry >= it; no limit = a market order. live = a leg of the
    delivery is priced from the live files (px's entry_live / exit_live, data.prices(live=True)): its final prices are
    not in yet."""
    df = stage[["start_value_date", "value_date", "position_mw", "model_version"]].copy()
    df["limit_stage"] = stage["limit_price"] if "limit_price" in stage else float("nan")
    if bt.empty:
        df["bt_position_mw"] = df["limit_bt"] = float("nan")
    else:       # the backtest position of the same delivery (from the fold in force then, backtest/retrains.json)
        b = bt[["value_date", "prediction"]].assign(limit_bt=bt["limit"] if "limit" in bt else float("nan"))
        b = b.drop_duplicates("value_date", keep="last")
        df = df.merge(b.rename(columns={"prediction": "bt_position_mw"}), on="value_date", how="left")
    flags = [c for c in ("entry_live", "exit_live") if c in px.columns]
    df = df.join(px[["entry", "exit_long", "exit_short"] + flags], on="value_date")
    df["live"] = df[flags].eq(True).any(axis=1) if flags else False
    day = df["start_value_date"].dt.tz_convert(C.PRAGUE).dt.date
    hours = (df["value_date"] - df["start_value_date"]).dt.total_seconds() / 3600   # 0.25 (quarter-hour) or 1 (hour)
    trades_loaded = df.groupby(day)["entry"].transform(lambda s: s.notna().any())
    for line, pos, limit in (("stage", df["position_mw"], df["limit_stage"]),
                             ("bt", df["bt_position_mw"], df["limit_bt"])):
        spread = df["exit_long"].where(pos > 0, df["exit_short"]) - df["entry"]
        at_limit = limit.isna() | ((pos > 0) & (df["entry"] <= limit)) | ((pos < 0) & (df["entry"] >= limit))
        filled = spread.notna() & at_limit
        df[f"pnl_{line}"] = (hours * pos * spread).where(filled, 0.0)
        # energy traded (MWh): a position is a power (MW) held over the delivery, so its hours x |MW|; no fill, none
        df[f"mwh_{line}"] = (hours * pos.abs()).where(filled, 0.0)
    out = df[df[["exit_long", "exit_short"]].notna().all(axis=1) & trades_loaded].reset_index(drop=True)
    out["cum_stage"] = out["pnl_stage"].cumsum()
    has = out["bt_position_mw"].notna()
    out["cum_bt"] = float("nan")
    if has.any():
        first = int(has.to_numpy().argmax())
        base = float(out["cum_stage"].iloc[first - 1]) if first > 0 else 0.0
        out.loc[has, "cum_bt"] = base + out.loc[has, "pnl_bt"].cumsum()
    return out
