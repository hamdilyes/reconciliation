"""Live prices: the CSV files the page prices a delivery from until its final prices are in (config.LIVE_DIR).

refresh() runs every 15 minutes in the backtest task (backtest/current_run.py, just before its backtest); the page
only reads the files (read(), stamp()), so a page load runs no live query. Each refresh rewrites the deliveries ending
in the last config.LIVE_DAYS days and the next 2 hours. A leg whose query fails keeps its previous file, and live.json
keeps the error until a refresh of that leg works.

Files: cz_entry.csv (value_date = delivery end UTC, product 15 or 60, vwap EUR/MWh, prints, mwh), cz_imbalance.csv
(value_date = quarter-hour end UTC, ceps_eur, inserted UTC), live.json (refreshed_utc, written_utc, legs)."""
from __future__ import annotations

import json
import os
import time

import pandas as pd

from . import config as C
from . import data as D

ENTRY_CSV = C.LIVE_DIR / "cz_entry.csv"
IMBALANCE_CSV = C.LIVE_DIR / "cz_imbalance.csv"
META = C.LIVE_DIR / "live.json"
LEGS = {"cz_entry": ENTRY_CSV, "cz_imbalance": IMBALANCE_CSV}


def _cz_entry(lo: pd.Timestamp, hi: pd.Timestamp) -> pd.DataFrame:
    """The entry VWAP of each CZ contract (15 and 60 minutes) from the live OTE M7 prints, as data._entry_vwap reads
    ote.trades: the prints executed in [start - 67', start - 60'), volume MWh = MW x contract hours, on the delivery
    END, for the ends in (lo, hi]. No print = no row."""
    w0, w1 = C.ENTRY_LEAD_MIN + C.ENTRY_WINDOW_MIN, C.ENTRY_LEAD_MIN
    df = D._sql("""
        SELECT t.delivery_len_minutes AS product, t.delivery_end AS value_date,
               SUM(t.price * t.volume * t.delivery_len_minutes / 60.0)
                   / NULLIF(SUM(t.volume * t.delivery_len_minutes / 60.0), 0) AS vwap,
               COUNT(*) AS prints, SUM(t.volume * t.delivery_len_minutes / 60.0) AS mwh
        FROM exchange_market_data.trades t
        WHERE t.data_source = 'ote-m7' AND t.delivery_len_minutes IN (15, 60)
          AND t.delivery_end > %(lo)s AND t.delivery_end <= %(hi)s
          AND t.execution_time >= t.delivery_start - %(w0)s * interval '1 minute'
          AND t.execution_time <  t.delivery_start - %(w1)s * interval '1 minute'
        GROUP BY 1, 2 ORDER BY 1, 2""", dict(lo=lo.to_pydatetime(), hi=hi.to_pydatetime(), w0=w0, w1=w1))
    if df.empty:
        return pd.DataFrame({"value_date": pd.Series(dtype="datetime64[ns, UTC]"), "product": pd.Series(dtype=int),
                             **{c: pd.Series(dtype=float) for c in ("vwap", "prints", "mwh")}})
    out = pd.DataFrame({"value_date": D._utc(df["value_date"]), "product": pd.to_numeric(df["product"]).astype(int)})
    for c in ("vwap", "prints", "mwh"):
        out[c] = pd.to_numeric(df[c], errors="coerce").values
    return out.dropna(subset=["vwap"])


def _cz_imbalance(lo: pd.Timestamp, hi: pd.Timestamp) -> pd.DataFrame:
    """ČEPS's imbalance price estimate (EUR/MWh) of each quarter-hour, latest insert, on the quarter-hour END, for the
    ends in (lo, hi]."""
    df = D._sql("""
        SELECT DISTINCT ON (i.value_date) i.value_date, i.imbalance_price::float8 AS ceps_eur, i.inserted
        FROM dashboard.imbalance_dataset i
        WHERE i.trading_area = 'cz' AND i.data_source = 'ceps'
          AND i.value_date > %(lo)s AND i.value_date <= %(hi)s
          AND EXTRACT(EPOCH FROM i.value_date - i.start_value_date) / 60 = 15
        ORDER BY i.value_date, i.inserted DESC""", dict(lo=lo.to_pydatetime(), hi=hi.to_pydatetime()))
    if df.empty:
        return pd.DataFrame({"value_date": pd.Series(dtype="datetime64[ns, UTC]"), "ceps_eur": pd.Series(dtype=float),
                             "inserted": pd.Series(dtype="datetime64[ns, UTC]")})
    return pd.DataFrame({"value_date": D._utc(df["value_date"]), "ceps_eur": pd.to_numeric(df["ceps_eur"]),
                         "inserted": D._utc(df["inserted"])}).dropna(subset=["ceps_eur"])


def _replace(tmp, path) -> None:
    """os.replace, retried for a moment: Windows refuses it while the page is reading the file."""
    for _ in range(20):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            time.sleep(0.1)
    os.replace(tmp, path)


def _write_csv(df: pd.DataFrame, path) -> None:
    tmp = path.with_name(path.name + ".tmp")
    df.to_csv(tmp, index=False, date_format="%Y-%m-%dT%H:%M:%S%z")
    _replace(tmp, path)


def _iso(ts) -> str | None:
    return None if ts is None or pd.isna(ts) else pd.Timestamp(ts).isoformat()


def refresh(now: pd.Timestamp | None = None) -> dict:
    """Reads both CZ legs (one after the other: one cquanta connection, user 2026-12-15) for the deliveries ending in
    (now - LIVE_DAYS, now + 2 h] and rewrites their files, then live.json. Returns live.json's content."""
    now = pd.Timestamp.now(tz="UTC") if now is None else now
    lo = now.floor("15min") - pd.Timedelta(days=C.LIVE_DAYS)
    hi = now.floor("15min") + pd.Timedelta(hours=2)
    C.LIVE_DIR.mkdir(parents=True, exist_ok=True)
    old = (meta() or {}).get("legs", {})
    out = {"refreshed_utc": now.isoformat(), "from_utc": lo.isoformat(), "to_utc": hi.isoformat(), "legs": {}}
    t0 = time.time()
    for name, fetch in (("cz_entry", _cz_entry), ("cz_imbalance", _cz_imbalance)):
        try:
            df = fetch(lo, hi)
            _write_csv(df, LEGS[name])
            out["legs"][name] = {"rows": int(len(df)), "last_end_utc": _iso(df["value_date"].max()),
                                 "refreshed_utc": now.isoformat()}
        except Exception as e:      # the previous file stays; the page names the error
            first = (str(e).strip().splitlines() or [type(e).__name__])[0]
            out["legs"][name] = {**old.get(name, {}), "error": f"{type(e).__name__}: {first}"}
    out["seconds"] = round(time.time() - t0, 1)
    out["written_utc"] = pd.Timestamp.now(tz="UTC").isoformat()
    tmp = META.with_name(META.name + ".tmp")
    tmp.write_text(json.dumps(out, indent=1), encoding="utf-8")
    _replace(tmp, META)
    return out


def meta() -> dict | None:
    """live.json, or None (no refresh yet, or unreadable)."""
    m = D.read_json(META)
    return m if isinstance(m, dict) else None


def stamp() -> str | None:
    """When the live files were last written (live.json's written_utc): the page loads again when it changes."""
    m = meta()
    return m.get("written_utc") if m else None


def _read_csv(path, cols: dict) -> pd.DataFrame:
    try:
        df = pd.read_csv(path, float_precision="round_trip")
    except (OSError, ValueError, pd.errors.ParserError):
        df = pd.DataFrame(columns=list(cols))
    if df.empty or not set(cols) <= set(df.columns):
        return pd.DataFrame({c: pd.Series(dtype="datetime64[ns, UTC]" if t == "utc" else t) for c, t in cols.items()})
    for c, t in cols.items():
        df[c] = pd.to_datetime(df[c], utc=True, format="ISO8601") if t == "utc" else df[c].astype(t)
    return df


def read() -> dict:
    """The live files: {"entry": DataFrame (value_date, product, vwap, prints, mwh), "imbalance": Series ceps_eur on
    the quarter-hour end, "meta": live.json or None}. A missing or unreadable file reads as no rows."""
    entry = _read_csv(ENTRY_CSV, {"value_date": "utc", "product": int, "vwap": float, "prints": float, "mwh": float})
    imb = _read_csv(IMBALANCE_CSV, {"value_date": "utc", "ceps_eur": float, "inserted": "utc"})
    imb = imb.drop_duplicates("value_date", keep="last").set_index("value_date")["ceps_eur"].sort_index()
    return {"entry": entry, "imbalance": imb, "meta": meta()}
