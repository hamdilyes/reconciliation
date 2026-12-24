"""Data of the IvI stage dashboard, all read only and fetched fresh on every call (no cache): xyOps stage events,
stage positions and prices from the DB, and the backtest runs this project stored under backtest/runs/. The one
exception is the live prices of the deliveries whose final prices are not in yet: CSV files the 15-minute task
refreshes (live.py), read by prices(live=True)."""
from __future__ import annotations

import csv
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import pandas as pd
import psycopg2
import requests

from . import config as C

QH = timedelta(minutes=15)


def delivery_length(model_name: str) -> pd.Timedelta:
    """How long one delivery of the model lasts: a quarter-hour, or an hour (C.DELIVERY_MINUTES)."""
    return pd.Timedelta(minutes=C.DELIVERY_MINUTES.get(model_name, 15))


def model_label(model_name: str, task: str) -> str:
    """The dropdown's name of a model: "<owner> - <COUNTRY>-<QH|H>-lag<N>" (e.g. "Salah - CZ-QH-lag6"), from
    C.MODEL_OWNERS, the model name's country, its delivery length and the lag in its task name, plus the model name's
    last part when it is not its generation ("Dany - FR-QH-lag6-limit"); the model name itself when its owner or a
    part is unknown."""
    owner = C.MODEL_OWNERS.get(model_name)
    parts = model_name.split("__")
    lag = re.search(r"_lag(\d+)", task)
    if not owner or len(parts) < 3 or not lag:
        return model_name
    res = "H" if delivery_length(model_name) == pd.Timedelta(hours=1) else "QH"
    extra = "" if re.fullmatch(r"gen_?\d+(_AI)?", parts[-1]) else f"-{parts[-1]}"     # gen1, our BE gen_1_AI
    return f"{owner} - {parts[1].upper()}-{res}-lag{lag.group(1)}{extra}"


def floor15(ts: datetime) -> datetime:
    ts = ts.astimezone(timezone.utc)
    return ts.replace(minute=ts.minute - ts.minute % 15, second=0, microsecond=0)


def _read_env(path) -> dict:
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out


DBError = psycopg2.OperationalError          # the DB refused or could not be reached (the page shows one line)
_SLOTS_FULL = ("remaining connection slots are reserved", "too many clients", "too many connections")


class DBBusy(RuntimeError):
    """Another thread or process of the dashboard held the DB's one connection for longer than the wait."""


class NoSnapshot(RuntimeError):
    """The page has nothing to show for a model yet: the 15-minute job has not read its DB rows (write_page_snapshot)."""


def _connect(tries: int = 6):
    """One connection, closed by its caller. The shared cloud DB sometimes has no free connection slot for a while
    (other clients fill it): that refusal is retried with backoff for about 25 s; any other error (e.g. the VPN down)
    is raised at once."""
    for k in range(tries):
        try:
            return psycopg2.connect(_read_env(C.DB_ENV)["POSTGRES_URI"], connect_timeout=10,
                                    application_name="ivi-stage-dashboard")
        except psycopg2.OperationalError as e:
            if k == tries - 1 or not any(s in str(e) for s in _SLOTS_FULL):
                raise
            time.sleep(min(2 ** k, 10))


# ── one connection per DB (user 2026-12-15) ────────────────────────────────────────────────────────────────────────
# At most ONE cquanta connection and ONE CWP connection at a time, across every thread and process of the dashboard
# (the 15-minute job, the containers it runs, any script; the page reads no DB, see page_snapshot). Each DB has a gate:
# an in-process lock and a lock file (config.DB_LOCK_DIR/db_<name>.lock, freed by the OS when its process dies). A
# connection is opened under its gate, shared by the queries of the same hold (db_hold) and closed when the hold ends.
if os.name == "nt":
    import msvcrt

    def _lock_byte(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)          # OSError when another process holds it

    def _unlock_byte(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
else:
    import fcntl

    def _lock_byte(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock_byte(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_UN)


class _Gate:
    """The one connection of a DB: held by one thread of one process at a time (re-entrant for that thread)."""

    def __init__(self, name: str, connect):
        self.name, self.connect = name, connect
        self.lock = threading.RLock()
        self.depth = 0
        self.fd = None
        self.conn = None

    def acquire(self, wait_s: float) -> None:
        deadline = time.time() + wait_s
        if not self.lock.acquire(timeout=max(wait_s, 0.0)):
            raise DBBusy(f"another thread held the {self.name} connection for {wait_s:.0f} s")
        if self.depth == 0:
            try:
                C.DB_LOCK_DIR.mkdir(parents=True, exist_ok=True)
                fd = os.open(str(C.DB_LOCK_DIR / f"db_{self.name}.lock"), os.O_RDWR | os.O_CREAT)
                while True:
                    try:
                        _lock_byte(fd)
                        self.fd = fd
                        break
                    except OSError:
                        if time.time() >= deadline:
                            os.close(fd)
                            raise DBBusy(f"another process held the {self.name} connection for {wait_s:.0f} s")
                        time.sleep(0.5)
            except BaseException:
                self.lock.release()
                raise
        self.depth += 1

    def release(self) -> None:
        self.depth -= 1
        if self.depth == 0:
            self.drop()
            try:
                _unlock_byte(self.fd)
            finally:
                os.close(self.fd)
                self.fd = None
        self.lock.release()

    def drop(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None


def _open(connect):
    conn = connect()
    conn.autocommit = True          # reads only: never idle in a transaction between the queries of a hold
    return conn


_GATES = {"cquanta": _Gate("cquanta", lambda: _open(_connect)),
          "cwp": _Gate("cwp", lambda: _open(_connect_cwp))}


@contextmanager
def _db(name: str, wait_s: float | None = None):
    """The DB's one connection for a with block: the hold's own when this thread holds the DB (db_hold), else a new
    one, closed at the block's end. A failed query drops it (the next one opens a fresh one)."""
    g = _GATES[name]
    g.acquire(C.DB_GATE_WAIT_S if wait_s is None else wait_s)
    try:
        if g.conn is None or g.conn.closed:
            g.conn = g.connect()
        try:
            yield g.conn
        except BaseException:
            g.drop()
            raise
    finally:
        g.release()


@contextmanager
def db_hold(*names: str, wait_s: float | None = None):
    """Holds the gates of the DBs `names` ("cquanta", "cwp"; always taken in that order) for a with block: no other
    thread or process of the dashboard connects to them meanwhile. A container the block runs connects in their place;
    the queries of the block share one connection per DB, closed at the block's end."""
    held = []
    try:
        for n in sorted(set(names), key=list(_GATES).index):
            _GATES[n].acquire(C.DB_GATE_WAIT_S if wait_s is None else wait_s)
            held.append(n)
        yield
    finally:
        for n in reversed(held):
            _GATES[n].release()


def _sql(query: str, params=None, conn=None) -> pd.DataFrame:
    if conn is None:
        with _db("cquanta") as conn:
            return _sql(query, params, conn)
    with conn.cursor() as cur:
        cur.execute(query, params)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def _utc(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, utc=True)


# ── xyOps ──────────────────────────────────────────────────────────────────────────────────────────────────────────
def ivi_stage_models() -> list[dict]:
    """IvI predict events of the xyOps stage category (one per model): model name from the event's MODEL_URI
    (i__...), task folder from the script's /jobs/stage/<task>/predict.py. Other events of a model (its weekly
    retrain, /jobs/stage/<task>/train.py) are not models. A model with a predict event in the prod category
    (/jobs/prod/<task>/predict.py, config.PROD_TABLE) is followed there: that event is its event (alias prod), and
    event_ids lists the prod one first, then the stage one, for the job logs of either."""
    env = _read_env(C.XYOPS_ENV)
    url, key = env["XYOPS_URL"].rstrip("/"), env["XYOPS_API_KEY"]

    def call(ep):
        r = requests.post(f"{url}/api/app/{ep}/v1", json={}, headers={"X-API-Key": key}, timeout=20)
        r.raise_for_status()
        return r.json()["rows"]

    cats = {c["id"]: c.get("title") for c in call("get_categories")}
    found = {"stage": {}, "prod": {}}                                  # category -> task -> model
    for e in call("get_events"):
        cat = {C.STAGE_CATEGORY: "stage", C.PROD_CATEGORY: "prod"}.get(cats.get(e.get("category")))
        if cat is None:
            continue
        script = (e.get("params") or {}).get("script") or ""
        m = re.search(r"MODEL_URI=[\"']?models:/([^@\"'\s]+)@([^\"'\s]+)", script)
        if not m or not m.group(1).startswith(C.IVI_PREFIX):
            continue
        t = re.search(rf"/jobs/{cat}/([A-Za-z0-9_]+)/predict\.py", script)
        if not t:
            continue
        found[cat].setdefault(t.group(1), {"event_id": e["id"], "title": e["title"], "enabled": bool(e.get("enabled")),
                                           "task": t.group(1), "model_name": m.group(1), "alias": m.group(2)})
    models = []
    for task in list(found["stage"]) + [t for t in found["prod"] if t not in found["stage"]]:
        stage, prod = found["stage"].get(task), found["prod"].get(task)
        m = dict(prod or stage)
        m["event_ids"] = [x["event_id"] for x in (prod, stage) if x]
        models.append(m)
    return models


# ── stage positions ────────────────────────────────────────────────────────────────────────────────────────────────
def code_versions(model_name: str) -> list[tuple[pd.Timestamp | None, str]]:
    """The versions of the stage code, oldest first: (first delivery start it traded, UTC; label). The first one
    (before any fix in config.STAGE_FIXES) has no start; the last one is the code now live."""
    fixes = sorted((pd.Timestamp(w, tz="UTC"), label) for w, label in C.STAGE_FIXES.get(model_name, []))
    return [(None, "first version")] + fixes


def stage_positions(model_name: str, all_rows: bool = False) -> pd.DataFrame:
    """One row per delivery quarter-hour the model wrote to the stage table (the first insert when a slot was
    written twice), from the stage code now live on (the last fix in config.STAGE_FIXES), or every row with a
    `valid` column (= traded by the code now live) when all_rows. value_date = delivery END (UTC), as the model's
    frame and the price legs are stamped. A model promoted to prod: its stage rows until its first prod delivery,
    its prod rows from it on (config.PROD_TABLE); in_prod = the row is from the prod table. limit_price = the order's
    entry limit (details.limit_price, EUR/MWh) of a model with entry limit (C.LIMIT_MODELS), else missing."""
    cols = ("start_value_date, value_date, predicted_value::float8 AS position_mw, model_version, inserted, "
            "(details->>'limit_price')::float8 AS limit_price")
    df = _sql(f"""WITH p AS (SELECT {cols}, TRUE AS in_prod FROM {C.PROD_TABLE} WHERE model_name = %(m)s AND prod)
                  SELECT {cols}, FALSE AS in_prod FROM {C.STAGE_TABLE} WHERE model_name = %(m)s
                     AND start_value_date < COALESCE((SELECT min(start_value_date) FROM p), 'infinity'::timestamptz)
                  UNION ALL SELECT * FROM p
                  ORDER BY value_date, inserted""", {"m": model_name})
    if df.empty:                    # the same columns and types, no rows
        out = pd.DataFrame({c: pd.Series(dtype="datetime64[ns, UTC]") for c in ("start_value_date", "value_date")})
        out["position_mw"] = pd.Series(dtype=float)
        out["model_version"] = pd.Series(dtype=int)
        out["inserted"] = pd.Series(dtype="datetime64[ns, UTC]")
        out["limit_price"] = pd.Series(dtype=float)
        out["in_prod"] = pd.Series(dtype=bool)
        if all_rows:
            out["valid"] = pd.Series(dtype=bool)
        return out
    for c in ("start_value_date", "value_date", "inserted"):
        df[c] = _utc(df[c])
    df["model_version"] = df["model_version"].astype(int)
    df["limit_price"] = pd.to_numeric(df["limit_price"], errors="coerce").astype(float)
    df = df.drop_duplicates("value_date", keep="first").reset_index(drop=True)
    live_from = code_versions(model_name)[-1][0]      # earlier quarter-hours were traded by older stage code
    df["valid"] = True if live_from is None else df["start_value_date"] >= live_from
    return df if all_rows else df[df["valid"]].drop(columns="valid").reset_index(drop=True)


# ── prices ─────────────────────────────────────────────────────────────────────────────────────────────────────────
def _connect_cwp():
    """One connection to the CWP DB (Timescale cloud, read-only login), closed by its caller. Open it through
    _db("cwp") only (one CWP connection at a time)."""
    e = _read_env(C.DB_ENV)
    return psycopg2.connect(host=e["CWP_DB_HOST"], port=e["CWP_DB_PORT"], dbname=e["CWP_DB_NAME"],
                            user=e["CWP_DB_USER"], password=e["CWP_DB_PASSWORD"], connect_timeout=10,
                            application_name="ivi-stage-dashboard")


def _no_rows(name: str) -> pd.Series:
    return pd.Series(dtype=float, name=name, index=pd.DatetimeIndex([], tz="UTC"))


def _cquanta_then_cwp(fetch, start, end, sources: dict, name: str, step: pd.Timedelta = pd.Timedelta(QH)):
    """fetch(lo, hi, conn) gives the rows of the delivery ends in (lo, hi]: read from cquanta for the ends in
    [start, end] (every `step`), then from CWP for the ends cquanta has no row for. sources[name] = the rows each DB
    gave, sources["cwp_ends"][name] = the delivery ends CWP gave; a CWP error leaves those deliveries unpriced and is
    kept in sources["cwp_error"]. CWP is read after cquanta, only when cquanta lacks ends (one connection per DB), and
    only its rows for the ends cquanta lacks are kept."""
    got = fetch(start - step, end, None)
    grid = pd.date_range(start, end, freq=step)
    missing = grid.difference(got.index)
    counts = {"cquanta": int(got.index.isin(grid).sum()), "CWP": 0}
    if len(missing):
        try:
            with _db("cwp") as conn:
                more = fetch(missing.min() - step, missing.max(), conn)
            more = more[more.index.isin(missing)]
            counts["CWP"] = len(more)
            sources.setdefault("cwp_ends", {})[name] = more.index
            got = pd.concat([got, more]).sort_index()
        except (psycopg2.Error, KeyError, DBBusy) as e:  # CWP unreachable, or no CWP_DB_* in .env
            sources["cwp_error"] = (str(e).splitlines() or [type(e).__name__])[0]
    sources[name] = counts
    return got


def _entry_vwap(start, end, conn=None, chunk_days=31, product: int = 15) -> pd.Series:
    """Salah's load_ote_trades_vwap (training script), lead 60, window 7, product 15 (quarter-hour contracts) or 60
    (hourly, the lag-9 card): the VWAP of the OTE prints in [start - 67', start - 60'), indexed on the delivery END.
    No print in the window = no row."""
    lo, hi = C.ENTRY_LEAD_MIN + C.ENTRY_WINDOW_MIN, C.ENTRY_LEAD_MIN
    edges = list(pd.date_range(start, end, freq=f"{chunk_days}D"))
    if not edges or edges[-1] < end:
        edges.append(end)
    parts = []
    for c_start, c_end in zip(edges[:-1], edges[1:]):
        df = _sql(f"""
            SELECT t.period_to AS value_date,
                   SUM(t.price_eur_mwh * t.total_trade_volume_mwh)
                       / NULLIF(SUM(t.total_trade_volume_mwh), 0) AS vwap
            FROM ote.trades t
            WHERE t.product = {product}
              AND t.period_to >  '{c_start}'
              AND t.period_to <= '{c_end}'
              AND t.period_from >= '{c_start - pd.Timedelta(minutes=product)}'
              AND t.period_from <  '{c_end}'
              AND t.realisation_date_time >= t.period_from - INTERVAL '{lo} minutes'
              AND t.realisation_date_time <  t.period_from - INTERVAL '{hi} minutes'
            GROUP BY t.period_to""", conn=conn)
        if not df.empty:
            parts.append(df)
    if not parts:
        return _no_rows("entry")
    df = pd.concat(parts)
    s = pd.Series(pd.to_numeric(df["vwap"], errors="coerce").values, index=_utc(df["value_date"]), name="entry")
    s = s.dropna().sort_index()
    return s[~s.index.duplicated(keep="last")]


def _imbalance_czk(start, end, conn=None) -> pd.Series:
    """113751 (CZK/MWh), latest revision per quarter-hour, on the delivery END (as his daily_eurczk reads it)."""
    df = _sql(f"""SELECT DISTINCT ON (value_date) value_date, value_data FROM public.timeseries_history
                  WHERE timeserie_id={C.IMBALANCE_PRICE_TS} AND value_date>'{start}' AND value_date<='{end}'
                  ORDER BY value_date, tech_ts DESC""", conn=conn)
    if df.empty:
        return _no_rows("exit_czk")
    return pd.Series(pd.to_numeric(df["value_data"]).values, index=_utc(df["value_date"]), name="exit_czk")


def _daily_eurczk(start, end) -> pd.Series:
    """EUR/CZK per Prague delivery day from public.exchange_rates (the daily rate, loaded the same day around 16:05
    Prague, weekdays only); days without one (weekends, holidays, today before the load) carry the previous rate."""
    fx = _sql(f"""SELECT delivery_date::date AS day, exchange_rate FROM public.exchange_rates
                  WHERE base_currency='eur' AND quote_currency='czk'
                  AND delivery_date >= '{start:%Y-%m-%d}'::date - 10 AND delivery_date <= '{end:%Y-%m-%d}'::date""")
    if fx.empty:
        return pd.Series(dtype=float, name="eurczk")
    daily = pd.Series(pd.to_numeric(fx["exchange_rate"]).values, index=pd.to_datetime(fx["day"])).sort_index()
    days = pd.date_range(daily.index.min(), pd.Timestamp(end).tz_convert(C.PRAGUE).tz_localize(None).normalize(),
                         freq="D")
    return daily[~daily.index.duplicated(keep="last")].reindex(days).ffill().rename("eurczk")


def _fr_entry_vwap(lo, hi, conn=None, minutes: int = 15, window: tuple = C.FR_ENTRY_WINDOW_MIN) -> pd.Series:
    """Dany's entry (ivi_dany.db.entry_vwap, gate offset 0): the VWAP of the FR prints of the contract of `minutes`
    (15, or 60 for the hourly card) (FR on either side) executed in (end - window[0]', end - window[1]'] (82, 75 for a
    quarter-hour; 127, 120 for an hour), on the delivery END, for the ends in (lo, hi]. No print = no row."""
    w0, w1 = window
    df = _sql("""
        SELECT t.delivery_end AS value_date,
               sum(t.price * abs(t.volume)) / NULLIF(sum(abs(t.volume)), 0) AS vwap
        FROM exchange_market_data.trades t
        WHERE (t.trading_area_buy = 'fr' OR t.trading_area_sell = 'fr')
          AND t.delivery_len_minutes = %(m)s AND t.delivery_end = t.delivery_start + %(m)s * interval '1 minute'
          AND t.delivery_end > %(lo)s AND t.delivery_end <= %(hi)s
          AND t.execution_time >  t.delivery_end - %(w0)s * interval '1 minute'
          AND t.execution_time <= t.delivery_end - %(w1)s * interval '1 minute'
        GROUP BY t.delivery_end""", dict(lo=lo.to_pydatetime(), hi=hi.to_pydatetime(), w0=w0, w1=w1, m=minutes),
        conn=conn)
    if df.empty:
        return _no_rows("entry")
    s = pd.Series(pd.to_numeric(df["vwap"], errors="coerce").values, index=_utc(df["value_date"]), name="entry")
    return s.dropna().sort_index()


def _fr_imbalance(lo, hi, minutes: int = 15) -> pd.DataFrame:
    """The FR imbalance prices (EUR/MWh) of a long and of a short, latest priority, on the delivery END, for the ends
    in (lo, hi] (his db.imbalance_prices): the rows of `minutes` (15, or 60 for the hourly card: the hour's own row,
    as his contract_minutes 60). cquanta only: CWP denies dashboard.imbalance_dataset."""
    df = _sql("""
        SELECT i.value_date, last(i.imbalance_price_brp_long, i.priority) AS exit_long,
               last(i.imbalance_price_brp_short, i.priority) AS exit_short
        FROM dashboard.imbalance_dataset i
        WHERE i.trading_area = 'fr' AND i.value_date > %(lo)s AND i.value_date <= %(hi)s
          AND EXTRACT(EPOCH FROM i.value_date - i.start_value_date) / 60 = %(m)s
        GROUP BY i.value_date""", dict(lo=lo.to_pydatetime(), hi=hi.to_pydatetime(), m=minutes))
    out = pd.DataFrame({c: pd.to_numeric(df[c], errors="coerce").values for c in ("exit_long", "exit_short")},
                       index=_utc(df["value_date"]) if not df.empty else pd.DatetimeIndex([], tz="UTC"))
    return out.sort_index()


def _cwp_only(fetch, lo, hi, sources: dict, name: str) -> pd.Series:
    """fetch(lo, hi, conn) from CWP only (the model's own source): sources[name] = the rows it gave; a CWP error leaves
    the deliveries unpriced and is kept in sources["cwp_error"]."""
    try:
        with _db("cwp") as conn:
            got = fetch(lo, hi, conn)
    except (psycopg2.Error, KeyError, DBBusy) as e:      # CWP unreachable, or no CWP_DB_* in .env
        sources["cwp_error"] = (str(e).splitlines() or [type(e).__name__])[0]
        got = _no_rows(name)
    sources[name] = {"cquanta": 0, "CWP": len(got)}
    return got


def _be_entry_vwap(lo, hi, conn, minutes: int) -> pd.Series:
    """Zakaria's entry (pull_trades_cwp + fill_spreads): the plain VWAP of the BE XBID contract of `minutes` (15 or 60)
    traded 70 to 60 min before the delivery start (lead_time_seconds in [3600, 4200)), BE on either side, on the
    delivery END, for the ends in (lo, hi]. No trade = no row."""
    df = _sql("""
        SELECT t.delivery_end AS value_date, sum(t.price * t.volume) / NULLIF(sum(t.volume), 0) AS vwap
        FROM exchange_market_data.trades t
        WHERE t.delivery_end > %(lo)s AND t.delivery_end <= %(hi)s AND t.delivery_len_minutes = %(m)s
          AND t.lead_time_seconds >= 3600 AND t.lead_time_seconds < 4200
          AND (t.trading_area_buy = 'be' OR t.trading_area_sell = 'be')
        GROUP BY t.delivery_end""", dict(lo=lo.to_pydatetime(), hi=hi.to_pydatetime(), m=minutes), conn=conn)
    if df.empty:
        return _no_rows("entry")
    s = pd.Series(pd.to_numeric(df["vwap"], errors="coerce").values, index=_utc(df["value_date"]), name="entry")
    return s.dropna().sort_index()


def _be_imbalance(lo, hi, conn=None) -> pd.Series:
    """Zakaria's exit (pull_imbalance_prices): the final imbalance price 116607 (EUR/MWh, public.timeseries), on the
    quarter-hour END, for the ends in (lo, hi]."""
    df = _sql("""SELECT value_date, value_data::float8 AS value_data FROM public.timeseries
                 WHERE timeserie_id = %(ts)s AND value_date > %(lo)s AND value_date <= %(hi)s""",
              dict(ts=C.BE_IMBALANCE_PRICE_TS, lo=lo.to_pydatetime(), hi=hi.to_pydatetime()), conn=conn)
    if df.empty:
        return _no_rows("exit")
    s = pd.Series(pd.to_numeric(df["value_data"]).values, index=_utc(df["value_date"]), name="exit").sort_index()
    return s[~s.index.duplicated(keep="last")]


def _be7_entry_vwap(lo, hi, conn, minutes: int) -> pd.Series:
    """Salah's BE last7min entry (training script month_query + trade_window(.., 60, 67), e_vwap / he_vwap): the VWAP
    sum(price x volume) / sum(volume) of the EPEX prints of the BE contract of `minutes` (15 or 60), BE on either side,
    traded 67 to 60 min before the delivery start (lead_time_seconds in [3600, 4020)), on the delivery END, for the ends
    in (lo, hi]. No print = no row."""
    w0, w1 = C.BE7_ENTRY_WINDOW_MIN
    df = _sql("""
        SELECT t.delivery_end AS value_date, sum(t.price * t.volume) / NULLIF(sum(t.volume), 0) AS vwap
        FROM exchange_market_data.trades t
        WHERE t.data_source = 'epex' AND (t.trading_area_buy = 'be' OR t.trading_area_sell = 'be')
          AND t.delivery_len_minutes = %(m)s AND t.delivery_end > %(lo)s AND t.delivery_end <= %(hi)s
          AND t.lead_time_seconds >= %(s1)s AND t.lead_time_seconds < %(s0)s
        GROUP BY t.delivery_end""", dict(lo=lo.to_pydatetime(), hi=hi.to_pydatetime(), m=minutes, s1=60 * w1,
                                          s0=60 * w0), conn=conn)
    if df.empty:
        return _no_rows("entry")
    s = pd.Series(pd.to_numeric(df["vwap"], errors="coerce").values, index=_utc(df["value_date"]), name="entry")
    return s.dropna().sort_index()


def _be7_nrt(lo, hi, conn=None) -> pd.Series:
    """Salah's BE last7min exit (training script nrt_query, exit_nrt): per quarter-hour of 116607 the last value Elia
    stored within C.BE7_NRT_WITHIN of its first version (public.timeseries_history), on the quarter-hour END, for the
    ends in (lo, hi]. A quarter-hour with no version = no row."""
    df = _sql(f"""
        WITH h AS (SELECT value_date, tech_ts, value_data, min(tech_ts) OVER (PARTITION BY value_date) first_ts
                   FROM public.timeseries_history
                   WHERE timeserie_id = %(ts)s AND value_date > %(lo)s AND value_date <= %(hi)s)
        SELECT value_date, ((array_agg(value_data ORDER BY tech_ts DESC)
                   FILTER (WHERE tech_ts <= first_ts + interval '{C.BE7_NRT_WITHIN}'))[1])::float8 AS v_nrt
        FROM h GROUP BY 1""", dict(ts=C.BE_IMBALANCE_PRICE_TS, lo=lo.to_pydatetime(), hi=hi.to_pydatetime()),
              conn=conn)
    if df.empty:
        return _no_rows("exit")
    s = pd.Series(pd.to_numeric(df["v_nrt"], errors="coerce").values, index=_utc(df["value_date"]), name="exit")
    return s.dropna().sort_index()


def _cz5_entry_vwap(lo, hi, conn=None, minutes: int = 15) -> pd.Series:
    """The AI CZ last5min models' entry (cz_qn_last5min_gen1 VWAP_SQL, cz_hn_last5min_gen1 entries): the VWAP of the
    contract of `minutes` (15 or 60) of the prints in [start - 65', start - 60'), or in [start - 120', start - 60') when
    there is none there, on the delivery END, for the ends in (lo, hi]; the quarter-hour one rounded to the cent, as its
    SQL. Their trade source: ote.trades for the contracts starting before C.CZ5_EMD_FROM, the live M7 feed
    (exchange_market_data.trades, 'ote-m7', MWh = MW x hours) from it. No print = no row."""
    df = _sql("""
        WITH tr AS (
            SELECT period_from AS ds, period_to AS de, realisation_date_time AS rt, price_eur_mwh AS price,
                   total_trade_volume_mwh AS mwh
            FROM ote.trades
            WHERE period_from < %(emd)s::timestamptz AND period_to > %(lo)s AND period_to <= %(hi)s
              AND period_to = period_from + %(m)s * interval '1 minute'
            UNION ALL
            SELECT delivery_start, delivery_end, execution_time, price, volume * delivery_len_minutes / 60.0
            FROM exchange_market_data.trades
            WHERE data_source = 'ote-m7' AND delivery_start >= %(emd)s::timestamptz
              AND delivery_end > %(lo)s AND delivery_end <= %(hi)s AND delivery_len_minutes = %(m)s),
        w AS (
            SELECT de, sum(price * mwh) FILTER (WHERE rt >= ds - interval '65 minutes') AS n5,
                   sum(mwh) FILTER (WHERE rt >= ds - interval '65 minutes') AS v5,
                   sum(price * mwh) AS n60, sum(mwh) AS v60
            FROM tr WHERE rt >= ds - interval '120 minutes' AND rt < ds - interval '60 minutes'
            GROUP BY de)
        SELECT de AS value_date, COALESCE(n5 / NULLIF(v5, 0), n60 / NULLIF(v60, 0)) AS vwap,
               COALESCE(n5 / NULLIF(v5, 0), n60 / NULLIF(v60, 0))::decimal(12,2) AS vwap_cent
        FROM w""", dict(emd=C.CZ5_EMD_FROM, lo=lo.to_pydatetime(), hi=hi.to_pydatetime(), m=minutes), conn=conn)
    if df.empty:
        return _no_rows("entry")
    col = "vwap_cent" if minutes == 15 else "vwap"
    s = pd.Series(pd.to_numeric(df[col], errors="coerce").astype(float).values, index=_utc(df["value_date"]),
                  name="entry")
    return s.dropna().sort_index()


def _imbalance_czk_latest(lo, hi, conn=None) -> pd.Series:
    """113751 (CZK/MWh), the version loaded last (etl_last_update) per quarter-hour, on the quarter-hour END, for the
    ends in (lo, hi] (the AI CZ last5min models' target)."""
    df = _sql(f"""SELECT DISTINCT ON (value_date) value_date, value_data FROM public.timeseries_history
                  WHERE timeserie_id={C.IMBALANCE_PRICE_TS} AND value_date>'{lo}' AND value_date<='{hi}'
                  ORDER BY value_date, etl_last_update DESC""", conn=conn)
    if df.empty:
        return _no_rows("exit_czk")
    return pd.Series(pd.to_numeric(df["value_data"]).values, index=_utc(df["value_date"]), name="exit_czk")


def _per_delivery(q: pd.Series, step: pd.Timedelta) -> pd.Series:
    """Quarter-hour prices (on their END) to the delivery's: an hour = the mean of its four, all four required."""
    if step == pd.Timedelta(QH):
        return q
    g = q.groupby(q.index.ceil("60min"))
    return g.mean().where(g.count() == 4).dropna()


def _live_cz(px: pd.DataFrame, card: str, step: pd.Timedelta) -> dict | None:
    """Fills in place, from the live files (live.read, config.LIVE_DIR), the CZ legs whose final price is not in yet.
    Entry: the delivery days without any final entry (ote.trades loads a whole day at once) take the live M7 VWAPs
    (no live print = no fill, as for a final day); entry_live marks those days. Exit: the deliveries 113751 has no
    price for take ČEPS's estimate (an hour: the mean of its four quarter-hours, all four estimated); exit_live marks
    them. Returns live.json (None before the first refresh)."""
    from . import live as L
    lv = L.read()
    if card == "cz5":       # its entry reads the live M7 feed itself: only the exit is live
        px["entry_live"] = False
    else:
        day = pd.Series((px.index - step).tz_convert(C.PRAGUE).normalize(), index=px.index)
        final_day = px["entry"].notna().groupby(day).transform("any")
        e = lv["entry"]
        e = e[e["product"] == int(step / pd.Timedelta(minutes=1))].drop_duplicates("value_date", keep="last")
        e = e.set_index("value_date")["vwap"]
        px["entry_live"] = ~final_day
        fill = (~final_day).to_numpy() & px.index.isin(e.index)
        px.loc[fill, "entry"] = e.reindex(px.index[fill]).to_numpy()
    imb = _per_delivery(lv["imbalance"], step)
    need = px["exit_eur"].isna().to_numpy() & px.index.isin(imb.index)
    px["exit_live"] = need
    px.loc[need, "exit_eur"] = imb.reindex(px.index[need]).to_numpy()
    px["exit_long"] = px["exit_short"] = px["exit_eur"]
    return lv["meta"]


def prices(model_name: str, start: pd.Timestamp, end: pd.Timestamp, live: bool = False) -> pd.DataFrame:
    """Per delivery END in [start, end], fetched fresh, the model's card (config.PRICE_CARDS): the entry and the exit
    of a long and of a short (EUR/MWh). cquanta first, CWP for the deliveries cquanta lacks; attrs["sources"] = the
    rows each DB gave per price (+ "cwp_error"). live=True: the legs whose final price is not in yet come from the
    live files (config.LIVE_CARDS, with_live), marked in entry_live / exit_live; attrs["live"] = live.json. The legs
    are read one after the other: one connection per DB (user 2026-12-15)."""
    sources: dict = {}
    step = delivery_length(model_name)
    grid = pd.date_range(start, end, freq=step)
    card = C.PRICE_CARDS[model_name]
    if card == "fr":
        entry = _cquanta_then_cwp(_fr_entry_vwap, start, end, sources, "entry")
        imb = _fr_imbalance(start - QH, end)
        px = pd.concat([entry, imb], axis=1).reindex(grid)
    elif card == "fr_h":   # Dany's FR hourly: the 60-min contract's prints, the hour's own imbalance row
        entry = _cquanta_then_cwp(lambda lo, hi, conn: _fr_entry_vwap(lo, hi, conn, 60, C.FR_H_ENTRY_WINDOW_MIN),
                                  start, end, sources, "entry", step)
        imb = _fr_imbalance(start - step, end, 60)
        px = pd.concat([entry, imb], axis=1).reindex(grid)
    elif card == "be":     # Zakaria's: CWP trades, 116607 (an hour: the mean of its four quarter-hours)
        m = int(step / pd.Timedelta(minutes=1))
        entry = _cwp_only(lambda lo, hi, conn: _be_entry_vwap(lo, hi, conn, m), start - step, end, sources, "entry")
        qp = _cquanta_then_cwp(_be_imbalance, start - step + QH, end, sources, "exit")
        px = pd.concat([entry, _per_delivery(qp, step).rename("exit")], axis=1).reindex(grid)
        px["exit_long"] = px["exit_short"] = px["exit"]
    elif card == "be7":    # Salah's BE last7min: CWP EPEX prints [-67', -60'), 116607 nrt (an hour: mean of its four)
        m = int(step / pd.Timedelta(minutes=1))
        entry = _cwp_only(lambda lo, hi, conn: _be7_entry_vwap(lo, hi, conn, m), start - step, end, sources, "entry")
        qp = _cquanta_then_cwp(_be7_nrt, start - step + QH, end, sources, "exit")
        px = pd.concat([entry, _per_delivery(qp, step).rename("exit")], axis=1).reindex(grid)
        px["exit_long"] = px["exit_short"] = px["exit"]
    elif card == "cz5":    # the AI CZ last5min models': 5 min VWAP (60 min fallback), 113751 / 24.25
        m = int(step / pd.Timedelta(minutes=1))
        entry = _cz5_entry_vwap(start - step, end, None, m)
        qp = _cquanta_then_cwp(_imbalance_czk_latest, start - step + QH, end, sources, "exit")
        px = pd.concat([entry, (_per_delivery(qp, step) / C.CZ5_FX).rename("exit_eur")], axis=1).reindex(grid)
        sources["entry"] = {"cquanta": int(px["entry"].notna().sum()), "CWP": 0}
        px["exit_long"] = px["exit_short"] = px["exit_eur"]
    else:
        fx = _daily_eurczk(start - pd.Timedelta(days=1), end)
        if card == "cz_h":    # the hourly contract's prints; the mean of the hour's four quarter-hour prices
            entry = _cquanta_then_cwp(lambda lo, hi, conn: _entry_vwap(lo, hi, conn, product=60), start, end,
                                      sources, "entry", step)
            qp = _cquanta_then_cwp(_imbalance_czk, start - step + QH, end, sources, "exit")
            hour_end = qp.index.ceil("60min")
            g = qp.groupby(hour_end)
            exit_czk = g.mean().where(g.count() == 4).rename("exit_czk")
        else:
            entry = _cquanta_then_cwp(_entry_vwap, start, end, sources, "entry")
            exit_czk = _cquanta_then_cwp(_imbalance_czk, start, end, sources, "exit")
        px = pd.concat([entry, exit_czk], axis=1).reindex(grid)
        day = (px.index - QH).tz_convert(C.PRAGUE).normalize().tz_localize(None)
        px["eurczk"] = fx.reindex(day).values
        px["exit_eur"] = px["exit_czk"] / px["eurczk"]
        px["exit_long"] = px["exit_short"] = px["exit_eur"]     # one imbalance price for both sides
    px.index.name = "value_date"
    px.attrs["sources"] = sources
    return with_live(model_name, px) if live else px


def with_live(model_name: str, px: pd.DataFrame) -> pd.DataFrame:
    """px (prices without the live legs) with the legs whose final price is not in yet from the live files
    (config.LIVE_CARDS, _live_cz; no DB read), as a copy; attrs["live"] = live.json."""
    card = C.PRICE_CARDS.get(model_name)
    if card not in C.LIVE_CARDS or px.empty:
        return px
    px = px.copy()
    px.attrs["live"] = _live_cz(px, card, delivery_length(model_name))
    return px


# ── the page's DB snapshot (user 2026-12-15: one connection per DB, so the page reads no DB) ──────────────────────────
def _replace_file(tmp, path) -> None:
    """os.replace, retried for a moment: Windows refuses it while the page is reading the file."""
    for _ in range(50):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            time.sleep(0.1)
    os.replace(tmp, path)


def write_page_snapshot(m: dict) -> float:
    """The DB rows the page shows of model m, read now: its stage rows (stage_positions, all_rows) and its prices
    without the live legs (the page adds them from the live files), into config.PAGE_SNAPSHOT_DIR/<task>.pkl. The
    15-minute job writes it (backtest/run_backtest.py refresh_page); the page only reads it. Returns the seconds."""
    t0 = time.time()
    name = m["model_name"]
    stage = stage_positions(name, all_rows=True)
    px = (prices(name, stage["value_date"].min(), stage["value_date"].max())
          if name in C.PRICE_CARDS and not stage.empty else None)
    snap = {"read_utc": pd.Timestamp.now(tz="UTC").isoformat(), "model_name": name, "stage": stage, "prices": px,
            "sources": px.attrs.get("sources", {}) if px is not None else {}, "seconds": round(time.time() - t0, 1)}
    C.PAGE_SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    path = C.PAGE_SNAPSHOT_DIR / f"{m['task']}.pkl"
    tmp = path.with_name(path.name + ".tmp")
    pd.to_pickle(snap, tmp)
    _replace_file(tmp, path)
    return snap["seconds"]


def write_page_stamp(info: dict) -> None:
    """config.PAGE_SNAPSHOT_DIR/stamp.json, written last by each refresh: the page loads again when it changes."""
    C.PAGE_SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    path = C.PAGE_SNAPSHOT_DIR / "stamp.json"
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(dict(info, written_utc=pd.Timestamp.now(tz="UTC").isoformat()), indent=1),
                   encoding="utf-8")
    _replace_file(tmp, path)


def page_stamp() -> dict:
    """stamp.json ({} before the first refresh)."""
    got = read_json(C.PAGE_SNAPSHOT_DIR / "stamp.json")
    return got if isinstance(got, dict) else {}


def page_snapshot(task: str) -> dict:
    """The model's DB rows as the 15-minute job last read them (write_page_snapshot), for the page: read_utc, stage
    (with `valid` from the stage code now live, config.STAGE_FIXES) and prices (with the live legs, with_live; None for a
    model without its prices). NoSnapshot before the job's first read."""
    path = C.PAGE_SNAPSHOT_DIR / f"{task}.pkl"
    try:
        snap = pd.read_pickle(path)
    except FileNotFoundError:
        raise NoSnapshot("No DB read for this model yet: the 15-minute job reads it at its next run.") from None
    stage = snap["stage"].copy()
    live_from = code_versions(snap["model_name"])[-1][0]
    if not stage.empty:
        stage["valid"] = True if live_from is None else stage["start_value_date"] >= live_from
    px = snap["prices"]
    if px is not None:
        px.attrs["sources"] = snap.get("sources") or px.attrs.get("sources", {})
        px = with_live(snap["model_name"], px)
    return {"read_utc": snap["read_utc"], "stage": stage, "prices": px}


# ── backtest runs (written by backtest/run_backtest.py) ────────────────────────────────────────────────────────────
def retrains(task: str) -> list[dict]:
    """The model folds of a task (config.RETRAINS_FILE), oldest first, each with `from` (UTC Timestamp) and an absolute
    `model_dir`: a fold predicts the deliveries starting from its `from` until the next fold's."""
    spec = json.loads(C.RETRAINS_FILE.read_text(encoding="utf-8")).get(task) or {}
    out = []
    for r in spec.get("retrains", []):
        r = dict(r, model_dir=str((C.RETRAINS_FILE.parent / r["model_dir"]).resolve()))
        r["from"] = pd.Timestamp(r["from_utc"], tz="UTC")
        out.append(r)
    return sorted(out, key=lambda r: r["from"])


def stage_training(model_name: str, version: int) -> dict:
    """When the stage model version was really trained, read fresh from MLflow (REST, .prod-env login): cq-models'
    train.py opens the MLflow run only once training is over and logs its length as param train_wall_s, so training
    ran from run start - train_wall_s to run start; then the version was registered (created)."""
    uri, auth = _mlflow()
    mv = requests.get(f"{uri}/api/2.0/mlflow/model-versions/get", params={"name": model_name, "version": str(version)},
                      auth=auth, timeout=15)
    mv.raise_for_status()
    mv = mv.json()["model_version"]
    run = requests.get(f"{uri}/api/2.0/mlflow/runs/get", params={"run_id": mv["run_id"]}, auth=auth, timeout=15)
    run.raise_for_status()
    run = run.json()["run"]
    ms = lambda x: pd.Timestamp(int(x), unit="ms", tz="UTC")
    wall = {p["key"]: p["value"] for p in run["data"].get("params", [])}.get("train_wall_s")
    end = ms(run["info"]["start_time"])
    params = {p["key"]: p["value"] for p in run["data"].get("params", [])}
    return {"run_id": mv["run_id"], "registered": ms(mv["creation_timestamp"]), "end": end,
            "start": end - pd.Timedelta(seconds=float(wall)) if wall else None, "train_start": params.get("train_start")}


def fold_of(folds: list[dict], delivery_start: pd.Series) -> pd.Series:
    """Index in `folds` of the fold that predicts each delivery (by its start, UTC); -1 before the first fold."""
    idx = pd.Series(-1, index=delivery_start.index)
    for i, r in enumerate(folds):
        idx[delivery_start >= r["from"]] = i
    return idx


def as_stored(mw: pd.Series) -> pd.Series:
    """Positions as the stage table stores them: predicted_value is numeric(12, C.STAGE_DECIMALS), so Postgres rounds
    the float the job sends (its shortest decimal text) half away from zero. Missing stays missing."""
    from decimal import ROUND_HALF_UP, Decimal

    q = Decimal(1).scaleb(-C.STAGE_DECIMALS)
    return mw.map(lambda x: x if pd.isna(x) else float(Decimal(repr(float(x))).quantize(q, rounding=ROUND_HALF_UP)))


def to_grid(mw: float) -> float:
    """A position on the 0.1 MW XBID grid, x.25 / x.75 rounded up away from zero: the arithmetic of cq-models'
    to_grid (stage/ivi_cz_qn_lag6_gen1/predict.py, PR #10). Missing stays missing."""
    if pd.isna(mw):
        return mw
    mw = float(mw)
    return (1 if mw > 0 else -1) * (-(-round(abs(mw) * 20) // 2)) / 10 if mw else 0.0


def on_grid(model_name: str, delivery_start: pd.Series) -> pd.Series:
    """True for the deliveries stage publishes on the 0.1 MW grid (from C.STAGE_GRID_FROM on)."""
    start = C.STAGE_GRID_FROM.get(model_name)
    if start is None:
        return pd.Series(False, index=delivery_start.index)
    return delivery_start >= pd.Timestamp(start, tz="UTC")


def published(model_name: str, prediction: pd.Series, delivery_start: pd.Series) -> pd.Series:
    """The position stage would publish for a backtest one: on the 0.1 MW grid where stage uses it, else as is."""
    on = on_grid(model_name, delivery_start)
    return prediction.where(~on, prediction.map(to_grid)) if on.any() else prediction


def differs(prediction: pd.Series, stage_mw: pd.Series, bt_limit: pd.Series | None = None,
            stage_limit: pd.Series | None = None) -> pd.Series:
    """A backtest position stage would have stored otherwise (or a missing one). With the limits (a model with entry
    limit, C.LIMIT_MODELS): also a different order limit (both on the 0.01 EUR/MWh tick; none on both sides = same)."""
    out = ~(as_stored(prediction) == stage_mw)
    if bt_limit is not None and stage_limit is not None:
        a, b = bt_limit.astype(float).round(2).to_numpy(), stage_limit.astype(float).round(2).to_numpy()
        out = out | ~((a == b) | (pd.isna(a) & pd.isna(b)))
    return out


def in_force(preds: pd.DataFrame, folds: list[dict]) -> pd.DataFrame:
    """Only the backtest positions made with the fold now in force for their delivery. A fold added later (a weekly
    retrain) makes the older fold's positions of its deliveries obsolete: they are left out and predicted again."""
    if preds.empty or not folds:
        return preds
    i = fold_of(folds, preds["start_value_date"] if "start_value_date" in preds else preds["value_date"] - QH)
    want = [folds[k]["version"] if k >= 0 else -1 for k in i]
    return preds[preds["model_version"].to_numpy() == pd.Series(want).to_numpy()].reset_index(drop=True)


def _mlflow() -> tuple[str, tuple[str, str]]:
    env = _read_env(C.EXVI_PROD / ".prod-env")
    return env["MLFLOW_TRACKING_URI"].rstrip("/"), (env["MLFLOW_TRACKING_USERNAME"], env["MLFLOW_TRACKING_PASSWORD"])


def registered_folds(model_name: str, versions: list[dict] | None = None) -> list[dict]:
    """The model versions stage may trade, oldest first: every MLflow version with for_predictions=True (a version
    whose switch failed is tagged False and never traded), with its training cut and the first delivery it trades:
    its first_delivery_utc tag for a weekly retrain of cq-models' train.py (CZ: Tuesday 06:45-07:00 Prague, after the
    05:30 switch), else its registration time (promoted by hand with is-deploy, which sets the alias at once; plus the
    decision lead, on the delivery grid, for C.REGISTERED_DECISION_LEAD_MIN), or the
    run's first_delivery_utc tag when that is later (the AI monthly folds: the alias moves at the run's switch).
    Read fresh from MLflow (REST, .prod-env login), or from `versions` (registered_versions, already read)."""
    out = []
    for v in (registered_versions(model_name) if versions is None else versions):
        if not v.get("cut_utc"):
            continue
        cut = pd.Timestamp(v["cut_utc"])
        cut = cut.tz_localize("UTC") if cut.tzinfo is None else cut.tz_convert("UTC")
        frm = v["registered"]
        lead = C.REGISTERED_DECISION_LEAD_MIN.get(model_name)
        if lead is not None:                 # the first delivery decided after the alias had moved (on the grid)
            frm = (frm + pd.Timedelta(minutes=lead)).ceil(delivery_length(model_name))
        if v.get("run_first_delivery_utc"):
            frm = max(frm, pd.Timestamp(v["run_first_delivery_utc"], tz="UTC"))
        out.append(dict(v, cut_utc=f"{cut:%Y-%m-%d %H:%M}",
                        from_utc=v.get("first_delivery_utc") or f"{frm:%Y-%m-%d %H:%M}"))
    return sorted(out, key=lambda x: x["version"])


def traded_folds(registered: list[dict], first_start) -> list[dict]:
    """registered_folds without the versions replaced before the model's first stage delivery (first_start, None when
    stage has no row yet), e.g. promoted while the event was still a dry run: they never traded, so they get neither a
    local copy nor a fold."""
    out = []
    for k, f in enumerate(registered):
        nxt = registered[k + 1] if k + 1 < len(registered) else None
        if nxt is not None and (first_start is None or pd.Timestamp(nxt["from_utc"], tz="UTC") <= first_start):
            continue
        out.append(f)
    return out


def aliased_versions(model_name: str, alias: str) -> list[str]:
    """The version an alias points to (as a list: empty when the alias is not set)."""
    uri, auth = _mlflow()
    r = requests.get(f"{uri}/api/2.0/mlflow/registered-models/get", params={"name": model_name}, auth=auth, timeout=15)
    r.raise_for_status()
    return [a["version"] for a in r.json()["registered_model"].get("aliases", []) if a["alias"] == alias]


def registered_versions(model_name: str) -> list[dict]:
    """Every MLflow version of the model that may trade (for_predictions=True), newest first: its run, training
    end day (the run's param run_train_end_date) and start, cut and week (version tags, when a weekly retrain)."""
    uri, auth = _mlflow()
    r = requests.get(f"{uri}/api/2.0/mlflow/model-versions/search",
                     params={"filter": f"name='{model_name}'", "max_results": 1000}, auth=auth, timeout=20)
    r.raise_for_status()
    mvs = [mv for mv in r.json().get("model_versions", [])
           if {t["key"]: t["value"] for t in mv.get("tags", [])}.get("for_predictions") == "True"]

    def one(mv: dict) -> dict:
        tags = {t["key"]: t["value"] for t in mv.get("tags", [])}
        run = requests.get(f"{uri}/api/2.0/mlflow/runs/get", params={"run_id": mv["run_id"]}, auth=auth, timeout=15)
        run.raise_for_status()
        run = run.json()["run"]
        params = {p["key"]: p["value"] for p in run["data"].get("params", [])}
        rtags = {t["key"]: t["value"] for t in run["data"].get("tags", [])}
        end = pd.Timestamp(int(run["info"]["start_time"]), unit="ms", tz="UTC")     # as stage_training reads it
        wall = params.get("train_wall_s")
        # the training cut: the version's or run's tag, the run's train_end param, else (a run logged by its author,
        # e.g. Dany's FR limit v1) the end of its last training day in local time (run_train_end_date is inclusive)
        last_day = params.get("run_train_end_date")
        day_end = (f"{(pd.Timestamp(last_day) + pd.Timedelta(days=1)).tz_localize(C.PRAGUE).tz_convert('UTC'):%Y-%m-%d %H:%M}"
                   if last_day else None)
        # else (the AI last5min folds) the end of the last training delivery: its train_last_start + one delivery
        last_start = params.get("train_last_start")
        delivery_end = (f"{pd.Timestamp(last_start).tz_convert('UTC') + delivery_length(model_name):%Y-%m-%d %H:%M}"
                        if last_start else None)
        return {"version": int(mv["version"]), "run_id": mv["run_id"], "week": tags.get("week"),
                "train_end": last_day,
                "train_start": (params.get("run_train_start_date") or params.get("train_start")
                                or params.get("train_first_start") or C.TRAIN_START_FALLBACK.get(model_name)),
                "cut_utc": (tags.get("training_cut_utc") or rtags.get("training_cut_utc") or params.get("train_end")
                            or day_end or delivery_end),
                "first_delivery_utc": tags.get("first_delivery_utc"), "switch_utc": tags.get("switch_utc"),
                "run_first_delivery_utc": rtags.get("first_delivery_utc"),
                "retrain_utc": rtags.get("retrain_utc"), "retrain_rule": rtags.get("retrain_rule"),
                "registered": pd.Timestamp(int(mv["creation_timestamp"]), unit="ms", tz="UTC"),
                "trained": {"run_id": mv["run_id"], "end": end,
                            "start": end - pd.Timedelta(seconds=float(wall)) if wall else None,
                            "train_start": params.get("train_start"),
                            "registered": pd.Timestamp(int(mv["creation_timestamp"]), unit="ms", tz="UTC")}}

    with ThreadPoolExecutor(8) as ex:           # one request per version, in parallel
        out = list(ex.map(one, mvs))
    return sorted(out, key=lambda x: -x["version"])


def download_run_files(run_id: str, paths: dict[str, str], dest) -> None:
    """Artifacts of an MLflow run to dest/<name>, for {name: artifact path}; any missing one raises."""
    uri, auth = _mlflow()
    dest.mkdir(parents=True, exist_ok=True)
    for name, path in paths.items():
        r = requests.get(f"{uri}/get-artifact", params={"run_id": run_id, "path": path}, auth=auth, timeout=60)
        r.raise_for_status()
        (dest / name).write_bytes(r.content)


def read_json(path) -> dict | None:
    """A run or model file, or None when it is missing or unreadable (a write cut off by sleep or a power loss can
    leave NUL bytes): one bad file never stops the page."""
    try:
        return json.loads(open(path, encoding="utf-8").read())
    except (OSError, ValueError):
        return None


def backtest_running() -> dict | None:
    """The run in progress (backtest/runs/running.json, with a live pid), else None."""
    path = C.BACKTEST_RUNS / "running.json"
    try:
        meta = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return meta if _pid_alive(int(meta.get("pid", 0))) else None


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        h = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)      # PROCESS_QUERY_LIMITED_INFORMATION
        if not h:
            return False
        code = ctypes.c_ulong()
        ctypes.windll.kernel32.GetExitCodeProcess(h, ctypes.byref(code))
        ctypes.windll.kernel32.CloseHandle(h)
        return code.value == 259                                        # STILL_ACTIVE
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def backtest_runs(task: str) -> list[dict]:
    """Finished runs of a task, oldest first: run.json of each backtest/runs/<task>/<stamp>/ plus its folder."""
    out = []
    for d in sorted((C.BACKTEST_RUNS / task).glob("*")):
        meta = read_json(d / "run.json")
        if isinstance(meta, dict):
            meta["dir"] = str(d)
            out.append(meta)
    return out


def last_run(task: str) -> str | None:
    """The newest finished run of a task (backtest_runs(task)[-1]["run"]), reading only from the newest folder down."""
    for d in sorted((C.BACKTEST_RUNS / task).glob("*"), reverse=True):
        meta = read_json(d / "run.json")
        if isinstance(meta, dict):
            return meta.get("run")
    return None


_NA = {"", "nan", "NaN", "-nan", "-NaN", "NA", "N/A", "n/a", "NULL", "null", "None", "<NA>", "#N/A"}


def _read_predictions(path: str) -> tuple[list[str], list[float], list[float]] | None:
    """value_date, prediction and limit (a model with entry limit; NaN otherwise) of one predictions.csv (missing values
    as NaN), or None when it is unreadable (a write cut off): run_predictions' read_csv, for the columns the page uses,
    without its per-file overhead."""
    num = lambda x: float("nan") if x.strip() in _NA else float(x)     # noqa: E731
    try:
        with open(path, newline="", encoding="utf-8") as f:
            rows = csv.reader(f)
            head = next(rows)
            iv, ip = head.index("value_date"), head.index("prediction")
            il = head.index("limit") if "limit" in head else None
            vds, ps, ls = [], [], []
            for r in rows:
                if not r:
                    continue
                vds.append(r[iv])
                ps.append(num(r[ip]))
                ls.append(num(r[il]) if il is not None else float("nan"))
        return vds, ps, ls
    except (OSError, ValueError, IndexError, StopIteration, UnicodeDecodeError):
        return None


def runs_predictions(runs: list[dict], folds: list[dict]) -> pd.DataFrame:
    """in_force(run_predictions(run), folds) of every run, concatenated in run order, read in one pass (the page
    reads hundreds of runs): value_date, prediction, model_version, run, start_value_date, model_output, limit (the
    order's entry limit of a model with one, else NaN)."""
    vds, ps, ls, vers, names, rids = [], [], [], [], [], []
    for run in runs:
        for v, info in (run.get("versions") or {}).items():
            if info.get("exit") != 0:
                continue
            got = _read_predictions(os.path.join(run["dir"], f"v{v}", "predictions.csv"))
            if got is None:
                continue
            vds += got[0]
            ps += got[1]
            ls += got[2]
            n = len(got[0])
            vers += [int(v)] * n
            names += [run.get("model_name", "")] * n
            rids += [run["run"]] * n
    cols = ["value_date", "prediction", "model_version", "run", "start_value_date", "model_output", "limit"]
    if not vds:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame({"value_date": pd.to_datetime(pd.Series(vds), utc=True, format="ISO8601"),
                        "prediction": pd.Series(ps, dtype=float), "model_version": vers, "run": rids,
                        "limit": pd.Series(ls, dtype=float)})
    name = pd.Series(names)
    out["start_value_date"] = out["value_date"] - name.map({n: delivery_length(n) for n in name.unique()})
    out["model_output"] = out["prediction"]
    for n in name.unique():         # one model per task: one pass
        k = (name == n).to_numpy()
        out.loc[k, "prediction"] = published(n, out.loc[k, "prediction"], out.loc[k, "start_value_date"])
    return in_force(out, folds)[cols]


def run_predictions(run: dict) -> pd.DataFrame:
    """The backtest positions of one run: one row per (delivery END, model version) it predicted. prediction = the
    position stage would publish (on the 0.1 MW grid from C.STAGE_GRID_FROM on), model_output = the model's own."""
    frames = []
    for v, info in (run.get("versions") or {}).items():
        f = os.path.join(run["dir"], f"v{v}", "predictions.csv")
        if info.get("exit") == 0 and os.path.exists(f):
            try:
                df = pd.read_csv(f)
                df["value_date"] = _utc(df["value_date"])
            except (OSError, ValueError, KeyError):         # unreadable (cut off): this run's positions do not count
                continue
            df["model_version"] = int(v)
            df["run"] = run["run"]
            frames.append(df)
    if not frames:
        return pd.DataFrame()
    out = pd.concat(frames, ignore_index=True)
    if "limit" not in out:              # the order's entry limit: only a model with entry limit has one
        out["limit"] = float("nan")
    out["start_value_date"] = out["value_date"] - delivery_length(run.get("model_name", ""))
    out["model_output"] = out["prediction"]
    out["prediction"] = published(run.get("model_name", ""), out["prediction"], out["start_value_date"])
    return out


# ── what the live runs logged (xyOps job logs) ─────────────────────────────────────────────────────────────────────
_JOB_LOGS: dict[str, str] = {}      # xyOps job id -> its log, once the job is over: a finished job's log never changes


def _job_log(url: str, key: str, job: dict, timeout: int = 30) -> str | None:
    """The log of an xyOps job (None when the read fails). A job that started over 30 minutes ago is over (the live
    runs abort at 120 s), so its log is kept for the rest of this process: a catch-up reads the same days' logs after
    every chunk, and would otherwise fetch them again one by one each time."""
    jid = job["id"]
    if jid in _JOB_LOGS:
        return _JOB_LOGS[jid]
    r = requests.get(f"{url}/api/app/get_job_log/v1", params={"id": jid}, headers={"X-API-Key": key}, timeout=timeout)
    if not r.ok:
        return None
    if time.time() - float(job["started"]) > 1800:
        _JOB_LOGS[jid] = r.text
    return r.text


def _live_probabilities(event_id: str, deliveries: list[str]) -> dict[str, dict]:
    """P(short_active) and P(long_active) the live run logged for each delivery (END stamp, as text), keyed like the
    input. Reads the event's job logs with the read-only xyOps key, newest first, back to the oldest delivery's run."""
    env = _read_env(C.XYOPS_ENV)
    url, key = env["XYOPS_URL"].rstrip("/"), env["XYOPS_API_KEY"]
    want = {pd.Timestamp(v).tz_convert("UTC"): v for v in deliveries}
    oldest_run = min(want) - pd.Timedelta(minutes=15 + C.DECISION_LEAD_MIN + 15)
    out, offset = {}, 0
    while len(out) < len(want):
        r = requests.post(f"{url}/api/app/search_jobs/v1", json={"query": f"event:{event_id}", "offset": offset,
                          "limit": 100}, headers={"X-API-Key": key}, timeout=30)
        r.raise_for_status()
        rows = r.json().get("rows") or []
        if not rows:
            break
        for job in rows:
            started = pd.Timestamp(job["started"], unit="s", tz="UTC")
            v = started.floor("15min") + pd.Timedelta(minutes=90)        # the delivery END this run decided
            if v in want and want[v] not in out:
                log = _job_log(url, key, job) or ""
                ps = re.search(r"P\(short_active\):\s*([\d.]+)", log)
                pl = re.search(r"P\(long_active\):\s*([\d.]+)", log)
                if ps and pl:
                    out[want[v]] = {"xgb_short": float(ps.group(1)), "xgb_long": float(pl.group(1))}
        if pd.Timestamp(rows[-1]["started"], unit="s", tz="UTC") < oldest_run:
            break
        offset += len(rows)
    return out


def _brussels_delivery(log: str) -> tuple[pd.Timestamp, pd.Timestamp] | None:
    """(start, end) UTC of the delivery a log names as Salah's BE last7min jobs do ("delivery 2026-12-25 00:00-00:15
    Brussels (23:00-23:15 UTC)"), None when it names none that way. The UTC date is the Brussels one or the day
    before (Brussels is ahead of UTC)."""
    d = re.search(r"delivery (\d{4}-\d{2}-\d{2}) (\d{2}:\d{2})-\d{2}:\d{2} Brussels \((\d{2}:\d{2})-(\d{2}:\d{2}) UTC\)",
                  log)
    if not d:
        return None
    local = pd.Timestamp(f"{d.group(1)} {d.group(2)}", tz="UTC")       # the Brussels wall time, read as UTC
    start = pd.Timestamp(f"{d.group(1)} {d.group(3)}", tz="UTC")
    start -= pd.Timedelta(days=1) if start > local else pd.Timedelta(0)
    end = pd.Timestamp(f"{start:%Y-%m-%d} {d.group(4)}", tz="UTC")
    end += pd.Timedelta(days=1) if end <= start else pd.Timedelta(0)
    return start, end


def _live_inputs(event_id: str, deliveries: list[str]) -> dict[str, dict]:
    """What each live run of a model like Dany's FR one logged for its delivery (END stamp, as text, keyed like the
    input): its position line and the inputs missing at its gate ("inputs 11/14, missing [...]"). Reads the event's
    job logs with the read-only xyOps key, newest first, back to the oldest delivery's run."""
    import ast

    env = _read_env(C.XYOPS_ENV)
    url, key = env["XYOPS_URL"].rstrip("/"), env["XYOPS_API_KEY"]
    want = {pd.Timestamp(v).tz_convert("UTC"): v for v in deliveries}
    oldest_run = min(want) - pd.Timedelta(hours=3)    # FR runs 82' before the delivery end, CZ hourly 130'
    out, offset = {}, 0
    while len(out) < len(want):
        r = requests.post(f"{url}/api/app/search_jobs/v1", json={"query": f"event:{event_id}", "offset": offset,
                          "limit": 100}, headers={"X-API-Key": key}, timeout=30)
        r.raise_for_status()
        rows = r.json().get("rows") or []
        if not rows:
            break
        for job in rows:
            log = _job_log(url, key, job) or ""
            d = re.search(r"\((\d{4}-\d{2}-\d{2}) \d{2}:\d{2}-(\d{2}:\d{2}) UTC\)", log)
            if d:
                end = pd.Timestamp(f"{d.group(1)} {d.group(2)}", tz="UTC")
                end += pd.Timedelta(days=1) if d.group(2) == "00:00" else pd.Timedelta(0)
            elif _brussels_delivery(log):                  # Salah's BE last7min jobs
                end = _brussels_delivery(log)[1]
            else:
                continue
            # FR: "inputs 11/14, missing [...]"; CZ hourly: "inputs 10/11, missing at the decision [...]"; the AI
            # last5min jobs: "...; inputs 5/6, missing [...]; ..."; Zakaria's BE jobs: "features 220/229 (96.1%)...;
            # missing [...]", and a "late inputs, ...: <series> <quarter>; ..." line before it; Salah's BE last7min
            # jobs: "FLAT +0 MW for ..., score +0.5192; inputs 17/19, missing [...]"
            p = re.search(r"\] ((?:LONG|SHORT|NO TRADE|FLAT) [+-]?[\d.]+ MW)[^\n]*?; (?:inputs|features) (\d+)/(\d+)"
                          r"([^\n]*)", log)
            if end in want and want[end] not in out and p:
                miss = re.search(r"[,;] missing(?: at the decision)? (\[.*?\])", p.group(4))
                late = re.search(r"late inputs, [^:\n]*: ([^\n]*)", log)
                out[want[end]] = {"position": p.group(1), "inputs": f"{p.group(2)}/{p.group(3)}",
                                  "missing": ast.literal_eval(miss.group(1)) if miss else [], "job": job["id"],
                                  "late": late.group(1).strip() if late else ""}
        if pd.Timestamp(rows[-1]["started"], unit="s", tz="UTC") < oldest_run:
            break
        offset += len(rows)
    return out


def _each_event(read, event_ids, deliveries: list[str]) -> dict[str, dict]:
    """read(event_id, deliveries) over a model's events (ivi_stage_models' event_ids: prod first, then stage), each
    asked only for the deliveries the ones before it did not log."""
    out: dict[str, dict] = {}
    for event_id in ([event_ids] if isinstance(event_ids, str) else event_ids):
        rest = [v for v in deliveries if v not in out]
        if not rest:
            break
        out.update(read(event_id, rest))
    return out


def live_probabilities(event_ids, deliveries: list[str]) -> dict[str, dict]:
    """_live_probabilities over the model's events (one id or a list)."""
    return _each_event(_live_probabilities, event_ids, deliveries)


def live_inputs(event_ids, deliveries: list[str]) -> dict[str, dict]:
    """_live_inputs over the model's events (one id or a list)."""
    return _each_event(_live_inputs, event_ids, deliveries)


# ── deliveries the live job never wrote (config.MISSING_FILE) ───────────────────────────────────────────────────────
def missing_starts(rows: pd.DataFrame, model_name: str) -> list[pd.Timestamp]:
    """The delivery starts (UTC) with no row between the model's first and last row (stage_positions)."""
    if rows.empty:
        return []
    have = pd.DatetimeIndex(rows["start_value_date"]).sort_values()
    grid = pd.date_range(have[0], have[-1], freq=delivery_length(model_name))
    return list(grid.difference(have))


def missing_key(start: pd.Timestamp) -> str:
    return f"{start.tz_convert('UTC'):%Y-%m-%d %H:%M}"


def missing_records() -> dict:
    """task -> delivery start (UTC text, missing_key) -> what its live run logged (config.MISSING_FILE)."""
    return read_json(C.MISSING_FILE) or {}


def _job_record(job: dict, log: str) -> dict:
    """What one live run's xyOps log says about its delivery: the position it logged, P(short) / P(long) (CZ QH), the
    model version, and why it wrote no row."""
    started = pd.Timestamp(job["started"], unit="s", tz="UTC")
    rec = {"job": job["id"], "event": job.get("event"), "run_utc": f"{started:%Y-%m-%d %H:%M:%S}",
           "exit": job.get("code"), "source": "xyOps job log"}
    p = (re.search(r"final prediction ((?:LONG|SHORT|NO TRADE|FLAT)\w*) \(([+-]?[\d.]+)\)", log)      # CZ QH
         or re.search(r"\] ((?:LONG|SHORT|NO TRADE|FLAT)) ([+-]?[\d.]+) MW", log))                     # FR, CZ hourly, BE
    if p:
        rec["position_mw"], rec["logged"] = float(p.group(2)), f"{p.group(1)} {float(p.group(2)):+.2f} MW"
    lim = re.search(r" MW at a limit [<>]= ([+-]?[\d.]+) EUR/MWh", log)        # FR with entry limit
    if lim:
        rec["limit_price"] = float(lim.group(1))
    ps, pl = (re.search(rf"P\({h}_active\):\s*([\d.]+)", log) for h in ("short", "long"))
    if ps and pl:
        rec["p_short"], rec["p_long"] = float(ps.group(1)), float(pl.group(1))
    v = re.search(r"model v(\d+)|, v(\d+)[;,]", log)
    if v:
        rec["model_version"] = int(v.group(1) or v.group(2))
    db = re.search(r"DB write failed: (.*)", log)
    pull = re.search(r"docker: Error response from daemon: (.*)", log + "\n" + (job.get("description") or ""))
    failed = re.search(r"FAILED: (.*)", log)
    if db:
        why = db.group(1).strip()
        rec["reason"] = ("DB write failed: no free connection slot on the DB" if "remaining connection slots" in why
                         else f"DB write failed: {why[:160]}")
    elif pull:
        rec["reason"] = (f"the job never started: the runner image could not be pulled "
                         f"({pull.group(1).strip().rsplit(': ', 1)[-1][:80]}), exit {job.get('code')}")
    elif failed:
        rec["reason"] = failed.group(1).strip()[:200]
    elif job.get("code"):
        rec["reason"] = f"exit {job.get('code')}: {(job.get('description') or '').strip()[:160]}"
    else:
        rec["reason"] = "the job ended without error but wrote no row"
    return rec


def live_missing(event_ids, starts: list[pd.Timestamp]) -> dict[str, dict]:
    """_job_record of the live run of each delivery start (keyed by missing_key), from the model's events (prod first,
    then stage): the job that started in (start - 80', start - 60'] (config.MISSING_RUN_WINDOW_MIN); a delivery no job
    of these events ran for gets that as its reason. Raises when xyOps cannot be read (nothing is recorded then)."""
    env = _read_env(C.XYOPS_ENV)
    url, key = env["XYOPS_URL"].rstrip("/"), env["XYOPS_API_KEY"]
    far, near = (pd.Timedelta(minutes=x) for x in C.MISSING_RUN_WINDOW_MIN)
    want = {missing_key(s): (s - far, s - near) for s in starts}
    oldest = min(lo for lo, _ in want.values())
    out: dict[str, dict] = {}
    for event_id in ([event_ids] if isinstance(event_ids, str) else event_ids):
        offset = 0
        while len(out) < len(want):
            r = requests.post(f"{url}/api/app/search_jobs/v1", json={"query": f"event:{event_id}", "offset": offset,
                              "limit": 100}, headers={"X-API-Key": key}, timeout=30)
            r.raise_for_status()
            rows = r.json().get("rows") or []
            if not rows:
                break
            for job in rows:
                started = pd.Timestamp(job["started"], unit="s", tz="UTC")
                for k, (lo, hi) in want.items():
                    if k not in out and lo < started <= hi:
                        out[k] = _job_record(job, _job_log(url, key, job) or "")
            if pd.Timestamp(rows[-1]["started"], unit="s", tz="UTC") <= oldest:
                break
            offset += len(rows)
    for k in want:
        out.setdefault(k, {"reason": "no live run found in xyOps (an event's jobs go when the event is deleted)",
                           "source": "xyOps job search"})
    return out


# ── the BE night rerun: trades in CWP, the live run's own row (user 2026-12-11) ────────────────────────────────────────
def _logged_delivery(log: str, start: pd.Timestamp) -> dict | None:
    """What a live run's log says about the delivery starting at `start` (UTC), None when the log is of another one:
    the position, the score, the features it missed and the row it scored (Zakaria's BE hourly job logs it as
    "inputs {...}", Salah's BE last7min jobs as "features {...}" at 4 decimals with their inputs missing; None when the
    job logs no row)."""
    import ast

    d = re.search(r"\((\d{4}-\d{2}-\d{2}) (\d{2}:\d{2})-\d{2}:\d{2} UTC\)", log)
    if d:
        logged = pd.Timestamp(f"{d.group(1)} {d.group(2)}", tz="UTC")
    else:
        logged = (_brussels_delivery(log) or (None,))[0]
    if logged is None or logged != start:
        return None
    rec: dict = {"position_mw": None, "score": None, "score_text": None, "missing": None, "row": None}
    p = re.search(r"\] (LONG|SHORT|NO TRADE|FLAT) ([+-]?[\d.]+) MW([^\n]*)", log)
    if p:
        rec["position_mw"] = float(p.group(2))
        sc = re.search(r", score ([+-]?[\d.]+)", p.group(3))
        rec["score"] = float(sc.group(1)) if sc else None
        rec["score_text"] = sc.group(1) if sc else None     # as printed: its decimals (predict_be.same_score)
        miss = (re.search(r"; missing (\[.*?\])", p.group(3))
                or re.search(r"; inputs \d+/\d+, missing (\[.*?\])", p.group(3)))      # Salah's: its inputs
        rec["missing"] = ast.literal_eval(miss.group(1)) if miss else []
    row = re.search(r"\] (?:inputs|features) (\{[^\n]*\})", log)
    if row:
        rec["row"] = json.loads(row.group(1))
    late = re.search(r"\] late inputs, not in the DB at the pull, the features they feed left missing: ([^\n]*)", log)
    rec["late"] = late.group(1).strip() if late else None
    rec.update(_data_cutoff(log))
    return rec


def _data_cutoff(log: str) -> dict:
    """When the live pull read the DB (the BE replay reads the DB as at it, 2026-12-16): the "data cutoff HH:MM:SS UTC
    (DB clock)" line (the BE jobs from 2026-12-11: the pull starts then), else the "pull connections" line (the earlier
    code waited for the decision, checked the connection, then pulled) plus its DB clock offset; the end of that
    second. {} when the log has neither."""
    one = pd.Timedelta(microseconds=999_999)
    c = re.search(r"^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}) \[[^\]\n]+\] data cutoff (\d{2}:\d{2}:\d{2}) UTC \(DB clock\)",
                  log, re.M)
    if c:
        line = pd.Timestamp(f"{c.group(1)} {c.group(2)}", tz="UTC")
        t = pd.Timestamp(f"{c.group(1)} {c.group(3)}", tz="UTC")
        if t - line > pd.Timedelta(hours=12):           # the DB clock before midnight, the host's after it
            t -= pd.Timedelta(days=1)
        elif line - t > pd.Timedelta(hours=12):
            t += pd.Timedelta(days=1)
        return {"data_cutoff_utc": str(t + one), "cutoff_source": "live log: data cutoff"}
    c = re.search(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) \[[^\]\n]+\] pull connections: [^\n]*?DB clock "
                  r"([+-]?\d+(?:\.\d+)?) s from this host", log, re.M)
    if c:
        t = pd.Timestamp(c.group(1), tz="UTC") + pd.Timedelta(seconds=float(c.group(2)))
        return {"data_cutoff_utc": str(t + one), "cutoff_source": "live log: pull connections"}
    return {}


def live_logged(event_ids, starts: list[pd.Timestamp]) -> dict[str, dict]:
    """_logged_delivery of the live run of each delivery start (keyed by missing_key): the job of the model's events
    (prod first, then stage) that started in (start - 80', start - 60'] (config.MISSING_RUN_WINDOW_MIN) and whose log
    names the delivery, with its job id. A start no such job logged is left out."""
    env = _read_env(C.XYOPS_ENV)
    url, key = env["XYOPS_URL"].rstrip("/"), env["XYOPS_API_KEY"]
    far, near = (pd.Timedelta(minutes=x) for x in C.MISSING_RUN_WINDOW_MIN)
    want = {missing_key(s): (s, s - far, s - near) for s in starts}
    out: dict[str, dict] = {}
    if not want:
        return out
    oldest = min(lo for _, lo, _ in want.values())
    for event_id in ([event_ids] if isinstance(event_ids, str) else event_ids):
        offset = 0
        while len(out) < len(want):
            r = requests.post(f"{url}/api/app/search_jobs/v1", json={"query": f"event:{event_id}", "offset": offset,
                              "limit": 100}, headers={"X-API-Key": key}, timeout=30)
            r.raise_for_status()
            rows = r.json().get("rows") or []
            if not rows:
                break
            for job in rows:
                started = pd.Timestamp(job["started"], unit="s", tz="UTC")
                for k, (s, lo, hi) in want.items():
                    if k in out or not lo < started <= hi:
                        continue
                    log = _job_log(url, key, job, timeout=60)
                    rec = _logged_delivery(log, s) if log is not None else None
                    if rec is not None:
                        out[k] = dict(rec, job=job["id"], run_utc=f"{started:%Y-%m-%d %H:%M:%S}")
            if pd.Timestamp(rows[-1]["started"], unit="s", tz="UTC") <= oldest:
                break
            offset += len(rows)
    return out


def stage_missing(model_name: str, value_dates: list[pd.Timestamp]) -> dict[pd.Timestamp, list]:
    """The features the live run left missing (missing_data) of each delivery END, from the row stage_positions keeps
    (the first insert; a model in prod: its prod rows from its first prod delivery on)."""
    if not value_dates:
        return {}
    vds = [pd.Timestamp(v).to_pydatetime() for v in value_dates]
    cols = "value_date, start_value_date, missing_data::text AS missing_data, inserted"
    df = _sql(f"""WITH p AS (SELECT {cols} FROM {C.PROD_TABLE} WHERE model_name = %(m)s AND prod)
                  SELECT {cols} FROM {C.STAGE_TABLE} WHERE model_name = %(m)s AND value_date = ANY(%(v)s)
                     AND start_value_date < COALESCE((SELECT min(start_value_date) FROM p), 'infinity'::timestamptz)
                  UNION ALL SELECT * FROM p WHERE value_date = ANY(%(v)s)
                  ORDER BY value_date, inserted""", {"m": model_name, "v": vds})
    out = {}
    for r in df.drop_duplicates("value_date", keep="first").itertuples():
        try:
            got = json.loads(r.missing_data) if r.missing_data else []
        except ValueError:
            got = None
        out[pd.Timestamp(r.value_date).tz_convert("UTC")] = got if isinstance(got, list) else None
    return out


def cwp_trades_loaded(area: str, minutes: int) -> pd.Timestamp | None:
    """The last delivery end CWP holds trades of `area` for (delivery length `minutes`): its daily load (each Brussels
    delivery day at about 00:31 UTC the next day, one batch)."""
    with _db("cwp") as conn:
        got = _sql("""SELECT max(delivery_end) AS last FROM exchange_market_data.trades
                      WHERE delivery_end > now() - interval '10 days' AND delivery_len_minutes = %(n)s
                        AND (trading_area_buy = %(a)s OR trading_area_sell = %(a)s)""",
                   {"n": int(minutes), "a": area}, conn)["last"].iloc[0]
    return None if got is None or pd.isna(got) else pd.Timestamp(got).tz_convert("UTC")


NIGHT_COLUMNS = ["value_date", "start_value_date", "model_version", "run", "status", "night_mw", "night_score", "night_missing",
                 "stage_sim_mw", "stage_sim_score", "stage_sim_missing", "stage_db_mw", "decision_mw",
                 "decision_source", "decision_masked", "decision_reproduced", "score_reproduced", "live_score",
                 "decision_score", "spreads", "trades_loaded_utc", "data_cutoff_utc", "cutoff_source", "db_now_differs"]


def runs_night(runs: list[dict], folds: list[dict]) -> pd.DataFrame:
    """The BE night reruns (night.csv, predict_be.py) of the ok runs, the newest done one per delivery, made with the
    fold now in force: value_date, model_version, run, the night backtest and the simulated stage position, the DB
    position, the decision row's check, the trade features."""
    frames = []
    for run in runs:
        for v, info in (run.get("versions") or {}).items():
            f = os.path.join(run["dir"], f"v{v}", "night.csv")
            if info.get("exit") != 0 or not os.path.exists(f):
                continue
            try:
                df = pd.read_csv(f)
                df["value_date"] = _utc(df["value_date"])
            except (OSError, ValueError, KeyError):
                continue
            frames.append(df.assign(model_version=int(v), run=run["run"],
                                    start_value_date=df["value_date"] - delivery_length(run.get("model_name", ""))))
    if not frames:
        return pd.DataFrame(columns=NIGHT_COLUMNS)
    out = pd.concat(frames, ignore_index=True)
    out = out[out["status"] == "done"]
    out = in_force(out.reset_index(drop=True), folds)
    out = out.sort_values("run").drop_duplicates("value_date", keep="last")
    return out.reindex(columns=NIGHT_COLUMNS).reset_index(drop=True)


def record_missing(models: list[dict] | None = None) -> dict[str, int]:
    """Every delivery a model's live job never wrote that config.MISSING_FILE lacks: its live run's log, read once
    (the 15-minute task). Returns task -> number of deliveries added."""
    recs, added = missing_records(), {}
    for m in (ivi_stage_models() if models is None else models):
        have = recs.setdefault(m["task"], {})
        todo = [x for x in missing_starts(stage_positions(m["model_name"], all_rows=True), m["model_name"])
                if missing_key(x) not in have]
        if todo:
            have.update(live_missing(m.get("event_ids") or m["event_id"], todo))
            added[m["task"]] = len(todo)
    if added:
        tmp = C.MISSING_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(recs, indent=1, sort_keys=True), encoding="utf-8")
        os.replace(tmp, C.MISSING_FILE)
    return added


# ── when the inputs of a feature reached the DB ────────────────────────────────────────────────────────────────────
# Features named after a derived column read these raw series.
_DERIVED = {"residual": ["ceps_consumption_forecast", "ceps_generation_forecast"],
            "supply_margin": ["ceps_consumption_forecast", "ceps_generation_forecast"],
            "generation_load_ratio": ["ceps_consumption_forecast", "ceps_generation_forecast"],
            "pump": ["pump_generation_ceps"], "iv_residual": ["iv_cz"],
            "down_activation": ["afrr_down", "mfrr_down"], "up_activation": ["afrr_up", "mfrr_up"]}


def model_series(model_dir: str) -> tuple[dict[str, tuple[int, int]], set[int]]:
    """Every DB series of the model (its config.json timeseries_ids) as name -> (id, smallest row shift a feature reads
    it at: step `offset`, else prediction_lag), and the ids of the hourly series (hourly_forecasts)."""
    cfg = json.load(open(os.path.join(model_dir, "pack", "model", "artifacts", "config.json"), encoding="utf-8"))
    lag = int((cfg.get("model_params") or {}).get("prediction_lag", 6))
    offsets: dict[str, int] = {}
    for head in (cfg.get("models") or {}).values():
        for step in ((head or {}).get("feature_pipeline") or {}).get("steps", []):
            prm = step.get("params") or {}
            off = int(prm.get("offset", prm.get("prediction_lag", lag)))
            for col in prm.get("columns") or []:
                offsets[col] = min(offsets.get(col, off), off)
    series = {name: (int(sid), offsets.get(name, lag)) for sid, name in cfg["timeseries_ids"].items()}
    return series, {int(i) for i in cfg.get("categories", {}).get("hourly_forecasts", [])}


def input_series(model_dir: str) -> dict[str, tuple[int, int]]:
    """The DB series the model's trained features read (a series named in a feature, or behind a derived column), as
    name -> (id, row shift); the label and PnL series are left out."""
    series, _ = model_series(model_dir)
    params = json.load(open(os.path.join(model_dir, "pack", "model", "artifacts", "params.json"), encoding="utf-8"))
    feats = set(params["short_feature_names"]) | set(params["long_feature_names"])
    used = {n for n in series if any(n in f for f in feats)}
    for key, src in _DERIVED.items():
        if any(key in f for f in feats):
            used.update(n for n in src if n in series)
    return {n: series[n] for n in sorted(used)}


def late_inputs(model_dir: str, delivery_end, decision, window_start) -> dict[str, dict]:
    """The model's input series with values that reached the DB (first version) after the live run's decision time,
    among the values that run reads: from its slice start to the newest bar a feature reads (the bar ending `shift`
    quarter-hours before the delivery END; hourly series are stamped up to 45 min later). The live run could not see
    those; the backtest, loading later, does. {name: {"n": values, "max_late_s": seconds after the decision}}."""
    used = input_series(model_dir)
    _, hourly = model_series(model_dir)
    v, d = pd.Timestamp(delivery_end).tz_convert("UTC"), pd.Timestamp(decision).tz_convert("UTC")
    lo = pd.Timestamp(window_start).tz_convert("UTC")
    conds, params = [], []
    for sid, shift in used.values():
        bar = v - pd.Timedelta(minutes=15 * shift)
        hi = bar + pd.Timedelta(minutes=45) if sid in hourly else bar
        conds.append("(timeserie_id = %s AND value_date > %s AND value_date <= %s)")
        params += [sid, lo.to_pydatetime(), hi.to_pydatetime()]
    if not conds:
        return {}
    df = _sql(f"""SELECT timeserie_id, count(*) AS n, max(first_written) AS last_written FROM (
                      SELECT timeserie_id, value_date, min(tech_ts) AS first_written FROM public.timeseries_history
                      WHERE {' OR '.join(conds)} GROUP BY timeserie_id, value_date) x
                  WHERE first_written > %s GROUP BY timeserie_id""", params + [d.to_pydatetime()])
    name = {sid: n for n, (sid, _) in used.items()}
    return {name[int(r.timeserie_id)]: {"n": int(r.n), "max_late_s": (pd.Timestamp(r.last_written).tz_convert("UTC")
                                                                      - d).total_seconds()} for r in df.itertuples()}
