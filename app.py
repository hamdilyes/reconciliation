"""IvI stage vs backtest: cumulative PnL of the stage positions (xyOps, predictions_stage) and of the local backtest
on the same delivery quarter-hours. Run: .venv\\Scripts\\python.exe -m streamlit run app.py (port 8522).

Nothing is cached: every page load reads the stage rows, the prices, MLflow and the backtest runs fresh, for every
model at once (in parallel). Picking another model or another chart start only redraws from what that load read
(user 2026-12-02: "when i click on a button to change view it should load it almost instantly"); the page loads again
once a backtest is over and landed new runs. The one exception: the deliveries whose final prices are not in yet are
priced from the live CSV files the 15-minute task refreshes (ivi_stage/live.py, user 2026-12-03), drawn dotted. The backtest redoes all inference once a day at 11:15 Prague (scheduled task
"IvI Stage Backtest", backtest/scheduled_run.py): fresh DB load, then a replay of the live job for every stage delivery
with the model fold in force then (backtest/retrains.json), on 60 days of history (the reference without the stage
job's issues); never from the page. Each run is kept under backtest/runs/, so the page shows whether reruns change
it; only runs made that way are compared."""
from __future__ import annotations

import html
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from ivi_stage import config as C
from ivi_stage import data as D
from ivi_stage import pnl as P
from ivi_stage import viewer as V      # the Streamlit Cloud copy (V.VIEWER) and its export (V.EXPORT)

BLUE, RED = "#3987e5", "#e66767"          # stage, backtest (validated pair on the dark surface)
INK, MUTED, GRID = "#e8e6e1", "#a3a29d", "rgba(255,255,255,0.08)"
GREEN = "#3fb950"                          # model version (retrain) lines

st.set_page_config(page_title="IvI Reconciliation (Staging)", layout="wide",
                   page_icon=str(C.ROOT / "assets" / "favicon.png"))     # red I on a dark tile
if os.name == "nt" and not V.EXPORT:     # the server answers before the CPU-heavy jobs that often fill every core of this laptop (user
    import ctypes       # 2026-12-02: "dashboard is way too slow"; a load took 30 s instead of 8); idle in between
    _k32 = ctypes.WinDLL("kernel32")          # own prototypes: the process handle is pointer-sized
    _k32.GetCurrentProcess.restype = ctypes.c_void_p
    _k32.SetPriorityClass.argtypes = (ctypes.c_void_p, ctypes.c_uint32)
    _k32.SetPriorityClass(_k32.GetCurrentProcess(), 0x8000)                  # ABOVE_NORMAL_PRIORITY_CLASS


def hm(utc_text: str | None) -> str:
    return f"{pd.Timestamp(utc_text, tz='UTC').tz_convert(C.PRAGUE):%a %H:%M}" if utc_text else "?"


def db_unavailable() -> None:
    """The DB refused the page (no free connection slot after about 25 s of retries, or the VPN down): one line
    instead of a traceback, then the page tries again."""
    st.warning("Database busy or unreachable. Retrying in 30 s.")
    time.sleep(30)
    st.rerun()


def newest_runs(tasks: tuple) -> tuple:
    """What the page watches: each task's newest finished backtest run."""
    return tuple(D.last_run(t) for t in tasks)


def prague(ts: pd.Timestamp) -> str:
    return f"{ts.tz_convert(C.PRAGUE):%a %d %b %H:%M}"


DELIVERY = pd.Timedelta(minutes=15)      # the length of the shown model's deliveries (set once the model is picked)
UNIT = "QHs"                             # their short name in the status line: QHs, or H (hourly models)
ONE, MANY = "quarter-hour", "quarter-hours"   # in table headers; an hourly model says H for both (user 2026-12-02)


def qh(start: pd.Timestamp) -> str:
    """A delivery (quarter-hour or hour), always as start-end (Prague), from its start."""
    a = start.tz_convert(C.PRAGUE)
    return f"{a:%a %d %b %H:%M}-{a + DELIVERY:%H:%M}"


TABLE_CSS = ("<style>.mm{width:100%;border-collapse:collapse;font-size:0.9rem;margin-bottom:.5rem}"
             ".mm th{text-align:left;font-weight:500;opacity:.7;padding:6px 10px;border-bottom:1px solid "
             "rgba(128,128,128,.35);cursor:help;white-space:nowrap}"
             ".mm td{vertical-align:top;padding:6px 10px;border-bottom:1px solid rgba(128,128,128,.18)}"
             ".mm .n{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}</style>")


def table_html(heads: list[tuple[str, str]], rows: list[list[str]], num: set = frozenset(), full: bool = True) -> str:
    """A compact table as HTML: heads = (title, tooltip); cells are HTML; columns in `num` right-aligned; full = page
    width, else as wide as its content."""
    head = "".join(f'<th{" class=n" if i in num else ""} title="{html.escape(t)}">{h}</th>'
                   for i, (h, t) in enumerate(heads))
    body = "".join("<tr>" + "".join(f'<td class="n">{c}</td>' if i in num else f"<td>{c}</td>"
                                    for i, c in enumerate(cells)) + "</tr>" for cells in rows)
    width = "" if full else ' style="width:auto"'
    return f'{TABLE_CSS}<table class="mm"{width}><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>'


def html_table(heads: list[tuple[str, str]], rows: list[list[str]], num: set = frozenset(), full: bool = True) -> None:
    st.markdown(table_html(heads, rows, num, full), unsafe_allow_html=True)


def registered_identical_cell(al: dict | None, reg_tip: str) -> str:
    """A registered fold (the MLflow version itself): 🟢 when every file of its pack/model has the sha256 of the same
    file read from MLflow again (fetch_registered.py --check files, once at the download: a version never changes)."""
    if al is None:
        return "not checked yet"
    if "error" in al:
        return f'<span title="{html.escape(al["error"])}">?</span>'
    differ = sorted({d for x in al.get("registered", {}).values() for d in x.get("differ", [])})
    tip = (f"every file of the local model ({len(al.get('local', {}))}) is byte-identical (sha256) to MLflow v"
           + ", v".join(al.get("registered", {})) + f", checked {al.get('checked_utc', '?')} UTC. ")
    if al.get("identical") and not differ:
        return f'<span title="{html.escape(tip)}{reg_tip}">🟢</span>'
    return f'<span title="{reg_tip}">different: {html.escape(", ".join(differ) or "?")}</span>'


ROUNDING_TOL = 1e-9   # a fitted model whose numbers differ only below this, with identical positions, counts as identical


def rounding_only(x: dict) -> bool:
    """Only floating-point rounding (user 2026-12-15): the fitted coefficients differ by less than ROUNDING_TOL (the CZ
    hourly ridge, about 1e-12) and the positions are identical."""
    d = x.get("max_abs_coef_diff")
    return set(x.get("differ", [])) <= {"ridge"} and d is not None and d < ROUNDING_TOL and x.get("positions_same") is True


def identical_cell(al: dict | None) -> str:
    if al is None:
        return "not checked yet"
    if "error" in al:
        return f'<span title="{html.escape(al["error"])}">?</span>'
    pos = [x for x in al.get("registered", {}).values() if "positions_same" in x]
    # where the positions were compared: FR on the last training quarter-hours, CZ hourly on its test rows
    on = lambda x: x.get("positions_on") or f"the last {x['positions_n']} training quarter-hours"   # noqa: E731
    tip = f"checked {al['checked_utc']} UTC" + "".join(
        f"; positions on {on(x)} {'identical' if x['positions_same'] else 'different'} "
        f"(max |diff| {x['positions_max_abs_diff_mw']:.2g} MW)" for x in pos)
    if al.get("identical"):
        return f'<span title="{html.escape(tip)}">🟢</span>'
    regs = list(al.get("registered", {}).values())
    if regs and all(not x["differ"] or rounding_only(x) for x in regs):
        tip += "".join(f"; coefficients differ by {x['max_abs_coef_diff']:.1e} at most (floating-point rounding)"
                       for x in regs if x["differ"])
        return f'<span title="{html.escape(tip)}">🟢</span>'

    def what(x: dict) -> str:
        pd_ = x.get("pickle_diff") or {}
        if pd_.get("fields"):        # the pickle's differing fields: a float by its distance in units in the last place
            parts = [f"{f['field']} {'+' if f['local'] > f['registered'] else '-'}{f['ulp']} ulp" if f.get("ulp")
                     else str(f["field"]) for f in pd_["fields"]]
            out = f"{pd_['bytes']} byte{'s' if pd_['bytes'] != 1 else ''}: {', '.join(parts)}"
        else:
            out = ", ".join(x["differ"]) or "positions"
        if x.get("positions_same") is not None:
            out += f"; positions {'identical' if x['positions_same'] else 'different'}"
        return out

    return f'<span title="{html.escape(tip)}">🔴 ' + "<br>".join(
        html.escape(what(x)) for v, x in al["registered"].items()
        if x["differ"] or x.get("positions_same") is False) + "</span>"


def trained_cell(end: pd.Timestamp | None, start: pd.Timestamp | None, note: str = "") -> str:
    """When a training finished (Prague), with its start and a note in the tooltip."""
    if end is None:
        return "?"
    tip = (f"training {prague(start)} → {prague(end)}" if start is not None else f"training finished {prague(end)}")
    return f'<span title="{html.escape(tip + note)}">{prague(end)}</span>'


def stage_trained_cell(b: dict, versions: list[int]) -> str:
    out = []
    for v in versions:
        t = b["trained"].get(v)
        if isinstance(t, dict):
            out.append(trained_cell(t["end"], t["start"], f"; registered as v{v} {prague(t['registered'])}"))
        else:                                     # MLflow unreachable (VPN): the rest of the page stands
            e = t if isinstance(t, Exception) else RuntimeError("not read")
            out.append(f'<span title="{html.escape(f"{type(e).__name__}: {e}")}">?</span>')
    return "<br>".join(out) or "/"


def local_training_cell(task: str, ver: int) -> str:
    """A version whose local copy is not ready yet: being trained now, or not yet."""
    log = C.BACKTEST_MODELS / task / f"v{ver}" / "train_run.log"
    if D.backtest_running() and log.exists() and time.time() - log.stat().st_mtime < 3 * 3600:
        t = pd.Timestamp(log.stat().st_ctime, unit="s", tz="UTC")
        return f'<span title="local training started {prague(t)}">training</span>'
    return "not yet"


LIMIT_TIP = ("EUR/MWh: the order fills only at this price or better (a long at or below it, a short at or above). "
             "market = no limit (the IDA input was missing at the gate); / = no trade")


def has_limit(b: dict) -> bool:
    """The model sends limit orders (config.LIMIT_MODELS): its tables show the order limits."""
    return b["m"]["model_name"] in C.LIMIT_MODELS


def limit_text(limit, mw) -> str:
    """An order limit as a table shows it: the price, market (a trade without limit) or / (no trade)."""
    if mw is None or pd.isna(mw) or mw == 0:
        return "/"
    return "market" if limit is None or pd.isna(limit) else f"{limit:.2f}"


# ── loading: everything the page shows of every model, read fresh on every page load ───────────────────────────────
def json_list(text) -> list:
    """A JSON list column of night.csv (NaN or unreadable: none)."""
    try:
        got = json.loads(text) if isinstance(text, str) else []
    except ValueError:
        return []
    return got if isinstance(got, list) else []


def mismatch_records(ok_runs: list[dict], keys: set) -> dict:
    """For each (delivery END, version) in keys: its entry in the newest run's v<ver>/mismatches.json that has one
    (the replay's and the live run's probabilities, and the inputs that reached the DB after the live decision time).
    Each file is read once."""
    out, todo = {}, {}
    for vd, ver in keys:
        todo.setdefault(int(ver), set()).add(vd)
    for r in reversed(ok_runs):
        if not any(todo.values()):
            break
        for ver, vds in todo.items():
            if not vds:
                continue
            found = D.read_json(os.path.join(r["dir"], f"v{ver}", "mismatches.json"))
            if not isinstance(found, dict):
                continue
            for k, x in found.items():
                t = pd.Timestamp(k)
                if t in vds:
                    out[(t, ver)] = x
                    vds.discard(t)
    return out


def alignment(runs: list[dict], ver: int, model_dir: str | None = None) -> dict | None:
    """The newest run's v<ver>/alignment.json (written by the daily backtest and a new fold's first run), else the
    copy's own check (model_dir/alignment.json, when the copy was trained)."""
    for r in reversed(runs):
        found = D.read_json(os.path.join(r["dir"], f"v{ver}", "alignment.json"))
        if isinstance(found, dict):
            return found
    return D.read_json(os.path.join(model_dir, "alignment.json")) if model_dir else None


def not_in_db_rows(task: str, name: str, s_all: pd.DataFrame, preds: pd.DataFrame, ok_runs: list[dict],
                   recipe: dict) -> list[dict]:
    """The deliveries the live job never wrote (between the model's first and last row, user 2026-12-07): what its
    live run logged (config.MISSING_FILE) and the newest backtest position (with P short / long for CZ QH)."""
    starts = D.missing_starts(s_all, name)
    if not starts:
        return []
    recs = D.missing_records().get(task) or {}
    p = preds[preds["start_value_date"].isin(starts)] if not preds.empty else preds
    newest = p.sort_values("run").groupby("start_value_date").last() if not p.empty else pd.DataFrame()
    files = {}
    if recipe.get("diagnostics") == "cz" and not newest.empty:     # the replay's probabilities, from its run files
        for run in {r for r in newest["run"]}:
            got = D.run_predictions(next(x for x in ok_runs if x["run"] == run))
            files[run] = got.set_index("value_date") if not got.empty else got
    out = []
    for s in starts:
        row = {"start": s, "rec": recs.get(D.missing_key(s))}
        if s in newest.index:
            n = newest.loc[s]
            row.update(bt_mw=float(n["prediction"]), bt_version=int(n["model_version"]),
                       bt_limit=float(n["limit"]) if "limit" in n else float("nan"))
            f = files.get(n["run"])
            vd = s + D.delivery_length(name)
            if f is not None and not f.empty and vd in f.index and {"p_short", "p_long"} <= set(f.columns):
                hit = f.loc[[vd]].iloc[-1]
                row["bt_p"] = (float(hit["p_short"]), float(hit["p_long"]))
        out.append(row)
    return out


def load(m: dict) -> dict:
    """Everything the page shows of one model: stage rows and prices as the 15-minute job last read them from the DB
    (D.page_snapshot: the page reads no DB, one connection per DB, user 2026-12-15), MLflow versions, backtest runs
    (local files). No snapshot yet propagates (D.NoSnapshot); MLflow errors leave their cells as "?", as before."""
    task, name = m["task"], m["model_name"]
    has_recipe = task in C.BACKTEST_RECIPES
    recipe = C.BACKTEST_RECIPES.get(task, {})
    priced = name in C.PRICE_CARDS                                 # a model without its prices: no lines yet
    snap = D.page_snapshot(task)
    with ThreadPoolExecutor(3) as ex:
        f_vers = ex.submit(D.registered_versions, name)            # MLflow, while the files are read
        f_alias = None if has_recipe else ex.submit(D.aliased_versions, name, m["alias"])
        s_all = snap["stage"]                                      # the chart: every stage quarter-hour
        runs = [r for r in D.backtest_runs(task) if r.get("method") == recipe["method"]] if has_recipe else []
        try:
            vers = f_vers.result()
        except Exception as e:                                     # MLflow unreachable (VPN)
            vers = e
        try:
            alias = {int(v) for v in f_alias.result()} if f_alias else set()
        except Exception:
            alias = set()
        # Every section always shows, the same for every model, empty until its data comes (no stage row, no backtest)
        folds = D.retrains(task) if has_recipe else []                 # the model folds (backtest/retrains.json)
        if has_recipe:
            try:    # + the weekly retrains stage got whose local copy is not trained yet: own line, own period
                if isinstance(vers, Exception):
                    raise vers
                _known = max((r["version"] for r in folds), default=0)
                _first = s_all["start_value_date"].min() if not s_all.empty else None
                folds += [dict(f, **{"from": pd.Timestamp(f["from_utc"], tz="UTC"), "pending": True})
                          for f in D.traded_folds(D.registered_folds(name, vers), _first) if f["version"] > _known]
            except Exception:                                          # MLflow unreachable: the local folds only
                pass
        fold = D.fold_of(folds, s_all["start_value_date"])             # which fold predicts each stage quarter-hour
        ok_runs = [r for r in runs if r.get("ok")]
        full_runs = [r for r in ok_runs if r.get("scope", "all") == "all"]   # daily (or by hand): all inference redone
        latest = full_runs[-1] if full_runs else None       # the chart, the models and the earlier stage code use it
        # every backtest position of every ok run (daily + 15-min), each made with the fold now in force for its
        # delivery (after a weekly retrain the older fold's positions of its deliveries no longer count)
        preds = D.runs_predictions(ok_runs, folds) if ok_runs else pd.DataFrame()
        # The BE night rerun (user 2026-12-11, config "night"): once CWP holds a day's trades (one batch at about
        # 00:31 UTC the next day), a delivery's backtest is the night rerun (data now + the trade features) and its
        # stage position on this page the simulated one (the decision-time row + the trade features), "stage simulated
        # because of live trades"; the DB position stays in db_position_mw (the DB is untouched)
        night = D.runs_night(ok_runs, folds) if recipe.get("night") and ok_runs else D.runs_night([], [])
        if not night.empty:
            night = night[night["value_date"].isin(s_all["value_date"])].reset_index(drop=True)
        s_all["db_position_mw"] = s_all["position_mw"]
        s_all["simulated"] = False
        night_preds = pd.DataFrame()
        if not night.empty:
            sim = night.set_index("value_date")["stage_sim_mw"].astype(float)
            k = s_all["value_date"].isin(sim.index)
            s_all.loc[k, "position_mw"] = D.as_stored(s_all.loc[k, "value_date"].map(sim)).to_numpy()
            s_all.loc[k, "simulated"] = True
            night_mw = night["night_mw"].astype(float)
            night_preds = pd.DataFrame({
                "value_date": night["value_date"], "prediction": D.published(name, night_mw, night["start_value_date"]),
                "model_version": night["model_version"].astype(int), "run": night["run"],
                "start_value_date": night["start_value_date"], "model_output": night_mw, "limit": float("nan")})
            # the night rerun overwrites the day's backtest positions of its deliveries
            preds = pd.concat([preds[~preds["value_date"].isin(night["value_date"])] if not preds.empty else preds,
                               night_preds], ignore_index=True)
        bt = preds[preds["run"] == latest["run"]].reset_index(drop=True) if latest else pd.DataFrame()
        # the chart's backtest positions: the latest full run, plus the newer current-stage runs for the deliveries
        # it lacks (bt last: it wins a delivery both have)
        newer = {r["run"] for r in ok_runs[ok_runs.index(latest) + 1 if latest else 0:]}
        frames = [f for f in ((preds[preds["run"].isin(newer)] if not preds.empty else preds), bt) if not f.empty]
        bt_chart = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        if not night_preds.empty:       # the night rerun wins its deliveries, whichever run is newer
            keep_bt = bt_chart[~bt_chart["value_date"].isin(night_preds["value_date"])] if not bt_chart.empty \
                else bt_chart
            bt_chart = pd.concat([f for f in (keep_bt, night_preds) if not f.empty], ignore_index=True)
        code = D.code_versions(name)                                   # the stage code versions, the last one live
        first_qh = s_all["start_value_date"].min() if not s_all.empty else None
        code_of = pd.Series(0, index=s_all.index)                      # which stage code version traded each one
        for _k, (_w, _) in enumerate(code[1:], 1):
            code_of[s_all["start_value_date"] >= _w] = _k
        s_all["code"] = code_of
        # every backtest position of every ok run next to stage's; missing = different
        hist_all = preds
        if not hist_all.empty:
            hist_all = hist_all.drop(columns="start_value_date").merge(
                s_all[["value_date", "start_value_date", "position_mw", "limit_price", "code", "db_position_mw",
                       "simulated"]], on="value_date", how="inner")
            # as stage stores it; a model with entry limit: its order limit too (none on both sides = same)
            hist_all["differs"] = D.differs(hist_all["prediction"], hist_all["position_mw"], hist_all["limit"],
                                            hist_all["limit_price"])

        def code_clean(k: int) -> bool:
            """Stage code version k is fully aligned: backtested, and no backtest run gives another position."""
            g = hist_all[hist_all["code"] == k] if not hist_all.empty else hist_all
            return len(g) > 0 and not g["differs"].any()

        # Current stage (user 2026-12-01): from the oldest stage code version from which every version is fully
        # aligned (the code now live always counts; while it is fully aligned too, the clean versions just before it
        # join it), else the code now live only. The versions before that start are the "Earlier stage code". The
        # models of config.STAGE_FROM_LAST_FIX: the code now live only (user 2026-12-11).
        cur = len(code) - 1
        live_differs = not hist_all.empty and bool(hist_all.loc[hist_all["code"] == cur, "differs"].any())
        if not live_differs and name not in C.STAGE_FROM_LAST_FIX:
            while cur > 0 and code_clean(cur - 1):
                cur -= 1
        hist = hist_all[hist_all["code"] >= cur] if not hist_all.empty else hist_all   # Current stage's deliveries
        bad = (hist[hist.groupby(["value_date", "model_version"])["differs"].transform("any")]
               if not hist.empty else hist)                            # the deliveries where a run differs
        recs = mismatch_records(ok_runs, set(zip(bad["value_date"], bad["model_version"]))) if not bad.empty else {}
        # a night rerun's mismatch: the inputs the simulated stage row lacks (missing in the live run) that the night
        # backtest has, and whether the decision row gives the DB position back
        for r in night.itertuples():
            if (r.value_date, int(r.model_version)) in recs or (not bad.empty and r.value_date in set(bad["value_date"])):
                sim_missing, night_missing = json_list(r.stage_sim_missing), json_list(r.night_missing)
                recs[(r.value_date, int(r.model_version))] = {
                    "late_names": [x for x in sim_missing if x not in night_missing],
                    "night": {"decision_reproduced": bool(r.decision_reproduced), "decision_source": r.decision_source,
                              "stage_sim_score": r.stage_sim_score, "night_score": r.night_score}}
        # the models of config.STAGE_FROM_LAST_FIX: from their last fix on only, as Current stage (user 2026-12-11)
        never_written = not_in_db_rows(task, name, s_all[s_all["valid"]] if name in C.STAGE_FROM_LAST_FIX else s_all,
                                       preds, ok_runs, recipe)
        # the Models table: each fold's local copy (train.json, alignment) and when each stage version was trained
        fold_files = []
        for r in folds:
            # a registered fold not in retrains.json yet may already have its local copy in its usual folder
            md = r.get("model_dir") or str(C.BACKTEST_MODELS / task / f"v{r['version']}")
            fold_files.append((md, D.read_json(os.path.join(md, "train.json")) or {}, alignment(runs, r["version"], md)))
        version_files = {}
        if not has_recipe and not isinstance(vers, Exception):
            for v in vers:
                d = C.BACKTEST_MODELS / task / f"v{v['version']}"
                version_files[v["version"]] = (D.read_json(d / "train.json") or {}, D.read_json(d / "alignment.json"))
        need = set()
        for i, r in enumerate(folds):
            need |= set(int(v) for v in s_all.loc[fold == i, "model_version"].unique()) or {r["version"]}
        if not has_recipe and not isinstance(vers, Exception):
            need |= {v["version"] for v in vers}
        trained = {v["version"]: v["trained"] for v in vers} if not isinstance(vers, Exception) else {}
        missing = sorted(need - set(trained))

        def stage_training(v: int):
            try:
                return D.stage_training(name, v)
            except Exception as e:                                     # MLflow unreachable (VPN)
                return e
        trained.update(zip(missing, ex.map(stage_training, missing)))
        # the prices of every stage delivery: each chart start shows a part of them; the ones not final yet from the
        # live files (config.LIVE_DIR)
        px = snap["prices"] if priced and snap["prices"] is not None and not s_all.empty else pd.DataFrame()
    b = dict(m=m, task=task, read_utc=snap["read_utc"], has_recipe=has_recipe, recipe=recipe, priced=priced,
             s_all=s_all, runs=runs,
             ok_runs=ok_runs, latest=latest, folds=folds, fold=fold, bt=bt, bt_chart=bt_chart, code=code,
             first_qh=first_qh, hist=hist, bad=bad, recs=recs, cur=cur, px=px, vers=vers, alias=alias,
             fold_files=fold_files, version_files=version_files, trained=trained, missing=never_written,
             night=night, night_meta=next((r["night"] for r in reversed(runs) if isinstance(r.get("night"), dict)),
                                          None))
    starts = chart_starts(code, first_qh).items()
    # a BE card: the chart of each exit (config.BE_EXITS, user 2026-12-22), the toggle above it shows one
    b["charts_by_exit"] = {x: {label: chart_figure(dict(b, px=D.with_exit(px, x)), start) for label, start in starts}
                           for x in D.be_exits(px)} or None
    b["exit_last"] = {x: D.with_exit(px, x)["exit_long"].last_valid_index() for x in D.be_exits(px)}
    b["charts"] = ((b["charts_by_exit"] or {}).get(C.BE_EXIT_DEFAULT)
                   or {label: chart_figure(b, start) for label, start in starts})
    return b


def load_all(ms: list[dict]) -> dict:
    """load() of every model, in parallel; a model whose load failed keeps its exception (shown when picked)."""
    def one(m):
        try:
            return load(m)
        except Exception as e:
            return e
    with ThreadPoolExecutor(len(ms)) as ex:
        return dict(zip((m["task"] for m in ms), ex.map(one, ms)))


# ── drawing: from what the page load read, nothing read here ────────────────────────────────────────────────────────
def version_models(b: dict) -> None:
    """The Models section of a model without a backtest of its positions yet (or without stage rows): one line per
    MLflow version that may trade, its own training next to the backtest's copy of it, and whether they are
    byte-identical (backtest/models/<task>/v<version>/alignment.json, run_backtest.ensure_copies). Same columns as
    the backtest folds' table."""
    m, s_all = b["m"], b["s_all"]
    vers = [] if isinstance(b["vers"], Exception) else b["vers"]      # MLflow unreachable (VPN): the header only
    rows = []
    for v in vers:
        tj, al = b["version_files"].get(v["version"], ({}, None))
        bt_end = pd.Timestamp(tj["trained_at_utc"], tz="UTC") if tj.get("trained_at_utc") else None
        bt_start = bt_end - pd.Timedelta(seconds=float(tj["train_wall_s"])) if bt_end is not None and tj.get(
            "train_wall_s") else None
        start = pd.Timestamp(v["train_start"]) if v.get("train_start") else None
        cut = pd.Timestamp(v["cut_utc"], tz="UTC") if v.get("cut_utc") else None
        mine = s_all[s_all["model_version"] == v["version"]]
        rows.append([
            f"v{v['version']}" + (f" @{m['alias']}" if v["version"] in b["alias"] else ""),
            f'<span title="{html.escape(v.get("retrain_rule") or "")}">week of {v["week"]}</span>' if v.get("week")
            else "by hand",
            stage_trained_cell(b, [v["version"]]),
            trained_cell(bt_end, bt_start) if bt_end is not None else local_training_cell(b["task"], v["version"]),
            f"{start:%d %b %Y} → {prague(cut)}" if start is not None and cut is not None else "?",
            f"{len(mine)} since {qh(mine['start_value_date'].min())}" if len(mine) else "/",
            f"v{v['version']}" if len(mine) else "/",
            identical_cell(al)])
    html_table([("model", "One line per MLflow version that may trade (for_predictions=True); @alias = the version "
                          "the stage event loads"),
                ("schedule", "The weekly retrain it belongs to (hover for the rule), or by hand"),
                ("stage trained", "Prague time: when the MLflow version's training finished. Hover for its start and "
                                  "when it was registered"),
                ("backtest trained", "Prague time: when the backtest's own copy finished training (cq-models' "
                                     "train.py as the version's run logged it, same training end). Hover for its start"),
                ("training data", "From the first training day to the cut (Prague time)"),
                (f"stage {MANY}", "Rows of this version in the stage table"),
                ("stage model", "The MLflow version stage ran on them"),
                ("identical", "🟢 = the backtest's copy is byte-identical to the MLflow version (the fitted model, "
                              "python_model.pkl). Hover for the positions on the last training days")],
               rows, num={5})


def chart_starts(code: list, first_qh) -> dict:
    """The chart's starts: Initial = the first stage quarter-hour, Correction k = the first delivery of the k-th fix
    (config.STAGE_FIXES)."""
    starts = {"Initial": first_qh}
    starts.update({f"Correction {k}": w for k, (w, _) in enumerate(code[1:], 1)})
    return starts


def chart_figure(b: dict, start) -> tuple[go.Figure, list[str]]:
    """The chart from one start: cumulative PnL, both lines from 0 there. And the captions under it. Built by the page
    load, once per start, so picking a start only shows it. "Initial" spans every dashed line; a correction's chart
    starts at that correction (user 2026-12-16: the chart moves to the left, the lines before it are off the chart). A
    model followed to prod gets a red dashed line at its first prod delivery (user 2026-12-16)."""
    m, s_all, folds, fold, px = b["m"], b["s_all"], b["folds"], b["fold"], b["px"]
    dl = D.delivery_length(m["model_name"])
    naive = lambda t: t.tz_convert(C.PRAGUE).tz_localize(None)    # plotly axis time: Prague wall clock  # noqa: E731
    rows = (s_all[s_all["start_value_date"] >= start] if start is not None else s_all.iloc[0:0]).reset_index(drop=True)
    df = P.build(rows, b["bt_chart"], px) if not px.empty and not rows.empty else pd.DataFrame()

    anchor = naive(start) if start is not None else None            # the chosen start: both lines start at 0 there
    traces, shapes, notes = [], [], []                              # one Figure call at the end (validated once)
    if not df.empty:
        # a cumulative point sits at its delivery's end (1 s before, so the hover header keeps the delivery's day)
        x = (df["value_date"] - pd.Timedelta(seconds=1)).dt.tz_convert(C.PRAGUE).dt.tz_localize(None)
        a = df["start_value_date"].dt.tz_convert(C.PRAGUE)
        live = df["live"].to_numpy(bool)
        k = int(live.argmax()) if live.any() else len(df)      # from the first delivery priced live on: dotted
        # first hover line: the quarter-hour as start-end (the hover header shows the day)
        one = rows.drop_duplicates("value_date").set_index("value_date")
        db_mw = df["value_date"].map(one["db_position_mw"].where(one["simulated"].astype(bool))) \
            if "simulated" in one else pd.Series(float("nan"), index=df.index)
        traces.append(go.Scatter(x=x, y=df["cum_stage"], mode="markers", marker=dict(opacity=0), showlegend=False,
                                 customdata=[f"{t:%H:%M}-{t + dl:%H:%M}" + (" (live prices)" if lv else "")
                                             + ("" if pd.isna(d) else f"<br>🌙 stage simulated because of live trades "
                                                                       f"(DB {d:+.2f} MW)")
                                             for t, lv, d in zip(a, live, db_mw)],
                                 hovertemplate="%{customdata}<extra></extra>"))
        for col, pos, name, color in (("cum_stage", "position_mw", "Stage", BLUE),
                                      ("cum_bt", "bt_position_mw", "Backtest", RED)):
            final, est = df[col].iloc[:k].notna(), df[col].iloc[k:].notna()
            for part, dash, has in ((slice(0, k), "solid", final), (slice(k, None), "dot", est)):
                if has.any():
                    traces.append(go.Scatter(
                        x=x.iloc[part], y=df[col].iloc[part], name=name, mode="lines", connectgaps=True,
                        line=dict(color=color, width=2, dash=dash), legendgroup=name,
                        showlegend=dash == "solid" or not final.any(), customdata=df[[pos]].values[part],
                        hovertemplate=f"{name}: %{{y:,.0f}} EUR (position %{{customdata[0]:+.2f}} MW)<extra></extra>"))
            if final.any() and est.any():               # the dotted part goes on from the solid one's end
                i, j = final[final].index[-1], est[est].index[0]
                traces.append(go.Scatter(x=[x.iloc[i], x.iloc[j]], y=[df[col].iloc[i], df[col].iloc[j]],
                                         mode="lines", hoverinfo="skip", showlegend=False, legendgroup=name,
                                         line=dict(color=color, width=2, dash="dot")))
            if df[col].notna().iloc[0]:                  # from 0 on the fix line to the first delivery's end
                traces.append(go.Scatter(x=[anchor, x.iloc[0]], y=[0, df[col].iloc[0]], mode="lines",
                                         hoverinfo="skip", showlegend=False, legendgroup=name,
                                         line=dict(color=color, width=2, dash="dot" if live[0] else "solid")))
        if live.any():                                   # the legend's key to the dotted part
            traces.append(go.Scatter(x=[None], y=[None], mode="lines", name="Live prices", hoverinfo="skip",
                                     line=dict(color=MUTED, width=2, dash="dot")))
        # the backtest margin over the chart span, at the end of its line: EUR earned per MWh traded, the energy being
        # hours x |MW| of each filled delivery (0.25 h a quarter-hour, 1 h an hour; positions are MW, not MWh)
        has = df["cum_bt"].notna()
        bt_mwh = float(df.loc[has, "mwh_bt"].sum())
        if bt_mwh > 0:
            bt_eur = float(df.loc[has, "pnl_bt"].sum())
            notes.append(dict(x=x[has].iloc[-1], y=df.loc[has, "cum_bt"].iloc[-1],
                              text=f"{bt_eur / bt_mwh:+.2f} EUR/MWh", showarrow=False, xanchor="left", xshift=6,
                              font=dict(color=INK, size=12),
                              hovertext=f"backtest {bt_eur:,.0f} EUR on {bt_mwh:,.1f} MWh traded"))
    # dashed vertical lines, at the first delivery each applies to: gray per fix of the live job, green per model
    # fold (a retrain, backtest/retrains.json) at the first stage quarter-hour it predicts
    marks = [(pd.Timestamp(when, tz="UTC"), label, MUTED) for when, label in C.STAGE_FIXES.get(m["model_name"], [])]
    if folds:
        marks += [(s_all["start_value_date"][fold == i].min(), f"model v{r['version']}", GREEN)
                  for i, r in enumerate(folds) if (fold == i).any()]
    else:       # no backtest folds: each model version stage ran, at its first stage quarter-hour
        marks += [(w, f"model v{v}", GREEN) for v, w in s_all.groupby("model_version")["start_value_date"].min().items()]
    if "in_prod" in s_all and s_all["in_prod"].astype(bool).any():     # stage -> prod (config.PROD_TABLE)
        marks.append((s_all.loc[s_all["in_prod"].astype(bool), "start_value_date"].min(), "prod", RED))
    marks = [(naive(w), label, color) for w, label, color in marks]
    if anchor is not None and b["first_qh"] is not None and start > b["first_qh"]:     # a correction: from it on
        marks = [mk for mk in marks if mk[0] >= anchor]
    ends = [w for w, _, _ in marks] + ([anchor] if anchor is not None else [])
    if not df.empty:
        ends.append(x.max())
    elif not s_all.empty:                               # nothing priced yet: up to the last stage delivery
        ends.append(naive(s_all["value_date"].max()))
    if not ends:                                        # no stage row yet: the last day
        ends = [naive(pd.Timestamp.now(tz="UTC")) - pd.Timedelta(days=1), naive(pd.Timestamp.now(tz="UTC"))]
    lo, hi = min(ends), max(ends)
    if hi - lo < pd.Timedelta(hours=6):                 # a few quarter-hours only: a readable span around them
        lo, hi = lo - pd.Timedelta(hours=3), hi + pd.Timedelta(hours=3)
    # labels alternate in time order, top then bottom (user 2026-12-02), so neighbouring lines' labels never overlap
    for k, (xf, label, color) in enumerate(sorted(marks, key=lambda mk: mk[0])):
        shapes.append(dict(type="line", x0=xf, x1=xf, xref="x", y0=0, y1=1, yref="paper",
                           line=dict(color=color, width=1.5, dash="dash")))
        right = xf > lo + (hi - lo) * 0.75              # near the right edge: the label goes left of its line
        top = k % 2 == 0
        notes.append(dict(x=xf, y=1 if top else 0, yref="paper", text=label, showarrow=False,
                          yanchor="top" if top else "bottom",
                          xanchor="right" if right else "left", xshift=-4 if right else 4,
                          font=dict(color=MUTED, size=11)))
    fig = go.Figure(data=traces, layout=dict(
        shapes=shapes, annotations=notes,
        height=480, margin=dict(l=70, r=130 if not df.empty else 20, t=10, b=40), hovermode="x unified",
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", font=dict(color=MUTED),
        legend=dict(orientation="h", yanchor="bottom", y=1.0, xanchor="left", x=0, font=dict(color=INK)),
        xaxis=dict(type="date", showgrid=False, title=None, hoverformat="%a %d %b", tickformat="%H:%M\n%a %d %b",
                   automargin=True, range=[lo - (hi - lo) * 0.01, hi + (hi - lo) * 0.01]),
        yaxis=dict(gridcolor=GRID, zeroline=True, zerolinecolor="rgba(255,255,255,0.25)", title="EUR",
                   tickformat=",.0f", automargin=True, **({} if not df.empty else {"range": [-100, 100]}))))
    # where the prices came from, when cquanta lacked some (config.PRICE_CARDS: CWP fills the deliveries cquanta
    # lacks), counted over the chart span
    captions = []
    src = px.attrs.get("sources", {}) if not px.empty else {}
    if not rows.empty:
        lo_, hi_ = rows["start_value_date"].min(), rows["value_date"].max()
        counts = {name: int(((ix > lo_) & (ix <= hi_)).sum()) for name, ix in src.get("cwp_ends", {}).items()}
        from_cwp = [f"{name} {n}" for name, n in sorted(counts.items()) if n]
        if from_cwp:
            captions.append("Quarter-hours priced from CWP (not in cquanta): " + ", ".join(from_cwp) + ".")
    if src.get("cwp_error"):
        captions.append(f"CWP unreachable, the quarter-hours cquanta lacks stay unpriced: {src['cwp_error']}")
    meta = px.attrs.get("live") if not px.empty else None
    if meta:
        failed = [f"{leg} ({v['error']})" for leg, v in meta.get("legs", {}).items() if v.get("error")]
        if failed:
            captions.append("The last live refresh failed for " + ", ".join(failed) + "; the earlier live prices stay.")
    return fig, captions


# the models whose chart opens at the correction where their Current stage starts, not at "Initial" (user 2026-12-16:
# Salah's CZ QH lag 6 opens at Correction 2)
OPEN_AT_CURRENT = {"i__cz__qh__xbidlast7min__imb__gen1"}


def chart(b: dict) -> None:
    """The chart from the start the user picks (built by the page load)."""
    # every model opens on "Initial" (user 2026-12-15; from 2026-12-11 the STAGE_FROM_LAST_FIX ones opened at their
    # last correction), but those of OPEN_AT_CURRENT: at the correction where their Current stage starts
    first = "Initial"
    if b["m"]["model_name"] in OPEN_AT_CURRENT and b["cur"] and f"Correction {b['cur']}" in b["charts"]:
        first = f"Correction {b['cur']}"
    charts, by_exit = b["charts"], b.get("charts_by_exit")
    left, right = st.columns([3, 2], vertical_alignment="bottom") if by_exit else (st, None)
    pick = left.segmented_control("Chart start", list(charts), default=first, label_visibility="collapsed",
                                  key=f"chart_start_{b['task']}") or first
    if by_exit:     # the BE exit toggle (user 2026-12-22), ENTSO-E by default; the pick holds across the BE models
        held = st.session_state.get("be_exit_pick", C.BE_EXIT_DEFAULT)
        held = held if held in by_exit else next(iter(by_exit))
        x = right.container(horizontal_alignment="right").segmented_control(
            "Imbalance price", list(by_exit), default=held, format_func=C.BE_EXITS.get,
            key=f"be_exit_{b['task']}", label_visibility="collapsed",
            help="The PnL's exit price. ENTSO-E final: dashboard.imbalance_dataset, BE, priority "
                 f"{C.BE_ENTSOE_PRIORITY} (entsoe_final), imbalance_price. 116607 final: "
                 "public.timeseries 116607 (Zakaria's). An hour: the mean of its four quarter-hours.") or held
        st.session_state["be_exit_pick"] = x
        charts = by_exit[x]
    fig, captions = charts[pick]
    st.plotly_chart(fig, width="stretch")
    if by_exit:     # the picked exit ends before the other one: the deliveries after it are not priced
        lasts, dl = b.get("exit_last", {}), D.delivery_length(b["m"]["model_name"])
        known, last = [t for t in lasts.values() if t is not None], lasts.get(x)
        if known and last is None:
            st.caption(f"{C.BE_EXITS[x]} has no price for these deliveries yet.")
        elif known and last < max(known):
            s = (last - dl).tz_convert(C.PRAGUE)
            st.caption(f"{C.BE_EXITS[x]} has prices up to {s:%a %d %b %H:%M}-{s + dl:%H:%M} Prague; "
                       "the later deliveries are not priced.")
    for c in captions:
        st.caption(c)
    # only when late (user 2026-11-17: minimal text): the DB rows are the 15-minute job's last read (D.page_snapshot)
    err = (D.page_stamp().get("errors") or {}).get(b["task"])
    late = pd.Timestamp.now(tz="UTC") - pd.Timestamp(b["read_utc"]) > pd.Timedelta(minutes=30)
    if err or late:
        st.caption(f"Stage rows and prices as of {hm(b['read_utc'])} Prague"
                   + (f" (the last DB read failed: {err})." if err else "."))


def fmt_dur(sec: float) -> str:
    a = abs(sec)
    if a < 120:
        return f"{a:.0f} s"
    if a < 7200:
        return f"{a / 60:.0f} min"
    return f"{a / 3600:.1f} h"


def late_cell(rec: dict | None) -> str:
    """Each input with values the live run could not see yet, one per line: how many, and the latest one's delay (CZ);
    or the inputs the live run logged as missing at its gate that the replay had (FR)."""
    if rec is not None and "late_names" in rec:
        names = rec["late_names"]
        return ("<br>".join(f"{html.escape(n)}: missing in the live run" for n in names) if names else "/")
    if rec is not None and "missing_inputs" in rec and "live" not in rec:
        return "not checked yet"            # the run wrote its mismatches and is still reading the xyOps logs
    if rec is not None and "missing_inputs" in rec and rec.get("live") is None:
        return "live run log not found"
    if rec is None or rec.get("late_inputs") is None:
        return "not checked yet"
    late = rec["late_inputs"]
    if not late:
        return "/"
    return "<br>".join(f"{html.escape(n)}: {x['n']} value{'s' if x['n'] > 1 else ''}, up to "
                       f"{fmt_dur(x['max_late_s'])} after"
                       for n, x in sorted(late.items(), key=lambda kv: -kv[1]["max_late_s"]))


def p_cell(rec: dict | None) -> str:
    """P(short) / P(long): live run, then the replay (CZ)."""
    if rec is None or not rec.get("live") or "xgb_short" not in rec["live"]:
        return ""
    lv, bt = rec["live"], rec["backtest"]
    f = lambda d: f"{d['xgb_short']:.4f} / {d['xgb_long']:.4f}" if None not in d.values() else "?"   # noqa: E731
    return f"{f(lv)}<br>{f(bt)}"


def values_over_runs(g: pd.DataFrame) -> str:
    """/ when every run gave the same position, else the positions in run order (repeats in a row merged)."""
    seq = []
    for v in g.sort_values("run")["prediction"]:
        if not seq or seq[-1] != v:
            seq.append(v)
    return "/" if len(seq) == 1 else " → ".join(f"{v:+.2f}" for v in seq)


def current_stage(b: dict) -> None:
    """Title, subtitle (first delivery), the last delivery and right of it 🟢, or 🔴 with below the table of the
    deliveries where a backtest run differs from stage, with every value the reruns gave."""
    hist, bad, code, cur = b["hist"], b["bad"], b["code"], b["cur"]
    s = b["s_all"][b["s_all"]["code"] >= cur]                     # the quarter-hours of Current stage
    live_from = code[cur][0] if code[cur][0] is not None else b["first_qh"]
    rows = []
    if hist.empty:                                    # no backtested quarter-hour of this stage code yet
        status = ('<span title="no quarter-hour of the stage code now live is backtested yet">⚪</span>'
                  f"&nbsp; 0/0 {UNIT} positions aligned")
    else:
        # each delivery's newest backtest position (the run that covered it last)
        newest = bad.sort_values("run").groupby(["value_date", "model_version"])
        latest_pred, latest_limit = newest["prediction"].last(), newest["limit"].last()
        for (vd, ver), g in bad.groupby(["value_date", "model_version"]):
            rec = b["recs"].get((vd, int(ver)))
            bt_mw = latest_pred.get((vd, ver), float("nan"))
            st_mw = g["position_mw"].iloc[0]
            st_cell = f"{st_mw:+.2f}"
            if "simulated" in g and bool(g["simulated"].iloc[0]):
                nr = (rec or {}).get("night") or {}
                tip = (f"stage simulated because of live trades: the decision-time inputs plus the trade features "
                       f"from CWP at night; DB {g['db_position_mw'].iloc[0]:+.2f} MW"
                       + ("" if nr.get("decision_reproduced", True) else
                          "; the decision row does NOT give the DB position back"))
                st_cell = (f'<span title="{html.escape(tip)}">🌙 {st_mw:+.2f}'
                           f'{"" if nr.get("decision_reproduced", True) else " ⚠"}</span>')
            rows.append((vd, [qh(g["start_value_date"].iloc[0]), f"v{ver}",
                              st_cell, "" if pd.isna(bt_mw) else f"{bt_mw:+.2f}",
                              limit_text(g["limit_price"].iloc[0], st_mw),
                              limit_text(latest_limit.get((vd, ver), float("nan")), bt_mw),
                              values_over_runs(g), p_cell(rec), late_cell(rec)]))
        n_done = hist["value_date"].nunique()         # current-stage quarter-hours the backtest has handled
        aligned = f"{n_done - len(rows)}/{n_done} {UNIT} positions aligned"
        status = (f"🔴&nbsp; {aligned}" if rows else
                  '<span title="the backtest gives the same position as stage on every quarter-hour">🟢</span>'
                  f"&nbsp; {aligned}")
        if rows and b["m"]["model_name"] in C.STREAK_MODELS:
            # under the red total, the aligned deliveries in a row since the newest mismatch, which resets it to 0
            # (user 2026-12-09)
            off = set(bad["value_date"])
            done = hist.drop_duplicates("value_date").sort_values("start_value_date", ascending=False)
            n_row = 0
            for vd in done["value_date"]:
                if vd in off:
                    break
                n_row += 1
            since = f", since {qh(done['start_value_date'].iloc[n_row - 1])}" if n_row else ""
            status += ('<br><span title="the backtest gives the same position as stage on each of the newest '
                       f'{UNIT} deliveries since the last mismatch; a mismatch resets it to 0">🟢</span>'
                       f"&nbsp; {n_row} consecutive {UNIT} positions aligned{since}")

    # title and subtitle on the left; on the same line, just right of them, the last delivery of stage and backtest,
    # and right of that table the alignment status (user 2026-11-30)
    head, side = st.columns([1, 3], vertical_alignment="center", gap="small")
    head.markdown("##### Current stage")
    head.caption(f"from {qh(live_from)}" if live_from is not None else "no stage quarter-hour yet")
    last = table_html([("", ""), ("last delivery (Prague)", "The newest quarter-hour of the stage code now live")],
                      [["stage", qh(s["start_value_date"].max()) if not s.empty else "/"],
                       ["backtest", qh(hist["start_value_date"].max()) if not hist.empty else "/"]], full=False)
    # in prod (user 2026-12-07): right of the status, since its first prod delivery
    on_prod = b["s_all"].loc[b["s_all"]["in_prod"].astype(bool), "start_value_date"] if "in_prod" in b["s_all"] \
        else pd.Series(dtype="datetime64[ns, UTC]")
    prod = (f'<div style="white-space:nowrap" title="the live job writes to predictions_prod since this delivery">'
            f'💰&nbsp; in prod since {qh(on_prod.min())}</div>' if not on_prod.empty else "")
    side.markdown(f'<div style="display:flex;align-items:center;gap:2rem;flex-wrap:wrap">{last}'
                  f'<div style="white-space:nowrap">{status}</div>{prod}{night_badge(b, s)}</div>',
                  unsafe_allow_html=True)
    if not rows:
        return
    heads = [("delivery (Prague)", ""), ("model", ""), ("stage MW", ""), ("backtest MW", "Newest backtest run"),
             ("stage limit", LIMIT_TIP), ("backtest limit", "Newest backtest run. " + LIMIT_TIP),
             ("changed over reruns", "/ = every backtest run gave the same position; else the positions in run order"),
             ("P short / long", "First line: what the live run logged. Second line: the backtest"),
             ("inputs late", "Model inputs the live run could not see at its decision, the backtest does: values that "
                             "reached the DB after it (CZ: delivery start minus "
                             f"{C.DECISION_LEAD_MIN} min), or inputs its log reports missing at the gate (FR). / = none")]
    keep = [i for i, (h, _) in enumerate(heads) if (h != "model" or len({r[1][1] for r in rows}) > 1)
            and (b["recipe"].get("diagnostics") == "cz" or h != "P short / long")    # CZ: the live probabilities
            and (has_limit(b) or "limit" not in h)]                                  # a model with entry limit
    num = {k for k, i in enumerate(keep) if i in {2, 3, 4, 5, 7}}
    html_table([heads[i] for i in keep],
               [[cells[i] for i in keep] for _, cells in sorted(rows, key=lambda x: x[0], reverse=True)], num)


def night_badge(b: dict, s: pd.DataFrame) -> str:
    """The BE night rerun next to the status (user 2026-12-11; details in the tooltip, README): how many Current stage
    deliveries are simulated, a warning when a decision row does not give the DB position back."""
    if not b["recipe"].get("night"):
        return ""
    meta, nt = b.get("night_meta") or {}, b["night"]
    n_sim = int(s["simulated"].sum()) if "simulated" in s else 0
    cur = nt[nt["value_date"].isin(s["value_date"])] if not nt.empty else nt
    n_bad = int((~cur["decision_reproduced"].astype(bool)).sum()) if not cur.empty else 0
    loaded = meta.get("trades_loaded_utc")
    tip = (f"{n_sim} {UNIT} simulated because of live trades: the BE trade features reach CWP at night, so once a "
           "day's trades are in, stage on this page = the model on its decision-time inputs plus those features "
           "(the DB is untouched) and backtest = the night rerun with the data now."
           + (f" {n_bad} decision row(s) do not give the DB position back." if n_bad else "")
           + (f" The last run could not plan the night rerun: {meta['error']}." if meta.get("error") else "")
           + (f" CWP has the trades up to delivery end {prague(pd.Timestamp(loaded))} Prague; "
              f"{meta.get('n_left', 0)} {UNIT} wait for the next runs." if loaded else ""))
    note = ("🌙 = position recomputed at night: the features as they were at decision time, plus the day's trades. "
            "The DB keeps the day position.")
    return (f'<div style="white-space:nowrap" title="{html.escape(tip)}">🌙&nbsp; {n_sim} {UNIT} simulated'
            f'{f" ⚠ {n_bad}" if n_bad else ""}'
            f'&nbsp;<span title="{html.escape(note)}" style="cursor:help;opacity:.6">ⓘ</span></div>')


def not_in_db(b: dict) -> None:
    """The deliveries the live job never wrote, laid out like the mismatch table: what the live run logged next to
    the backtest, and why no row reached the DB. Not a mismatch: the status above counts only the rows in the DB."""
    rows = b.get("missing") or []
    if not rows:
        return
    cz = b["recipe"].get("diagnostics") == "cz"
    cells = []
    for r in sorted(rows, key=lambda x: x["start"], reverse=True):
        rec, bt = r["rec"] or {}, r.get("bt_mw")
        live = rec.get("position_mw")
        live_limit, bt_limit = rec.get("limit_price", float("nan")), r.get("bt_limit", float("nan"))
        if live is None or bt is None:
            mark = '<span title="no position to compare">⚪</span>'
        elif D.differs(pd.Series([bt]), pd.Series([live]), pd.Series([bt_limit]), pd.Series([live_limit])).iloc[0]:
            mark = '<span title="the backtest gives another position than the live run logged">🔴</span>'
        else:
            mark = '<span title="the backtest gives the position the live run logged">🟢</span>'
        ver = r.get("bt_version") or rec.get("model_version")
        p = ""
        if cz and "p_short" in rec:
            p = f"{rec['p_short']:.4f} / {rec['p_long']:.4f}"
            p += f"<br>{r['bt_p'][0]:.4f} / {r['bt_p'][1]:.4f}" if r.get("bt_p") else "<br>?"
        why = html.escape(rec["reason"]) if rec.get("reason") else "live run log not read yet"
        if rec.get("job"):
            run = prague(pd.Timestamp(rec["run_utc"], tz="UTC")) if rec.get("run_utc") else "?"
            why += f'<br><span style="opacity:.6">job {html.escape(rec["job"])}, run {run} Prague</span>'
        cells.append([mark, qh(r["start"]), f"v{ver}" if ver else "?",
                      "/" if live is None else f"{live:+.2f}", "" if bt is None else f"{bt:+.2f}",
                      "/" if live is None else limit_text(live_limit, live),
                      "" if bt is None else limit_text(bt_limit, bt), p, why])
    heads = [("", "🟢 = the backtest gives the position the live run logged"), ("delivery (Prague)", ""),
             ("model", ""), ("live MW", "What the live run logged; it never reached the DB. / = the run logged none"),
             ("backtest MW", "Newest backtest run"), ("live limit", LIMIT_TIP),
             ("backtest limit", "Newest backtest run. " + LIMIT_TIP),
             ("P short / long", "First line: what the live run logged. Second line: the backtest"),
             ("why not in the DB", "From the live run's xyOps log")]
    keep = [i for i, (h, _) in enumerate(heads) if (h != "model" or len({c[2] for c in cells}) > 1)
            and (cz or h != "P short / long") and (has_limit(b) or "limit" not in h)]
    st.markdown("##### Not in the DB")
    html_table([heads[i] for i in keep], [[c[i] for i in keep] for c in cells],
               {k for k, i in enumerate(keep) if i in {3, 4, 5, 6, 7}})


def models(b: dict) -> None:
    """Model folds: when each was (re)trained, and whether it is byte-identical to the version stage ran."""
    st.markdown("##### Models")
    s_all, fold = b["s_all"], b["fold"]
    model_rows = []
    for i, r in enumerate(b["folds"]):
        md, tj, al = b["fold_files"][i]
        mine = s_all[fold == i]
        versions = sorted(int(v) for v in mine["model_version"].unique())
        start_txt = tj.get("train_start") or r.get("train_start")      # not trained here yet: the stage run's own
        data_from = f"{pd.Timestamp(start_txt):%d %b %Y}" if start_txt else "?"
        bt_end = pd.Timestamp(tj["trained_at_utc"], tz="UTC") if tj.get("trained_at_utc") else None
        bt_start = bt_end - pd.Timedelta(seconds=float(tj["train_wall_s"])) if bt_end is not None and tj.get(
            "train_wall_s") else None
        slot = pd.Timestamp(r["retrain_utc"], tz="UTC") if r.get("retrain_utc") else None
        # a fold that is the registered version itself (folds "registered": its run logged no train.py)
        registered = tj.get("source") == "registered"
        reg_tip = html.escape("The backtest runs the MLflow version itself (downloaded "
                              f"{tj.get('fetched_at_utc', '?')} UTC): its run logged no train.py, so nothing is "
                              "retrained here and the backtest checks inference only")
        model_rows.append([
            f'<span title="trades from {html.escape(qh(r["from"]))}">v{r["version"]}</span>',
            prague(slot) if slot is not None else (f"week of {r['week']}" if r.get("week") else "by hand"),
            stage_trained_cell(b, versions or [r["version"]]),     # no stage row in its period: the version's own
            f'<span title="{reg_tip}">registered</span>' if registered else
            trained_cell(bt_end, bt_start) if bt_end is not None else local_training_cell(b["task"], r["version"]),
            f"{data_from} → {prague(pd.Timestamp(r['cut_utc'], tz='UTC'))}",
            f"{len(mine)} since {qh(mine['start_value_date'].min())}" if len(mine) else "/",
            ", ".join(f"v{v}" for v in versions) or "/",
            registered_identical_cell(al, reg_tip) if registered else identical_cell(al)])
    if b["has_recipe"]:
        html_table([("model", "One line per MLflow version: v1, then each weekly retrain (backtest/retrains.json, or "
                              "registered and its local copy not trained yet)"),
                    ("schedule", "Prague time: the weekly retrain slot (Tuesday 02:00). The model trades from Tuesday "
                                 "06:45-07:00 (switch at 05:30) until the next model takes over; hover the model for it"),
                    ("stage trained", "Prague time: when the stage model's training finished (MLflow). Hover for its "
                                      "start and when it was registered"),
                    ("backtest trained", "Prague time: when this local copy's training finished. Hover for its start"),
                    ("training data", "Prague time. The cut is the schedule slot minus 48 h"),
                    (f"stage {MANY}", f"Stage {MANY} in this model's period"),
                    ("stage model", "The MLflow version stage ran on them"),
                    ("identical", "🟢 = the trained boosters, params.json and config.json are byte-identical to the "
                                  "MLflow version stage ran (checked by the model's first backtest run, then daily). "
                                  "A registered model: every file of the local copy, against MLflow, once at the "
                                  "download")],
                   model_rows[::-1], num={5})
    else:                   # no backtest folds yet: one line per MLflow version and the backtest's copy of it
        version_models(b)


def earlier_code(b: dict) -> None:
    """Earlier stage code: how many of its quarter-hours the latest backtest run gives another position than stage.
    The chart's backtest positions: the latest full run, and the newer current-stage runs for the deliveries it
    lacks (a model replayed once per delivery, config replay_once, has no full run)."""
    s_all, bt, code = b["s_all"], b["bt_chart"], b["code"]
    earlier = []
    cmp = s_all.merge(bt[["value_date", "prediction", "limit"]].drop_duplicates("value_date", keep="last"),
                      on="value_date", how="inner") if not bt.empty else s_all.iloc[0:0].assign(prediction=0.0,
                                                                                               limit=0.0)
    for k, (start, label) in enumerate(code[:b["cur"]]):          # the versions before Current stage's start
        end = code[k + 1][0]
        g = cmp[(cmp["start_value_date"] < end) & ((cmp["start_value_date"] >= start) if start is not None else True)]
        if not len(g):
            continue
        n_diff = int(D.differs(g["prediction"], g["position_mw"], g["limit"], g["limit_price"]).sum())
        earlier.append([label, qh(g["start_value_date"].min()), qh(g["start_value_date"].max()),
                        "🔴" if n_diff else "🟢", f"{n_diff} of {len(g)}"])
    st.markdown("##### Earlier stage code")
    html_table([("stage code", "Until the next fix (gray lines on the chart); none before the first fix"),
                (f"first {ONE}", "Prague time: the first delivery this code traded"),
                (f"last {ONE}", "Prague time: the last delivery this code traded"),
                ("status", "🟢 = the latest backtest run gives the same position as stage on every quarter-hour"),
                ("mismatches", "Quarter-hours where the latest backtest run gives another position than stage, of "
                               "those it covers")],
               earlier[::-1], num={4})


# Models under heavy rework (user 2026-12-16): kept in the dropdown, nothing drawn when one is picked; every other
# model as usual. Take a task out once its rework is done.
REWORK: set[str] = set()     # Zakaria's two BE models left it 2026-12-16 12:2x UTC: backtest redone with the code as is


@st.fragment
def view(ms: list[dict], data: dict) -> None:
    """The page of the picked model, drawn from what this page load read: picking another model or another chart
    start redraws only this, at once."""
    global DELIVERY, UNIT, ONE, MANY
    title_col, pick_col = st.columns([3, 2], vertical_alignment="center")
    title_col.title("IvI Reconciliation (Staging)")
    labels = {m["task"]: m for m in ms}
    # the dropdown (as wide as the model name) with the full model name under it in plain text, one block on the right,
    # its right edge on the chart's (user 2026-12-02). 310 px: the longest name on one line (user 2026-12-08;
    # i__fr__qh__xbidlast7min__imb__gen1__limit is 304 px at the page's 16 px Source Sans)
    pick = pick_col.container(horizontal_alignment="right").container(width=310)
    m = labels[pick.selectbox("Model", list(labels), key="model", label_visibility="collapsed",
                              format_func=lambda t: D.model_label(labels[t]["model_name"], t))]
    pick.markdown(m["model_name"].replace("_", r"\_"))
    if m["task"] in REWORK:             # under rework: nothing on the screen (user 2026-12-16)
        return
    b = data[m["task"]]
    if isinstance(b, D.NoSnapshot):     # before the 15-minute job's first DB read: nothing to show, no text (user)
        return
    if isinstance(b, D.DBError):
        db_unavailable()
    if isinstance(b, Exception):
        st.exception(b)
        return
    DELIVERY = D.delivery_length(m["model_name"])
    hourly = DELIVERY == pd.Timedelta(hours=1)
    UNIT = "H" if hourly else "QHs"
    ONE, MANY = ("H", "H") if hourly else ("quarter-hour", "quarter-hours")
    if b["runs"] and not b["runs"][-1].get("ok"):
        st.caption(f"backtest {hm(b['runs'][-1].get('started_utc'))} failed")
    chart(b)
    current_stage(b)
    not_in_db(b)
    models(b)
    earlier_code(b)


@st.fragment(run_every="30s")
def watch(tasks: tuple, seen: tuple, seen_read: str | None) -> None:
    """Loads the page again after each DB read of the 15-minute job (D.page_stamp: new stage rows, prices and live
    prices, about every 15 minutes, also while a backtest runs), and once a backtest that landed new runs is over (one
    load per backtest, not one per model run in it, so a click rarely waits for a load). The Streamlit Cloud copy:
    once the laptop uploaded a newer bundle (ivi_stage/viewer.py)."""
    if V.VIEWER:
        if V.head() not in (None, seen_read):
            st.rerun()
        return
    if D.page_stamp().get("written_utc") != seen_read:
        st.rerun()
    if D.backtest_running() is None and newest_runs(tasks) != seen:
        st.rerun()


if V.VIEWER:     # the Streamlit Cloud copy: the laptop's last page load (publish/publish.py), nothing else read
    bundle_name, ms, data = V.load()
    if ms is None:
        st.title("IvI Reconciliation (Staging)")
        st.info("No data published yet.")
        st.stop()
    view(ms, data)
    watch((), (), bundle_name)
    st.stop()
ms = D.ivi_stage_models()
if not ms:
    st.title("IvI Reconciliation (Staging)")
    st.info("No IvI event in the xyOps stage category.")
    st.stop()
# the models by country, within a country the hourly ones first, then the quarter-hourly ones (user 2026-12-02); the
# AI ones at the very bottom (user 2026-12-10)
ms = sorted(ms, key=lambda x: (C.MODEL_OWNERS.get(x["model_name"]) == C.AI_OWNER,
                               x["model_name"].split("__")[1] if x["model_name"].count("__") > 1 else "",
                               D.delivery_length(x["model_name"]) != pd.Timedelta(hours=1), x["model_name"]))
tasks = tuple(m["task"] for m in ms)
seen = newest_runs(tasks)                # before the load: a run landing during it loads the page again
seen_read = D.page_stamp().get("written_utc")    # the same for the 15-minute job's DB reads
data = load_all(ms)
if V.EXPORT:     # publish/publish.py on the laptop: this load, pickled for the Streamlit Cloud copy; nothing drawn
    V.export(ms, data)
    raise SystemExit(0)
view(ms, data)
watch(tasks, seen, seen_read)
