"""Paths and fixed rules of the IvI stage dashboard. This project shares no code, data or venv with the other
dashboards; it only reads the credential files of exvi-prod (.xyops-env, .prod-env) and its own .env."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXVI_PROD = ROOT.parent
BACKTEST_RUNS = ROOT / "backtest" / "runs"     # one folder per run: stage snapshot + backtest predictions, kept
BACKTEST_MODELS = ROOT / "backtest" / "models"
# How the backtest computes a delivery, written in each run.json; the page compares only runs made the same way.
# "replay_60d" (since 2026-11-18): every stage delivery replayed like the live job (his code on a slice ending at the
# delivery, the packed pyfunc, the delivery's own row) but on BACKTEST_HISTORY_DAYS of history. The backtest is the
# reference without the stage job's issues: the live job loads only warmup_days = 40, so its 56-day zak statistics
# see 40 days (being fixed in cq-models). 58 days are the minimum for the same features as the notebook and training
# (measured on 93 deliveries: 58 and 60 days bit-identical to one load of the full history); 60 keeps 2 days spare.
# Older runs ("live_window": 40 days, as live; no method: the full history) stay on disk but are not compared.
BACKTEST_METHOD = "replay_60d"
BACKTEST_HISTORY_DAYS = 60
# a current-stage run (every 15 min) takes at most this many not yet backtested quarter-hours, the oldest first:
# 4 days, about 4 minutes, so after a long outage (VPN, laptop off, Docker down) each run ends well inside the
# task's limit (3 hours, room for a weekly local retrain first: its DB load takes 30 min at night, over an hour in the day) and the next ones take the rest until the backtest
# has caught up with stage
BACKTEST_CURRENT_MAX_QH = 384
# Catch-up (user 2026-12-15: the BE QH backtest was 2 days behind stage and its small per-run cap never caught up):
# after its pass over every model, a current-stage run goes on replaying the backlog of the replay_once models, the
# oldest first, one chunk of their current_max_qh per container (the page refreshed before each), until no backlog
# is left or the run has lasted this many minutes (it then ends after the chunk in progress, inside the task's 3 h).
# BACKTEST_CATCHUP_FIRST: caught up before the others (user 2026-12-15: the BE QH backtest line must reach stage's).
BACKTEST_CATCHUP_MIN = 110
BACKTEST_CATCHUP_FIRST = ()
# One-shot catch-up (user 2026-12-15: "when we are late ... we do it one shot ... we load from the DB everything we need";
# the night rerun of the previous day the same): a recipe with one_shot loads everything it is behind on in one pull
# (run_backtest.run_one_shot, oneshot_be.py) and replays it from that load with no DB connection, this many deliveries
# per container (each saved as its own run: the page shows the backtest line growing chunk by chunk).
BACKTEST_ONESHOT_CHUNK = 48
# The model folds the backtest uses, per task: each one for the deliveries starting from its from_utc until the next
# one's (as stage gets its retrains). v1 = the first model (by hand); from 2026-11-24 the weekly retrains of cq-models'
# train.py on xyOps, each added by run_backtest.ensure_folds with the backtest's own copy of it.
RETRAINS_FILE = ROOT / "backtest" / "retrains.json"
DB_ENV = ROOT / ".env"                       # POSTGRES_URI (cquanta) and CWP_DB_* (CWP DB), read-only logins
XYOPS_ENV = EXVI_PROD / ".xyops-env"         # XYOPS_URL, XYOPS_API_KEY (least-privilege key, reads only here)

PRAGUE = "Europe/Prague"
STAGE_TABLE = "predictions.predictions_stage"
# A model promoted to prod (its predict event in the xyOps prod category, writing predictions_prod) is followed there,
# so its chart goes on (user 2026-12-07): stage rows until its first prod delivery, prod rows from it on. CZ QH lag-6:
# prod from 10:15-10:30 UTC on 2026-12-07 (job jmxd1pkmxytl0n74), stage event disabled after its 09:36 UTC run; the
# three deliveries both wrote (10:15 to 11:00 UTC) were identical.
PROD_TABLE = "predictions.predictions_prod"
# Deliveries with no stage (or prod) row between a model's first and last row: the page lists them under "Not in the
# DB" (user 2026-12-07), next to what the live run logged and why it wrote no row, and the status stays green when
# the backtest gives the position the live run logged. The 15-minute task reads each one's xyOps job log once and keeps
# what it found here, since xyOps drops an event's jobs with the event (the CZ QH stage event, deleted 2026-12-07: its
# Thu 03 Dec 12:30-12:45 Prague record comes from the job log saved on 2026-12-03).
MISSING_FILE = ROOT / "backtest" / "missing.json"
# A delivery's live run starts in (start - 80', start - 60']: CZ QH 69', FR 67', CZ hourly 70' before the start
MISSING_RUN_WINDOW_MIN = (80, 60)
# predicted_value is numeric(12, 2) in every predictions table: stage stores each position to 2 decimals (half away
# from zero), so a backtest position is compared as stage would have stored it (CZ positions are multiples of 0.25)
STAGE_DECIMALS = 2
# From this delivery start (UTC) on, stage publishes the model's position on the 0.1 MW XBID volume grid, x.25 / x.75
# rounded up away from zero (0.25 -> 0.3, 0.75 -> 0.8, ..., 2.25 -> 2.3; 0, 0.5, ..., 2.5 unchanged, sign kept), so
# every backtest position of those deliveries is put on the same grid before it is compared or priced (data.to_grid =
# cq-models' to_grid). CZ: cq-models PR #10 (ca32e98, merged 2026-12-01 18:04 UTC); first rounded row prediction_id
# 7057, delivery 19:15-19:30 UTC (20:15-20:30 Prague), -2.30 from the model's -2.25, run 18:06 UTC; the 17:51 run
# (19:00-19:15 UTC) still published -2.25. Same model (v3), only the published size changed.
# Salah's hourly lag-9 model (cq-models PR #11) publishes on the grid from its first row: its pyfunc already sizes on
# it, so this only documents it (to_grid leaves grid values unchanged).
STAGE_GRID_FROM = {"i__cz__qh__xbidlast7min__imb__gen1": "2026-12-01 19:15",
                   "i__cz__hn__xbidlast7min__imb__gen1": "2026-12-02 09:00"}
# Length of a delivery, per model (minutes); every other model trades quarter-hours (15).
DELIVERY_MINUTES = {"i__cz__hn__xbidlast7min__imb__gen1": 60, "i__cz__hn__xbidlast5min__imb__gen1": 60,
                    "i__be__h__xbidlast10min__imb__gen1": 60, "i__fr__hn__xbidlast7min__imb__gen1": 60,
                    "i__fr__hn__xbidlast7min__imb__gen1__limit": 60,
                    "i__be__h__xbidlast9min__imb__gen_1_AI": 60, "i__be__h__xbidlast7min__imb__gen1": 60}
# Who owns each model: the dropdown shows "<owner> - <COUNTRY>-<QH|H>-lag<N>" (user 2026-12-02, e.g. "Salah -
# CZ-QH-lag6"), the full model name under it. A model without an owner here shows its model name.
MODEL_OWNERS = {"i__cz__qh__xbidlast7min__imb__gen1": "Salah", "i__cz__hn__xbidlast7min__imb__gen1": "Salah",
                "i__fr__qh__xbidlast7min__imb__gen1": "Dany", "i__fr__qh__xbidlast7min__imb__gen1__limit": "Dany",
                "i__fr__hn__xbidlast7min__imb__gen1": "Dany", "i__fr__hn__xbidlast7min__imb__gen1__limit": "Dany",
                "i__be__qh__xbidlast10min__imb__gen1": "Zakaria", "i__be__h__xbidlast10min__imb__gen1": "Zakaria",
                # Salah's BE last7min models (cq-models PR #48, user 2026-12-25: "name them using Salah")
                "i__be__qh__xbidlast7min__imb__gen1": "Salah", "i__be__h__xbidlast7min__imb__gen1": "Salah",
                # the CZ last5min models (cq-models PR #28, #29): "AI", at the very bottom of the dropdown
                # (user 2026-12-10, AI_OWNER)
                "i__cz__qh__xbidlast5min__imb__gen1": "AI", "i__cz__hn__xbidlast5min__imb__gen1": "AI",
                # our BE models (cq-models PR #38, #41, renamed in #42): "AI" too (user 2026-12-19)
                "i__be__qh__xbidlast9min__imb__gen_1_AI": "AI", "i__be__h__xbidlast9min__imb__gen_1_AI": "AI"}
AI_OWNER = "AI"                              # the dropdown lists this owner's models last
# First training day of a model whose MLflow runs log none (data.registered_versions): AI-H's pack (ivi-be-hn-ai
# pack_model.py) logs no start; and its be_hn_ai.fit trains on every month of the frame, which starts at FIRST_DAY.
TRAIN_START_FALLBACK = {"i__be__h__xbidlast9min__imb__gen_1_AI": "2025-01-01"}
STAGE_CATEGORY = "stage"                     # xyOps category title
PROD_CATEGORY = "prod"                       # xyOps category title (a model promoted to prod, see PROD_TABLE)
IVI_PREFIX = "i__"                           # IvI model names start with i__ (exvi ones with e__)

# PnL of one quarter-hour, as the model's own card scores it. CZ (Salah's notebook, shipped in the model's code/):
# entry = OTE XBID VWAP of the prints in [start - 67', start - 60'), exit = imbalance price 113751 (CZK) at the
# delivery day's EUR/CZK rate, PnL = 0.25 h x MW x (exit - entry). No print in the entry window = no fill, 0.
# The rate is our own daily one, public.exchange_rates (user 2026-11-19), not his 113751 / final_0 ratio: final_0
# lands about 14:07 Prague the next day (sometimes days later), the daily rate the same day.
ENTRY_LEAD_MIN, ENTRY_WINDOW_MIN = 60, 7
# FR (Dany's ivi_dany project + backtest.attach_margins): entry = VWAP of the FR 15-min prints of the EPEX trade tape
# (exchange_market_data.trades, FR on either side) executed in (end - 82', end - 75'] (the gate offset is 0 since
# 2026-03-18), exit = the FR imbalance price of the position's side (dashboard.imbalance_dataset, latest priority:
# brp_long for a long, brp_short for a short), PnL = 0.25 h x MW x (exit - entry). His model sets no entry limit
# (FrQuarterlyRankCompactIdaNoLimit), so a print in the window = a fill.
FR_ENTRY_WINDOW_MIN = (82, 75)               # minutes before the delivery end
# FR hourly (Dany's I_FR_HN_XBIDLAST7MIN_IMB, cq-models PR #37, stage from 2026-12-16): the FR card on the HOURLY
# contract: entry = VWAP of the FR 60-min prints (delivery_len_minutes 60) executed in (end - 127', end - 120'] (no
# cross-border gate offset), exit = the FR imbalance price of the hour (the 60-minute rows of dashboard.imbalance_dataset,
# latest priority, brp_long / brp_short), PnL = 1 h x MW x (exit - entry). The limit variant fills as the FR limit card.
FR_H_ENTRY_WINDOW_MIN = (127, 120)
# CZ hourly (Salah's G6-1 lag-9 card, exp 370): entry = VWAP of the OTE prints of the HOURLY contract (ote.trades
# product 60) in [start - 67', start - 60'), exit = the mean of the hour's four 113751 quarter-hour prices (CZK, all
# four published) at the delivery day's EUR/CZK rate, PnL = 1 h x MW x (exit - entry); no print = no fill, 0.
# The card of each model the page can price (data.prices); other models show the chart without lines.
# FR with entry limit (Dany's rank-compact-ida-limit, cq-models PR #24, stage from 2026-12-08): the FR card, but the
# order fills only at its limit or better, as his backtest.attach_margins: a long when the window's VWAP <= its limit,
# a short when >= it; no limit (null: the IDA input was missing at the gate) = a market order, filled like FR. Stage's
# limit is the row's details.limit_price (rounded to the 0.01 EUR/MWh tick, down for a long, up for a short), the
# backtest's the replay's own, rounded the same way. A limit model's position is its MW and its limit: a different
# limit counts as a mismatch like a different MW.
# BE (Zakaria's be_qn_gen1 / be_hn_gen1, pull_trades_cwp + fill_spreads, user 2026-12-14): entry = plain VWAP of the BE
# XBID contract (15 or 60 min) traded 70 to 60 min before the delivery start (CWP exchange_market_data.trades,
# lead_time_seconds in [3600, 4200), BE on either side; CWP only, his source), exit = the final imbalance price 116607
# (EUR/MWh; an hour: the mean of its four quarter-hours, all four required), PnL = hours x MW x (exit - entry).
BE_IMBALANCE_PRICE_TS = 116607
# Salah's BE last7min models (cq-models PR #48, his training script's target, user 2026-12-25): entry = VWAP of the
# EPEX BE contract (15 min; the hour: its 60-min contract) traded 67 to 60 min before the delivery start (trade_window:
# lead_time_seconds in [3600, 4020), BE on either side, sum(price x volume) / sum(volume); CWP only, as his month_query
# after TRADES_CQUANTA_END), exit = 116607 as his nrt_query stores it (the last value stored within an hour of its
# first tech_ts; an hour: the mean of its four quarter-hours, all four required). Card "be7".
BE7_ENTRY_WINDOW_MIN = (67, 60)
BE7_NRT_WITHIN = "1 hour"
# AI CZ last5min (cq-models PR #28 / #29, cz_qn_last5min_gen1 VWAP_SQL, cz_hn_last5min_gen1 labels, user 2026-12-14):
# entry = VWAP of the contract's prints in [start - 65', start - 60'), or in [start - 120', start - 60') when there is
# none (the quarter-hour one rounded to the cent, as its SQL), from ote.trades for the contracts starting before
# CZ5_EMD_FROM and the live M7 feed from it; exit = the latest 113751 / 24.25 (its fixed rate; an hour: the mean of its
# four quarter-hours, all four required). Until 113751 is in, the exit is ČEPS's estimate (LIVE_CARDS).
CZ5_EMD_FROM = "2026-11-10 23:00+00"
CZ5_FX = 24.25
PRICE_CARDS = {"i__cz__qh__xbidlast7min__imb__gen1": "cz", "i__fr__qh__xbidlast7min__imb__gen1": "fr",
               "i__cz__hn__xbidlast7min__imb__gen1": "cz_h", "i__fr__qh__xbidlast7min__imb__gen1__limit": "fr",
               "i__be__qh__xbidlast10min__imb__gen1": "be", "i__be__h__xbidlast10min__imb__gen1": "be",
               "i__cz__qh__xbidlast5min__imb__gen1": "cz5", "i__cz__hn__xbidlast5min__imb__gen1": "cz5",
               "i__fr__hn__xbidlast7min__imb__gen1": "fr_h", "i__fr__hn__xbidlast7min__imb__gen1__limit": "fr_h",
               # our BE models: their own target code (be_qn_ai / be_hn_ai) prices as Zakaria's card
               "i__be__qh__xbidlast9min__imb__gen_1_AI": "be", "i__be__h__xbidlast9min__imb__gen_1_AI": "be",
               # Salah's BE last7min models: his own target code (BE7_*)
               "i__be__qh__xbidlast7min__imb__gen1": "be7", "i__be__h__xbidlast7min__imb__gen1": "be7"}
LIMIT_MODELS = {"i__fr__qh__xbidlast7min__imb__gen1__limit", "i__fr__hn__xbidlast7min__imb__gen1__limit"}
# Under a red Current stage status, a green line with the aligned quarter-hours in a row since the newest mismatch
# (user 2026-12-09: FR lag6 without limit, as it was never fixed its total stays below 100%; then the limit model too)
STREAK_MODELS = {"i__fr__qh__xbidlast7min__imb__gen1", "i__fr__qh__xbidlast7min__imb__gen1__limit"}
# Prices are read from cquanta first; the deliveries cquanta has no price for are read from the CWP DB (same layout,
# user 2026-11-25). cquanta's FR trade tape stops at delivery 2026-09-20 22:00 UTC, CWP's is loaded daily for D-1.
# CWP denies dashboard.imbalance_dataset, so the FR exit is cquanta only; the EUR/CZK rate is cquanta only (carried).

# Live prices (user 2026-12-03): until a delivery's final prices are in, the page prices it live, from CSV files in
# LIVE_DIR that the 15-minute task refreshes (backtest/current_run.py, just before its backtest; ivi_stage/live.py)
# and the page only reads, so a page load runs no live query.
# CZ entry: the OTE prints of the live M7 feed (exchange_market_data.trades, data_source 'ote-m7', about 17 s late),
# the stage jobs' own XBID source. ote.trades has the same prints but loads each day about 11:00 Prague the next day
# (25 Nov to 2 Dec: all 727 quarter-hour entry VWAPs identical, 188 of 189 hourly ones). A delivery day keeps its live
# entries until ote.trades has that day.
# CZ exit: ČEPS's imbalance price estimate (dashboard.imbalance_dataset, data_source 'ceps', EUR, median 37 minutes
# after the delivery end), per quarter-hour until 113751 has it (about 12:15 Prague the next day). It is an estimate:
# 14 Nov to 1 Dec, median error 7 EUR/MWh but 26 EUR/MWh high on average with a long tail; the CZ QH stage PnL priced
# with it was 5.5k EUR against 3.8k with 113751, 228 EUR a day apart on average. It overshoots spikes most (2 Dec
# 13:00-13:15 Prague: 9,780 EUR/MWh estimated, 6,188 final). The ENTSO-E series ('entsoe', about
# 7 minutes) is not used: 213 EUR/MWh low on average.
# FR: no live source. cquanta's FR trade tape stops at 20 Sep, CWP loads each day's prints about 01:00 Paris the next
# day, and the FR exit (RTE, 'rte') already lands about 7 minutes after the delivery.
LIVE_DIR = ROOT / "cache"
LIVE_DAYS = 4                    # each refresh rewrites the deliveries of the last 4 days (the finals land the next day)
LIVE_CARDS = ("cz", "cz_h", "cz5")   # the price cards that get live prices (cz5: the exit only, its entry is live)

# One connection per DB (user 2026-12-15, "really important"): at most ONE cquanta connection and ONE CWP connection at
# a time, across everything the dashboard runs (data._Gate). The page reads no DB: the 15-minute job reads what it
# shows (stage rows, prices, live prices) into PAGE_SNAPSHOT_DIR, at the start of each run and before each backtest
# container once the last read is PAGE_REFRESH_S old (backtest/run_backtest.py refresh_page).
DB_LOCK_DIR = LIVE_DIR           # the gates' lock files (db_cquanta.lock, db_cwp.lock)
DB_GATE_WAIT_S = 600             # a query waits that long for its DB's one connection, then fails (data.DBBusy)
PAGE_SNAPSHOT_DIR = LIVE_DIR / "page"    # <task>.pkl per model + stamp.json (written last: the page loads again on it)
PAGE_REFRESH_S = 13 * 60         # due again after 13 min: a 15-minute run start always refreshes

# Decision time of a stage quarter-hour = the live run's start: the xyOps event runs at :06/:21/:36/:51 UTC and decides
# the quarter-hour starting 69 minutes later. Its data load happens about 20 s into the run.
DECISION_LEAD_MIN = 69
# A version promoted by hand (is-deploy) trades the first delivery whose live run starts after the alias moved: its
# fold starts at registration + the model's decision lead, rounded up to the delivery grid (data.registered_folds).
# The AI CZ last5min jobs decide 69 min (QH gate) and 70 min (hour) before delivery start (user 2026-12-22: v2 of each,
# promoted at 16:56 UTC, first traded 18:15 UTC and 19:00 UTC).
# Zakaria's BE code of 17 December decides 70 min before delivery start (DECISION_BEFORE_START; v2 promoted 19:13 UTC
# on 2026-12-23, first traded 20:30 UTC and 21:00 UTC).
REGISTERED_DECISION_LEAD_MIN = {"i__cz__qh__xbidlast5min__imb__gen1": 69, "i__cz__hn__xbidlast5min__imb__gen1": 70,
                                "i__be__qh__xbidlast10min__imb__gen1": 70, "i__be__h__xbidlast10min__imb__gen1": 70,
                                # Salah's BE last7min jobs (PR #48): DECISION 71 min before the start
                                "i__be__qh__xbidlast7min__imb__gen1": 71, "i__be__h__xbidlast7min__imb__gen1": 71}
QH_HOURS = 0.25
IMBALANCE_PRICE_TS = 113751

# Fixes of the live stage job: (first delivery start it applied to, UTC; short label). Each starts a new version of
# the stage code: drawn on the PnL chart as a dashed vertical line; the mismatch table details the deliveries of the
# version now live (from the last fix on; the backtest diagnoses only those) and counts the mismatches of the earlier
# ones. Add one line per fix once its first live run is confirmed in the xyOps logs.
STAGE_FIXES = {
    "i__cz__qh__xbidlast7min__imb__gen1": [
        # cq-models PR #5 (2a2ab98, merged 2026-11-17 10:47 UTC). Before it, Salah's prod/predict.py scored frame row
        # current_qh (the delivery that had just ended, inputs 90 minutes older) and published that answer for the
        # delivery 90 minutes later; the fix scores the traded delivery's own row. First fixed run: job
        # jmwkknk9172dar3i at 10:51 UTC (log "row fix applied"), which traded the delivery starting 12:00 UTC.
        ("2026-11-17 12:00", "Row alignment (PR #5)"),
        # cq-models PR #6: the live job loads 60 days of history (was warmup_days = 40, so the 56-day zak statistics
        # saw 40). First fixed run 2026-11-18 11:36 UTC (job jmwm1pab2bjbc1m0, log "history fix applied", data from
        # 2026-09-19, inserted 11:38:09) traded the delivery starting 12:45 UTC; the 11:21 run still loaded 40 days.
        ("2026-11-18 12:45", "60-day history (PR #6)"),
        # cq-models PR #10 (ca32e98, merged 2026-12-01 18:04 UTC): positions published on the 0.1 MW XBID grid,
        # x.25 / x.75 rounded up (STAGE_GRID_FROM). First fixed run 2026-12-01 18:06 UTC (job jmx50cwgzzrkzt2e, log
        # "volume-grid fix applied", SHORT -2.30) traded the delivery starting 19:15 UTC; the 17:51 run still -2.25.
        ("2026-12-01 19:15", "0.1 MW grid (PR #10)"),
    ],
    # One correction of the live job each (user 2026-12-11); the first stage row after it was inserted at the UTC time
    # in the comment.
    # Zakaria's code of 17 December with his v2 models (user 2026-12-23): cq-models #40 / #39 merged 19:08 UTC, v2
    # @stage 19:13 UTC; no BE run in between. QH: first v2 row inserted 19:19:09; H: first v2 row inserted 19:49:24
    # (the H runs had aborted at minute 48 since 2026-12-18 15:00).
    "i__be__qh__xbidlast10min__imb__gen1": [("2026-12-11 00:15", "Code correction"),    # 2026-12-10 23:04:09
                                            ("2026-12-23 20:30", "Code of 17 Dec + v2 (PR #40)")],
    "i__be__h__xbidlast10min__imb__gen1": [("2026-12-11 02:00", "Code correction"),     # 2026-12-11 00:49:48
                                           ("2026-12-23 21:00", "Code of 17 Dec + v2 (PR #39)")],
    # The AI CZ models corrected (user 2026-12-22): cq-models #46 / #47 merged 16:27 UTC, v2 @stage 16:56 UTC (the
    # runs between refused v1). QH: first v2 row inserted 17:09:09; H: the 17:53 run aborted (19:00 delivery), the
    # 18:53 run wrote the first v2 row.
    "i__cz__qh__xbidlast5min__imb__gen1": [("2026-12-11 11:45", "Code correction"),     # 2026-12-11 10:38:51
                                           ("2026-12-22 18:15", "Corrected model (PR #46)")],
    "i__cz__hn__xbidlast5min__imb__gen1": [("2026-12-11 12:00", "Code correction"),     # 2026-12-11 10:54:16
                                           ("2026-12-22 20:00", "Corrected model (PR #47)")],
}
# Models whose Current stage starts at their last fix even when the stage code before it is fully aligned too: it
# counts the quarter-hours from the correction on only (user 2026-12-11).
STAGE_FROM_LAST_FIX = {"i__be__qh__xbidlast10min__imb__gen1", "i__be__h__xbidlast10min__imb__gen1",
                       "i__cz__qh__xbidlast5min__imb__gen1", "i__cz__hn__xbidlast5min__imb__gen1"}

# Models that have a local backtest: task folder -> how to run it (see backtest/run_backtest.py). Which model fold
# predicts which delivery comes from RETRAINS_FILE; each fold is trained locally once and checked against its MLflow
# version. v1 = the local retrain of week 2026-11-10 (cut 2026-11-08 01:00 UTC), whose boosters are byte-identical to
# the registered i__cz__qh__xbidlast7min__imb__gen1 v1. Later folds train with the cq-models files their xyOps run
# logged (kept in the fold's jobs/ folder); cq_models_dir is only v1's.
# Per model: method (written in run.json; the page compares runs made the same way), predictor (backtest/<script>, in
# Docker, one fold per call), folds ("weekly": in_runner.py --week trains the twin of each weekly retrain; "copy":
# the copy trainer below trains each MLflow version as its run logged it), diagnostics of a mismatch ("cz": the live
# run's logged probabilities and the inputs that reached the DB after its decision; "live_inputs": the inputs the live
# run logged as missing at its gate that the replay had),
# db_app (the predictor's DB login gets the backend's DB rules under this application name).
# copy: trainer (backtest/<script>), cq_models_files = files the trainer needs next to train.py that the run does not
# log, read (git show) from the first of cq_models_refs that has them: the branch the version's train.py was written
# on, then main once it is merged.
FR_COPY = {"trainer": "train_fr.py", "cq_models_files": ("db_rules.py",),
           "cq_models_refs": ("ivi/ivi_fr_qn_lag6_gen1-retrain", "origin/main")}
# CZ hourly lag-9: the trainer takes train.py from the version's run (code/); the live job's files come from cq-models
# main (the predictor runs the live predict.py, which also checks the copy as it checks a version).
CZ_H_COPY = {"trainer": "train_cz_h.py",
             "cq_models_files": ("predict.py", "db_rules.py", "i__cz__hn__xbidlast7min__imb__gen1.yaml"),
             "cq_models_refs": ("origin/main",)}
# The BE night rerun (user 2026-12-11, backtest/predict_be.py): the BE trades the past-spread features read reach CWP
# once a day (each Brussels delivery day at about 00:31 UTC the next day), so stage and the daytime replay trade without
# them. A delivery whose trades are in CWP (area, delivery length `minutes`; its past spreads read them up to
# need_min before its end) is rerun once with them: the night backtest, and the stage position simulated from the row
# the live run had at its decision plus those features (the page shows both in place of the daytime ones, flagged).
# budget: the deliveries a 15-minute run replays at most, daytime and night together (the daytime ones first).
NIGHT_BE_QH = {"area": "be", "minutes": 15, "need_min": 120, "budget": 8}
NIGHT_BE_H = {"area": "be", "minutes": 60, "need_min": 180, "budget": 4}
# Salah's BE last7min models read the trades of the delivery's own contract, the next quarter-hour's and the hourly
# contract of its hour (negative need_min: up to 15 min after the delivery end; need_hour: up to its hour's end too).
# saved_row: his log prints the row at 4 decimals, so the decision row is the saved daytime replay row when it equals
# the logged one at those decimals (predict_be_sa.decision_row).
NIGHT_BE7_QH = {"area": "be", "minutes": 15, "need_min": -15, "need_hour": True, "budget": 8, "saved_row": True}
NIGHT_BE7_H = {"area": "be", "minutes": 60, "need_min": -15, "budget": 4, "saved_row": True}

BACKTEST_RECIPES = {
    "ivi_cz_qn_lag6_gen1": {       # Salah's CZ model
        "cq_models_dir": str(EXVI_PROD / "cq-models-ivi-train"),       # holds train.py (imported by in_runner.py)
        "method": BACKTEST_METHOD, "predictor": "in_runner.py", "history_days": BACKTEST_HISTORY_DAYS,
        "folds": "weekly", "diagnostics": "cz",
        # one-shot catch-up (user 2026-12-15, any catch-up): in_runner.py already loads the DB once per container
        # for all its deliveries, so a run takes the whole backlog (60 days), one load per weekly fold, instead of
        # 4 days a run (1,092 deliveries replay in about 7 min)
        "current_max_qh": 60 * 96,
    },
    # Dany's FR model (inference PR #8; train.py == the local branch's 46f7435, which db_rules.describe needs).
    # "replay_day": his steps per Paris day (query_db with one day of history, engineer, predict), as the live job;
    # his inputs are point-in-time (etl_last_update by each delivery's gate). His sizes are continuous (1 to 5 MW):
    # compared as stage stores them (STAGE_DECIMALS), which also absorbs sklearn's threaded tree sums (about 1e-14).
    "ivi_fr_qn_lag6_gen1": {
        "method": "replay_day", "predictor": "predict_fr.py", "folds": "copy", "copy": FR_COPY,
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        # one-shot catch-up (user 2026-12-15, any catch-up): predict_fr.py pulls the window's DB inputs once
        # (oneshot_fr.py, 6 of 6 days identical 2026-12-16), so a run takes the whole backlog (60 days), one load per fold
        "current_max_qh": 60 * 96,
    },
    # Salah's CZ hourly lag-9 model (inference PR #11, live from 2026-12-02; weekly retrain PR #12 on hold, so each
    # week's version is promoted by hand). "replay_hour": the live predict.py's decide() per delivery hour (his
    # training script's queries on 2 days of history, as-of forecasts, XBID prints executed before the decision),
    # with the fold's local copy (train_cz_h.py: cq-models' train.py as the version's run logged it, same cut).
    "ivi_cz_hn_lag9_gen1": {
        "method": "replay_hour", "predictor": "predict_cz_h.py", "folds": "copy", "copy": CZ_H_COPY,
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        # one-shot catch-up (user 2026-12-15, any catch-up): predict_cz_h.py pulls the window's DB inputs once
        # (oneshot_cz_h.py; MW and feature row identical on 7 of 7 hours over v5, v6, v7, 2026-12-16; only the last
        # bit of some XBID per-contract sums moves, Postgres adding in another order), so a run takes the whole
        # backlog (60 days of hours), one load per fold
        "current_max_qh": 60 * 24,
    },
    # Dany's FR model with entry limit (cq-models PR #24): the FR replay, which also gives each delivery's order limit.
    # "registered": the fold is the MLflow version itself, downloaded once (fetch_registered.py), not a local copy:
    # Dany logged v1 from their own repo (run ac98c796, a notebook, no train.py), so there is nothing to retrain it with.
    # The backtest then checks inference only.
    "ivi_fr_qn_lag6_gen1_limit": {
        "method": "replay_day", "predictor": "predict_fr.py", "folds": "registered",
        "registered": {"project": "i__fr__qh__xbidlast7min__imb", "variant": "rank-compact-ida-limit",
                       "use_entry_limit": True},       # what the live job accepts (its predict.py load_model)
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        # one-shot catch-up (user 2026-12-15): predict_fr.py pulls the window's DB inputs once (oneshot_fr.py, 5 of 5
        # days identical as stored 2026-12-16; the forest's threaded sums differ by 1e-13 between two DB runs too)
        "current_max_qh": 60 * 96,
    },
    # Dany's FR hourly lag-9 models (cq-models PR #37, b7f745e; stage events at minute 53 from 2026-12-16 13:53 UTC, first
    # delivery 15:00-16:00 UTC): the FR replay (predict_fr.py, his steps per Paris day as the live positions_for, a
    # delivery's inputs = its own raw row), with the registered versions themselves (runs 8ad40d8d / b8af8b09 logged no
    # train.py). One-shot as the quarter-hour ones (oneshot_fr.py; his forecast_vintages loaded per day with its own
    # grid, its issue choice depends on the call's grid). Checked 2026-12-16 against the per-day DB pull: 4 of 4 Paris
    # days identical for both (10, 11, 14, 15 Dec; raw rows, features, positions and limits as stored).
    "ivi_fr_hn_lag9_gen1": {
        "method": "replay_day", "predictor": "predict_fr.py", "folds": "registered",
        "registered": {"project": "i__fr__hn__xbidlast7min__imb", "variant": "rank-compact-ida-nolimit",
                       "use_entry_limit": False},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest", "current_max_qh": 60 * 24,
    },
    "ivi_fr_hn_lag9_gen1_limit": {
        "method": "replay_day", "predictor": "predict_fr.py", "folds": "registered",
        "registered": {"project": "i__fr__hn__xbidlast7min__imb", "variant": "rank-compact-ida-limit",
                       "use_entry_limit": True},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest", "current_max_qh": 60 * 24,
    },
    # Zakaria's BE quarter-hour lag-6 model (cq-models PR #27, #31, #32; stage from 2026-12-10 12:45 UTC). v1 was
    # packed from his run 93c10980 (no train.py): "registered" fold, the MLflow version itself, files hashed (check
    # "files"); task_files: the live job's folder of cq-models at that ref, saved next to the fold and mounted at /jobs.
    # "replay_qh": the live job's own replay (predict.py: open_model, build_row at the decision, his pull in full).
    # replay_once: about a minute per delivery (his pull in full), so every delivery is replayed once per fold, the
    # daily run too, at most current_max_qh per run (run_backtest.run_model): the 15-minute runs stay short.
    # "replay_qh_code" (user 2026-12-16, redone from scratch): the cq-models code as it is, his pull reading the DB as
    # it is when the backtest runs (the daytime one a few minutes after stage); no rule of the backtest's own for what
    # the DB held at the live run: where the code has none, the backtest differs from stage and the page shows it.
    # The earlier runs ("replay_qh", and the 2026-12-16 morning "as at the live pull" ones, "replay_qh_asof") are set
    # aside: the page and the todo lists read only this method's runs.
    "ivi_be_qn_lag6_gen1": {
        "method": "replay_qh_code", "predictor": "predict_be.py", "folds": "registered",
        "registered": {"check": "files", "task_files": "origin/main"},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        "replay_once": True, "current_max_qh": 8, "night": NIGHT_BE_QH, "one_shot": True,
    },
    # Zakaria's BE hourly lag-9 model (cq-models PR #30, his run f46aedda, no train.py): as the BE quarter-hour one,
    # the same predictor (predict_be.py takes the task folder /jobs holds), one delivery an hour.
    "ivi_be_hn_lag9_gen1": {
        "method": "replay_hour_code", "predictor": "predict_be.py", "folds": "registered",
        "registered": {"check": "files", "task_files": "origin/main"},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        "replay_once": True, "current_max_qh": 3, "night": NIGHT_BE_H, "one_shot": True,
    },
    # The AI CZ last5min models (cq-models PR #28 quarter-hour lag 6, #29 hourly lag 9; monthly folds trained by the
    # tasks' train.py): "registered" folds, the MLflow version itself, files hashed; the live job's own replay
    # (predict_cz_last5min.py: open_model, gather without the live waits, live_row, the incomplete-snapshot rule).
    "ivi_cz_qn_lag6_last5min_gen1": {
        "method": "replay_qh", "predictor": "predict_cz_last5min.py", "folds": "registered",
        "registered": {"check": "files", "task_files": "origin/main"},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        "replay_once": True, "current_max_qh": 8, "one_shot": True,    # oneshot_cz5 (4 of 4 identical, 2026-12-15)
    },
    "ivi_cz_hn_lag9_last5min_gen1": {
        "method": "replay_hour", "predictor": "predict_cz_last5min.py", "folds": "registered",
        "registered": {"check": "files", "task_files": "origin/main"},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        "replay_once": True, "current_max_qh": 4, "one_shot": True,
        # oneshot_czh5 (2026-12-16): 5 of 5 hours MW, logit and 112/112 identical to the per-hour pull; the raw rows
        # are the same set (the minute frame in another order), trades still arriving aside
    },
    # The AI BE models (cq-models PR #38 quarter-hour lag 6, #41 hourly lag 9, renamed xbidlast9min by #42; v1 of each
    # packed by hand, no retrain task yet): "registered" folds, the MLflow version itself, files hashed; the live job's
    # own replay (predict_be_ai.py: open_model, the live pull without its data cache, build_row + decide for the
    # quarter-hour, live_row + predict for the hour). one_shot: oneshot_be_ai.py records each of the live pull's
    # queries once over the union of the deliveries' ranges and serves each delivery its own range (2026-12-19:
    # QH 3 of 3 and H 2 of 2 identical to the per-delivery pull, predictions and every feature; all equal to stage).
    # night: rerun with the BE trades once CWP holds them, as Zakaria's BE models (the user, 2026-12-20): the entry VWAP goes
    # into the AI code's own hooks (build_row vwap= for the quarter-hour, entry_vwap + make_frame for the hour); the
    # decision row = the hour's xyOps "inputs" line, the quarter-hour's earliest saved daytime replay masked by the DB
    # missing_data (2026-12-20: QH 3 of 3 and H 2 of 2 reproduce the DB position, direct = one-shot load + replay).
    "ivi_be_qn_lag6_gen1_ai": {
        "method": "replay_qh_code", "predictor": "predict_be_ai.py", "folds": "registered",
        "registered": {"check": "files", "task_files": "origin/main"},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        "replay_once": True, "current_max_qh": 8, "one_shot": True, "night": NIGHT_BE_QH,
    },
    "ivi_be_hn_lag9_gen1_ai": {
        "method": "replay_hour_code", "predictor": "predict_be_ai.py", "folds": "registered",
        "registered": {"check": "files", "task_files": "origin/main"},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        "replay_once": True, "current_max_qh": 4, "one_shot": True, "night": NIGHT_BE_H,
    },
    # Salah's BE last7min models (cq-models PR #48, exp 426 / 427, v1 @stage 2026-12-24 20:44 / 20:45 UTC, first
    # traded 23:00 UTC): "registered" folds, the MLflow version itself, files hashed; the live job's own replay
    # (predict_be_sa.py: open_model, live_inputs.Inputs at the decision without the data cache, decide). night: as the
    # AI and Zakaria BE models (user 2026-12-25), the trades from CWP with his training script's own CWP block. No
    # one_shot yet: each live query carries its delivery's decision cut, so each delivery is pulled on its own.
    "ivi_be_qn_lag6_last7min_gen1": {
        "method": "replay_qh_code", "predictor": "predict_be_sa.py", "folds": "registered",
        "registered": {"check": "files", "task_files": "origin/main"},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        "replay_once": True, "current_max_qh": 8, "night": NIGHT_BE7_QH,
    },
    "ivi_be_hn_lag9_last7min_gen1": {
        "method": "replay_hour_code", "predictor": "predict_be_sa.py", "folds": "registered",
        "registered": {"check": "files", "task_files": "origin/main"},
        "diagnostics": "live_inputs", "db_app": "ivi-stage-dashboard:backtest",
        "replay_once": True, "current_max_qh": 4, "night": NIGHT_BE7_H,
    },
}
# Models without a backtest recipe whose MLflow versions still get the backtest's own copy (run_backtest.ensure_copies)
MODEL_COPIES: dict = {}
