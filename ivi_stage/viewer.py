"""Viewer mode: the copy of the page on Streamlit Community Cloud (user 2026-12-16), for people who only look at it.

The laptop runs everything (DB reads, backtests, xyOps, MLflow). Every few minutes publish/publish.py runs this page's
load there (app.py with IVI_EXPORT set: the same load_all as the page, nothing drawn) and uploads the result, pickled,
to the GitHub release "data" of the repo (release assets, not the git history: main holds the code only):
bundle-<stamp>.pkl.gz first, then current.txt naming it, then it deletes the older bundles. The cloud copy (secret
IVI_VIEWER) draws that bundle and reads nothing else: no xyOps, MLflow, DB or local backtest file. It reads
current.txt at most once a minute and loads the page again when it names a newer bundle; while an upload replaces
current.txt (or GitHub does not answer) it keeps the bundle it has.

No secret on Streamlit Cloud (user 2026-12-16: everything comes from the laptop through GitHub): the published repo
holds viewer.json next to app.py ({"repo": "owner/name"}, written by publish/publish.py, never in the laptop's
folder), which turns the viewer on; the repo is public, so the release files download with no token. Local test:
IVI_VIEWER=<repo> and IVI_BUNDLE_DIR=<folder with current.txt and the bundle> in the environment."""
from __future__ import annotations

import gzip
import json
import os
import pickle
import threading

import pandas as pd
import requests
import streamlit as st

RELEASE_TAG = "data"
POINTER = "current.txt"
FORMAT = 1
EXPORT = os.environ.get("IVI_EXPORT")           # set by publish/publish.py on the laptop: the bundle's path


def _viewer_repo() -> str | None:
    """The GitHub repo of the published copy (viewer.json), None on the laptop."""
    if os.environ.get("IVI_VIEWER"):
        return os.environ["IVI_VIEWER"]
    try:
        with open(VIEWER_FILE, encoding="utf-8") as f:
            return json.load(f)["repo"]
    except (OSError, ValueError, KeyError):
        return None


VIEWER_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "viewer.json")
REPO = None if EXPORT else _viewer_repo()
VIEWER = REPO is not None


def _download(name: str, timeout: int = 20) -> bytes | None:
    """A file of the release "data" (the plain public download link, no API rate limit; local folder IVI_BUNDLE_DIR
    for a test), None when it is not there."""
    local = os.environ.get("IVI_BUNDLE_DIR")
    if local:
        path = os.path.join(local, name)
        return open(path, "rb").read() if os.path.exists(path) else None
    r = requests.get(f"https://github.com/{REPO}/releases/download/{RELEASE_TAG}/{name}", timeout=timeout)
    return r.content if r.status_code == 200 else None


@st.cache_data(ttl=60, show_spinner=False)
def head() -> str | None:
    """The newest bundle's file name (current.txt), None when there is none yet or GitHub does not answer. Read at
    most once a minute for every viewer together."""
    try:
        got = _download(POINTER)
    except requests.RequestException:
        return None
    name = got.decode("utf-8").strip() if got else ""
    return name or None


@st.cache_resource(max_entries=1, show_spinner="Loading the latest data")
def bundle(name: str) -> dict:
    """The bundle `name`, downloaded and unpickled once for every viewer."""
    blob = _download(name, timeout=180)
    if blob is None:
        raise FileNotFoundError(name)
    got = pickle.loads(gzip.decompress(blob))
    if got.get("format") != FORMAT:
        raise RuntimeError(f"bundle format {got.get('format')}, this code reads {FORMAT}: the code update is on its way")
    return got


_last: dict = {}
_lock = threading.Lock()


def load():
    """(bundle name, models, page data) of the newest bundle, else of the last one read; the page's file reads at
    drawing time (the 15-minute job's stamp, the backtest in progress) answer from it. (None, None, None) before the
    first upload."""
    from ivi_stage import data as D
    name = head()
    with _lock:
        got = None
        if name is not None and name != _last.get("name"):
            try:
                got = bundle(name)
            except Exception:
                if "got" not in _last:
                    raise
        if got is not None:
            _last.update(name=name, got=got)
        if "got" not in _last:
            return None, None, None
        name, got = _last["name"], _last["got"]
    D.page_stamp = lambda: got["stamp"]
    D.backtest_running = lambda: got["running"]
    return name, got["ms"], got["data"]


def _picklable(x, depth: int = 0):
    """x, with the exceptions pickle cannot write (an MLflow or xyOps error holding its connection) replaced by their
    text; the page shows an error cell either way."""
    try:
        pickle.dumps(x, protocol=5)
        return x
    except Exception:
        pass
    if isinstance(x, BaseException):
        return RuntimeError(f"{type(x).__name__}: {x}")
    if depth < 4 and isinstance(x, dict):
        return {k: _picklable(v, depth + 1) for k, v in x.items()}
    if depth < 4 and isinstance(x, (list, tuple)):
        return type(x)(_picklable(v, depth + 1) for v in x)
    raise TypeError(f"cannot pickle {type(x).__name__}")


def export(ms: list[dict], data: dict) -> None:
    """The bundle of this page load, written to EXPORT (atomically)."""
    from ivi_stage import data as D
    got = {"format": FORMAT, "exported_utc": pd.Timestamp.now(tz="UTC").isoformat(), "ms": ms,
           "data": {t: _picklable(b) for t, b in data.items()}, "stamp": D.page_stamp(),
           "running": D.backtest_running()}
    tmp = EXPORT + ".tmp"
    with open(tmp, "wb") as f:
        f.write(gzip.compress(pickle.dumps(got, protocol=5), 6))
    os.replace(tmp, EXPORT)
