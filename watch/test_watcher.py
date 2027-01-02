#!/usr/bin/env python3
"""Offline tests for watcher.py cooldown / cap / session / rule logic. Never POSTs."""
import datetime as dt, os, sys, time
os.environ.pop("WATCH_WEBHOOK_URL", None); os.environ.pop("WATCH_WEBHOOK_AUTH", None)
os.environ["CLOUD_WATCHER"] = "0"; os.environ["WATCH_CLOUD_HEALTHCHECK"] = "0"   # tests must not depend on the box's watch.env flag
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import watcher as w, tempfile
_T = tempfile.mkdtemp()
w.ALERTS = os.path.join(_T, "alerts.jsonl"); w.STATE_FILE = os.path.join(_T, "state.json"); w.PENDING = os.path.join(_T, "pending.jsonl")
import pending as pcli
import contextlib, types
from unittest import mock

# Existing tests run offline with free slots; the gate tests below patch these functions themselves.
w.SLOTS_FILE = os.path.join(_T, "slots_gate.json")
_original_slots_full = w.t212_slots_full
w.t212_slots_full = lambda dry_run=False: False


R = w.ROME
def st(): return dict(cooldowns={}, wakes=[], status={}, levels_fired={})
def fl(sym="SOLEUR", reason="candidate", acct="kraken"):
    return dict(account=acct, symbol=sym, reason=reason, detail="x", metrics={"price": 1})
QUIET = dt.datetime(2026, 11, 1, 0, 30, tzinfo=R)       # next kraken session 02:58 -> not due

def poster_ok(calls):
    def p(payload): calls.append(payload); return 200
    return p

def test_cooldown():
    s = st(); calls = []
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    try:
        r1 = w.handle_flags([fl()], s, QUIET, poster=poster_ok(calls))
        r2 = w.handle_flags([fl()], s, QUIET + dt.timedelta(hours=5, minutes=59), poster=poster_ok(calls))
        r3 = w.handle_flags([fl()], s, QUIET + dt.timedelta(hours=6, minutes=1), poster=poster_ok(calls))
        r4 = w.handle_flags([fl(reason="near_candidate")], s, QUIET, poster=poster_ok(calls))  # other reason = own key
    finally:
        os.environ.pop("WATCH_WEBHOOK_URL")
    assert [x["action"] for x in r1] == ["wake"] and r2 == [] and r3[0]["action"] == "wake"
    assert r4[0]["action"] == "wake" and len(calls) == 3

def test_daily_cap():
    s = st(); calls = []
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    try:
        res = w.handle_flags([fl(sym=f"S{i}") for i in range(8)], s, QUIET, poster=poster_ok(calls))
        nextday = dt.datetime(2026, 11, 2, 0, 30, tzinfo=R)
        res2 = w.handle_flags([fl(sym="NEW")], s, nextday, poster=poster_ok(calls))
    finally:
        os.environ.pop("WATCH_WEBHOOK_URL")
    acts = [x["action"] for x in res]
    assert acts.count("wake") == 6 and acts.count("cap") == 2 and len(calls) == 7
    assert w.wakes_today(s, QUIET) == 6 and res2[0]["action"] == "wake"   # cap resets on Rome day change

def test_failed_post_not_counted():
    s = st()
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    try:
        r = w.handle_flags([fl()], s, QUIET, poster=lambda p: 500)
        again_soon = w.handle_flags([fl()], s, QUIET + dt.timedelta(minutes=10), poster=lambda p: 200)
        later = w.handle_flags([fl()], s, QUIET + dt.timedelta(minutes=31), poster=lambda p: 200)
    finally:
        os.environ.pop("WATCH_WEBHOOK_URL")
    assert r[0]["action"] == "post_failed" and s["wakes"] != [] and again_soon == [] and later[0]["action"] == "wake"
    assert len(s["wakes"]) == 1

def test_failed_post_goes_pending_and_is_retried_as_batch():
    s = st(); _reset_pending(); calls = []
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    w.CLOUD = True
    try:
        mon = dt.datetime(2026, 11, 2, 0, 30, tzinfo=R)
        r = w.handle_flags([fl(sym="TTT", acct="t212")], s, mon, poster=lambda p: 503)
        assert r[0]["action"] == "post_failed" and [i["key"] for i in w.read_pending()] == ["t212:TTT:candidate"]
        assert w.read_pending()[0]["suppressed_by"] == "post_failed"
        b = w.send_pending_batches(s, mon + dt.timedelta(minutes=10), poster=poster_ok(calls))
        assert b and b[0]["account"] == "t212" and calls[-1]["pending"][0]["symbol"] == "TTT" and w.read_pending() == []
    finally:
        w.CLOUD = False; os.environ.pop("WATCH_WEBHOOK_URL")

def test_not_configured():
    s = st()
    r = w.handle_flags([fl()], s, QUIET, poster=lambda p: (_ for _ in ()).throw(AssertionError("posted")))
    assert r[0]["action"] == "not_configured" and s["wakes"] == []

def test_session_due_skip():
    s = st()
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    try:
        t = dt.datetime(2026, 11, 1, 2, 40, tzinfo=R)      # kraken session 02:58 is 18 min away
        r = w.handle_flags([fl(), fl(reason="near_stop")], s, t, poster=lambda p: 200)
        # T212: Monday 10:55 -> 11:21 due in 26 min ; Sunday has no T212 sessions
        mon = dt.datetime(2026, 11, 2, 10, 55, tzinfo=R)
        assert w.session_due_soon("t212", mon)[0]
        assert not w.session_due_soon("t212", dt.datetime(2026, 11, 1, 10, 55, tzinfo=R))[0]
        assert not w.session_due_soon("kraken", dt.datetime(2026, 11, 1, 2, 27, tzinfo=R))[0]
    finally:
        os.environ.pop("WATCH_WEBHOOK_URL")
    assert [x["action"] for x in r] == ["session_due", "wake"]   # near_stop is urgent

def test_market_hours():
    mon = lambda h, m: dt.datetime(2026, 11, 2, h, m, tzinfo=R)
    assert w.market_open("SAP.DE", mon(9, 0)) and not w.market_open("SAP.DE", mon(17, 30))
    assert not w.market_open("AAPL", mon(15, 29)) and w.market_open("AAPL", mon(15, 30))
    assert w.market_open("AAPL", mon(21, 59)) and not w.market_open("AAPL", mon(22, 0))
    assert not w.market_open("AAPL", dt.datetime(2026, 11, 1, 16, 0, tzinfo=R))  # Sunday

def test_positions_link():
    t = dict(id="1", pair="POSEUR", entry="20.0", stop="19.2", notes="")      # R = 0.8 (fictional numbers)
    assert w.eval_position(t, 20.5) == []
    assert w.eval_position(t, 21.25)[0][0] == "reached_1.5R"
    r = w.eval_position(t, 21.7); assert r[0][0] == "trail_start_2R" and abs(r[0][2]["level_2R"] - 21.6) < 1e-9
    assert [x[0] for x in w.eval_position(t, 19.3)] == ["near_stop"]
    t2 = dict(t, stop="19.6", notes="stop 19.2->19.6 11-02 10:00")   # R from initial stop
    assert abs(w.eval_position(t2, 21.3)[0][2]["R"] - 0.8) < 1e-9

def test_candidate_rules():
    base = dict(price=100, sma20=99, sma50=90, sma20_gt_sma50=True, sma20_rising=True, mom20_pct=2.0,
                mom126_pct=5, liquid=True, candidate=False)
    assert w.eval_candidate(dict(base, candidate=True), "crypto")[0] == "candidate"
    assert w.eval_candidate(dict(base, price=99.2, sma20=100), "crypto")[0] == "near"       # 0.8% below
    assert w.eval_candidate(dict(base, price=98, sma20=100), "crypto")[0] is None           # 2% below
    assert w.eval_candidate(dict(base, price=99.5, sma20=100, liquid=False), "crypto")[0] is None
    assert w.eval_candidate(dict(base, mom20_pct=-0.5), "stocks")[0] == "near"
    assert w.eval_candidate(dict(base, price=99.5, sma20=100, mom20_pct=-0.5), "stocks")[0] is None

def test_transition_only():
    s = st(); rows = [dict(pair="SOLEUR", candidate=True, price=1)]
    off = [dict(pair="SOLEUR", candidate=False, price=1, sma20=2, mom20_pct=-5, sma20_gt_sma50=False)]
    assert w.candidate_flags(rows, "crypto", s, "kraken") == []          # first sighting: record only
    assert w.candidate_flags(rows, "crypto", s, "kraken") == []          # still candidate -> no new flag
    assert w.candidate_flags(off, "crypto", s, "kraken") == []
    assert len(w.candidate_flags(rows, "crypto", s, "kraken")) == 1      # off -> candidate = flag
    s2 = st(); s2["_show_all"] = True                                    # dry-run shows current state
    assert len(w.candidate_flags(rows, "crypto", s2, "kraken")) == 1

def test_auth_header():
    os.environ["WATCH_WEBHOOK_URL"] = "u"
    for raw, exp in [("Authorization: Bearer abc", "Bearer abc"), ("Bearer abc", "Bearer abc"), ("abc123", "abc123")]:
        os.environ["WATCH_WEBHOOK_AUTH"] = raw; assert w.webhook_cfg()[1] == exp
    os.environ.pop("WATCH_WEBHOOK_AUTH"); os.environ.pop("WATCH_WEBHOOK_URL")

def _reset_pending():
    if os.path.exists(w.PENDING): os.remove(w.PENDING)

def test_near_stop_ignores_cap():
    s = st(); _reset_pending(); calls = []
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    try:
        w.handle_flags([fl(sym=f"S{i}") for i in range(6)], s, QUIET, poster=poster_ok(calls))
        r = w.handle_flags([fl(sym="POSEUR", reason="near_stop"), fl(sym="X")], s, QUIET, poster=poster_ok(calls))
        again = w.handle_flags([fl(sym="POSEUR", reason="near_stop")], s, QUIET + dt.timedelta(hours=1), poster=poster_ok(calls))
        later = w.handle_flags([fl(sym="POSEUR", reason="near_stop")], s, QUIET + dt.timedelta(hours=6, minutes=1), poster=poster_ok(calls))
    finally:
        os.environ.pop("WATCH_WEBHOOK_URL")
    assert [x["action"] for x in r] == ["wake", "cap"]          # near_stop wakes past the cap, normal flag capped
    assert again == [] and later[0]["action"] == "wake"          # cooldown still applies to near_stop
    assert w.wakes_today(s, QUIET) == 8 and len(calls) == 8

def test_pending_written_and_deduped():
    s = st(); _reset_pending()
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    try:
        for i in range(6): w.record_wake(s, fl(sym=f"S{i}"), QUIET)                 # cap used up
        w.handle_flags([fl(sym="AAA"), fl(sym="BBB", acct="t212")], s, QUIET, poster=lambda p: 200)
        w.handle_flags([fl(sym="AAA")], s, QUIET + dt.timedelta(hours=6, minutes=1), poster=lambda p: 200)  # after cooldown
        t = dt.datetime(2026, 11, 1, 2, 40, tzinfo=R)                                 # kraken session due
        w.handle_flags([fl(sym="CCC", reason="near_candidate")], st(), t, poster=lambda p: 200)
        w.handle_flags([fl(sym="DDD")], st(), QUIET, poster=lambda p: 200)           # woken -> not pending
    finally:
        os.environ.pop("WATCH_WEBHOOK_URL")
    items = w.read_pending()
    keys = [i["key"] for i in items]
    assert sorted(keys) == ["kraken:AAA:candidate", "kraken:CCC:near_candidate", "t212:BBB:candidate"]
    aaa = next(i for i in items if i["symbol"] == "AAA")
    assert aaa["count"] == 2 and aaa["first_ts"] < aaa["ts"] and aaa["suppressed_by"] == "cap"
    assert next(i for i in items if i["symbol"] == "CCC")["suppressed_by"] == "session_due"
    # CLI: clear only kraken
    import io, contextlib
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf): pcli.main(["list", "--account", "kraken"])
    assert "AAA" in buf.getvalue() and "BBB" not in buf.getvalue()
    with contextlib.redirect_stdout(io.StringIO()): pcli.main(["clear", "--account", "kraken"])
    assert [i["key"] for i in w.read_pending()] == ["t212:BBB:candidate"]

def test_market_hours_eu_exchanges():
    mon = lambda h, m: dt.datetime(2026, 11, 2, h, m, tzinfo=R)
    for sym in ("ENI.MI", "MC.PA", "INGA.AS", "SIE.DE"):
        assert not w.market_open(sym, mon(8, 59)) and w.market_open(sym, mon(9, 0))
        assert w.market_open(sym, mon(17, 29)) and not w.market_open(sym, mon(17, 30))
    assert w.market_open("BRK-B", mon(16, 0)) and not w.market_open("BRK-B", mon(10, 0))

def test_universe_watchlist_and_hours():
    syms = w.stock_symbols()
    assert 200 <= len(syms) <= 300 and len(set(syms)) == len(syms), len(syms)
    mon = lambda h, m: dt.datetime(2026, 11, 2, h, m, tzinfo=R)
    for s in syms:   # every universe symbol trades in exactly one of the two windows
        assert w.market_open(s, mon(12, 0)) != w.market_open(s, mon(20, 0)), s
    for s in ("NOKIA.HE", "ABI.BR", "SAN.MC", "EUNL.DE"):
        assert s in syms and w.is_eu(s)

def test_cloud_watcher_flag_makes_box_log_only():
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    try:
        os.environ["CLOUD_WATCHER"] = "1"
        assert w.webhook_cfg()[0] == ""
        r = w.handle_flags([fl(sym="ZZZ")], st(), QUIET, poster=lambda p: (_ for _ in ()).throw(AssertionError("posted")))
        assert r[0]["action"] == "not_configured"
        os.environ["WATCH_CLOUD_HEALTHCHECK"] = "1"   # stale/unreachable cloud -> box falls back to sending
        w._cloud_hc.update(ts=time.time(), ok=False, ok_ts=0.0)
        assert w.webhook_cfg()[0] != ""
        w._cloud_hc.update(ok=True)
        assert w.webhook_cfg()[0] == ""
        os.environ["WATCH_CLOUD_HEALTHCHECK"] = "0"
        w.CLOUD = True                      # inside the cloud run the flag is ignored
        assert w.webhook_cfg()[0] != ""
    finally:
        w.CLOUD = False; os.environ["CLOUD_WATCHER"] = "0"; os.environ.pop("WATCH_WEBHOOK_URL")

def test_positions_from_env():
    raw = '[{"id":"1","account":"kraken","pair":"POSEUR","entry":20.0,"stop":19.2,"initial_stop":19.2,"qty":3}]'
    ps = w.positions_from_env(raw)
    assert ps[0]["pair"] == "POSEUR" and w.initial_stop_of(ps[0]) == 19.2
    assert abs(w.eval_position(ps[0], 21.7)[0][2]["level_2R"] - 21.6) < 1e-9
    assert w.positions_from_env("not json") == [] and w.positions_from_env("") == []
    assert w.positions_from_env('{"positions": []}') == []
    t = dict(id="1", pair="POSEUR", entry="20.0", stop="19.6", initial_stop="19.2", notes="")
    assert abs(w.eval_position(t, 21.3)[0][2]["R"] - 0.8) < 1e-9

def test_cloud_pending_rides_along_and_batches():
    s = st(); _reset_pending(); calls = []
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    w.CLOUD = True
    try:
        for i in range(6): w.record_wake(s, fl(sym=f"S{i}"), QUIET)                     # cap used up
        r = w.handle_flags([fl(sym="AAA"), fl(sym="TTT", acct="t212")], s, QUIET, poster=poster_ok(calls))
        assert [x["action"] for x in r] == ["cap", "cap"] and calls == []
        assert w.send_pending_batches(s, QUIET, poster=poster_ok(calls)) == [] and calls == []   # cap still full
        # near_stop wakes past the cap and carries the kraken pending item (not the t212 one)
        r = w.handle_flags([fl(sym="POSEUR", reason="near_stop")], s, QUIET, poster=poster_ok(calls))
        assert r[0]["action"] == "wake" and [i["symbol"] for i in calls[-1]["pending"]] == ["AAA"]
        assert [i["key"] for i in w.read_pending()] == ["t212:TTT:candidate"]
        # next Rome day, Monday 00:30 (no T212 session due): one batch wake for t212
        mon = dt.datetime(2026, 11, 2, 0, 30, tzinfo=R)
        b = w.send_pending_batches(s, mon, poster=poster_ok(calls))
        assert b[0]["account"] == "t212" and calls[-1]["reason"] == "pending_batch" and w.read_pending() == []
        assert w.wakes_today(s, mon) == 1
        # stale items expire
        w.add_pending(dict(account="kraken", symbol="OLD", reason="candidate", action="cap", metrics={}, ts=QUIET.isoformat()))
        assert w.expire_pending(QUIET + dt.timedelta(hours=25)) == []
    finally:
        w.CLOUD = False; os.environ.pop("WATCH_WEBHOOK_URL")

def test_cloud_log_redacts_positions():
    import logging, io
    buf = io.StringIO(); h = logging.StreamHandler(buf); w.log.addHandler(h); w.log.setLevel(logging.INFO)
    w.CLOUD = True
    try:
        f = dict(fl(sym="POSEUR", reason="near_stop"), detail="price 19.3 within 1% of stop 19.25")
        w.handle_flags([f], st(), QUIET, dry_run=True)
    finally:
        w.CLOUD = False; w.log.removeHandler(h)
    out = buf.getvalue()
    assert "position check" in out and "POSEUR" not in out and "19.25" not in out

def _capture_cloud(fn):
    import logging, io
    buf = io.StringIO(); h = logging.StreamHandler(buf); w.log.addHandler(h); w.log.setLevel(logging.INFO)
    w.CLOUD = True
    try:
        out = fn()
    finally:
        w.CLOUD = False; w.log.removeHandler(h)
    return buf.getvalue(), out

def test_cloud_log_hides_candidate_symbols_but_webhook_keeps_them():
    calls = []
    os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
    try:
        f = dict(fl(sym="CANDEUR"), detail="mom20 12.3 above sma20")
        logs, res = _capture_cloud(lambda: w.handle_flags([f, fl(sym="NEAREUR", reason="near_candidate")], st(), QUIET,
                                                          poster=poster_ok(calls)))
    finally:
        os.environ.pop("WATCH_WEBHOOK_URL")
    assert "CANDEUR" not in logs and "NEAREUR" not in logs and "12.3" not in logs
    assert "FLAG kraken candidate -> wake" in logs and "FLAG kraken near_candidate -> wake" in logs
    assert [c["symbol"] for c in calls] == ["CANDEUR", "NEAREUR"]          # secret channel keeps full details
    assert calls[0]["metrics"]["detail"] == "mom20 12.3 above sma20"
    # box mode unchanged: symbol + detail logged
    import logging, io
    buf = io.StringIO(); h = logging.StreamHandler(buf); w.log.addHandler(h)
    try:
        w.handle_flags([dict(fl(sym="BOXEUR"), detail="d1")], st(), QUIET, dry_run=True)
    finally:
        w.log.removeHandler(h)
    assert "BOXEUR" in buf.getvalue()

def test_cloud_scan_errors_mask_held_positions():
    trades = [dict(id="1", account="t212", pair="HELD.DE")]
    errs = {"HELD.DE": "HTTP 404 for HELD.DE", "PUB.DE": "timeout (see HELD.DE)"}
    logs, _ = _capture_cloud(lambda: w.log_scan_errors("stock", errs, trades))
    assert "HELD.DE" not in logs and "PUB.DE" in logs and "+1 position symbol error" in logs
    import logging, io
    buf = io.StringIO(); h = logging.StreamHandler(buf); w.log.addHandler(h)
    try:
        w.log_scan_errors("stock", errs, trades)   # box log keeps everything
    finally:
        w.log.removeHandler(h)
    assert "HELD.DE" in buf.getvalue()

def test_stocks_cycle_counts_watchlist_only():
    orig = (w.stock_symbols, w.open_trades, w.tp.scan_stocks, w.market_open)
    w.stock_symbols = lambda: ["AAA", "BBB"]
    w.open_trades = lambda: [dict(id="1", account="t212", pair="POS1", entry="10", stop="9", initial_stop="9")]
    w.market_open = lambda s, now: True
    w.tp.scan_stocks = lambda syms, a: ([dict(symbol=s, price=10.0) for s in syms], {})
    try:
        flags, n = w.stocks_cycle(st(), QUIET)
    finally:
        w.stock_symbols, w.open_trades, w.tp.scan_stocks, w.market_open = orig
    assert n == 2


@contextlib.contextmanager
def gate_env(cloud, broker):
    saved = (w.CLOUD, w.t212_slots_full, w.tp.TRADES_CSV)
    env = dict(os.environ)
    published = []
    data = {"broker": broker}
    def get_state():
        if isinstance(data["broker"], Exception):
            raise data["broker"]
        return data["broker"]
    def run(cmd, **kw):
        assert cmd[:4] == ["gh", "variable", "set", "T212_SLOTS_FREE"], cmd
        if data.get("gh_fail"):
            return types.SimpleNamespace(returncode=1)
        published.append(kw["input"])
        data["remote"] = kw["input"]
        return types.SimpleNamespace(returncode=0)
    def full_env(full):
        if full:
            os.environ["T212_SLOTS_FREE"] = "0:%d" % int(time.time() + 600)
        else:
            os.environ["T212_SLOTS_FREE"] = "1"
    try:
        _reset_pending()
        if os.path.exists(w.SLOTS_FILE):
            os.remove(w.SLOTS_FILE)
        w.CLOUD = cloud
        w.t212_slots_full = _original_slots_full
        w.tp.TRADES_CSV = os.path.join(_T, "gate-trades.csv")
        os.environ["WATCH_WEBHOOK_URL"] = "http://invalid.example/never"
        full_env(isinstance(broker, dict) and len(broker.get("positions", [])) >= 7)
        with mock.patch.object(w.tp, "t212_state", side_effect=get_state), mock.patch("subprocess.run", side_effect=run):
            data.update(published=published, set_cloud=full_env)
            yield data
    finally:
        _reset_pending()
        w.CLOUD, w.t212_slots_full, w.tp.TRADES_CSV = saved
        os.environ.clear(); os.environ.update(env)

def book(n):
    return dict(positions=[dict(ticker=f"TEST{i}_EQ") for i in range(n)])

MON = dt.datetime(2026, 11, 2, 0, 30, tzinfo=R)

def test_gate_full_suppresses_local_and_cloud():
    for cloud in (False, True):
        with gate_env(cloud, book(7)) as g:
            s = st(); calls = []
            flags = [fl(sym="AAA", acct="t212"), fl(sym="BBB", reason="near_candidate", acct="t212"),
                     fl(sym="PENDING", reason="pending_batch", acct="t212")]
            res = w.handle_flags(flags, s, MON, poster=poster_ok(calls))
            assert calls == [] and [r["action"] for r in res] == ["slots_full"] * 3
            assert s["wakes"] == [] and s["cooldowns"] == {}
            assert len(w.read_pending()) == 3
            assert w.read_pending()[0]["suppressed_by"] == "slots_full"
            _reset_pending()
            for reason in ("candidate", "near_candidate"):
                w.add_pending(dict(account="t212", symbol="OLD", reason=reason, action="cap",
                                   metrics={}, ts=MON.isoformat()))
            assert w.send_pending_batches(s, MON, poster=poster_ok(calls)) == [] and calls == []
            assert len(w.read_pending()) == 2

def test_gate_free_wakes_local_and_cloud():
    for cloud in (False, True):
        with gate_env(cloud, book(6)):
            calls = []
            res = w.handle_flags([fl(sym="AAA", acct="t212"),
                                  fl(sym="BBB", reason="near_candidate", acct="t212")],
                                 st(), MON, poster=poster_ok(calls))
            assert [r["action"] for r in res] == ["wake", "wake"] and len(calls) == 2
            w.add_pending(dict(account="t212", symbol="OLD", reason="candidate", action="cap",
                               metrics={}, ts=MON.isoformat()))
            b = w.send_pending_batches(st(), MON, poster=poster_ok(calls))
            assert len(b) == 1 and calls[-1]["reason"] == "pending_batch"

def test_gate_unreadable_fails_open_local():
    for bad in (RuntimeError("HTTP 429"), RuntimeError("API error"), None, {}, dict(positions=None),
                dict(positions=["invalid"])):
        with gate_env(False, book(7)) as g:
            calls = []
            assert w.t212_slots_full() is True
            g["broker"] = bad
            res = w.handle_flags([fl(sym="AAA", acct="t212")], st(), MON, poster=poster_ok(calls))
            assert res[0]["action"] == "wake" and len(calls) == 1
            assert g["remote"] == "1"

def test_gate_unreadable_fails_open_cloud():
    for raw in ("", "1", "0", "invalid", "0:bad", "0:1", "0:nan", "0:inf",
                "0:%d" % int(time.time() + 86400)):
        with gate_env(True, book(7)):
            os.environ["T212_SLOTS_FREE"] = raw
            calls = []
            res = w.handle_flags([fl(sym="AAA", acct="t212")], st(), MON, poster=poster_ok(calls))
            assert res[0]["action"] == "wake" and len(calls) == 1
            w.add_pending(dict(account="t212", symbol="OLD", reason="candidate", action="cap",
                               metrics={}, ts=MON.isoformat()))
            assert len(w.send_pending_batches(st(), MON, poster=poster_ok(calls))) == 1
    with gate_env(True, book(7)):
        os.environ.pop("T212_SLOTS_FREE", None)
        assert w.t212_slots_full() is False

def test_gate_keeps_other_accounts_and_alerts():
    for cloud in (False, True):
        with gate_env(cloud, book(7)):
            calls = []
            for reason in ("candidate", "reached_1.5R"):
                w.add_pending(dict(account="t212", symbol="OLD", reason=reason, action="cap",
                                   metrics={}, ts=MON.isoformat()))
            b = w.send_pending_batches(st(), MON, poster=poster_ok(calls))
            assert len(b) == 1
            assert [i["reason"] for i in calls[-1]["pending"]] == ["reached_1.5R"]
            assert [i["reason"] for i in w.read_pending()] == ["candidate"]
            flags = [fl(sym="KRK", acct="kraken"), fl(sym="KRK2", reason="near_candidate", acct="kraken"),
                     fl(sym="H", reason="near_stop", acct="t212"),
                     fl(sym="H", reason="reached_1.5R", acct="t212"),
                     fl(sym="H", reason="trail_start_2R", acct="t212"),
                     fl(sym="WATCHER", reason="error", acct="t212"),
                     fl(sym="TEST", reason="test", acct="test")]
            res = w.handle_flags(flags, st(), MON, poster=poster_ok(calls))
            assert len(res) == len(flags)
            assert all(r["action"] in ("wake", "cap") for r in res)
            assert any(c["reason"] == "near_stop" for c in calls)
            assert any(c["account"] == "kraken" for c in calls)
            assert any(i["reason"] == "candidate" for i in w.read_pending())
            for c in calls:
                if c["account"] == "t212":
                    assert all(i["reason"] != "candidate" for i in c.get("pending", []))

def test_gate_ignores_manual_and_pie_holdings():
    manual = [dict(ticker=t, quantity=1, averagePrice=10, currentPrice=10)
              for t in ("VWCEd_EQ", "SXR8d_EQ", "4GLDd_EQ", "SXRVd_EQ", "PIEXd_EQ")]
    strategy = [dict(ticker=f"TEST{i}_EQ", quantity=1, averagePrice=10, currentPrice=10) for i in range(6)]
    orders = [dict(ticker="PIEXd_EQ", type="MARKET", quantity=None, value=10, side="BUY")]
    portfolio = manual + strategy
    def get(path):
        if path == "/equity/account/cash":
            return dict(total=100, free=100)
        if path == "/equity/portfolio":
            return portfolio
        if path == "/equity/orders":
            return orders
        raise AssertionError(path)
    if hasattr(w.tp, "pie_order_tickers"):
        with mock.patch.object(w.tp, "t212_get", side_effect=get), \
             mock.patch.object(w.tp, "t212_manual_tickers",
                               return_value={"VWCED_EQ", "SXR8D_EQ", "4GLDD_EQ", "SXRVD_EQ"}):
            assert w.read_t212_slots() is False
            portfolio.append(dict(ticker="TEST6_EQ", quantity=1, averagePrice=10, currentPrice=10))
            assert w.read_t212_slots() is True
    state = book(6)
    state["positions"] += [dict(ticker=p["ticker"]) for p in manual[:4]]
    assert w.evaluate_t212_slots(state) is False

def test_gate_refresh_publishes_changes_and_retries():
    with gate_env(False, book(7)) as g:
        clock = [time.time()]
        with mock.patch.object(w.time, "time", side_effect=lambda: clock[0]):
            assert w.refresh_t212_slots() is True
            assert w.cloud_slots_full(g["remote"]) is True
            w.daemon_slots_tick()
            assert len(g["published"]) == 1
            # A stop fill is picked up by the periodic broker read, even without a log change.
            g["broker"] = book(6)
            clock[0] += w.SLOTS_EVERY_S
            w.daemon_slots_tick()
            assert g["remote"] == "1"
            # A logged new entry triggers a refresh before the next periodic read.
            g["broker"] = book(7)
            with open(w.tp.TRADES_CSV, "a") as f:
                f.write("changed\n")
            w.daemon_slots_tick()
            assert w.cloud_slots_full(g["remote"]) is True
            clock[0] += w.SLOTS_RENEW_S
            w.daemon_slots_tick()
            assert len(g["published"]) == 4
            # GitHub failure: retry; the old cloud signal expires on its own.
            old = g["remote"]
            g["broker"] = book(6); g["gh_fail"] = True
            assert w.refresh_t212_slots() is False
            assert w._load_slots()["publish_failed"] is True
            assert w.cloud_slots_full(old, now=clock[0] + w.SLOTS_LEASE_S + 1) is False
            g["gh_fail"] = False
            clock[0] += 61
            w.daemon_slots_tick()
            assert g["remote"] == "1" and not w._load_slots()["publish_failed"]
            # Dry run neither publishes nor writes local gate state.
            before = open(w.SLOTS_FILE).read()
            n = len(g["published"])
            g["broker"] = book(7)
            calls = []
            res = w.handle_flags([fl(sym="AAA", acct="t212")], st(), MON, dry_run=True, poster=poster_ok(calls))
            assert res[0]["action"] == "slots_full" and calls == []
            assert open(w.SLOTS_FILE).read() == before and len(g["published"]) == n

if __name__ == "__main__":
    n = 0
    for k, f in list(globals().items()):
        if k.startswith("test_"):
            f(); n += 1; print("ok", k)
    print(f"{n} tests passed")
