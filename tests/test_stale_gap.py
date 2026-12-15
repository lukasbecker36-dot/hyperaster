"""Offline tests for stale_gap.py (inside stock_carry), fake venues only."""
import asyncio
import json
from datetime import datetime, timezone

import pytest

import stale_gap as sg
import stock_carry as sc
from test_div_capture import Venues
from test_stock_carry import make_bot, sandbox  # noqa: F401  (fixture)

# Mon 14 Dec 2026 09:10 UTC = 04:10 ET, US shut; next open 14:30 UTC
NIGHT = datetime(2026, 12, 14, 9, 10, tzinfo=timezone.utc).timestamp()


def utc(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M")


def test_session_clock():
    assert sg.market_shut(NIGHT)
    assert not sg.market_shut(datetime(2026, 12, 14, 15, 0, tzinfo=timezone.utc).timestamp())
    assert utc(sg.next_open(NIGHT)) == "2026-12-14 14:30"
    sat = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc).timestamp()
    assert sg.market_shut(sat) and utc(sg.next_open(sat)) == "2026-12-14 14:30"


def test_dividend_funding_in_the_way():
    cal = {"names": {"EWY": [{"from": "2026-12-15", "to": "2026-12-16", "pct": 1.5}]}}
    close = sg.next_open(NIGHT) + 900
    assert not sg.dividend_in_the_way("EWY", NIGHT, close, cal)          # closes before tonight's 20:00 ET
    eve = datetime(2026, 12, 14, 22, 0, tzinfo=timezone.utc).timestamp()  # 17:00 ET Mon: 20:00 ET comes first
    assert sg.dividend_in_the_way("EWY", eve, sg.next_open(eve) + 900, cal)
    late = datetime(2026, 12, 15, 2, 0, tzinfo=timezone.utc).timestamp()  # 21:00 ET: already past
    assert not sg.dividend_in_the_way("EWY", late, sg.next_open(late) + 900, cal)
    assert not sg.dividend_in_the_way("QCOM", eve, sg.next_open(eve) + 900, cal)


def setup(tmp, hl_mid=97.3, aster_mid=100.0, oracle=100.0, funding=-0.0016, free=(700.0, 450.0)):
    (tmp / "exdiv.json").write_text(json.dumps({"valid_until": "2099-01-01", "names": {}}))
    c = Venues(hl_mid, aster_mid)
    c.api_keys = {"hl_account_address": "0x1"}

    async def bal(asset="USDT"):
        return {"available": free[0]}
    c.get_aster_balance = bal
    bot = make_bot(c, {})
    sent, offers = [], []
    bot.stalegap.tg = sent.append

    async def info(body, pace=False):
        if body["type"] == "metaAndAssetCtxs":
            return [{"universe": [{"name": "xyz:QCOM"}]},
                    [{"markPx": str(c.mids["QCOM"]), "oraclePx": str(oracle), "funding": str(funding)}]]
        if body["type"] == "clearinghouseState":
            return {"assetPositions": [{"position": {"coin": f"xyz:{n}", "szi": str(q)}}
                                       for n, q in c.venue.items() if q]}
        if body["type"] == "spotClearinghouseState":
            return {"balances": [{"coin": "USDC", "total": str(free[1] + 300), "hold": "300"}]}
        raise AssertionError(body)
    bot.info = info

    async def depth(name, side):
        return 7333.0
    bot.stalegap.aster_depth = depth
    return bot, c, sent, offers


def test_offer_with_size_buttons_once(sandbox, monkeypatch):
    tmp, _ = sandbox
    bot, c, sent, offers = setup(tmp)
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: offers.append((text, b)))
    asyncio.run(bot.stalegap.scan(NIGHT))
    asyncio.run(bot.stalegap.scan(NIGHT + 300))
    assert len(offers) == 1 and "QCOM" in offers[0][0] and "Short Aster" in offers[0][0]
    assert [d for _, d in offers[0][1][0]] == ["sg:y250:QCOM-20261214-s", "sg:y500:QCOM-20261214-s",
                                               "sg:y750:QCOM-20261214-s", "sg:no:QCOM-20261214-s"]


def test_no_offer_when_small_gap_or_hl_on_its_oracle_or_too_close_to_the_open(sandbox, monkeypatch):
    tmp, _ = sandbox
    offers = []
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: offers.append(text))
    bot, c, *_ = setup(tmp, hl_mid=99.0, oracle=99.0)                     # HL on its oracle: not stale
    asyncio.run(bot.stalegap.scan(NIGHT))
    bot, c, *_ = setup(tmp, hl_mid=99.0, oracle=100.0, aster_mid=99.8)    # HL -1% but the gap is 0.8%
    asyncio.run(bot.stalegap.scan(NIGHT))
    bot, c, *_ = setup(tmp)
    asyncio.run(bot.stalegap.scan(datetime(2026, 12, 14, 14, 20, tzinfo=timezone.utc).timestamp()))
    assert offers == []


def test_yes_opens_short_aster_long_hl_and_carry_nets_it(sandbox, monkeypatch):
    tmp, _ = sandbox
    bot, c, sent, offers = setup(tmp)
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: None)
    asyncio.run(bot.stalegap.scan(NIGHT))
    monkeypatch.setattr(sg.time, "time", lambda: NIGHT + 60)
    asyncio.run(bot.stalegap.request("y500", "QCOM-20261214-s"))
    t = bot.st["stalegap"]["open"]["QCOM-20261214-s"]
    assert c.aster_pos == pytest.approx(-5.0) and c.venue["QCOM"] == pytest.approx(5.0)
    assert t["aster_qty"] == pytest.approx(-5.0) and t["hl_qty"] == pytest.approx(5.0)
    assert "QCOM" in bot.stalegap.names() and any("OPEN" in m for m in sent)

    async def ch():
        return {"assetPositions": [{"position": {"coin": "xyz:QCOM", "szi": "5.0"}}]}
    bot.info = lambda body, pace=False: ch()
    assert asyncio.run(sc.StockCarry.venue_positions(bot)) == {"QCOM": 0.0}   # not stock carry's


def test_not_enough_margin_or_unoffered_size_trades_nothing(sandbox, monkeypatch):
    tmp, _ = sandbox
    bot, c, sent, offers = setup(tmp, free=(700.0, 100.0))
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: None)
    asyncio.run(bot.stalegap.scan(NIGHT))
    monkeypatch.setattr(sg.time, "time", lambda: NIGHT + 60)
    asyncio.run(bot.stalegap.request("y1000", "QCOM-20261214-s"))
    asyncio.run(bot.stalegap.request("y500", "QCOM-20261214-s"))
    assert c.aster_orders == [] and any("wasn't offered" in m for m in sent) and any("needs ~" in m for m in sent)


def test_closes_after_the_open_with_both_legs(sandbox, monkeypatch):
    tmp, _ = sandbox
    bot, c, sent, offers = setup(tmp)
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: None)
    asyncio.run(bot.stalegap.scan(NIGHT))
    monkeypatch.setattr(sg.time, "time", lambda: NIGHT + 60)
    asyncio.run(bot.stalegap.request("y500", "QCOM-20261214-s"))
    c.aster_mid = 97.4                                                     # Aster caught down at the open

    async def income(name, a, b):
        return {"FUNDING_FEE": 0.0, "COMMISSION": -0.1}

    async def fund(name, a, b):
        return 4.0
    bot.divcap.aster_income, bot.divcap.hl_funding = income, fund
    after = sg.next_open(NIGHT) + 901
    monkeypatch.setattr(sg.time, "time", lambda: after)
    asyncio.run(bot.stalegap.tick(after))
    assert bot.st["stalegap"]["open"] == {} and c.aster_pos == pytest.approx(0.0) and c.venue["QCOM"] == pytest.approx(0.0)
    done = bot.st["stalegap"]["done"][0]
    q = done["aster_qty"] if "aster_qty" in done else 5.0
    entry = 99.99 * (1 - sg.ASTER_REACH)                                  # the fake fills at the limit
    assert done["aster_price"] == pytest.approx(5 * (entry - 97.4 * 1.0001), rel=1e-3) and done["net"] > 8
    assert any("closed" in m for m in sent)


def test_tiny_aster_fill_is_taken_back_and_reoffered_later(sandbox, monkeypatch):
    tmp, _ = sandbox
    bot, c, sent, offers = setup(tmp)
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: offers.append(text))
    asyncio.run(bot.stalegap.scan(NIGHT))
    real = c.place_aster_ioc
    limits = []

    async def thin(n, side, qty, price, reduce_only=False):
        limits.append(price)
        return await real(n, side, 0.05 if not reduce_only else qty, price, reduce_only)   # $5 fills
    c.place_aster_ioc = thin
    monkeypatch.setattr(sg.time, "time", lambda: NIGHT + 60)
    asyncio.run(bot.stalegap.request("y250", "QCOM-20261214-s"))
    assert c.aster_pos == pytest.approx(0.0) and c.venue.get("QCOM", 0.0) == 0.0
    assert any("filled only $5" in m for m in sent)
    assert limits[0] == pytest.approx(99.99 * (1 - sg.ASTER_REACH))       # reaches into the book, gap kept
    asyncio.run(bot.stalegap.scan(NIGHT + 300))
    assert len(offers) == 1                                               # not yet
    asyncio.run(bot.stalegap.scan(NIGHT + 700))
    assert len(offers) == 2                                               # offered again


def test_exit_waits_for_the_gap_then_hard_stop(sandbox, monkeypatch):
    tmp, _ = sandbox
    bot, c, sent, offers = setup(tmp)
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: None)
    asyncio.run(bot.stalegap.scan(NIGHT))
    monkeypatch.setattr(sg.time, "time", lambda: NIGHT + 60)
    asyncio.run(bot.stalegap.request("y500", "QCOM-20261214-s"))
    bot.divcap.aster_income = lambda *a: asyncio.sleep(0, {})
    bot.divcap.hl_funding = lambda *a: asyncio.sleep(0, 0.0)
    opens = sg.next_open(NIGHT)
    asyncio.run(bot.stalegap.tick(opens - 60))                            # before the open: holds
    assert bot.st["stalegap"]["open"]
    asyncio.run(bot.stalegap.tick(opens + 120))                           # open, Aster still 2.7% up: holds
    asyncio.run(bot.stalegap.tick(opens + 901))                           # planned close, still wide: holds, says so
    assert bot.st["stalegap"]["open"] and any("still" in m for m in sent)
    c.aster_mid = 97.35                                                    # Aster caught down
    asyncio.run(bot.stalegap.tick(opens + 1200))
    assert bot.st["stalegap"]["open"] == {} and "gap closed" in bot.st["stalegap"]["done"][0]["why"]


def test_hard_stop_closes_even_if_still_wide(sandbox, monkeypatch):
    tmp, _ = sandbox
    bot, c, sent, offers = setup(tmp)
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: None)
    asyncio.run(bot.stalegap.scan(NIGHT))
    monkeypatch.setattr(sg.time, "time", lambda: NIGHT + 60)
    asyncio.run(bot.stalegap.request("y500", "QCOM-20261214-s"))
    bot.divcap.aster_income = lambda *a: asyncio.sleep(0, {})
    bot.divcap.hl_funding = lambda *a: asyncio.sleep(0, 0.0)
    t = bot.st["stalegap"]["open"]["QCOM-20261214-s"]
    opened, hard = bot.stalegap.deadlines(t)
    assert utc(hard) == "2026-12-14 15:30"
    asyncio.run(bot.stalegap.tick(hard + 1))
    assert bot.st["stalegap"]["open"] == {} and "hard stop" in bot.st["stalegap"]["done"][0]["why"]


def test_early_revert_closes_only_after_holding_two_minutes(sandbox, monkeypatch):
    tmp, _ = sandbox
    bot, c, sent, offers = setup(tmp)
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: None)
    asyncio.run(bot.stalegap.scan(NIGHT))
    monkeypatch.setattr(sg.time, "time", lambda: NIGHT + 60)
    asyncio.run(bot.stalegap.request("y500", "QCOM-20261214-s"))
    bot.divcap.aster_income = lambda *a: asyncio.sleep(0, {})
    bot.divcap.hl_funding = lambda *a: asyncio.sleep(0, 0.0)
    eid = "QCOM-20261214-s"
    t0 = NIGHT + 600
    c.aster_mid = 97.35                                                    # reverted overnight
    asyncio.run(bot.stalegap.tick(t0))
    asyncio.run(bot.stalegap.tick(t0 + 60))                               # only 1 min: holds
    assert eid in bot.st["stalegap"]["open"]
    c.aster_mid = 100.0                                                    # gap back: the clock resets
    asyncio.run(bot.stalegap.tick(t0 + 100))
    assert "rev_since" not in bot.st["stalegap"]["open"][eid]
    c.aster_mid = 97.35
    asyncio.run(bot.stalegap.tick(t0 + 120))
    asyncio.run(bot.stalegap.tick(t0 + 200))                              # 80 s: holds
    assert eid in bot.st["stalegap"]["open"]
    asyncio.run(bot.stalegap.tick(t0 + 241))                              # 2 min under 0.3%: closes
    assert bot.st["stalegap"]["open"] == {} and "closed early" in bot.st["stalegap"]["done"][0]["why"]


def test_aster_funding_paid_before_the_close_comes_off_the_gap(sandbox, monkeypatch):
    early = datetime(2026, 12, 14, 7, 0, tzinfo=timezone.utc).timestamp()     # 08:00 UTC settles before the close
    at8 = datetime(2026, 12, 14, 8, 0, tzinfo=timezone.utc).timestamp()
    close = sg.next_open(early) + 900
    assert sg.settlements(at8, early, close) == [at8]                           # 16:00 is after the close
    assert sg.settlements(at8 - 3 * 3600 * 8, early, close) == [at8]
    tmp, _ = sandbox
    offers = []
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: offers.append(text))
    bot, c, *_ = setup(tmp)                                                     # gap ~2.7%

    async def heavy(name):
        return -0.013, at8                                                      # shorts pay 1.3% at 08:00
    bot.stalegap.aster_funding = heavy
    asyncio.run(bot.stalegap.scan(early))
    assert offers == []                                                         # 2.7% - 1.3% < 1.5%

    async def mild(name):
        return -0.003, at8
    bot, c, *_ = setup(tmp)
    bot.stalegap.aster_funding = mild
    asyncio.run(bot.stalegap.scan(early))
    assert len(offers) == 1 and "08:00 UTC -> -0.30% to our Aster leg" in offers[0]
    assert bot.st["stalegap"]["offers"]["QCOM-20261214-s"]["funding_cut"] == -0.003

    async def favour(name):
        return 0.004, at8                                                       # paid to shorts: not counted
    bot, c, *_ = setup(tmp)
    bot.stalegap.aster_funding = favour
    cut, line = asyncio.run(bot.stalegap.funding_cut("QCOM", True, early, close))
    assert cut == 0.0 and "+0.40%" in line


def test_expected_dividend_comes_off_a_short_aster_gap(sandbox, monkeypatch):
    cal = {"names": {"EWT": [{"from": "2026-12-15", "to": "2026-12-16", "pct": 3.4}]}}
    assert sg.div_ahead("EWT", NIGHT, cal) == (0.034, "2026-12-15..2026-12-16")
    later = datetime(2026, 12, 25, 12, 0, tzinfo=timezone.utc).timestamp()
    assert sg.div_ahead("EWT", later, cal)[0] == 0                            # window over
    far = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc).timestamp()
    assert sg.div_ahead("EWT", far, cal)[0] == 0                              # more than 4 days ahead
    assert sg.div_ahead("QCOM", NIGHT, cal)[0] == 0
    tmp, _ = sandbox
    offers = []
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: offers.append(text))
    for pct, n in ((2.0, 0), (0.5, 1)):                                       # gap ~2.7%: 0.7% left vs 2.2%
        bot, c, *_ = setup(tmp)
        (tmp / "exdiv.json").write_text(json.dumps({"valid_until": "2099-01-01", "names": {
            "QCOM": [{"from": "2026-12-15", "to": "2026-12-17", "pct": pct}]}}))
        bot.stalegap.load_exdiv = lambda: json.loads((tmp / "exdiv.json").read_text())
        asyncio.run(bot.stalegap.scan(NIGHT))
        assert len(offers) == n
    assert "Expected dividend ~0.5%" in offers[0]


def test_close_never_sells_more_than_hl_holds(sandbox, monkeypatch):
    """14 Dec: the HL long was closed by hand before the hard stop; the bot's close sold again and left a naked
    short. Now it closes only what HL holds, reduce-only, and says so."""
    tmp, _ = sandbox
    bot, c, sent, offers = setup(tmp)
    monkeypatch.setattr(sg, "tg_buttons", lambda text, b: None)
    asyncio.run(bot.stalegap.scan(NIGHT))
    monkeypatch.setattr(sg.time, "time", lambda: NIGHT + 60)
    asyncio.run(bot.stalegap.request("y500", "QCOM-20261214-s"))
    bot.divcap.aster_income = lambda *a: asyncio.sleep(0, {})
    bot.divcap.hl_funding = lambda *a: asyncio.sleep(0, 0.0)
    assert c.venue["QCOM"] > 0
    c.venue["QCOM"] = 0.0                                                     # closed by hand on HL
    asyncio.run(bot.stalegap.request("close", "QCOM-20261214-s"))
    assert c.venue["QCOM"] == 0.0 and c.aster_pos == 0.0                      # no naked short; Aster closed
    assert bot.st["stalegap"]["open"] == {} and any("closed outside the bot" in m for m in sent)
