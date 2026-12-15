"""
Stale-oracle gap (owner, 14 Dec 2026): when the US market is shut, a US-listed fund such as EWY (Korea) or EWT
(Taiwan) keeps moving with its home market, but both venues' reference prices sit on the last US close. HL's xyz
book prices the move anyway (its mark runs well below or above its own oracle, and funding pays whoever holds the
cheap side), while Aster's book often stays on its stale index. At the US open the index catches up and the gap
closes, mostly by Aster moving.

Example, Mon 14 Dec 09:10 UTC: KOSPI200 -2.1%, Samsung -4.4%; xyz:EWY 137.68 against an oracle of 141.44 (-2.7%,
funding -0.164%/h to longs); Aster EWYUSDT bid 141.15 on an index of 141.59. Short Aster / long HL = +2.5%.

FLOW (inside stock_carry.py's loop, like div_capture.py)
  - While the US market is shut: every SCAN_S, one metaAndAssetCtxs read; names whose HL mark is >= MIN_DEV off
    their oracle get both books read. Gap = Aster bid / HL ask - 1 (short Aster, long HL) when HL is below its
    oracle, or HL bid / Aster ask - 1 (long Aster, short HL) when above. At >= MIN_GAP, with enough Aster depth:
    one Telegram offer with a Yes button per size and a No.
  - A short-Aster gap on a name with an ex-date window open or starting within DIV_AHEAD_DAYS has the expected
    dividend taken off (HL prices the ex-date drop in; it doesn't close at the next open).
  - Aster funding (every 8h) that our Aster leg would PAY before the close is taken off the gap, at its
    predicted rate (owner, 14 Dec: EWT paid -0.27% at 08:00 UTC on 14 Dec); a payment our way isn't counted.
  - Yes: the gap is re-checked (>= KEEP of MIN_GAP), both venues' free margin is checked, then Aster IOC first
    (the thin side), HL IOC for the same size; a leg that can't be matched is unwound.
  - Before the open: if the gap left is under CLOSED_GAP for EARLY_HOLD_S (2 min) in a row, closed early.
  - Closed CLOSE_AFTER_OPEN after the US open (or on the Close button): both legs at market, then a report with
    price, funding and fees per venue.
  - Never across Aster's special dividend funding (20:00 ET before an ex-date): a name with a dividend event the
    next session is only offered once that evening's 20:00 ET has passed.
  - Names stock carry or session flip hold, or any other strategy is in, are left alone; while a trade is on,
    stock carry leaves the name alone and nets the HL leg out of its venue checks.
Every trade needs a "Yes"; nothing opens by itself.
"""
import json
import logging
import time
import urllib.parse
import urllib.request
import os
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

log = logging.getLogger("stalegap")
ET = ZoneInfo("America/New_York")

ASIA = {"SKHX", "SMSN", "HYUNDAI", "SKHY", "KR200", "SOFTBANK", "JP225", "KIOXIA", "MINIMAX", "ZHIPU", "NIFTY",
        "HSI", "TENCENT", "XIAOMI", "BABA9988"}           # own sessions: their oracle isn't stale overnight
MIN_DEV = 0.010              # HL mark vs its own oracle: HL has priced a move the oracle hasn't seen
MIN_GAP = 0.015              # tradable gap between the venues
KEEP = 0.7                   # at Yes the gap must still be >= KEEP * MIN_GAP
FEES = 0.0015                # 4 taker fills + slippage
SIZES = (250.0, 500.0, 750.0)
DEPTH_BAND, DEPTH_SHARE = 0.005, 0.5    # a size needs 2x itself in Aster's book within 0.5% of the top
LEV = 2
SCAN_S = 120
OFFER_UNTIL_OPEN = timedelta(minutes=15)  # no new offers or entries in the last 15 min before the open
CLOSE_AFTER_OPEN = timedelta(minutes=15)   # the planned close; owner, 14 Dec: from the open on, close as soon as
                                           # the gap is under CLOSED_GAP; still wide at the planned close: keep
                                           # checking up to HARD_AFTER_OPEN, and never past LAST_ET (Aster's special
                                           # dividend funding is at 20:00 ET)
CLOSED_GAP = 0.003
EARLY_HOLD_S = 120           # owner, 14 Dec: before the open, a gap under CLOSED_GAP for this long closes the trade
HARD_AFTER_OPEN = timedelta(minutes=60)
LAST_ET = (19, 30)
IOC_BPS = 30
MARGIN_BUFFER = 1.3
ASTER_REACH = 0.005          # the Aster IOC may sweep this far past the top (never below KEEP * MIN_GAP of gap):
                             # 14 Dec, a limit AT the bid it had just read filled $5 of $250 when the bid moved
ASTER_FUND_H = 8              # Aster stock perps settle funding every 8h (00:00, 08:00, 16:00 UTC)
RETRY_AFTER_S = 600          # a failed offer may be offered again after this
RETRYABLE = ("Aster didn't fill", "HL didn't fill (Aster leg unwound)", "Aster filled too little", "gap gone",
             "not enough margin")


def market_shut(now: float) -> bool:
    t = datetime.fromtimestamp(now, ET)
    if t.weekday() >= 5:
        return True
    return not (t.replace(hour=9, minute=30, second=0, microsecond=0) <= t < t.replace(hour=16, minute=0, second=0,
                                                                                      microsecond=0))


def next_open(now: float) -> float:
    """The next 09:30 ET on a weekday after `now` (US holidays are not known: the trade then closes at the
    scheduled time anyway)."""
    t = datetime.fromtimestamp(now, ET)
    d = t.date()
    while True:
        o = datetime(d.year, d.month, d.day, 9, 30, tzinfo=ET)
        if o.weekday() < 5 and o.timestamp() > now:
            return o.timestamp()
        d += timedelta(days=1)


def dividend_in_the_way(name: str, now: float, close_at: float, cal: dict) -> bool:
    """True if one of Aster's special dividend fundings for `name` (20:00 ET the weekday evening before an ex-date
    inside any of its calendar windows, exact or estimated) could fall between now and close_at."""
    ents = cal.get("names", {}).get(name, [])
    if not ents:
        return False
    t = datetime.fromtimestamp(now, ET)
    d = t.date()
    while True:
        ev = datetime(d.year, d.month, d.day, 20, 0, tzinfo=ET).timestamp()
        if ev >= close_at:
            return False
        if ev > now and datetime(d.year, d.month, d.day).weekday() < 5:
            nxt = d + timedelta(days=1)
            while nxt.weekday() >= 5:
                nxt += timedelta(days=1)
            if any(date.fromisoformat(e["from"]) <= nxt <= date.fromisoformat(e["to"]) for e in ents):
                return True
        d += timedelta(days=1)


DIV_AHEAD_DAYS = 4           # an ex-date window starting within this many days counts as priced in on HL


def div_ahead(name: str, now: float, cal: dict) -> tuple[float, str]:
    """Owner, 14 Dec: (expected dividend as a fraction, its window) if `name` has an ex-date window that is open or
    starts within DIV_AHEAD_DAYS. HL pays no dividend, so its book trades under its oracle by about the dividend
    before the ex-date; that part of the gap only closes at the ex-date open, after Aster has charged shorts the
    dividend. 14 Dec: EWT/EWY were offered as stale gaps; at the US open the stocks were flat and HL stayed
    ~4.4% under them (EWT est. $2.82, ~3.4%, ex ~15-16 Dec)."""
    today = datetime.fromtimestamp(now, ET).date()
    best, where = 0.0, ""
    for e in cal.get("names", {}).get(name, []):
        try:
            a, b = date.fromisoformat(e["from"]), date.fromisoformat(e["to"])
        except (KeyError, ValueError):
            continue
        if b >= today and a <= today + timedelta(days=DIV_AHEAD_DAYS):
            pct = float(e.get("pct") or 0) / 100
            if pct > best:
                best, where = pct, f"{e['from']}..{e['to']}"
    return best, where


def settlements(next_s: float, now: float, end: float, every_h: int = ASTER_FUND_H) -> list[float]:
    """Aster funding times after `now` and before `end`, the first being next_s."""
    out, t = [], next_s
    while t < end:
        if t > now:
            out.append(t)
        t += every_h * 3600
    return out


def gaps(ab: float, aa: float, hb: float, ha: float) -> tuple[float, float]:
    """(short Aster / long HL, long Aster / short HL), each as the fraction gained on convergence."""
    return ab / ha - 1, hb / aa - 1


def tg_buttons(text: str, buttons: list[list[tuple[str, str]]]):
    token, chat = os.getenv("ALERT_TELEGRAM_BOT_TOKEN"), os.getenv("ALERT_TELEGRAM_CHAT_ID")
    if not token or not chat:
        return
    kb = {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in row] for row in buttons]}
    try:
        data = urllib.parse.urlencode({"chat_id": chat, "text": "[stale gap] " + text[:3800],
                                       "reply_markup": json.dumps(kb)}).encode()
        urllib.request.urlopen(urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage", data=data),
                               timeout=10).read()
    except Exception as e:
        log.warning(f"telegram send failed: {e}")


def fmt(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%a %d %b %H:%M UTC")


class StaleGap:
    def __init__(self, bot, tg, load_exdiv, sf_names, arb_holds):
        self.bot, self.tg, self.load_exdiv = bot, tg, load_exdiv
        self.sf_names, self.arb_holds = sf_names, arb_holds
        self.st = bot.st.setdefault("stalegap", {})
        for k in ("offers", "open"):
            self.st.setdefault(k, {})
        self.st.setdefault("done", [])
        self.last_scan = 0.0

    # -- what stock carry needs to know
    def hl_qty(self, name: str) -> float:
        """Signed HL quantity this module holds in `name`."""
        return sum(t["hl_qty"] for t in self.st["open"].values() if t["name"] == name)

    def names(self) -> set:
        return {t["name"] for t in self.st["open"].values()} | {
            o["name"] for o in self.st["offers"].values() if o.get("status") == "opening"}

    def busy(self) -> set:
        dc = getattr(self.bot, "divcap", None)
        return self.sf_names() | self.names() | (dc.names() if dc else set())

    # -- the loop
    def deadlines(self, t: dict) -> tuple[float, float]:
        """(the US open this trade waits for, the hard close)."""
        opened = t["close_at"] - CLOSE_AFTER_OPEN.total_seconds()
        d = datetime.fromtimestamp(opened, ET)
        last = d.replace(hour=LAST_ET[0], minute=LAST_ET[1], second=0, microsecond=0).timestamp()
        return opened, min(opened + HARD_AFTER_OPEN.total_seconds(), last)

    async def left(self, t: dict) -> float | None:
        """The gap still open, priced at what closing would cost now (None if a book can't be read)."""
        books = await self.bot.divcap.books(t["name"])
        if not books:
            return None
        (ab, aa), (hb, ha) = books
        if t["dir"] == "short_aster":                         # close = buy Aster at its ask, sell HL at its bid
            return aa / hb - 1
        return ha / ab - 1                                    # close = sell Aster at its bid, buy HL at its ask

    async def tick(self, now: float | None = None):
        now = now or time.time()
        for eid, t in list(self.st["open"].items()):
            if t.get("closing"):                              # an incomplete close: keep trying
                await self.close(eid, t["closing"])
                continue
            opened, hard = self.deadlines(t)
            if now < opened:                                  # before the open: close early if it reverted and held
                g = await self.left(t)
                if g is not None and g < CLOSED_GAP:
                    if not t.get("rev_since"):
                        t["rev_since"] = now
                        self.bot.save()
                    elif now - t["rev_since"] >= EARLY_HOLD_S:
                        await self.close(eid, f"gap closed early ({g:+.2%} left, under {CLOSED_GAP:.1%} for "
                                              f"{(now - t['rev_since']) / 60:.0f} min)")
                elif t.get("rev_since") and g is not None:    # back out (an unreadable book doesn't reset it)
                    t.pop("rev_since")
                    self.bot.save()
                continue
            if now >= hard:
                await self.close(eid, "hard stop after the US open")
            elif now >= opened:
                g = await self.left(t)
                if g is not None and g < CLOSED_GAP:
                    await self.close(eid, f"gap closed ({g:+.2%} left)")
                elif now >= t["close_at"] and not t.get("told_wide"):
                    t["told_wide"] = True
                    self.bot.save()
                    self.tg(f"stale gap {t['name']}: still {g:+.2%} apart at the planned close; holding until it's "
                            f"under {CLOSED_GAP:.1%} or {fmt(hard)} at the latest" if g is not None else
                            f"stale gap {t['name']}: couldn't read the books at the planned close; trying until "
                            f"{fmt(hard)}")
        if market_shut(now) and now - self.last_scan >= SCAN_S:
            self.last_scan = now
            await self.scan(now)

    async def hl_ctx(self) -> dict:
        meta, ctxs = await self.bot.info({"type": "metaAndAssetCtxs", "dex": "xyz"})
        out = {}
        for u, c in zip(meta["universe"], ctxs):
            try:
                mark, orc = float(c.get("markPx") or 0), float(c.get("oraclePx") or 0)
            except (TypeError, ValueError):
                continue
            if mark > 0 and orc > 0 and not u.get("isDelisted"):
                out[u["name"].split(":")[-1]] = {"dev": mark / orc - 1, "funding": float(c.get("funding") or 0),
                                                 "oracle": orc}
        return out

    async def aster_depth(self, name: str, side: str) -> float:
        """USD resting within DEPTH_BAND of the top on `side` ('bids' to sell into, 'asks' to buy from)."""
        from config import aster_symbol_for
        c = self.bot.client
        try:
            async with c.session.get("https://fapi.asterdex.com/fapi/v1/depth",
                                     params={"symbol": aster_symbol_for(name), "limit": 50}, timeout=c.timeout) as r:
                d = await r.json(content_type=None)
            lv = [(float(p), float(q)) for p, q in d.get(side, [])]
        except Exception as e:
            log.warning(f"{name} aster depth: {e}")
            return 0.0
        if not lv:
            return 0.0
        top = lv[0][0]
        lim = top * (1 - DEPTH_BAND) if side == "bids" else top * (1 + DEPTH_BAND)
        return sum(p * q for p, q in lv if (p >= lim if side == "bids" else p <= lim))

    async def aster_funding(self, name: str) -> tuple[float, float] | None:
        """(Aster's predicted rate for the next settlement, its time in seconds) or None."""
        from config import aster_symbol_for
        c = self.bot.client
        try:
            async with c.session.get("https://fapi.asterdex.com/fapi/v1/premiumIndex",
                                     params={"symbol": aster_symbol_for(name)}, timeout=c.timeout) as r:
                d = await r.json(content_type=None)
            return float(d["lastFundingRate"]), float(d["nextFundingTime"]) / 1000
        except Exception as e:
            log.warning(f"{name} aster funding: {e}")
            return None

    async def funding_cut(self, name: str, short_aster: bool, now: float, close_at: float) -> tuple[float, str]:
        """Owner, 14 Dec: what Aster funding would take from the gap before the close (<= 0; a payment in our
        favour is not counted), and a line for the message. Later settlements are assumed at the predicted rate."""
        f = await self.aster_funding(name)
        if not f:
            return 0.0, "Aster funding: couldn't read it"
        rate, nxt = f
        ts = settlements(nxt, now, close_at)
        earn = (rate if short_aster else -rate) * len(ts)      # negative rate: shorts pay longs
        when = ", ".join(datetime.fromtimestamp(t, timezone.utc).strftime("%H:%M") for t in ts) or "none"
        return min(0.0, earn), (f"Aster funding {rate:+.3%}/8h; settlements before the close: {when} UTC "
                                f"-> {earn:+.2%} to our Aster leg")

    async def scan(self, now: float):
        opens = next_open(now)
        if now >= opens - OFFER_UNTIL_OPEN.total_seconds():
            return
        close_at = opens + CLOSE_AFTER_OPEN.total_seconds()
        try:
            ctx = await self.hl_ctx()
        except Exception as e:
            log.warning(f"stale gap ctx: {e}")
            return
        cal, busy = self.load_exdiv(), self.busy()
        day = datetime.fromtimestamp(opens, ET).strftime("%Y%m%d")
        for name, x in ctx.items():
            if abs(x["dev"]) < MIN_DEV or name in ASIA or name in busy:
                continue
            direction = "short_aster" if x["dev"] < 0 else "long_aster"
            eid = f"{name}-{day}-{'s' if direction == 'short_aster' else 'l'}"
            old = self.st["offers"].get(eid)
            if eid in self.st["open"] or (old and not (old.get("status") in RETRYABLE
                                                         and now - old.get("sent", 0) >= RETRY_AFTER_S)):
                continue
            if self.bot.st["pos"].get(name, {}).get("qty") or self.arb_holds(name):
                continue
            if dividend_in_the_way(name, now, close_at, cal):
                continue
            books = await self.bot.divcap.books(name)            # loads Aster's spec; None if not on both venues
            if not books:
                continue
            (ab, aa), (hb, ha) = books
            g = gaps(ab, aa, hb, ha)[0 if direction == "short_aster" else 1]
            if g < MIN_GAP:
                continue
            cut, fline = await self.funding_cut(name, direction == "short_aster", now, close_at)
            div, dwin = div_ahead(name, now, cal) if direction == "short_aster" else (0.0, "")
            if div:
                cut -= div
                fline += f"\nExpected dividend ~{div:.1%} (ex-date window {dwin}) taken off: HL prices it in"
            if g + cut < MIN_GAP:
                continue
            depth = await self.aster_depth(name, "bids" if direction == "short_aster" else "asks")
            sizes = [s for s in SIZES if s <= depth * DEPTH_SHARE]
            if not sizes:
                continue
            fund_h = -x["funding"] if direction == "short_aster" else x["funding"]   # what our HL leg earns per hour
            hours = max(0.0, (opens - now) / 3600)
            self.st["offers"][eid] = {"name": name, "dir": direction, "gap": g, "funding_cut": cut, "div": div,
                                      "sent": now,
                                      "until": opens - OFFER_UNTIL_OPEN.total_seconds(), "close_at": close_at,
                                      "sizes": sizes, "status": "offered"}
            self.bot.save()
            legs = ("Short Aster @ %.6g / long HL @ %.6g" % (ab, ha) if direction == "short_aster"
                    else "Long Aster @ %.6g / short HL @ %.6g" % (aa, hb))
            tg_buttons(
                f"⏱ {name}: US market shut, HL {x['dev']:+.2%} vs its oracle ({x['oracle']:.6g}); Aster still on the "
                f"old price.\n{legs}: gap {g:+.2%}, after Aster funding{', dividend' if div else ''} and fees "
                f"~{g + cut - FEES:+.2%}\n"
                f"{fline}\n"
                f"HL funding to our leg {fund_h:+.3%}/h (~{fund_h * hours:+.2%} until the open, if it holds)\n"
                f"Aster depth within 0.5%: ${depth:,.0f}. Closes {fmt(close_at)}, 15 min after the US open. "
                f"Risk: the open may not land where HL's book implies.\nOffer good until {fmt(self.st['offers'][eid]['until'])}.",
                [[(f"✅ Yes ${s:.0f}", f"sg:y{int(s)}:{eid}") for s in sizes] + [("❌ No", f"sg:no:{eid}")]])

    # -- requests from the Telegram buttons
    async def request(self, op: str, eid: str):
        o = self.st["offers"].get(eid)
        if op == "close":
            if eid in self.st["open"]:
                await self.close(eid, "closed on request")
            else:
                self.tg(f"stale gap {eid}: nothing open")
            return
        if not o:
            self.tg(f"stale gap {eid}: no such offer")
            return
        if op == "no":
            o["status"] = "declined"
            self.bot.save()
            self.tg(f"stale gap {eid}: skipped")
            return
        if not op.startswith("y"):
            return
        if o["status"] != "offered":
            self.tg(f"stale gap {eid}: already {o['status']}")
            return
        if time.time() >= o["until"]:
            o["status"] = "expired"
            self.bot.save()
            self.tg(f"stale gap {eid}: too late, too close to the US open")
            return
        try:
            size = float(op[1:])
        except ValueError:
            return
        if size not in o["sizes"]:
            self.tg(f"stale gap {eid}: size ${size:.0f} wasn't offered")
            return
        await self.open(eid, o, size)

    async def free_margin(self) -> tuple[float, float]:
        """(Aster USDT available, HL USDC free in the unified account)."""
        c = self.bot.client
        a = float((await c.get_aster_balance("USDT")).get("available") or 0)
        addr = (getattr(c, "api_keys", None) or {}).get("hl_account_address")
        s = await self.bot.info({"type": "spotClearinghouseState", "user": addr})
        usdc = next((b for b in s.get("balances", []) if b.get("coin") == "USDC"), {})
        return a, float(usdc.get("total") or 0) - float(usdc.get("hold") or 0)

    async def open(self, eid: str, o: dict, size: float):
        name, c, short_aster = o["name"], self.bot.client, o["dir"] == "short_aster"
        books = await self.bot.divcap.books(name)
        if not books:
            self.tg(f"stale gap {eid}: couldn't read both books, nothing traded")
            return
        (ab, aa), (hb, ha) = books
        g = gaps(ab, aa, hb, ha)[0 if short_aster else 1]
        cut, fline = await self.funding_cut(name, short_aster, time.time(), o["close_at"])
        if short_aster:
            cut -= div_ahead(name, time.time(), self.load_exdiv())[0]
        if g + cut < KEEP * MIN_GAP:
            o["status"] = "gap gone"
            self.bot.save()
            self.tg(f"stale gap {eid}: gap now {g:+.2%}" + (f" ({cut:+.2%} of it to Aster funding / dividend)" if cut else "")
                    + ", not traded")
            return
        if self.bot.st["pos"].get(name, {}).get("qty") or name in self.busy():
            self.tg(f"stale gap {eid}: another strategy holds {name} now, not traded")
            return
        try:
            a_free, h_free = await self.free_margin()
        except Exception as e:
            self.tg(f"stale gap {eid}: couldn't read balances ({e}), not traded")
            return
        need = size / LEV * MARGIN_BUFFER
        if a_free < need or h_free < need:
            o["status"] = "not enough margin"
            self.bot.save()
            self.tg(f"stale gap {eid}: needs ~${need:.0f} free on each venue; Aster ${a_free:.0f}, HL ${h_free:.0f}. "
                    f"Not traded.")
            return
        o["status"] = "opening"
        self.bot.save()
        a_side, h_side = ("sell", "buy") if short_aster else ("buy", "sell")
        a_ref = ab if short_aster else aa
        floor = KEEP * MIN_GAP                                 # the worst Aster price that still leaves this gap
        a_lim = (max(ab * (1 - ASTER_REACH), ha * (1 + floor)) if short_aster
                 else min(aa * (1 + ASTER_REACH), hb / (1 + floor)))
        qty = float(c.format_hl_qty(name, float(c.format_aster_qty(name, size / a_ref))))
        if qty * a_ref < 10:
            o["status"] = "too small"
            self.bot.save()
            self.tg(f"stale gap {eid}: ${size:.0f} rounds below the venues' minimums, not traded")
            return
        await c.set_aster_margin_type(name, "ISOLATED")
        await c.set_aster_leverage(name, LEV)
        ra = await c.place_aster_ioc(name, a_side, qty, a_lim)
        aq = float(ra.filled_qty or 0) if ra.success else 0.0
        if 0 < aq and aq * a_ref < 11:                         # below HL's $10 minimum: can't be hedged
            abk = await c.get_orderbook("aster", name)
            await c.place_aster_ioc(name, "buy" if short_aster else "sell", aq, abk.ask if short_aster else abk.bid,
                                    reduce_only=True)
            o["status"] = "Aster filled too little"
            self.bot.save()
            self.tg(f"stale gap {eid}: Aster filled only ${aq * a_ref:.0f} of ${size:.0f} (its book moved), too small "
                    f"to hedge on HL, taken back off. Nothing open; it may be offered again in 10 min.")
            return
        if aq <= 0:
            o["status"] = "Aster didn't fill"
            self.bot.save()
            self.tg(f"stale gap {eid}: Aster {a_side} didn't fill ({ra.error or 'no fill'}), nothing open")
            return
        await c.set_hl_leverage(name, LEV, cross=not self.bot.only_isolated.get(name, True))
        hq, hcost = 0.0, 0.0
        for _ in range(3):
            want = float(c.format_hl_qty(name, aq - hq))
            if want <= 0:
                break
            hbk = await c.get_orderbook("hl", name)
            r = await c.place_hl_ioc(name, h_side, want, hbk.ask if h_side == "buy" else hbk.bid, buffer_bps=IOC_BPS)
            if r.success and r.filled_qty > 0:
                hq += r.filled_qty
                hcost += r.filled_qty * r.fill_price
        if hq < aq * 0.98:                                     # unmatched: take the Aster excess back off
            extra = float(c.format_aster_qty(name, aq - hq))
            if extra > 0:
                abk = await c.get_orderbook("aster", name)
                await c.place_aster_ioc(name, "buy" if short_aster else "sell", extra,
                                        abk.ask if short_aster else abk.bid, reduce_only=True)
                aq -= extra
        if hq <= 0:
            o["status"] = "HL didn't fill (Aster leg unwound)"
            self.bot.save()
            self.tg(f"⚠️ stale gap {eid}: HL leg didn't fill, Aster leg taken back off. Check Aster by hand.")
            return
        sgn = -1.0 if short_aster else 1.0
        self.st["open"][eid] = {"name": name, "dir": o["dir"], "opened": time.time(), "close_at": o["close_at"],
                                "aster_qty": sgn * aq, "aster_px": ra.fill_price,
                                "hl_qty": -sgn * hq, "hl_px": hcost / hq}
        o["status"] = "open"
        self.bot.save()
        t = self.st["open"][eid]
        self.tg(f"⏱ stale gap {name} OPEN: {'short' if short_aster else 'long'} {aq:g} on Aster @ {t['aster_px']:.6g}, "
                f"{'long' if short_aster else 'short'} {hq:g} on HL @ {t['hl_px']:.6g} "
                f"(gap {t['aster_px'] / t['hl_px'] - 1:+.2%}). Closes {fmt(t['close_at'])}.")
        tg_buttons(f"{name}: close it early?", [[("Close now", f"sg:close:{eid}")]])

    async def hl_held(self, name: str) -> float | None:
        """HL's signed position in `name` (all of it, not netted), or None if HL didn't answer."""
        addr = (getattr(self.bot.client, "api_keys", None) or {}).get("hl_account_address")
        try:
            d = await self.bot.info({"type": "clearinghouseState", "user": addr, "dex": "xyz"})
            return sum(float(ap["position"]["szi"]) for ap in d["assetPositions"]
                       if ap["position"]["coin"].split(":")[-1] == name)
        except Exception as e:
            log.warning(f"{name} hl position: {e}")
            return None

    async def close(self, eid: str, why: str):
        t, c = self.st["open"][eid], self.bot.client
        name = t["name"]
        await self.bot.divcap.books(name)                     # loads both venues' specs (e.g. after a restart)
        a_left, h_left = abs(t["aster_qty"]), abs(t["hl_qty"])
        a_side = "buy" if t["aster_qty"] < 0 else "sell"      # what closes each leg
        h_side = "buy" if t["hl_qty"] < 0 else "sell"
        # owner, 15 Dec: never close more on HL than HL actually holds on our side (14 Dec the HL longs had been
        # closed by hand at 14:47 and the 15:30 close sold again, leaving naked shorts); the orders are
        # reduce-only too, so a stale reading still can't open a position
        held = await self.hl_held(name)
        gone = False
        if held is not None:
            mine = held if t["hl_qty"] > 0 else -held
            if mine < h_left - 1e-9:
                gone = True
                h_left = max(0.0, mine)
                t["hl_qty"] = (1 if t["hl_qty"] > 0 else -1) * h_left
        a_px = h_px = a_done = h_done = 0.0
        for _ in range(3):
            if h_left - h_done > 0:
                b = await c.get_orderbook("hl", name)
                want = float(c.format_hl_qty(name, h_left - h_done))
                if want > 0:
                    r = await c.place_hl_ioc(name, h_side, want, b.ask if h_side == "buy" else b.bid, buffer_bps=IOC_BPS,
                                             reduce_only=True)
                    if r.success and r.filled_qty > 0:
                        h_px = (h_px * h_done + r.fill_price * r.filled_qty) / (h_done + r.filled_qty)
                        h_done += r.filled_qty
            if a_left - a_done > 0:
                b = await c.get_orderbook("aster", name)
                want = float(c.format_aster_qty(name, a_left - a_done))
                if want > 0:
                    r = await c.place_aster_ioc(name, a_side, want, b.ask if a_side == "buy" else b.bid,
                                                reduce_only=True)
                    if r.success and r.filled_qty > 0:
                        a_px = (a_px * a_done + r.fill_price * r.filled_qty) / (a_done + r.filled_qty)
                        a_done += r.filled_qty
        if a_done < a_left * 0.98 or h_done < h_left * 0.98:
            sa, sh = (1 if t["aster_qty"] > 0 else -1), (1 if t["hl_qty"] > 0 else -1)
            t["aster_qty"], t["hl_qty"] = sa * (a_left - a_done), sh * (h_left - h_done)
            t["closing"] = why                                # keep trying every pass
            self.bot.save()
            self.tg(f"⚠️ stale gap {name}: close incomplete (Aster {a_done:g}/{a_left:g}, HL {h_done:g}/{h_left:g}), "
                    f"retrying every pass")
            return
        sa, sh = (1 if t["aster_qty"] > 0 else -1), (1 if t["hl_qty"] > 0 else -1)
        start_ms, end_ms = int(t["opened"] * 1000) - 60_000, int(time.time() * 1000) + 60_000
        inc = await self.bot.divcap.aster_income(name, start_ms, end_ms)
        hl_fund = await self.bot.divcap.hl_funding(name, start_ms, end_ms)
        a_price = sa * a_done * (a_px - t["aster_px"])
        h_price = sh * h_done * (h_px - t["hl_px"])
        h_fees = -(h_done * (t["hl_px"] + h_px)) * 0.00009
        a_fund, a_fees = inc.pop("FUNDING_FEE", 0.0), inc.pop("COMMISSION", 0.0)
        other = sum(inc.values())
        net = a_price + h_price + a_fund + a_fees + other + hl_fund + h_fees
        notional = a_left * t["aster_px"]
        self.st["done"].append(dict(t, closed=time.time(), why=why, aster_exit=a_px, hl_exit=h_px, aster_price=a_price,
                                    hl_price=h_price, aster_funding=a_fund, aster_fees=a_fees, aster_other=inc,
                                    hl_funding=hl_fund, hl_fees=h_fees, net=net))
        del self.st["open"][eid]
        if eid in self.st["offers"]:
            self.st["offers"][eid]["status"] = "closed"
        self.bot.save()
        self.tg(f"🏁 stale gap {name} closed ({why}): ${net:+.2f} on ${notional:.0f} a side\n"
                f"Aster: price {a_price:+.2f}, funding {a_fund:+.2f}, fees {a_fees:+.2f}"
                + (f", other {other:+.2f} {inc}" if inc else "")
                + f"\nHL: price {h_price:+.2f}, funding {hl_fund:+.2f}, fees ~{h_fees:+.2f}"
                + ("\n⚠️ HL held less than this trade's leg at the close (closed outside the bot?): only what was "
                   "there was closed, and the rest of the HL leg's P&L isn't in this report" if gone else ""))
