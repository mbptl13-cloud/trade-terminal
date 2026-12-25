"""Builds data/history.json: the daily numbers that the Trade Terminal page needs.

Runs on GitHub every evening. It uses no login and no secrets.
Prices: Yahoo Finance (daily, split-adjusted). Stock list: NSE Nifty Total Market.
"""
import csv, datetime as dt, io, json, os, sys, time
from collections import Counter

import pandas as pd
import requests
import yfinance as yf

OUT = os.environ.get("OUT", "data/history.json")
WEB = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/140 Safari/537.36",
       "Accept": "text/csv,*/*"}
LISTS = [
    ("Nifty Total Market", "https://nsearchives.nseindia.com/content/indices/ind_niftytotalmarket_list.csv"),
    ("Nifty Total Market", "https://www.niftyindices.com/IndexConstituent/ind_niftytotalmarket_list.csv"),
    ("Nifty 500", "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv"),
    ("Nifty 500", "https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv"),
]
TOKENS = "https://api.kite.trade/instruments/NSE"
EMAS = (20, 50, 100, 200)
SPANS = (21, 63, 126)          # about 1, 3 and 6 months of trading days
CANDLES = 40                   # daily candles kept for each stock
INDEX_FILE = "https://nsearchives.nseindia.com/content/indices/ind_close_all_%s.csv"
INDICES = ["Nifty 50", "Nifty 500", "Nifty Bank", "Nifty Next 50", "Nifty Midcap 150", "Nifty Smallcap 250"]
YAHOO_INDEX = {"Nifty 50": "^NSEI", "Nifty 500": "^CRSLDX", "Nifty Bank": "^NSEBANK", "Sensex": "^BSESN"}


def get(url):
    for attempt in range(3):
        try:
            r = requests.get(url, headers=WEB, timeout=40)
            if r.ok:
                return r.content.decode("utf-8-sig", "replace")
            print("  HTTP", r.status_code, url)
        except requests.RequestException as e:
            print("  ", type(e).__name__, url)
        time.sleep(3 * (attempt + 1))
    return ""


def stock_list():
    for name, url in LISTS:
        rows = [r for r in csv.DictReader(io.StringIO(get(url))) if r.get("Symbol")]
        rows = [r for r in rows if not r["Symbol"].upper().startswith("DUMMY")]
        if len(rows) > 300:
            print("Stock list:", name, len(rows))
            return name, rows
    sys.exit("FAILED: could not get the NSE stock list")


def token_map():
    out = {}
    for r in csv.DictReader(io.StringIO(get(TOKENS))):
        if r.get("instrument_type") == "EQ":
            out[r["tradingsymbol"]] = r["exchange_token"]
    if len(out) < 1000:
        sys.exit("FAILED: could not get the stock token list")
    return out


def download(symbols):
    """Returns {symbol: daily DataFrame}. Missing symbols are tried again once in small groups."""
    got = {}
    for size, wait in ((60, 2), (15, 6)):
        left = [s for s in symbols if s not in got]
        for i in range(0, len(left), size):
            part = left[i:i + size]
            try:
                df = yf.download([s + ".NS" for s in part], period="3y", interval="1d", group_by="ticker",
                                 auto_adjust=False, actions=False, progress=False, threads=4)
            except Exception as e:
                print("  download problem:", type(e).__name__)
                df = pd.DataFrame()
            for s in part:
                try:
                    d = df[s + ".NS"][["Open", "High", "Low", "Close", "Volume"]].dropna()
                except KeyError:
                    continue
                d = d[(d["Volume"] > 0) & (d["Close"] > 0)]
                if len(d) >= 30:
                    got[s] = d
            time.sleep(wait)
        print("Downloaded", len(got), "of", len(symbols))
    return got


def drop_unfinished_day(d, now):
    """Today's candle is used only after the market has closed."""
    days = [x.date() for x in d.index]
    if days and days[-1] == now.date() and now.time() < dt.time(16, 0):
        return d.iloc[:-1]
    return d


def state(d):
    """Everything needed to work out the next day's EMAs, average volume and 52-week high."""
    c = d["Close"]
    ema = [round(float(c.ewm(span=n, adjust=False).mean().iloc[-1]), 4) if len(c) >= n else None for n in EMAS]
    return [round(float(c.iloc[-1]), 2), *ema, int(d["Volume"].iloc[-19:].sum()),
            round(float(d["High"].iloc[-251:].max()), 2)]


def change(series, span):
    """Change in % over the last `span` trading days, or None for a newer stock."""
    return round(float(series.iloc[-1] / series.iloc[-1 - span] - 1) * 100, 2) if len(series) > span else None


def index_day(day):
    """All NSE index closing values of one day: {name in small letters: (close, change %)}."""
    out = {}
    for r in csv.DictReader(io.StringIO(get(INDEX_FILE % day.strftime("%d%m%Y")))):
        r = {(k or "").strip(): (v or "").strip() for k, v in r.items() if not isinstance(v, list)}
        try:
            out[r["Index Name"].lower()] = (float(r["Closing Index Value"].replace(",", "")), float(r["Change(%)"].replace(",", "") or 0))
        except (KeyError, ValueError):
            continue
    return out


def indices(days):
    """[[name, close, day change %, [1, 3, 6 month change %]]]. NSE's own files first, Yahoo if they fail."""
    now = index_day(days[-1])
    old = []
    for span in SPANS:
        got = {}
        for back in range(3):              # a rare special session may have no file: use the day before
            got = index_day(days[-1 - span - back])
            if got:
                break
        old.append(got)
    out = []
    for name in INDICES:
        k = name.lower()
        if k in now and all(k in o for o in old):
            out.append([name, now[k][0], now[k][1], [round((now[k][0] / o[k][0] - 1) * 100, 2) for o in old]])
    have = {x[0] for x in out}
    for name, symbol in YAHOO_INDEX.items():
        if name in have:
            continue
        try:
            c = yf.Ticker(symbol).history(period="1y", auto_adjust=False)["Close"].dropna()
            c = c[[x.date() <= days[-1] for x in c.index]]
            if c.index[-1].date() == days[-1]:
                out.append([name, round(float(c.iloc[-1]), 2), change(c, 1), [change(c, n) for n in SPANS]])
        except Exception as e:
            print("  no index data:", name, type(e).__name__)
    print("Indices:", [x[0] for x in out])
    return out


def strength(names, data):
    """{symbol: [score 1-99, 1, 3, 6 month change %]}. Score = rank of the average rank in the 3 periods."""
    t = pd.DataFrame({s: [change(data[s]["Close"], n) for n in SPANS] for s in names}, index=SPANS, dtype=float).T
    avg = t.rank(pct=True).mean(axis=1, skipna=False)
    score = (avg.rank(pct=True) * 99).clip(1, 99).round()
    return {s: [None if v != v else (int(v) if i == 0 else round(float(v), 2)) for i, v in enumerate([score[s], *t.loc[s]])]
            for s in names}


def pack_candles(d, days):
    """Last candles in paise as [close, open-close, upper wick, lower wick]; 0 where the stock did not trade."""
    d = d.copy()
    d.index = [x.date() for x in d.index]
    out = []
    for day in days:
        if day not in d.index:
            out.append(0)
            continue
        o, h, l, c = (int(round(float(v) * 100)) for v in d.loc[day, ["Open", "High", "Low", "Close"]])
        out += [c, o - c, max(h, o, c) - max(o, c), min(o, c) - min(l, o, c)]
    return out


def sectors(rows, data):
    """Where each sector stands against the average of all stocks, now and 5, 10, 15, 20, 25 days ago.

    strength = how far the sector's relative price is above or below its own 50-day average, in %
    momentum = change in strength over the last 10 trading days
    """
    close = pd.DataFrame({x[0]: data[x[0]]["Close"] for x in rows}).sort_index()
    close = close[close.notna().sum(axis=1) > len(rows) * 0.5].iloc[-160:]
    move = close.pct_change(fill_method=None).clip(-0.25, 0.25)
    market = (1 + move.mean(axis=1).fillna(0)).cumprod()
    groups = {}
    for x in rows:
        groups.setdefault(x[2], []).append(x[0])
    out = []
    for name, members in groups.items():
        if len(members) < 5:
            continue
        rel = ((1 + move[members].mean(axis=1).fillna(0)).cumprod() / market).ewm(span=5, adjust=False).mean()
        strength = (rel / rel.rolling(50).mean() - 1) * 100
        momentum = strength - strength.shift(10)
        pts = [[round(float(strength.iloc[-1 - k]), 2), round(float(momentum.iloc[-1 - k]), 2)] for k in range(0, 30, 5)]
        if all(v == v for p in pts for v in p):
            out.append([name, len(members), pts])
    return sorted(out, key=lambda x: -x[2][0][0])


def main():
    now = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30)))
    universe, stocks = stock_list()
    tokens = token_map()
    data = download([r["Symbol"] for r in stocks])
    data = {s: drop_unfinished_day(d, now) for s, d in data.items()}
    data = {s: d for s, d in data.items() if len(d) >= 21}
    if len(data) < len(stocks) * 0.6:
        sys.exit(f"FAILED: Yahoo gave prices for only {len(data)} of {len(stocks)} stocks")
    day = Counter(d.index[-1].date() for d in data.values()).most_common(1)[0][0]

    rows, skipped = [], []
    for r in stocks:
        s = r["Symbol"]
        d, token = data.get(s), tokens.get(s) or tokens.get(s + "-BE")
        if d is None or not token or d.index[-1].date() != day:
            skipped.append(s)
            continue
        b = d.iloc[-1]
        bar = [round(float(b[k]), 2) for k in ("Open", "High", "Low", "Close")] + [int(b["Volume"])]
        rows.append([s, r["Company Name"], r["Industry"], int(token), bar, state(d.iloc[:-1]), state(d)])
    rows.sort(key=lambda x: -x[4][3] * x[4][4])
    names = [x[0] for x in rows]
    seen = Counter(x.date() for s in names for x in data[s].index[-200:])
    days = sorted(d for d, n in seen.items() if n > len(names) * 0.5)
    rank = strength(names, data)
    for x in rows:
        x += [rank[x[0]], pack_candles(data[x[0]], days[-CANDLES:])]
    groups = {}
    for x in rows:
        groups.setdefault(x[2], []).append(x[7][1:])
    group_change = {g: [round(sum(v) / len(v), 2) if (v := [m[i] for m in ms if m[i] is not None]) else None for i in range(3)]
                    for g, ms in groups.items()}
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    with open(OUT, "w") as f:
        json.dump({"date": day.isoformat(), "universe": universe, "total": len(stocks),
                   "days": [d.isoformat() for d in days[-CANDLES:]], "indices": indices(days),
                   "groups": group_change, "sectors": sectors(rows, data), "rows": rows},
                  f, separators=(",", ":"))
    print("Skipped", len(skipped), skipped[:40])
    print(f"HISTORY SUCCESS: {len(rows)} of {len(stocks)} stocks, last day {day}, {os.path.getsize(OUT) // 1024} KB")


if __name__ == "__main__":
    main()
