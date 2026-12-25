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
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    with open(OUT, "w") as f:
        json.dump({"date": day.isoformat(), "universe": universe, "total": len(stocks), "rows": rows},
                  f, separators=(",", ":"))
    print("Skipped", len(skipped), skipped[:40])
    print(f"HISTORY SUCCESS: {len(rows)} of {len(stocks)} stocks, last day {day}, {os.path.getsize(OUT) // 1024} KB")


if __name__ == "__main__":
    main()

