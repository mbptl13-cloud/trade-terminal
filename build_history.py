"""Builds data/history.json: the daily numbers that the Trade Terminal page needs (Version 8).

Runs on GitHub every evening. It uses no login and no secrets.
Prices: Yahoo Finance (daily, split-adjusted). Stock list, index values and IPO list: NSE. MCX contracts: Kite.
"""
import csv, datetime as dt, io, json, os, re, sys, time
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
SPARK = 22                     # closing values kept for small charts, 1 week and 1 month change
EQUITY_LIST = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
ETF_LIST = "https://nsearchives.nseindia.com/content/equities/eq_etfseclist.csv"
IPO_LIST = "https://www.nseindia.in/api/public-past-issues"
MCX_LIST = "https://api.kite.trade/instruments/MCX"
ANGEL_LIST = "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json"

MAJOR = ["Nifty 50", "Nifty Bank", "Nifty Financial Services", "Nifty Midcap Select", "Nifty Next 50", "Nifty 100", "Nifty 200", "Nifty 500",
         "Nifty Midcap 50", "Nifty Midcap 100", "Nifty Midcap 150", "Nifty Smallcap 50", "Nifty Smallcap 100", "Nifty Smallcap 250",
         "Nifty Microcap 250", "Nifty Total Market", "India VIX"]
SECTOR = ["Nifty Auto", "Nifty Private Bank", "Nifty PSU Bank", "Nifty IT", "Nifty FMCG", "Nifty Pharma", "Nifty Healthcare Index", "Nifty Metal",
          "Nifty Realty", "Nifty Energy", "Nifty Oil & Gas", "Nifty Infrastructure", "Nifty Media", "Nifty Consumer Durables", "Nifty India Consumption",
          "Nifty Commodities", "Nifty Services Sector", "Nifty Chemicals", "Nifty Power", "Nifty Capital Goods", "Nifty Cement", "Nifty India Defence",
          "Nifty PSE", "Nifty CPSE", "Nifty Telecommunications", "Nifty Insurance", "Nifty Capital Markets", "Nifty Construction", "Nifty Hospitals"]
NOT_WANTED = re.compile(r"g-sec|bond|rate index|inverse|leverage|futures|arbitrage|usd|dividend points|clean price|\btr\b", re.I)
# Angel One live feed codes of NSE indices (used when Angel's own list can't be read from GitHub)
INDEX_CODE = {"nifty 50": 0, "nifty 500": 4, "nifty it": 8, "nifty bank": 9, "nifty midcap 100": 11, "nifty 100": 12, "nifty next 50": 13,
              "nifty midcap 50": 14, "india vix": 17, "nifty realty": 18, "nifty infrastructure": 19, "nifty energy": 20, "nifty fmcg": 21,
              "nifty mnc": 22, "nifty pharma": 23, "nifty pse": 24, "nifty psu bank": 25, "nifty services sector": 26, "nifty auto": 29,
              "nifty metal": 30, "nifty media": 31, "nifty smallcap 100": 32, "nifty 200": 33, "nifty dividend opportunities 50": 34,
              "nifty commodities": 35, "nifty india consumption": 36, "nifty financial services": 37, "nifty cpse": 41, "nifty50 value 20": 45,
              "nifty private bank": 47, "nifty100 quality 30": 48, "nifty50 equal weight": 56, "nifty100 equal weight": 57,
              "nifty100 low volatility 30": 58, "nifty alpha 50": 59, "nifty midcap 150": 60, "nifty smallcap 50": 61, "nifty smallcap 250": 62,
              "nifty midsmallcap 400": 63, "nifty200 quality 30": 64, "nifty midcap select": 74}
WORLD = [("S&P 500", "US", "^GSPC"), ("Dow Jones", "US", "^DJI"), ("Nasdaq", "US", "^IXIC"), ("Nasdaq 100", "US", "^NDX"), ("Russell 2000", "US", "^RUT"),
         ("US VIX", "US", "^VIX"), ("FTSE 100", "Europe", "^FTSE"), ("DAX", "Europe", "^GDAXI"), ("CAC 40", "Europe", "^FCHI"),
         ("Euro Stoxx 50", "Europe", "^STOXX50E"), ("Nikkei 225", "Asia", "^N225"), ("Hang Seng", "Asia", "^HSI"), ("Shanghai", "Asia", "000001.SS"),
         ("Kospi", "Asia", "^KS11"), ("Taiwan", "Asia", "^TWII"), ("ASX 200", "Asia", "^AXJO"), ("Straits Times", "Asia", "^STI"),
         ("Brent crude", "Commodity and currency", "BZ=F"), ("WTI crude", "Commodity and currency", "CL=F"), ("Gold (US)", "Commodity and currency", "GC=F"),
         ("Silver (US)", "Commodity and currency", "SI=F"), ("Dollar index", "Commodity and currency", "DX-Y.NYB"),
         ("USD/INR", "Commodity and currency", "INR=X"), ("US 10Y yield", "Commodity and currency", "^TNX"), ("Bitcoin", "Commodity and currency", "BTC-USD")]
IPO_BACKUP = (   # NSE mainboard IPOs up to 24 December 2026: symbol, issue price, listing day. Used only if NSE can't be reached.
    "CARLINDIA 425 241226 HOTELPOLO 268 241226 APPLCONTNR 819 241226 UJINPHARMA 153 241226 SVATANTRA 110 231226 SILLVERTON 72 231226 ATOMBERG 127 181226 "
    "PRISMOYO 13 181226 FIBE 179 171226 LALBABA 422 171226 VERITASFIN 351 161226 INCRDFIN 130 161226 MEHTAHITEC 240 151226 MILEGEARS 222 151226 GUJVICTORY "
    "152 141226 TMCINDIA 642 111226 TRAVELPLUS 175 111226 INTEGRIS 473 111226 ENCUBE 657 101226 MONOMARK 65 091226 SWARA 111 091226 MATANGI 172 081226 "
    "FOODLINK 191 031226 MAHACOAL 136 271126 CRYSTALCP 272 261126 BCSSL 82 051126 MKJEWELS 162 041126 BLSPOLY 150 031126 SFCTECH 330 031126 EDELALTS 1665 "
    "021126 PARASHLTH 693 281026 JPL 1119 281026 TONBO 700 231026 ZETWERK 151 231026 SMT 344 231026 BONFIG 586 231026 FUSIONCX 289 221026 HDFIRE 271 211026 "
    "NITYAS 75 081026 VNL 220 081026 SRIT 130 061026 SHAHINVEST 167 061026 GERMAN 139 051026 ACEVECTOR 32 051026 RUNWALENTR 305 051026 ORIENTCABL 272 "
    "051026 AONESTEELS 405 011026 MONEYVIEW 34 011026 SWASTIKAIN 185 300926 ELEVATE 362 300926 ARMEE 375 300926 ADROITIND 134 300926 VARMORA 148 290926 "
    "SONA 99 240926 HEROMOTORS 84 230926 JSIPL 93 230926 SSRETAIL 424 230926 MANIKA 43 210926 VEEGALAND 140 180926 MPIMANIPAL 339 170926 KARAMTARA 254 "
    "170926 LCCPROJECT 146 170926 STEAMHOUSE 81 170926 ARCIL 139 170926 RENTOMOJO 404 170926 KANOHAR 632 160926 PRASOLCHEM 676 160926 GLASSWALL 182 160926 "
    "PRANAV 124 150926 DEEPA 177 080926 PERNIASPOP 575 070926 PRIORITY 200 040926 ESDS 429 040926 LUMINO 82 030926 ANNU 99 020926 SKYWAYS 138 010926 HTEL "
    "53 010926 SYMBIOTEC 988 010926 AUGMONT 788 310826 TEMPSENS 300 280826 GAJA 160 260826 SUNSHINE 360 250826 SHANKESH 93 250826 LALITHAA 201 240826 "
    "HORIZONIND 60 240826 SHIPROCKET 97 190826 BLEL 285 190826 MILKYMIST 140 180826 DHOOTTRANS 871 170826 MOLBIO 807 170826 TECHNOCRAF 212 140826 LEAPIND "
    "159 140826 ARDEE 53 120826 MVELECTRO 425 060826 JNPR 225 060826 MANIPALHOS 590 050826 XTRANET 127 300726 LCL 425 300726 INDOMIM 485 300726 CMLL 424 "
    "240726 ALPINETEX 105 210726 SBIFUNDS 574 210726 LASERPOWER 214 160726 KUSUMGAR 419 150726 KNACK 170 080726 AASTHA 136 060726 CSM 113 020726 RAMBHAJO "
    "138 010726 CORDELIA 808 010726 TURTLEMINT 152 290626 HEXAGON 45 120626 CMRGREEN 192 100626 KISSHT 171 080526 OMPOWER 175 170426 SAIPARENT 392 020426 "
    "POWERICA 395 020426 AEROPLANE 212 020426 CMPDI 172 300326 GSPCROP 320 240326 INNOVISION 519 230326 RSL 122 190326 SEDEMAC 1352 110326 OMNI 227 050326 "
    "PNGSREVA 386 040326 CLEANMAX 1053 020326 SRTL 104 020326 GAUDIUMIVF 79 270226 FRACTAL 900 160226 AYE 129 160226 SHADOWFAX 124 280126 AMAGI 361 210126 "
    "BHARATCOAL 23 190126 GKSL 114 301225 "
)
MCX_NAMES = {"GOLD": "Gold", "GOLDM": "Gold Mini", "GOLDTEN": "Gold Ten", "GOLDGUINEA": "Gold Guinea", "GOLDPETAL": "Gold Petal", "SILVER": "Silver",
             "SILVERM": "Silver Mini", "SILVERMIC": "Silver Micro", "SILVER100": "Silver 100", "CRUDEOIL": "Crude Oil", "CRUDEOILM": "Crude Oil Mini",
             "NATURALGAS": "Natural Gas", "NATGASMINI": "Natural Gas Mini", "NATGASLITE": "Natural Gas Lite", "COPPER": "Copper", "ZINC": "Zinc",
             "ZINCMINI": "Zinc Mini", "ALUMINIUM": "Aluminium", "ALUMINI": "Aluminium Mini", "LEAD": "Lead", "LEADMINI": "Lead Mini", "NICKEL": "Nickel",
             "MENTHAOIL": "Mentha Oil", "COTTON": "Cotton", "COTTONOIL": "Cottonseed Oil", "KAPAS": "Kapas", "CARDAMOM": "Cardamom",
             "STEELREBAR": "Steel Rebar", "SUNOIL": "Sunflower Oil", "ELECDMBL": "Electricity", "MCXBULLDEX": "MCX Bulldex", "MCXMETLDEX": "MCX Metldex"}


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
            NAMES[r["Index Name"].lower()] = r["Index Name"]
            out[r["Index Name"].lower()] = (float(r["Closing Index Value"].replace(",", "")), float(r["Change(%)"].replace(",", "") or 0))
        except (KeyError, ValueError):
            continue
    return out


def index_codes():
    """{index name in small letters: Angel One feed code}. Angel's own list if it can be read, else the built-in list."""
    out = {k: 99926000 + v for k, v in INDEX_CODE.items()}
    try:
        full = {"infra": "infrastructure", "serv": "services", "fin": "financial", "service": "services", "pvt": "private", "consumption": "consumption",
                "smlcap": "smallcap", "ind": "india", "eql": "equal", "wgt": "weight", "mid": "midcap", "midsml": "midsmallcap"}
        r = requests.get(ANGEL_LIST, headers=WEB, timeout=25)
        for x in r.json():
            if x.get("instrumenttype") == "AMXIDX" and x.get("exch_seg") == "NSE":
                name = " ".join(full.get(w, w) for w in x["symbol"].lower().split())
                out.setdefault(name, int(x["token"]))
        print("Index codes: Angel One list read")
    except Exception as e:
        print("Index codes: built-in list used,", type(e).__name__)
    return out


def index_history(days):
    """{day: {name: (close, change %)}} for the last SPARK trading days."""
    out = {}
    for d in days[-SPARK:]:
        out[d] = index_day(d)
        time.sleep(0.15)
    return out


def index_table(days, files, codes):
    """[[name, group, feed code or 0, closes (oldest first), day change %]] for every NSE share index."""
    last = files.get(days[-1]) or {}
    nice = {n.lower(): (n, g) for g, names in (("sector", SECTOR), ("major", MAJOR)) for n in names}
    out = []
    for k, (close, chg) in last.items():
        if NOT_WANTED.search(k):
            continue
        closes = [files[d][k][0] for d in days[-SPARK:] if k in files.get(d, {})]
        name, group = nice.get(k, (NAMES.get(k, k.title()), "theme"))
        out.append([name, group, codes.get(k, 0), closes, chg])
    order = {n: i for i, n in enumerate(MAJOR + SECTOR)}
    return sorted(out, key=lambda x: (order.get(x[0], 999), x[0]))


def world_table():
    """[[name, group, date, closes (oldest first)]] from Yahoo. The last value can be from a market that is still open."""
    df = yf.download([w[2] for w in WORLD], period="3mo", interval="1d", group_by="ticker", auto_adjust=False, actions=False, progress=False, threads=4)
    out = []
    for name, group, sym in WORLD:
        try:
            c = df[sym]["Close"].dropna()
            out.append([name, group, c.index[-1].date().isoformat(), [round(float(v), 2 if v < 1e5 else 0) for v in c.iloc[-SPARK:]]])
        except (KeyError, IndexError):
            print("  no data:", name)
    return out


def mcx_table(today):
    """[[code, name, [[token, expiry, lot], up to 3 nearest]]] of all MCX futures."""
    groups = {}
    for r in csv.DictReader(io.StringIO(get(MCX_LIST))):
        if r.get("instrument_type") == "FUT" and r["expiry"] >= today:
            groups.setdefault(r["name"], []).append([int(r["exchange_token"]), r["expiry"], int(float(r["lot_size"] or 1))])
    order = {n: i for i, n in enumerate(MCX_NAMES)}
    return [[n, MCX_NAMES.get(n, n.title()), sorted(v, key=lambda x: x[1])[:3]] for n, v in sorted(groups.items(), key=lambda x: (order.get(x[0], 99), x[0]))]


def plain(name):
    return re.sub(r"[^a-z0-9]", "", re.sub(r"\b(limited|ltd|the|india|private|pvt)\b|\(.*?\)", "", name.lower()))


def ipo_table(day, tokens, names, data):
    """[[symbol, company, token, issue price, listing date, 1 if SME, first open, first close, highest, closes]], newest first."""
    text = get(IPO_LIST).strip()
    raw, start, seen, found = json.loads(text) if text.startswith("[") else [], day - dt.timedelta(days=366), set(), []
    by_name = {plain(n): s for s, n in names.items()}
    for x in raw:
        kind = str(x.get("securityType") or "").upper()
        price = re.search(r"\d+(\.\d+)?", str(x.get("issuePrice") or "").replace(",", ""))
        try:
            listed = dt.datetime.strptime(str(x.get("listingDate")).title(), "%d-%b-%Y").date()
        except ValueError:
            continue
        sym, name = str(x.get("symbol") or "").strip(), str(x.get("company") or x.get("companyName") or "").strip()
        if kind not in ("EQUITY", "EQ", "SME") or not price or not start <= listed <= dt.date.today() or sym in seen:
            continue
        seen.add(sym)
        if not any(sym + z in tokens for z in ("", "-BE", "-BZ", "-SM", "-ST")):
            sym = by_name.get(plain(name), sym)          # the company changed its symbol after listing
        found.append([sym, name, float(price[0]), listed, 1 if kind == "SME" else 0])
    if len(found) < 20:
        if len(OLD.get("ipo", [])) >= 20:
            raise RuntimeError("NSE IPO list can't be read")          # keeps the last good copy
        print("  NSE IPO list can't be read, built-in list used")
        w = IPO_BACKUP.split()
        found = [[a, names.get(a, a), float(b), dt.datetime.strptime(c, "%d%m%y").date(), 0] for a, b, c in zip(w[::3], w[1::3], w[2::3])]
        found = [x for x in found if x[3] >= start]
    ask = {}
    for sym, *_, sme in found:
        if sym not in data:
            series = next((z for z in ("-SM", "-ST") if sym + z in tokens), "") if sme else ""
            ask[sym] = sym + series + ".NS"
    got = {}
    for i in range(0, len(ask), 60):
        part = dict(list(ask.items())[i:i + 60])
        df = yf.download(list(part.values()), period="1y", interval="1d", group_by="ticker", auto_adjust=False, actions=True, progress=False, threads=4)
        for sym, y in part.items():
            try:
                got[sym] = df[y].dropna(subset=["Close"])
            except KeyError:
                pass
        time.sleep(2)
    out = []
    for sym, name, issue, listed, sme in found:
        d = got.get(sym, data.get(sym))
        token = next((tokens[sym + z] for z in ("", "-BE", "-BZ", "-SM", "-ST") if sym + z in tokens), 0)
        row = [sym, name, int(token), issue, listed.isoformat(), sme, None, None, None, []]
        if d is not None and len(d):
            d = d[[listed <= x.date() <= day for x in d.index]]
        if d is not None and len(d):
            if "Stock Splits" in d and d["Stock Splits"].replace(0, 1).prod() not in (0, 1):
                row[3] = round(issue / float(d["Stock Splits"].replace(0, 1).prod()), 2)
            row[6:] = [round(float(d["Open"].iloc[0]), 2), round(float(d["Close"].iloc[0]), 2), round(float(d["High"].max()), 2),
                       [round(float(v), 2) for v in d["Close"].iloc[-SPARK:]]]
        if row[2] or row[9]:
            out.append(row)
    print("IPOs:", len(out), "with prices:", sum(1 for x in out if x[9]))
    return sorted(out, key=lambda x: x[4], reverse=True)


def share_names():
    """{symbol: company} of every NSE share and ETF."""
    out = {}
    for r in csv.DictReader(io.StringIO(get(EQUITY_LIST))):
        r = {k.strip(): (v or "").strip() for k, v in r.items() if k}
        if r.get("SYMBOL"):
            out[r["SYMBOL"]] = r.get("NAME OF COMPANY", "")
    for r in csv.DictReader(io.StringIO(get(ETF_LIST))):
        r = {(k or "").strip().lower(): (v or "").strip() for k, v in r.items() if not isinstance(v, list)}
        if r.get("symbol"):
            out.setdefault(r["symbol"], r.get("securityname") or r.get("security name") or r.get("underlying") or "ETF")
    return out


def attempt(label, work, old):
    """An extra table must never stop the screeners: if it fails, the last good copy is kept."""
    try:
        v = work()
        if v:
            print(label + ":", len(v))
            return v
        print(label + ": empty, last good copy kept")
    except Exception as e:
        print(label + ": problem,", type(e).__name__, str(e)[:120])
    return old or []


NAMES = {}
OLD = {}


def indices(days, files):
    """[[name, close, day change %, [1, 3, 6 month change %]]]. NSE's own files first, Yahoo if they fail."""
    now = files.get(days[-1]) or index_day(days[-1])
    old = []
    for span in SPANS:
        got = {}
        for back in range(3):              # a rare special session may have no file: use the day before
            day = days[-1 - span - back]
            got = files.get(day) or index_day(day)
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
    try:
        with open(OUT) as f:
            old = json.load(f)
    except (OSError, ValueError):
        old = {}
    OLD.update(old)
    files = attempt("Index files", lambda: {d: v for d, v in index_history(days).items() if v}, {}) or {}
    names_all = attempt("NSE shares", share_names, {}) or {}
    table = attempt("NSE indices", lambda: index_table(days, files, index_codes()), old.get("idx"))
    main_indices = indices(days, files)
    sensex = next((x for x in main_indices if x[0] == "Sensex"), None)
    if sensex and not any(x[0] == "Sensex" for x in table):
        c = attempt("Sensex", lambda: [round(float(v), 2) for v in yf.Ticker("^BSESN").history(period="3mo", auto_adjust=False)["Close"].dropna().iloc[-SPARK:]], [])
        table.insert(1, ["Sensex", "major", 99919000, c or [sensex[1]], sensex[2]])
    have = {x[0] for x in rows}
    more = [[s, int(tokens.get(s) or tokens.get(s + "-BE") or tokens.get(s + "-BZ")), n] for s, n in sorted(names_all.items())
            if s not in have and (s in tokens or s + "-BE" in tokens or s + "-BZ" in tokens)]
    out = {"v": 8, "date": day.isoformat(), "made": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"), "universe": universe, "total": len(stocks),
           "days": [d.isoformat() for d in days[-CANDLES:]], "indices": main_indices, "groups": group_change, "sectors": sectors(rows, data),
           "idx": table, "world": attempt("Global markets", world_table, old.get("world")),
           "mcx": attempt("MCX", lambda: mcx_table(now.date().isoformat()), old.get("mcx")),
           "ipo": attempt("IPO list", lambda: ipo_table(day, tokens, names_all, data), old.get("ipo")),
           "more": more or old.get("more", []), "rows": rows}
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(out, f, separators=(",", ":"))
    print("Skipped", len(skipped), skipped[:40])
    print(f"HISTORY SUCCESS: {len(rows)} of {len(stocks)} stocks, last day {day}, {os.path.getsize(OUT) // 1024} KB")


if __name__ == "__main__":
    main()
