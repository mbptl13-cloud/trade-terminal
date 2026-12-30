"""Builds data/history.json: the daily numbers that the Trade Terminal page needs (Version 19).

Runs on GitHub every evening. It uses no login and no secrets.
Prices: Yahoo Finance (daily, split-adjusted). Stock list, index values, index stock lists and IPO list: NSE. MCX contracts: Kite.
The screeners cover every NSE share. Sector averages use the main stocks (Nifty Total Market).
Two more files, days-1.bin and days-2.bin, hold about two years of daily candles for past scans and charts.
The tradesheet (all trades of the swing rules since January 2026) is Tradesheet.xlsx.
They go to a branch of their own called "history", which keeps only the newest copy, so the repository does not grow.
"""
import base64, bisect, csv, datetime as dt, gzip, io, json, os, re, struct, subprocess, sys, time, zipfile, zlib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import numpy as np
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
CANDLES = 40                   # daily candles kept for each stock in history.json
YEAR, WARM = 250, 20           # trading days in one past-scan file, and extra days before it for the 20-day averages
FNO_LIST = "https://api.kite.trade/instruments/NFO"
FNO_LIST_2 = "https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv"
BENCH = ["Nifty 500", "Nifty 50", "Nifty Bank", "Nifty Next 50", "Nifty Midcap 150", "Nifty Smallcap 250"]
DAY_FILE = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_%s.csv"      # all prices of one day
DAY_FILE_2 = "https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_%s_F_0000.csv.zip"
INDEX_FILE = "https://nsearchives.nseindia.com/content/indices/ind_close_all_%s.csv"
INDICES = ["Nifty 50", "Nifty 500", "Nifty Bank", "Nifty Next 50", "Nifty Midcap 150", "Nifty Smallcap 250"]
YAHOO_INDEX = {"Nifty 50": "^NSEI", "Nifty 500": "^CRSLDX", "Nifty Bank": "^NSEBANK", "Sensex": "^BSESN"}
SPARK = 22                     # closing values kept for small charts, 1 week and 1 month change
EQUITY_LIST = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
ETF_LIST = "https://nsearchives.nseindia.com/content/equities/eq_etfseclist.csv"
IPO_LIST = "https://www.nseindia.in/api/public-past-issues"
MCX_LIST = "https://api.kite.trade/instruments/MCX"
LIST_HOSTS = ("https://nsearchives.nseindia.com/content/indices/", "https://www.niftyindices.com/IndexConstituent/")
TIME_LIMIT = 16 * 60            # seconds for the price downloads, so a slow day still finishes
ANGEL_LIST = "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json"

MAJOR = ["Nifty 50", "Nifty Bank", "Nifty Financial Services", "Nifty Midcap Select", "Nifty Next 50", "Nifty 100", "Nifty 200", "Nifty 500",
         "Nifty Midcap 50", "Nifty Midcap 100", "Nifty Midcap 150", "Nifty Smallcap 50", "Nifty Smallcap 100", "Nifty Smallcap 250",
         "Nifty Microcap 250", "All NSE stocks", "India VIX"]
ROTATION = ["Nifty 50", "Nifty Next 50", "Nifty 100", "Nifty 200", "Nifty 500", "Nifty Midcap 150", "Nifty Smallcap 250", "Nifty Microcap 250"]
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

SECTOR_OF = {   # NSE sector of stocks outside Nifty Total Market (BSE classification, December 2026)
    "Automobile and Auto Components": (
        "ACGL ADROITIND ALICON ASAL ASKAUTOLTD AUTOAXLES AUTOIND BHARATGEAR BHARATSE BIMETAL CARRARO COMPEAU DHOOTTRANS DIVGIITTS ELGIRUBCO ENKEIWHEL FMGOETZE "
        "FRONTSP GNA GOODYEAR HEROMOTORS HINDCOMPOS HITECHGEAR IGARASHI IMPAL INDNIPPON IPRINGLTD ISTLTD JAYBARMARU JMA JTEKTINDIA KROSS LAKPRE LANDMARK "
        "LGBBROSLTD MATANGI MENNPIS MENONBE MERCURYEV MILEGEARS MMFL MODIRUBBER MUNJALAU MUNJALSHOW NDRAUTO NRBBEARING OMAXAUTO PAVNAIND PPAP PRADPME PRECAM "
        "PRITIKAUTO PVSL RACLGEAR RAJRATAN REMSONSIND RICOAUTO RML ROLEXRINGS SANDHAR SEKURITIND SETCO SHARDAMOTR SHIVAMAUTO SINTERCOM SKFINDIA SSWL STERTOOLS "
        "STUDDS SUNCLAY SUNDRMBRAK SUPRAJIT TALBROAUTO TOLINS TRITONV TVSSRICHAK UCAL UNIPARTS URAVIDEF VARROC VELJAN WHEELS ZFSTEERING"),
    "Capital Goods": (
        "AARON AARTECH ADOR ADVAIT AEPL AEROENTER AERONEU AFFORDABLE AGI AHLADA AJAXENGG AMDIND ANUP AONESTEELS APCOTEXIND APOLLOPIPE APPLCONTNR ARROWGREEN "
        "ATAM ATULAUTO AUSTENG AVANTEL AXTEL AZADIND BAHETI BAJAJINDEF BAJAJST BAJEL BALAJEE BANSALWIRE BATLIBOI BBL BBTCL BCSSL BEARDSELL BEDMUTHA BEEKAY "
        "BHARATWIRE BIRLAPREC BLEL BONFIG BOROSCI BRIGHTBR CENTEXT COCKERILL COMSYN CORDSCABLE COSMOFIRST CPL CUBEXTUB CYIENTDLM DCXINDIA DEEDEV DELTAMAGNT "
        "DENORA DHABRIYA DHATRE DIFFNKG DISAQ DPWIRES DUCON DVL DYCL EIMCOELECO EKC ELECTHERM EMMBI EPACKPEB ESABINDIA ESTER EUROBOND EXICOM GALAPREC "
        "GANDHITUBE GANGAFORGE GEEKAYWIRE GENSOL GERMAN GMMPFAUDLR GOODLUCK GRPLTD GUJAPOLLO GUJRAFFIA GUJVICTORY GVPIL HALDYNGL HARIOMPIPE HARRMALAYA HARSHA "
        "HDFIRE HEGRAPHITE HILTON HINDADH HIRECT HISARMETAL HITECH HLEGLAS HMT HONDAPOWER HPL HRYNSHP HTEL HUHTAMAKI ICEMAKE IDEAFORGE IFGLEXPOR INCREDIBLE "
        "INDOFARM INDOMIM INDOTECH INGERRAND INTLCONV INVPRECQ ITL JAICORPLTD JASH JAYKAY JINDALPOLY JISLDVREQS JISLJALEQS JKIPL JNKINDIA JSIPL JTLIND "
        "JYOTISTRUC KABRAEXTRU KALYANIFRG KAMDHENU KANOHAR KANORICHEM KANPRPLA KARAMTARA KAVDEFENCE KECL KENNAMET KINGFA KIRLOSIND KLBRENG-B KNACK KRISHNADEF "
        "KRITI KRITIKA KSHINTL KSL LALBABA LASERPOWER LATTEYS LCL LMW LOKESHMACH LUMINO MACPOWER MAHASTEEL MAHEPC MAHSEAMLES MALLCOM MAMATA MANAKCOAT MANAKSIA "
        "MANIKA MANINDS MANUGRAPH MARINE MARSONS MAZDA MEHTAHITEC MEIL MICEL MITSU MODISONLTD MOLDTKPAC MSPL MUKANDLTD MVELECTRO MWL NAHARPOLY NELCAST NEUEON "
        "NIBE NIBL NITIRAJ ORICONENT ORIENTCER ORIENTLTD ORIRAIL PANCHMAHQ PARACABLES PENIND PERMAGN PIGL PITTIENG PIXTRANS PLAZACABLE POLYPLEX POLYSPIN PPL "
        "PRAKASHSTL PREMIER PREMIERPOL PRINCEPIPE PROSTARM PYRAMID QUADFUTURE RAJOOENG RAMASTEEL RAMRAT RATNAVEER RAYMOND RELTD RHETAN RIR RISHABH RMC RMDRIP "
        "ROLLT ROSSTECH ROTO RPEL RPPL RSL RTSPOWR RUBFILA RUDRA RVTH S&SPOWER SAATVIKGL SALASAR SALZERELEC SAMBHV SAMPANN SBCL SCODATUBES SEJALLTD SERVOTECH "
        "SETL SGIL SHAH SHAHALLOYS SHANTIGEAR SHBAJRG SHILGRAVQ SHREERAMA SHRJAGP SIKA SKFINDUS SMLT SOLEX SOMICONVEY SPECTRUM SPELS SRIKPRIND STEELCAS "
        "STEELXIND SUPREMEENG SURAJLTD SURANASOL SWANDEF SWARAJENG SWELECTES TAINWALCHM TANAA TARAPUR TCPLPACK TEMBO TEMPSENS TEXMOPIPES THEJO TIERAMET TIIL "
        "TIJARIA TIL TINNARUBR TIRUPATIFL TMCINDIA TONBO TPLPLASTEH TRF UFLEX UNIDT UNIVCABLES URJA VENUSPIPES VIDYAWIRES VMSTMT VSSL VSTL VSTTILLERS "
        "WAAREEINDO WALCHANNAG WELSPLSOL WENDT WHBRADY WINDMACHIN WORTHPERI WPIL XPROINDIA YUKEN ZENITHSTL ZETWERK"),
    "Chemicals": (
        "AARTISURF ADVANCE AGARIND AGROPHOS AKSHARCHEM ALKALI ALUFLUOR AMAL AMNPLST ANDHRSUGAR ARCL ARIES ARVEE ASAHISONG ASTEC BASF BAYERCROP BEPL BESTAGRO "
        "BHAGCHEM BHAGERIA BHARATRAS BLACKROSE BLSPOLY BODALCHEM BOHRAIND CAMLINFINE CHEMBOND CHEMBONDCH CHEMCON CHEMCRUX CHEMFAB CHEMPLASTS CRYSTALCP DAICHI "
        "DCW DDEVPLSTIK DEEP DHANUKA DHARMAJ DIAMINESQ DICIND DMCC DSFCL DYNPRO ELANTAS EPIGRAL EXCELINDUS FAIRCHEMOR FCL FINEORG FOSECOIND GALAXYSURF "
        "GEMAROMA GHCL GOCLCORP GRAUWEIL GSPCROP HERANBA HINDCON HPAL HPIL IGCL IGPL INDOAMIN INDOBORAX INDOKEM INDTONER INSECTICID IPL ISHANCH IVP JAYAGROGN "
        "JGCHEM JUBLCPL JYOTIRES KANCHI KHAICHEM KIRIINDUS KOTHARIPET KRISHANA KRONOX LORDSCHLO MADRASFERT MANALIPETC MANORG MOL MYSORPETRO NACLIND NITTAGELA "
        "NOCIL NOVAAGRI OAL OCCLLTD PASUPTAC PAUSHAKLTD PLASTIBLEN PLATIND PODDARMENT POEL PRASOLCHEM PREMEXPLN PRIMO PUNJABCHEM RAMAPHO ROSSARI SADHNANIQ "
        "SEYAIND SHIVAAGRO SHIVALIK SHK SHREEPUSHK SIKKO SPIC SRD SRHHYPOLTD STALLION STEAMHOUSE STYRENIX SUDARCOLOR SUDARSHAN SUNSHIEL TANFACIND TATVA "
        "TECILCHEM TGVSL TIRUMALCHM TNPETRO TRANSPEK TUTIALKA ULTRAMAR UNIENTER VALIANTORG VIDHIING VIKASECO VINATIORGA VINYLINDIA VISHNU VITAL YASHO ZUARI"),
    "Construction": (
        "ABINFRA AHLUCONT AKASH ANNU ARTNIRMAN BCPL BGRENERGY BLKASHYAP BRAHMINFRA BRNL CAPACITE DBEIL GARUDA GAYAPROJ GKENERGY GLOBECIVIL GPTINFRA GRINFRA "
        "HAZOOR HECPROJECT IL&FSENGG IL&FSTRANS INDIANHUME INTERARCH ISGEC JKIL KRIDHANINF LCCPROJECT LIKHITHA MADHAVIPL MADHUCON MARKOLINES MBECL MBEL "
        "MBLINFRA MOLDTECH NAVKARURB NIRAJ OMINFRAL OMPOWER PATELENG PSPPROJECT RAMKY REPL RKEC RPPINFRA SAB SADBHAV SADBHIN SEMAC SEPC SETUINFRA SIMPLEXINF "
        "SOLARWORLD SPMLINFRA SRM SUPREMEINF SWASTIKAIN TARMAT TICL TPHQ UNIVASTU USK VIKRAN VINDHYATEL VIVIANA VNL VPRPL WSI ZODIAC"),
    "Construction Materials": (
        "ACL APCL ARIS BIGBLOC BIRLANU BURNPUR BVCL DECCANCE EVERESTIND GLASSWALL HEIDELBERG JKLAKSHMI KAKATCEM KCP MANGLMCEM NCLIND ORIENTCEM PRSMJOHNSN "
        "RAMCOIND SAGCEM SAHYADRI SAURASHCEM SHIVACEM SHREDIGCEM SKCIL STARCEMENT VISAKAIND"),
    "Consumer Durables": (
        "ADL AGOL AIROLAM AKI ALLTIME ARCHIDPLY ARCHIES ARHAM AROGRANITE ASIANTILES ASTAR ATLASCYCLE ATOMBERG AURUS AUSOMENT AVROIND BAJAJELEC BANARBEADS BIL "
        "BOROLTD BOSCH-HCIL BPL BUTTERFLY CARYSIL CENTURYPLY DEEPA DPABHUSHAN ELIN EPACK ETHOSLTD EUREKAFORB EUROPRATIK EXXARO FOCUS GREENLAM GREENPANEL "
        "GREENPLY GSLSU HARDWYN HAWKINCOOK IKIO JSWDULUX KAMOPAINTS KANANIIND KDDL KDGREEN KHADIM KHAITANLTD KHAZANCHI KOTIC KSHITIJPOL KSR LALITHAA LAOPALA "
        "LEXUS LGHL LIBERTSHOE MADHAV MAYURUNIQ METROBRAND MIDWESTLTD MIRZAINT MKJEWELS MOKSH MOTISONS MURUDCERA MVGJL NILKAMAL NITCO NITYAS ONIDA ORIENTALTL "
        "ORIENTBELL ORIENTELEC PACIFICI PARIN PEARLPOLY PILITA PNGSREVA POKARNA PRIORITY PRITI RADHIKAJWE RAJESHEXPO RAMBHAJO RBZJEWEL REDTAPE REGENCERAM RGL "
        "RUSHIL SHALPAINTS SHANKESH SHANTIGOLD SHRINGARMS SILGO SINGERIND SIRCA SOMANYCERA SONAMLTD SREEL STANLEY STOVEKRAFT SUPERHOUSE SUPTANERY SWARNSAR "
        "SWISSMLTRY SYMPHONY TBZ TOKYOPLAST UDAYJEW UNIVPHOTO VARMORA VETO VOEPL WEL WIPL ZENITHEXPO"),
    "Consumer Services": (
        "ACEVECTOR ADVANIHOTR ADVENTHTL AHLEAST AHLWEST APOLSINHOT APTECHT ASIANHOTNR BCONCEPTS BENARAS BLUECOAST BRIGHOTEL BUILDPRO BYKE CCHHL CLEDUCATE "
        "COFFEEDAY COMPUSOFT CORDELIA CPEDU CRIZAC DANGEE DELTACORP DIGIDRIVE EASEMYTRIP EBIX EIHAHOTELS FEL FELDVR FLFL FOODLINK GLOBAL GOCOLORS GRAVISSHO "
        "GTECJAINX HAVISHA HLVLTD HOTELPOLO IMAGICAA ISFT ITDC JARO JKSHAH JUNIPER KALAMANDIR KAMATHOTEL KAUSHALYA KAYA KEEPLEARN KRISHNAGVK LCCINFOTEC "
        "MATRIMONY MCCHRLS-B MHRIL MKEXIM MTEDUCARE MUFTI NICCOPAR NIITLTD NIITMTS ORIENTHOT OSIAHYPER PARKHOTELS PATELRMART PERNIASPOP PRAVEG PRAXIS PRISMOYO "
        "RETAIL RHL ROHLTD RTNINDIA SAYAJIHOTL SEIL SHANKARA SHIPROCKET SHOPERSTOP SINCLAIR SIS SPECIALITY SPENCERS SSRETAIL STYLEBAAZA TCC TGBHOTELS "
        "TRAVELFOOD TRAVELPLUS TREEHOUSE UFBL UMESLTD UPHOT VENTIVE VERANDA VHLTD VIRTUALG WONDERLA YATRA ZEELEARN"),
    "Diversified": (
        "3MINDIA BALMLAWRIE DCMSHRIRAM EMPIND TTKHLTCARE"),
    "Fast Moving Consumer Goods": (
        "ADFFOODS AEROPLANE AGRITECH AJOONI AMBICAAGAR ANDREWYU ANNAPURNA APEX ASALCBR AVADHSUGAR AVTNPL BAJAJHIND BANARISUG BBTC BCLIND BIKAJI BNALTD BSHSL "
        "CARLINDIA CLSEL COASTCORP COMFINTE DALMIASUG DAVANGERE DBOL DCMSRIND DHAMPURSUG DIAMONDYD DODLA DOLLEX DTIL DWARKESH EIFFL ELITECON EVEREADY FLAIR "
        "FOODSIN GANESHCP GANGESSECU GILLANDERS GLOBUSSPR GMBREW GODAVARIB GOKUL GOPAL GRMOVER GROBTEA GULPOLY HALDER HATSUN HEXAGON HMAAGRO HNDFDS IFBAGRO "
        "IGLSPIRITS INDOUS JAYSREETEA JHS JOCIL KANCOTEA KCPSUGIND KMSUGAR KNAGRI KOHINOOR KOKUYOCMLN KOTARISUG KRISHIVAL KRITINUT KSE LINC LOTUSCHO "
        "MAGADSUGAR MAWANASUG MCLEODRUSS MEGASTAR MGEL MILKYMIST MKPL MLKFOOD MODINATUR MSL MUKKA NARMADA NATHBIOGEN NAVNETEDUL NEAGI NGIL NIPPOBATRY NKIND "
        "NORBTEAEXP NTCIND ORKLAINDIA OSWALSEEDS PALASHSECU PARAGMILK PGHH PKTEA PONNIERODE PRUDMOULI RAJCC RAJSREESUG RANASUG REGAAL RKDL ROSSELLIND "
        "SAKHTISUG SANSTAR SANWARIA SARVESHWAR SAYAJIIND SCPL SDBL SHANTI SHINDL SIEL SIMBHALS SKMEGGPROD SUKHJITS SULA SUNDARAM SUNDROP SWARA TASTYBITE TERAI "
        "TRIVENI TRUALT UGARSUGAR UNITEDTEA UTTAMSUGAR VADILALIND VADILENT VASUPRADA VENKEYS VIJSOLX VINCOFE VISHWARAJ VSTIND WATERBASE ZUARIIND"),
    "Financial Services": (
        "21STCENMGM 3PLAND 5PAISA ADVIKCA AFIL AFSL AGSTRA AKCAPIT ALFREDHE ALGOQUANT ALMONDZ APOORVA ARCIL ARIHANTCAP ARMANFIN ARSSBL ARYAMAN ASHIKAG "
        "ASSAMENT AVONMORE AYE BAIDFIN BAJAJNIV BELDING BENGALASM BFINVEST BILVYAPAR BIRLAMONEY BLAL BLBLIMITED BLIL BLUECHIP CAPITALSFB CAPTRUST CARERATING "
        "CCAVENUE CENTRUM CIFL CONSOFINVT CPCAP CREST CSLFINANCE DAMCAPITAL DBSTOCKBRO DCMFINSERV DELPHIFX DHANBANK DHUNINV DOLATALGO EDELALTS ELCIDIN EMKAY "
        "ESAFSFB FEDDERSHOL FIBE FINKURVE FINOPB FUSION GAJA GATECH GATECHDVR GCSL GEOJITFSL GFLLIMITED GICHSGFIN GLFL GODIGIT GRANDOAK GYFTR HBPOR HBSL "
        "HEXATRADEX HYBRIDFIN ICRA IITL INCRDFIN INDBANK INDIASHLTR INDOSTAR INDOTHAI INDPRUD INVENTURE IVC JINDALPHOT JPOLYINVST JSWHL KAMAHOLD KEYFINSERV "
        "KHANDSE KICL KIRANVYPAR KJMCFIN LADDERUP LAXMIINDIA LFIC LKPSEC MAHAPEXLTD MANBA MANCREDIT MASFIN MASKINVEST MASTERTR MAXIND MEDIASSIST MOBIKWIK "
        "MONARCH MONEYBOXX MONEYVIEW MPIMANIPAL MUFIN MUKESHB MUTHOOTCAP MUTHOOTMF NAGREEKCAP NAHARCAP NBIFIN NDGL NDLVENTURE NPST NSIL ODYCORP ONELIFECAP "
        "OPTIFIN OSWALGREEN PARASPETRO PFS PILANIINVS PIONRINV PML PNBGILTS PRIMESECU PRUDENT PSB RANEHOLDIN RELIABLE REPCOHOME RHFL RSDFIN SAHLIBHFI SATIN "
        "SBIFUNDS SCILAL SGFIN SHAHINVEST SHARDUL SILINV SMCGLOBAL SONAL SPANDANA SRGHFL STARTECK STEELCITY STEL STYL SUMEDHA SUMMITSEC SURYODAY SUVIDHAA "
        "SVATANTRA SYSTMTXC TAMBOLIIN TCIFINANCE TEAMGTY TFCILTD TFL THACKER THEINVEST TOYAMSL TRANSCOR TRU TSFINV TURTLEMINT TVSHLTD UGROCAP UTKARSHBNK "
        "UYFINCORP VERITASFIN VGCL VHL VIJIFIN VLSFINANCE WEALTH WELINV WILLAMAGOR ZSARACOM"),
    "Forest Materials": (
        "ANDHRAPAP ASTRON BALKRISHNA CHEVIOT EMAMIPAP GENUSPAPER GLOSTERLTD IWP KUANTUM MAGNUM MALUPAPER NRAIL ORIENTPPR PAKKA PDMJEPAPER RAMANEWS RUCHIRA "
        "SAPPL SATIA SESHAPAPER SHREYANIND SILLVERTON STARPAPER TNPL WSTCSTPAPR"),
    "Healthcare": (
        "3BBLACKBIO AAREYDRUGS AARTIDRUGS AGARWALEYE AHCL ALBERTDAVD ALIVUS ALPA AMANTA AMBALALSA AMRUTANJAN ANUHPHR APLLTD ARTEMISMED ASTRAZEN BAFNAPH "
        "BAJAJHCARE BALAXI BALPHARMA BETA BI BIOFILCHEM BLISSGVS BPLPHARMA BROOKS CORONA DCAL ENCUBE ENNATURE EVONILE FABTECH FDC FERMENTA FISCHER FREDUN "
        "GAUDIUMIVF GKB GKSL GPTHEALTH GUFICBIO GUJTHEM HALEOSLABS HEALTHX HESTERBIO HIKAL INDOCO INDRAMEDCO INDSWFTLAB INFINIUM INNOVACAP INTEGRIS IOLCP "
        "JAGSNPHARM JENBURPH JLHL KILITCH KMCSHIL KOPRAN KOVAI KPL KREBSBIO KRSNAA LAXMIDENTL LINCOLN LOTUSEYE LYKALABS MAKERSL MANGALAM MANIPALHOS MEDICAMEQ "
        "MEDICAPQ MEDICO MOLBIO MOMSBELIEF MOREPENLAB NATCAPSUQ NECLIFE NGLFINE NURECA ONEGLOBAL ORCHPHARMA ORTINGLOBE PANACEABIO PAR PARASHLTH PARNAXLAB "
        "QMSMEDI RPGLIFE SAIPARENT SAKAR SANOFI SANOFICONR SGRL SHALBY SHUKRAMED SIGACHI SMSPHARMA SMT SOLARA SUNLOC SURAKSHA SYMBIOTEC SYNCOMF TAKE TARSONS "
        "THEMISMED UJINPHARMA UNICHEMLAB VAISHALI VALIANTLAB VENUSREM VIMTALABS VINEETLAB VIVIMEDLAB VIVOBIOT WANBURY WINDLAS ZIMLAB ZOTA"),
    "Information Technology": (
        "3IINFOLTD 63MOONS ABMKNO ACCELYA ACSTECH ADROITINFO ADSL AIRAN ARMEE ASMS AURUM AVANCE BCG BLSE BLUECLOUDS CALSOFT CEINSYS CGVAK CONTROLPR CRSL CSM "
        "CTE CURAA CYBERTECH DCI DCM DEVIT DIGISPICE DIGITIDE DLINKINDIA DRCSYSTEMS DSSL EMPOWER EMUDHRA EQUIPPP ESDS EXCELSOFT EXPLEOSOL FCSSOFT GENESYS "
        "GOLDTECH GSS GVPTECH HCL-INSYS HGM INFOBEAN INNOVANA INSPIRISYS INTENTECH IRIS IVALUE IZMO KELLTONTEC KSOLVES LEENEE MCLOUD MELSTAR MINDTECK MOSCHIP "
        "NELCO NINSYS NUCLEUS ODIGMA ONWARDTEC ORCHASP ORIENTTECH PALREDTEC PANACHE PROTEAN QUICKHEAL QUINTEGRA RAMCOSYS RPTECH RSSOFTWARE RSYSTEMS SAKSOFT "
        "SASKEN SECMARK SECURKLOUD SGLRES SIGMA SILVERTUC SMARTLINK SOFTTECH SRIT SUBEXLTD TAALTECH TECHNVISN TERASOFT TREJHARA TRIGYN TVSELECT UNIECOM "
        "VAKRANGEE VEDAVAAG VEEFIN VIRINCHI VLEGOV XCHANGING XELPMOC XTGLOBAL XTRANET"),
    "Media Entertainment & Publication": (
        "ANTGRAPHIC AQYLON BAGFILMS BALAJITELE BRIGHTOUTD BTML CINELINE CREATIVEYE CYBERMEDIA DBCORP DEN DGCONTENT DISHTV DNAMEDIA ENIL GRADIENTE GTPL HATHWAY "
        "HMVL HTMEDIA INFOMEDIA JAGRAN MMWL MPSLTD MUKTAARTS NDTV NEXTMEDIA ONMOBILE ORTEL PANORAMA PNC QUINT RADAAN RADIOCITY RAJTV REPRO RKSWAMY SAMBHAAV "
        "SANDESH SCHAND SHEMAROO SIGNPOST SITINET SUNSHINE TIPSFILMS TOUCHWOOD TVTODAY TVVISION UFO VERTOZ ZEEMEDIA"),
    "Metals & Mining": (
        "20MICRONS ABANSENT ANKITMETAL ARCOTECH ARDEE ARENTERP ARFIN ASHOKAMET AUGMONT BHAGYANGR BMWVENTLTD BONLON DECNGOLD GOACARBON HINDALUMI IMPEXFERRO "
        "KIOCL KIRLFER MAANALU MAITHANALL MANAKALUCO MANAKSTEEL MCL MMP NILE NRL ONIXSOLAR ORISSAMINE POCL PRAKASH RAJMET SAGARDEEP SALSTEEL SCANSTL SHYAMCENT "
        "VASWANI VISACHROME VRAJ"),
    "Oil Gas & Consumable Fuels": (
        "AAKASH ABAN ALPHAGEO ANMOL ANTELOPUS ASIANENE CMLL CONFIPET DEEPINDS DOLPHIN GANDHAR GANESHBE GNRL GSPLTRANS GUJENERGY GULFOILLUB GULFPETRO "
        "HINDOILEXP IRMENERGY JINDRILL KOTYARK MAHACOAL OILCOUNTUB PANAMAPET PRABHA SINDHUTRAD SOTL VEEDOL"),
    "Power": (
        "DPSCLTD ENERGYDEV GIPCL GREENPOWER GVKPIL INA INDOWIND JNPR KARMAENG KPEL RELINFRA SURANAT&P TRIVENIPT UEL"),
    "Realty": (
        "AGIIL AJMERA ALEMBICLTD AMJLAND ANSALAPI ANSALBU ARIHANT ARIHANTSUP ARKADE ARVSMART ASHIANA ATALREAL CCCL CINEVISTA COUNCODOS DHARAN DSKULKARNI "
        "ELDEHSG EMAMIREAL GANESHHOU GEECEE GENCON GOLDENTOBC HAMPTON HBESD HDIL HORIZONIND HUBTOWN KALPATARU KAMANWALA KOLTEPATIL LANCORHOL LPDC MAHLIFE "
        "MANINFRA MARATHON MAXESTATES MIIL MODIS MPDL NATIONSTD NILAINFRA NILASPACES NIMBSPROJ OMAXE PANSARI PARSVNATH PENINLAND PRAENG PRANAV PROZONER PVP "
        "RAYMONDREL RRECL RUNWALENTR RUSTOMJEE RVHL SBGLP SHERVANI SHRADDHA SHRADHA SHRIKRISH SHRIRAMPPS SIL SIMPLXREA STLSTRINF SUMIT SUPREME SURAJEST "
        "SVGLOBAL THAKDEV UNITECH VASCONEQ VEEGALAND VIPULLTD YOGI"),
    "Services": (
        "A2ZINFRA AAATECH AARVI ACCURACY ACEINTEG AGL AKG ALANKIT ALLCARGO ALLDIGI ANIKINDS ARSHIYA ASIANTNE ASPINWALL ATL ATLANTAA AVG AWFIS BFUTILITIE "
        "BLUEDART BLUSPRING BNAGROCHEM CFEL CNL CORALFINAC CRAVATEX CROWN DEVX DHRUV DJML DREAMFOLKS DREDGECORP EASTWEST ECOSMOBLTY EFCIL EKI ELEVATE "
        "ESSARSHPNG ESSENTIA FMNL FUSIONCX GATEWAY GAYAHWS GICL GLOBALVECT GLOTTIS GOYALALUM HEMIPROP HGS HILINFRA IBULLSLTD ICDSLTD IIRM INDIQUBE INNOVISION "
        "INOXGREEN JETFREIGHT KAPSTON KERNEX KOTHARIPRO KRYSTAL LAHOTIOV LANCER LANDSMILL LEAPIND MAHESHWARI MAHLOG MAJESAUT MEP MERCANTILE METROGLOBL "
        "MINALIND MITCON MONOMARK MOTOGENFIN NAVKARCORP NECCLTD NESCO NIRLON NOIDATOLL OBCL OLIL OMFREIGHT ONEPOINT OSWALAGRO PATINTLOG PHOENXINTL PRISMX PTL "
        "RADIANTCMS RENTOMOJO RIIL RITCO RPSGVENT RUCHINFRA SAICAPI SAKUMA SANGHVIMOV SEAMECLTD SHIVAUM SHYAMTEL SICAGEN SICALLOG SIGIND SKYWAYS SMARTWORKS "
        "SNOWMAN SOUTHWEST SPCENET SPECTSTM STCINDIA SVLL TARACHAND TCI TCIEXP TEAMLEASE TEXINFRA TIGERLOGS TOTAL TRACXN TRANSWORLD TREL UDS UMAEXPORTS "
        "VIKASLIFE VRLLOG WCIL WEWIN"),
    "Telecommunication": (
        "AKSHOPTFBR BIRLACABLE BONDADA GTL GTLINFRA JPL MROTEK MTNL OPTIEMUS ORIENTCABL PACEDIGITK RCOM STLNETWORK SUYOG TIKONA TNTELE UNIINFO"),
    "Textiles": (
        "AARNAV AASTHA ABCIND ADDIND AKSHAR ALOKINDS ALPINETEX AMARJOTHI AMBIKCO ASHIMASYN AXITA AYMSYNTEX BANG BANSWRAS BASML BELLACASA BHANDARI BOMDYEING "
        "BORANA BRAHMVIRAT BSL BTTL CANTABIL CELEBRITY CENTENKA CLCIND DAMODARIND DCMNVL DCMSIL DIGJAMLMTD DOLLAR DONEAR EASTSILK EUROTEXIND FAZE3Q FIBERWEB "
        "FILATEX FILATFASH FLEXITUFF GANECOS GARFIBRES GHCLTEXTIL GINNIFILA GLOBALE GLOBE HEADSUP HIMATSEIDE INDIANCARD INDORAMA INDTERRAIN IRISDOREME "
        "JAIPURKURT JINDWORLD KESORAMIND KKCL KUSUMGAR LAGNAM LAKSHMIMIL LAMBODHARA LAXMICOT LEMERITE LIBAS LOVABLE LOYALTEX LUXIND MAFATIND MANOMAY MARALOVER "
        "MFML MHLXMIRU MODTHREAD MOHITE MOHITIND MONTECARLO MONTEIL MORARJEE NAGREEKEXP NAHARINDUS NAHARSPING NDL NITINSPIN ORBTEXP PASHUPATI PBMPOLY "
        "PIONEEREMB PRECOT PREMCO RAJPALAYAM RAJRILTD RELCHEMQ RNBDENIMS RRIL RSWM RUBYMILLS RUPA SALONA SAMBANDAM SANATHAN SANGAMIND SARLAPOLY SBC SGL "
        "SHEKHAWATI SHIVAMILLS SHIVATEX SIYSIL SOMATEX SONA SPAL SPLIL SPORTKING SRTL SSDL SUMEETINDS SUNRAKSHAK SUPERSPIN SURYALA SURYALAXMI SUTLEJTEX "
        "SVPGLOB SWARAJ THOMASCOTT TTL UNITEDPOLY VARDHACRLC VARDMNPOLY VCL VGL VINNY VIPCLOTHNG VISHAL VIVIDHA VOITHPAPR VTMLTD WEIZMANIND ZODIACLOTH"),
    "Utilities": (
        "AWHCL CEWATER DENTA ECORECO EMSLIMITED JITFINFRA RACE SFCTECH TECHNOCRAF"),
}

# file names of NSE's index stock lists: index name in small letters without 'nifty', then the name inside ind_….csv
LIST_FILES = (
    "50 nifty50list | bank niftybanklist | financialservices niftyfinancelist | midcapselect niftymidcapselect_list | next50 niftynext50list | "
    "100 nifty100list | 200 nifty200list | 500 nifty500list | midcap50 niftymidcap50list | midcap100 niftymidcap100list | midcap150 niftymidcap150list | "
    "smallcap50 niftysmallcap50list | smallcap100 niftysmallcap100list | smallcap250 niftysmallcap250list | microcap250 niftymicrocap250_list | "
    "totalmarket niftytotalmarket_list | auto niftyautolist | privatebank nifty_privatebanklist | psubank niftypsubanklist | it niftyitlist | "
    "fmcg niftyfmcglist | pharma niftypharmalist | healthcare niftyhealthcarelist | metal niftymetallist | realty niftyrealtylist | "
    "energy niftyenergylist | oilgas niftyoilgaslist | infrastructure niftyinfralist | media niftymedialist | consumerdurables niftyconsumerdurableslist | "
    "indiaconsumption niftyconsumptionlist | commodities niftycommoditieslist | servicessector niftyservicelist | chemicals niftyChemicals_list | "
    "power niftyPower_list | capitalgoods niftyCapitalGoods_list | cement niftyCement_list | indiadefence niftyindiadefence_list | pse niftypselist | "
    "cpse niftycpselist | telecommunications niftyTelecommunications_list | insurance niftyInsurance_list | capitalmarkets niftyCapitalMarkets_list | "
    "construction niftyConstruction_list | hospitals niftyHospitals_list | alphalowvolatility30 nifty_alpha_lowvol30list | "
    "alphaqualitylowvolatility30 nifty_alpha_quality_lowvol30list | alphaqualityvaluelowvolatility30 nifty_alpha_quality_value_lowvol30list | "
    "largemidcap250 niftylargemidcap250list | midcap150quality50 niftymidcap150quality50list | qualitylowvolatility30 nifty_quality_lowvol30list | "
    "smeemerge niftysmelist | 100alpha30 nifty100Alpha30list | 100quality30 nifty100Quality30list | 200quality30 nifty200Quality30_list | "
    "50equalweight Nifty50EqualWeight | 500value50 nifty500Value50_list | aicatalysts niftyaicatalystslist | alpha50 nifty_Alpha_Index | "
    "commercialtransportservices niftyCommercialTransportServices_list | conglomerate50 niftyConglomerate50_list | "
    "consumerservices niftyConsumerServices_list | corehousing niftyCoreHousing_list | dividendopportunities50 niftydivopp50list | "
    "evnewageautomotive niftyEv_NewAgeAutomotive_list | financialservices2550 niftyfinancialservices25_50list | "
    "financialservicesexbank niftyfinancialservicesexbank_list | growthsectors15 NiftyGrowth_Sectors15_Index | highbeta50 *nifty_High_Beta50_Index | "
    "housingfinance niftyHousingFinance_list | ipo niftyIPO_list | indiacorporategroupadityabirlagroup nifty_adityabirlalist | "
    "indiacorporategroupmahindragroup nifty_mahindralist | indiacorporategrouptatagroup nifty_tatalist | "
    "indiacorporategrouptatagroup25cap nifty_tata25caplist | indiadigital niftyindiadigital_list | indiafpi150 niftyIndiaFPI150_list | "
    "indiainfrastructurelogistics niftyIndiaInfrastructure_Logistics_list | indiainternet niftyIndiaInternet_list | "
    "indiamanufacturing niftyindiamanufacturing_list | indianewageconsumption niftyIndiaNewAgeConsumption_list | "
    "indiarailwayspsu niftyIndiaRailwaysPSU_list | indiaselect5corporategroupsmaatr niftyIndiaSelect5CorporateGroupsMAATR_list | "
    "indiatourism niftyindiatourism_list | lowvolatility50 *nifty_low_Volatility50_Index | mnc niftymnclist | "
    "midsmallfinancialservices niftymidsmallfinancailservice_list | midsmallhealthcare niftymidsmallhealthcare_list | "
    "midsmallittelecom niftymidsmallitAndtelecom_list | midsmallindiaconsumption niftymidsmallindiaconsumption_list | "
    "midsmallcap400 niftymidsmallcap400list | midsmallcap4005050 niftymidsmallcap4005050_list | "
    "midsmallcap400momentumquality100 niftyMidSmallcap400MomentumQuality100_list | midcapliquid15 Nifty_Midcap_Liquid15 | "
    "midcap150momentum50 niftymidcap150momentum50_list | mobility niftymobility_list | nbfc niftyNBFC_list | next100 niftyNext100_list,niftynext100list | "
    "noncyclicalconsumer niftynon-cyclicalconsumer_list | reitsinvits niftyREITs_InvITs_list | reitsrealty niftyREITsRealty_list | "
    "retail niftyRetail_list | rural niftyRural_list | smallcap500 niftysmallcap500_list | "
    "smallcap250momentumquality100 niftysmallcap250momentumquality100_list | "
    "smallcap250quality50 niftySmallcap250_Quality50_list,niftysmallcap250quality50_list | sugarethanol niftySugarEthanol_list | "
    "top10equalweight niftytop10EqualWeight_list | top15equalweight niftytop15EqualWeight_list | top20equalweight niftyTop20EqualWeight_list | "
    "totalmarketmomentumquality50 niftyTotalMarketMomentumQuality50_list | transportationlogistics niftytransportationandlogistics_list | "
    "waves niftyWaves_list | 100liquid15 Nifty100_Liquid15 | 100lowvolatility30 Nifty100LowVolatility30list | 200alpha30 nifty200alpha30_list | "
    "200momentum30 nifty200Momentum30_list | 200value30 nifty200Value30_list | 50value20 Nifty50_Value20 | 500equalweight nifty500EqualWeight_list | "
    "500flexicapquality30 nifty500FlexicapQuality30_list | 500growth50 nifty500Growth50list | 500healthcare nifty500Healthcare_list | "
    "500largemidsmallequalcapweighted nifty500largemidsmallequalcapweighted_list | 500lowvolatility50 nifty500LowVolatility50_list | "
    "500momentum50 nifty500Momentum50_list | 500multicap502525 nifty500multicap502525_list | "
    "500multicapindiamanufacturing503020 nifty500multicapindiamanufacturing503020_list | "
    "500multicapinfrastructure503020 nifty500multicapinfrastructure503020_list | 500multicapmomentumquality50 nifty500multicapmomentumquality50_list | "
    "500multifactormqvlv50 nifty500MultifactorMQVLv50_list | 500quality50 nifty500Quality50_list"
)
# indices that hold the same stocks as another one, used when they have no file of their own
SAME_STOCKS = {"Nifty100 Equal Weight": "Nifty 100", "NIFTY50 Equal Weight": "Nifty 50", "Nifty500 Equal Weight": "Nifty 500", "Nifty1000 Equal Weight": "Nifty 1000",
               "Nifty India Defence Equal Weight": "Nifty India Defence", "Nifty REITs & InvITs 90:10": "Nifty REITs & InvITs"}
SENSEX = ("ADANIPORTS ASIANPAINT AXISBANK BAJAJFINSV BAJFINANCE BEL BHARTIARTL ETERNAL HCLTECH HDFCBANK HINDUNILVR ICICIBANK INDIGO INFY ITC "
          "KOTAKBANK LT M&M MARUTI NTPC POWERGRID RELIANCE SBIN SHRIRAMFIN SUNPHARMA TATASTEEL TCS TECHM TITAN ULTRACEMCO")      # from 21 December 2026
# Yahoo's industry names, used only for new listings that no list above knows yet
YAHOO_SECTOR = [("Chemicals", r"chemical|agricultural inputs"), ("Forest Materials", r"paper|lumber"), ("Construction Materials", r"building materials"),
                ("Metals & Mining", r"steel|alumin|copper|gold|silver|metal|coking"), ("Automobile and Auto Components", r"^auto|recreational vehicles"),
                ("Textiles", r"textile|apparel manufacturing"), ("Consumer Durables", r"furnish|footwear|luxury|consumer electronics|business equipment"),
                ("Media Entertainment & Publication", r"entertainment|broadcast|publish|advertis|gaming"), ("Telecommunication", r"telecom"),
                ("Consumer Services", r"retail|stores|lodging|restaurant|resorts|travel|leisure|gambling|education|personal services|internet content"),
                ("Construction", r"engineering & construction"), ("Services", r"airline|trucking|marine|railroad|airport|logistics|freight|consult|staffing|specialty business|rental|conglomerates|security|waste|distribution"),
                ("Healthcare", r"drug|biotech|medical|health|diagnostic|pharma"), ("Financial Services", r"bank|insurance|credit|capital markets|asset|mortgage|financial|shell"),
                ("Realty", r"real estate|reit"), ("Power", r"utilities|solar"), ("Oil Gas & Consumable Fuels", r"oil|gas|coal|uranium"),
                ("Information Technology", r"software|information technology|computer|scientific|electronic|semiconductor|communication equipment"),
                ("Fast Moving Consumer Goods", r"food|beverage|tobacco|household|farm products|confection|packaged|grocery|discount"),
                ("Capital Goods", r"machinery|electrical|aerospace|industrial|packaging|tools|pollution|building products|metal fabrication")]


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


def download(symbols, until=None):
    """Returns {symbol: daily DataFrame}. Missing symbols are tried again once in small groups."""
    got = {}
    for size, wait in ((60, 2), (15, 4)):
        left = [s for s in symbols if s not in got]
        for i in range(0, len(left), size):
            if until and time.time() > until:
                print("  time limit reached,", len(left) - i, "stocks not tried")
                return got
            part = left[i:i + size]
            try:
                df = yf.download([s + ".NS" for s in part], period="5y", interval="1d", group_by="ticker",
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
                if len(d) >= 2:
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


def day_prices(day):
    """NSE's own prices of one day: {symbol: (previous close, open, high, low, close, volume)}. Empty if NSE has no file for that day.
    On a holiday NSE can put out the file of the day before again, so the date inside the file must be the day itself."""
    out, text = {}, get(DAY_FILE % day.strftime("%d%m%Y"))
    keys = ("DATE1", "SYMBOL", "SERIES", "PREV_CLOSE", "OPEN_PRICE", "HIGH_PRICE", "LOW_PRICE", "CLOSE_PRICE", "TTL_TRD_QNTY")
    if "TTL_TRD_QNTY" not in text[:400]:
        text, keys = "", ("TradDt", "TckrSymb", "SctySrs", "PrvsClsgPric", "OpnPric", "HghPric", "LwPric", "ClsPric", "TtlTradgVol")
        try:
            r = requests.get(DAY_FILE_2 % day.strftime("%Y%m%d"), headers=WEB, timeout=40)
            if r.ok:
                z = zipfile.ZipFile(io.BytesIO(r.content))
                text = z.read(z.namelist()[0]).decode("utf-8-sig", "replace")
        except (requests.RequestException, zipfile.BadZipFile, IndexError) as e:
            print("  ", type(e).__name__, "NSE day file")
    for r in csv.DictReader(io.StringIO(text), skipinitialspace=True):
        r = {(k or "").strip(): (v or "").strip() for k, v in r.items() if not isinstance(v, list)}
        if r.get(keys[2]) in ("EQ", "BE", "BZ", "SM", "ST") and (r[keys[1]] not in out or r[keys[2]] in ("EQ", "SM")):
            inside = pd.to_datetime(r.get(keys[0]), errors="coerce", dayfirst="-" in r.get(keys[0], "")[:3])
            if not pd.isna(inside) and inside.date() != day:
                print("  NSE file of", day, "is really of", inside.date())
                return {}
            try:
                n = tuple(float(r[k]) for k in keys[3:])
            except (KeyError, ValueError):
                continue
            if min(n[1:]) > 0:
                out[r[keys[1]]] = n
    return out if len(out) > 1000 else {}


def late_days(data, main_set, now):
    """Yahoo is sometimes a day late. The missing days are taken from NSE's own files. Returns ({day: prices}, weekdays on which NSE was shut)."""
    last = Counter(data[s].index[-1].date() for s in main_set if s in data).most_common(1)[0][0]
    end = now.date() if now.time() >= dt.time(18, 0) else now.date() - dt.timedelta(days=1)
    files, shut, d = {}, [], last
    while d <= end and (d - last).days <= 12:
        if d.weekday() < 5:
            p = day_prices(d)
            if p and files:                                     # the same prices again: a holiday
                before = files[max(files)]
                both = [s for s in p if s in before]
                if sum(p[s][4:] == before[s][4:] for s in both) > len(both) * 0.5:
                    print("  NSE file of", d, "repeats the day before")
                    p = {}
            if p:
                files[d] = p
            elif last < d < now.date():
                shut.append(d.isoformat())
        d += dt.timedelta(days=1)
    n = Counter()
    for s, t in data.items():
        for d, p in files.items():
            was, at = p.get(s), t.index[-1].date()
            if not was or not at < d or (d - at).days > 12 or any(at < k < d and s in files[k] for k in files):
                continue
            prev, o, h, l, c, v = was
            if abs(prev / float(t["Close"].iloc[-1]) - 1) > 0.012 or abs(c / prev - 1) > 0.25:      # a split or bonus: wait for Yahoo's corrected prices
                continue
            t = pd.concat([t, pd.DataFrame([[o, h, l, c, v]], columns=["Open", "High", "Low", "Close", "Volume"], index=pd.DatetimeIndex([pd.Timestamp(d)]).tz_localize(t.index.tz))])
            n[d] += 1
        data[s] = t
    for d in files:
        print("  NSE day file", d, len(files[d]), "stocks, added to", n[d])
    return files, shut


def state(d):
    """Everything needed to work out the next day's EMAs, average volume, 52-week high and 52-week low."""
    c = d["Close"]
    recent = d["Volume"].iloc[-19:]
    ema = [round(float(c.ewm(span=n, adjust=False).mean().iloc[-1]), 4) if len(c) >= n else None for n in EMAS]
    return [round(float(c.iloc[-1]), 2), *ema, int(recent.sum() * 19 / len(recent)),
            round(float(d["High"].iloc[-251:].max()), 2), round(float(d["Low"].iloc[-251:].min()), 2)]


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


def ipo_table(day, tokens, names, data, files):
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
    for sym, *_, sme in found:             # asked again even if already downloaded, because this answer includes splits
        series = next((z for z in ("-SM", "-ST") if sym + z in tokens), "") if sme else ""
        ask[sym] = sym + series + ".NS"
    got = {}
    for i in range(0, len(ask), 60):
        part = dict(list(ask.items())[i:i + 60])
        df = yf.download(list(part.values()), period="1y", interval="1d", group_by="ticker", auto_adjust=False, actions=True, progress=False, threads=4)
        for sym, y in part.items():
            try:
                d = df[y].dropna(subset=["Close"])
                if len(d):
                    got[sym] = d
            except KeyError:
                pass
        time.sleep(2)
    out, was = [], {x[0]: x for x in OLD.get("ipo", [])}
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
        if (sym not in got or not row[9]) and sym in was and was[sym][9]:        # no answer today: the last good copy is kept
            row[3], row[6:] = was[sym][3], [*was[sym][6:9], list(was[sym][9])]
            upto = dt.date.fromisoformat(OLD["date"])
        else:
            upto = d.index[-1].date() if row[9] else dt.date(2000, 1, 1)
        for d, p in sorted(files.items()):                                       # days that Yahoo doesn't have yet
            if sym in p and max(listed, upto + dt.timedelta(days=1)) <= d <= day:
                prev, o, h, l, c, _ = p[sym]
                if not row[9] and listed == d:
                    row[6:] = [o, c, h, [c]]
                elif row[9] and abs(prev / row[9][-1] - 1) < 0.012:
                    row[8], row[9] = max(row[8], h), [*row[9], c][-SPARK:]
        if row[2] or row[9]:
            out.append(row)
    print("IPOs:", len(out), "with prices:", sum(1 for x in out if x[9]))
    return sorted(out, key=lambda x: x[4], reverse=True)


def share_names():
    """({symbol: company} of every NSE share and ETF, the set of symbols that are shares)."""
    out = {}
    for r in csv.DictReader(io.StringIO(get(EQUITY_LIST))):
        r = {k.strip(): (v or "").strip() for k, v in r.items() if k}
        if r.get("SYMBOL"):
            out[r["SYMBOL"]] = r.get("NAME OF COMPANY", "")
    shares = set(out)
    for r in csv.DictReader(io.StringIO(get(ETF_LIST))):
        r = {(k or "").strip().lower(): (v or "").strip() for k, v in r.items() if not isinstance(v, list)}
        if r.get("symbol"):
            out.setdefault(r["symbol"], r.get("securityname") or r.get("security name") or r.get("underlying") or "ETF")
    return out, shares


def rotations(rows, data, cons):
    """The sector table again for each stock group that can be chosen on the page. Small groups need fewer stocks in a sector."""
    out = {"All NSE stocks": sectors(rows, data)}
    for name in ROTATION:
        inside = set(cons.get(name, "").split())
        part = [x for x in rows if x[0] in inside]
        if len(part) >= 20:
            out[name] = sectors(part, data, 2 if len(part) <= 100 else 3 if len(part) <= 250 else 5)
    return out


def small(name):
    return re.sub(r"[^a-z0-9]", "", name.lower().replace(" index", ""))


def stock_file(name):
    """[(symbol, company)] from one NSE index file, or [] if NSE doesn't have it."""
    for host in LIST_HOSTS:
        for wait in (2, 0):
            try:
                r = requests.get(host + name, headers=WEB, timeout=25)
            except requests.RequestException:
                time.sleep(wait)
                continue
            if r.ok:
                rows = [{(k or "").strip().lower(): (v or "").strip() for k, v in x.items() if not isinstance(v, list)}
                        for x in csv.DictReader(io.StringIO(r.content.decode("utf-8-sig", "replace")))]
                rows = [(x["symbol"], x.get("company name", "")) for x in rows if re.fullmatch(r"[A-Z0-9&\-]+", x.get("symbol", "")) and not x["symbol"].startswith("DUMMY")]
                if len(rows) >= 3:
                    return rows
            break
    return []


def index_stocks(table, main_name, main_symbols, company):
    """{index name: "SYMBOL SYMBOL ..."}. NSE changes these about twice a year, so they are read again after 6 days."""
    names = [x[0] for x in table if x[0] not in ("Sensex", "India VIX", "All NSE stocks")]
    old, today = OLD.get("cons") or {}, dt.date.today()
    try:
        fresh = (today - dt.date.fromisoformat(OLD.get("consday", ""))).days < 6 and len(old) > 60
    except ValueError:
        fresh = False
    out = dict(old)
    if not fresh:
        until = time.time() + 300
        files = {a: b.split(",") for a, b in (z.strip().split(" ") for z in "".join(LIST_FILES).split(" | "))}

        def one(name):
            k = small(name)
            if k == "niftyhousing" or name == main_name or time.time() > until:          # NSE's Housing file is years old
                return name, []
            for f in files.get(k[5:]) or [f"{k}_list", f"{k}list"]:
                rows = stock_file(f[1:] + ".csv" if f[0] == "*" else f"ind_{f}.csv")
                if rows:
                    return name, rows
            return name, []

        with ThreadPoolExecutor(6) as pool:
            for name, rows in pool.map(one, names):
                if rows and len(rows) * 2 >= len(out.get(name, "").split()):          # half a file is a mistake
                    out[name] = " ".join(a for a, _ in rows)
                    company.update({a: b for a, b in rows if a not in company})
        CONS_DAY[0] = today.isoformat()
    out[main_name], out["Sensex"] = " ".join(main_symbols), SENSEX
    for a, b in SAME_STOCKS.items():
        if a in names and b in out:
            out.setdefault(a, out[b])
    out = {k: v for k, v in out.items() if k in names or k in ("Sensex", main_name)}
    print("Indices with no published stock list:", [n for n in names if n not in out])
    return out


def new_sectors(symbols):
    """{symbol: sector} from Yahoo for a few new listings that no list knows yet."""
    out = {}
    for s in symbols[:40]:
        try:
            i = yf.Ticker(s + ".NS").get_info()
        except Exception as e:
            print("  no sector:", s, type(e).__name__)
            if "RateLimit" in type(e).__name__:
                break
            continue
        text = str(i.get("industry") or "").lower()
        hit = next((name for name, words in YAHOO_SECTOR if text and re.search(words, text)), None)
        if hit:
            out[s] = hit
        time.sleep(0.5)
    print("Sectors found for new listings:", len(out), "of", len(symbols))
    return out


def whole_market(names, data, days):
    """The average share: every NSE stock counts the same. Starts at 1,000. [closes, last day change %]"""
    c = pd.DataFrame({s: data[s]["Close"] for s in names})
    c.index = [x.date() for x in c.index]
    c = c.groupby(level=0).last().reindex(days[-SPARK - 1:])
    move = c.ffill().pct_change(fill_method=None).clip(-0.25, 0.25).mean(axis=1).fillna(0)
    return [round(float(v), 2) for v in (1000 * (1 + move).cumprod()).iloc[-SPARK:]], round(float(move.iloc[-1]) * 100, 2)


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
CONS_DAY = [""]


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
    d = d.iloc[-3 * len(days):]
    bars = dict(zip((x.date() for x in d.index), d[["Open", "High", "Low", "Close"]].to_numpy()))
    out = []
    for day in days:
        if day not in bars:
            out.append(0)
            continue
        o, h, l, c = (int(round(float(v) * 100)) for v in bars[day])
        out += [c, o - c, max(h, o, c) - max(o, c), min(o, c) - min(l, o, c)]
    return out


def sectors(rows, data, least=5):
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
        if len(members) < least:
            continue
        rel = ((1 + move[members].mean(axis=1).fillna(0)).cumprod() / market).ewm(span=5, adjust=False).mean()
        strength = (rel / rel.rolling(50).mean() - 1) * 100
        momentum = strength - strength.shift(10)
        pts = [[round(float(strength.iloc[-1 - k]), 2), round(float(momentum.iloc[-1 - k]), 2)] for k in range(0, 30, 5)]
        if all(v == v for p in pts for v in p):
            out.append([name, len(members), pts])
    return sorted(out, key=lambda x: -x[2][0][0])


# ---------- past scans: F&O list, index history and two years of daily candles ----------
# F&O stocks on 20 November 2024, with today's symbols, and every change up to 23 December 2026 (from NSE's daily F&O files)
FNO_START = (
    "AARTIIND ABB ABBOTINDIA ABCAPITAL ABFRL ACC ADANIENT ADANIPORTS ALKEM AMBUJACEM APOLLOHOSP APOLLOTYRE ASHOKLEY ASIANPAINT ASTRAL "
    "ATUL AUBANK AUROPHARMA AXISBANK BAJAJ-AUTO BAJAJFINSV BAJFINANCE BALKRISIND BANDHANBNK BANKBARODA BATAINDIA BEL BERGEPAINT "
    "BHARATFORG BHARTIARTL BHEL BIOCON BOSCHLTD BPCL BRITANNIA BSOFT CANBK CANFINHOME CHAMBLFERT CHOLAFIN CIPLA COALINDIA COFORGE "
    "COLPAL CONCOR COROMANDEL CROMPTON CUB CUMMINSIND DABUR DALBHARAT DEEPAKNTR DIVISLAB DIXON DLF DRREDDY EICHERMOT ESCORTS EXIDEIND "
    "FEDERALBNK GAIL GLENMARK GMRAIRPORT GNFC GODREJCP GODREJPROP GRANULES GRASIM GUJENERGY HAL HAVELLS HCLTECH HDFCAMC HDFCBANK "
    "HDFCLIFE HEROMOTOCO HINDALCO HINDCOPPER HINDPETRO HINDUNILVR ICICIBANK ICICIGI ICICILIFE IDEA IDFCFIRSTB IEX IGL INDHOTEL "
    "INDIAMART INDIGO INDUSINDBK INDUSTOWER INFY IOC IPCALAB IRCTC ITC JINDALSTEL JKCEMENT JSWSTEEL JUBLFOOD KOTAKBANK LALPATHLAB "
    "LAURUSLABS LICHSGFIN LT LTF LTM LTTS LUPIN M&M M&MFIN MANAPPURAM MARICO MARUTI MCX METROPOLIS MFSL MGL MOTHERSON MPHASIS MRF "
    "MUTHOOTFIN NATIONALUM NAUKRI NAVINFLUOR NESTLEIND NMDC NTPC OBEROIRLTY OFSS ONGC PAGEIND PEL PERSISTENT PETRONET PFC PIDILITIND "
    "PIIND PNB POLYCAB POWERGRID PVRINOX RAMCOCEM RBLBANK RECLTD RELIANCE SAIL SBICARD SBILIFE SBIN SHREECEM SHRIRAMFIN SIEMENS SRF "
    "SUNPHARMA SUNTV SYNGENE TATACHEM TATACOMM TATACONSUM TATAPOWER TATASTEEL TCS TECHM TITAN TMPV TORNTPHARM TRENT TVSMOTOR UBL "
    "ULTRACEMCO UNITDSPR UPL VEDL VOLTAS WIPRO ZYDUSLIFE "
)
FNO_CHANGES = (
    "2024-11-29 +ADANIENSOL +ADANIGREEN +ANGELONE +APLAPOLLO +ATGL +BANKINDIA +BSE +CAMS +CDSL +CESC +CGPOWER +CYIENT +DELHIVERY "
    "+DMART +ETERNAL +HFCL +HUDCO +INDIANB +IRB +IRFC +JIOFIN +JSL +JSWENERGY +KALYANKJIL +KEI +KPITTECH +LICI +LODHA +MAXHEALTH +NCC "
    "+NHPC +NYKAA +OIL +PAYTM +POLICYBZR +POONAWALLA +PRESTIGE +SJVN +SONACOMS +SUPREMEIND +TATAELXSI +TIINDIA +UNIONBANK +VBL "
    "+YESBANK | 2025-01-31 +NBCC +PHOENIXLTD +SOLARINDS +TORNTPOWER | 2025-02-28 +IIFL +IREDA +PATANJALI +TATATECH +TITAGARH "
    "-ABBOTINDIA -ATUL -BATAINDIA -CANFINHOME -COROMANDEL -CUB -GNFC -GUJENERGY -INDIAMART -IPCALAB -LALPATHLAB -METROPOLIS "
    "-NAVINFLUOR -PVRINOX -SUNTV -UBL | 2025-03-28 +HINDZINC +INOXWIND +PNBHOUSING -JKCEMENT -LTTS | 2025-04-25 -BERGEPAINT | "
    "2025-05-30 +BDL +BLUESTARCO +FORTIS +KAYNES +MANKIND +MAZDOCK +PPLPHARMA +RVNL +UNOMINDA -APOLLOTYRE -DEEPAKNTR -ESCORTS -MRF "
    "-RAMCOCEM | 2025-06-27 +360ONE +AMBER +KFINTECH +PGEL | 2025-08-01 +NUVAMA +SUZLON -AARTIIND -ACC -BALKRISIND -BSOFT -CHAMBLFERT "
    "-HINDCOPPER -M&MFIN -MGL -PEL -TATACOMM | 2025-08-29 +SAMMAANCAP -ABFRL -ATGL -CESC -GRANULES -IRB -JSL -POONAWALLA -SJVN | "
    "2025-10-01 +POWERINDIA -TATACHEM | 2025-11-26 -IGL | 2025-12-31 +BAJAJHLDNG +PREMIERENE +SWIGGY +WAAREEENER -CYIENT -HFCL -NCC "
    "-TITAGARH | 2026-01-28 -IIFL | 2026-02-25 -IRCTC | 2026-04-01 +ADANIPOWER +COCHINSHIP +FORCEMOT +GODFRYPHLP +HYUNDAI +MOTILALOFS "
    "+NAM-INDIA +VMM -SYNGENE | 2026-04-29 -HUDCO -PPLPHARMA -TATATECH -TORNTPOWER | 2026-05-27 +GVT&D +RADICO | 2026-07-01 "
    "-SAMMAANCAP | 2026-07-29 -EXIDEIND -NUVAMA | 2026-08-26 +ATHERENERG +MAHABANK +SAGILITY -DALBHARAT | 2026-09-30 +ANANDRATHI "
    "+ENRIN +UJJIVANSFB | 2026-10-28 +COROMANDEL +CUB +DATAPATTNS +KARURVYSYA +NAVINFLUOR +SYRMA -BAJAJHLDNG | 2026-11-25 +ACUTAAS "
    "+APARINDS -IEX -IREDA "
)
# Closing values of the six indices in BENCH from September 2023 to 23 December 2026 (NSE), packed. Later days come from NSE's daily files.
INDEX_PAST = (
    "eNq9nc2ONc1SnW8FnfG7pcr/Sg89NxMPLQYIsISMfyQYGCHu3bmeJ3d/CDBwAFtHp9/+unfvqsqMjFixYkXsv/ndn/7xX//l7/7Df1ntXXP9Kvd/7e98V//eT/o/8pr/+6t/+67e///L3+v3e9X3+/"
    "5Pvuof/8v69670D6/+939T+bf+g3es/8zd/fs86z91pfaP3unvtyL/uiv949/1f8U7/Ouu+Ns+/r7v3P/Znaj/pB38W1b3/8V3/d+4mvX3WL/673LP9V/4u/4Pdvqff//6L7h2/XurVv9FK/tvO3H9"
    "/6tt9N/zPn4/T/7Pr/LPd3/063d/8hf/8y//7Hf/4W9+94d//l//6q//YDzPiUFllffZ49cqZfxqdTy/yvPsfC3np2WO8/2n7Po+v+asz68TsMavWdv56ag1v5u9jvNPH+/5p9d1/rac1/Tzy9nzs8"
    "J7l1rP1097+aNWzjusvHivl3fJhc7fzfPKpz/n+9rOy+s+X+v54eorL6st/7Q28h9PrvNp9Xlylbpyq/UZ+YvzEOfyz8xbnAf99Zlv7mGsc0Pl/GG+f/t54dvPfZT8ZX/OjbSV+3963r+zGu8+L3vH"
    "k1vI+8/zDqNlbXjQ51c/3+z3PE5hWd6WS9S8uLWWC/Xc3y65Wn73Ofc3Zx7jbT1rdG6y1trz+KXm6rmsz/nu1/fNXddzl7vzjm8u/uRydZ+f9idrNc6D5evZjrJyVz2Ld5Y/f9hL7ju3OWfef/Kytn"
    "f+8H1YVP5jZavLLjMrkGU4z5pb7318X9rKm4U995hf3HXvK+/Xel60shrvc66wBrt7LIW1y0bVd+bXDyvddp67ZHPdwBUjaw9/1du5iTJiE3Vz9fzNWZm8y6rnUnPnd2OvGPDInmTZBgaR34+hbXLh"
    "s1ssUx1nbY7p5Wcb0/QJjvXHcs4zH4M7r9yL3ThXePObMvPnxwBjMflVGztLmi/HYK7ZfrCoUlm6MvfiuXNoPmPkK6YyH00rhh37X1nWs56V9cnFRs1+nZ++s7OCndvt2ZZa33PD88WY5lO4Xssec4"
    "aygWfZz5u8PEEb52ILOzln5bxpHn+ULHF2Z7NEz3BLC0tXVk55tnTuWNJZwvPw52bbc76eF53bOOZy1q5jaC2b/2QpyrEBbT77OhrnNNt7zIFjeG5jxCDf7NecWf4nb1crR4it6Jj94ni080YLsyox"
    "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"
)


def fno_table(day):
    """{"base": "SYMBOL ...", "log": [[date, "added", "removed"], ...]}: which stocks were in F&O on each day."""
    old = OLD.get("fno") or {}
    if not old.get("base"):
        log = []
        for part in "".join(FNO_CHANGES).split(" | "):
            d, *names = part.split()
            log.append([d, " ".join(n[1:] for n in names if n[0] == "+"), " ".join(n[1:] for n in names if n[0] == "-")])
        old = {"base": " ".join("".join(FNO_START).split()), "log": log}
    on = set(old["base"].split())
    for _, plus, minus in old["log"]:
        on = (on | set(plus.split())) - set(minus.split())
    rows = list(csv.DictReader(io.StringIO(get(FNO_LIST))))
    fresh = {r["name"] for r in rows if r.get("instrument_type") == "FUT" and r.get("segment") == "NFO-FUT"}
    if len(fresh) < 120:
        fresh = {p[1].strip() for p in csv.reader(io.StringIO(get(FNO_LIST_2))) if len(p) > 2 and re.search(r"\d", p[2])}
    fresh = {n for n in fresh if not re.match(r"(NIFTY|BANKNIFTY|FINNIFTY|MIDCPNIFTY|INDIAVIX|SENSEX)", n) and re.fullmatch(r"[A-Z0-9&\-]+", n)}
    if 120 <= len(fresh) <= 500 and len(fresh ^ on) <= 90:
        if fresh != on:
            old["log"].append([day.isoformat(), " ".join(sorted(fresh - on)), " ".join(sorted(on - fresh))])
        print("F&O stocks:", len(fresh), "changes today:", len(fresh ^ on))
    else:
        print("F&O list can't be read today, last copy kept:", len(on))
    return old


def index_past(files):
    """{index name: {day: closing value}} for the indices in BENCH. New days are added from NSE's daily files."""
    old = OLD.get("past") or {}
    if not old.get("days"):
        raw = json.loads(zlib.decompress(base64.b64decode("".join(INDEX_PAST))))
        old = {"days": [dt.date.fromordinal(int(n)).isoformat() for n in np.cumsum(raw["days"])],
               "close": {k: [round(float(v) / 100, 2) for v in np.cumsum(a)] for k, a in raw["close"].items()}}
    table = {k: dict(zip(old["days"], a)) for k, a in old["close"].items()}
    for day, f in files.items():
        for k in BENCH:
            if k.lower() in f:
                table.setdefault(k, {})[day.isoformat()] = f[k.lower()][0]
    days = sorted(set().union(*table.values()))[-900:]
    out = {"days": days, "close": {}}
    for k in BENCH:
        last, line = None, []
        for d in days:
            last = table.get(k, {}).get(d, last)
            line.append(last)
        out["close"][k] = line
    return out


def quads(big, data, days):
    """{sector: one digit for each day}: 1 Leading, 2 Improving, 3 Weakening, 4 Lagging, 0 not known. The same sums as sectors()."""
    close = pd.DataFrame({x[0]: data[x[0]]["Close"] for x in big}).sort_index()
    close = close[close.notna().sum(axis=1) > len(big) * 0.5].iloc[-760:]
    close.index = [x.date() for x in close.index]
    move = close.pct_change(fill_method=None).clip(-0.25, 0.25)
    market = (1 + move.mean(axis=1).fillna(0)).cumprod()
    groups, out = {}, {}
    for x in big:
        groups.setdefault(x[2], []).append(x[0])
    for name, members in groups.items():
        if len(members) < 5:
            continue
        rel = ((1 + move[members].mean(axis=1).fillna(0)).cumprod() / market).ewm(span=5, adjust=False).mean()
        strong = (rel / rel.rolling(50).mean() - 1) * 100
        gain = strong - strong.shift(10)
        code = np.where(strong.isna() | gain.isna(), 0, np.where(gain >= 0, np.where(strong >= 0, 1, 2), np.where(strong >= 0, 3, 4)))
        at = dict(zip(close.index, code))
        out[name] = "".join(str(int(at.get(d, 0))) for d in days)
    return out


def small_float(v):
    """Volumes in 16 bits: 11 bits for the number and 5 for the power of two (at most 0.05% off)."""
    v = np.maximum(np.asarray(v, dtype=np.float64), 0)
    e = np.maximum(np.floor(np.log2(np.maximum(v, 1))).astype(np.int64) - 10, 0)
    m = np.rint(v / 2.0 ** e).astype(np.int64)
    e, m = np.where(m > 2047, e + 1, e), np.where(m > 2047, np.rint(v / 2.0 ** (e + 1)).astype(np.int64), m)
    return (np.minimum(e, 31) << 11 | np.minimum(m, 2047)).astype("<u2")


def planes(a):
    """Numbers stored byte by byte, which packs much smaller."""
    a = np.ascontiguousarray(a)
    return a.view(np.uint8).reshape(-1, a.itemsize).T.tobytes()


def past_file(names, series, days, extra):
    """One packed file with the daily candles of every stock on the given days."""
    place = {d: i for i, d in enumerate(days)}
    head, gaps, closes, body, up, low, vol = [], [], [], [], [], [], []
    for s in names:
        z = series[s]
        a = int(np.searchsorted(z["ord"], days[0].toordinal()))
        b = int(np.searchsorted(z["ord"], days[-1].toordinal(), side="right"))
        at = [k for k in range(a, b) if z["day"][k] in place]
        if not at:
            continue
        o, h, l, c = (z[k][at] for k in "ohlc")
        unit = 5 if not np.any(np.concatenate([o, h, l, c]) % 5) else 1
        day = np.array([place[z["day"][k]] for k in at])
        start = [round(float(e[a - 1]), 1) for e in z["ema"]] if a else []
        stairs, best = [], 0                                    # highest highs before the first day: how far back, and how high
        for back in range(1, min(a, 251) + 1):
            if z["h"][a - back] > best:
                best = int(z["h"][a - back])
                stairs += [back, best]
        book = []                                               # where the Breakout count stands once the 20-day averages can be worked out
        if a:
            e = min(a + WARM - 2, b - 1)
            past = np.flatnonzero(z["hit"][max(0, e - 400):e + 1])[-2:] + max(0, e - 400)
            book = [e - a, int(z["count"][e]), [[int(e - k), int(z["count"][k]), int(z["l"][k]), float(z["v"][k]), int(z["l"][k + 1:e + 1].min()) if k < e else 0, int(z["up"][k:e + 1].all())] for k in past[::-1]]]
        head.append([s, len(at), unit, min(a, 999), start, stairs, book, int(z["up"][a - 1]) if a else 0])
        o, h, l, c = (v // unit for v in (o, h, l, c))
        gaps.append(np.diff(day, prepend=0).astype("<u2"))
        closes.append(np.diff(c, prepend=0).astype("<i4"))
        body.append((o - c).astype("<i4"))
        up.append((h - np.maximum(o, c)).astype("<i4"))
        low.append((np.minimum(o, c) - l).astype("<i4"))
        vol.append(small_float(z["v"][at]))
    top = json.dumps({"v": 1, "days": [d.isoformat() for d in days], "warm": WARM, "stocks": head, **extra(days)}, separators=(",", ":")).encode()
    top += b" " * (-len(top) % 4)
    raw = struct.pack("<I", len(top)) + top + b"".join(planes(np.concatenate(x)) for x in (gaps, closes, body, up, low, vol))
    return gzip.compress(raw, 9, mtime=0)


def all_series(names, data):
    """Prices in paise, averages and Breakout days of every stock."""
    series = {}
    for s in names:
        d = data[s]
        o, h, l, c = (np.rint(d[k].to_numpy(dtype=float) * 100).astype(np.int64) for k in ("Open", "High", "Low", "Close"))
        h, l = np.maximum.reduce([o, h, c]), np.minimum.reduce([o, l, c])
        v, C = d["Volume"].to_numpy(dtype=float), pd.Series(c, dtype=float)
        ema = [C.ewm(span=n, adjust=False).mean().to_numpy() for n in (10,) + EMAS]
        n, prev = np.arange(1, len(c) + 1), np.concatenate([[np.nan], c[:-1]])
        avg, top = pd.Series(v).rolling(20).mean().to_numpy(), pd.Series(h).rolling(252, min_periods=1).max().to_numpy()
        with np.errstate(all="ignore"):                         # the Breakout rules, to count breakouts since EMA 50 crossed EMA 200
            up = (n >= 200) & (ema[2] > ema[4])
            hit = up & (c > ema[1]) & (ema[1] > ema[2]) & (ema[2] > ema[3]) & (v > 2 * avg) & (c * v >= 50e9) & (avg * c >= 5e9) \
                & (2 * c >= h + l) & (c > 0.9 * top) & (c >= 1.06 * prev)
        run = np.cumsum(hit)
        base = np.maximum.accumulate(np.where(up, 0, run))
        day = [x.date() for x in d.index]
        series[s] = {"day": day, "ord": np.array([x.toordinal() for x in day]), "o": o, "h": h, "l": l, "c": c, "v": v, "ema": ema, "hit": hit, "up": up, "count": np.where(up, run - base, 0)}
    return series


# ---------- trades: every buy the final swing rules gave since 1 January 2026 ----------
TRADES_FROM, TRADES_BOOK = dt.date(2026, 1, 1), dt.date(2025, 1, 1)     # first day shown, and the day from which positions are followed
PER_STOCK, COST = 28500, 0.4                                            # rupees in one stock, and all charges in % of the buy value
nice = lambda d: f"{d.day} {d:%b}"


def trade_exit(z, i, lot):
    """One day of an open trade. Returns (price, reason) when it is sold on day i."""
    o, h, l, c = (float(z[k][i]) for k in "ohlc")
    lot["days"] += 1
    low = lot["red"] if lot["red"] is not None and not lot["big"] else None
    at, why = (low, "EMA20") if low is not None and low > lot["sl"] else (lot["sl"], "SL")
    broke = (lambda p: p < at) if why == "EMA20" else (lambda p: p <= at)
    if lot["days"] > 1 and broke(o):                                    # opened below the exit price
        return o, why + " gap"
    if broke(l):
        return at, why
    if h > lot["top"]:
        lot["top"], lot["topday"] = h, z["day"][i]
    for gain, sl in ((10, 0.97), (20, 1.0)):                            # the new stop loss works from the next day
        if gain not in lot["hit"] and h >= lot["buy"] * (1 + gain / 100):
            lot["hit"][gain] = z["day"][i]
            lot["sl"] = lot["buy"] * sl
    if not lot["big"] and h >= lot["buy"] * 1.3:
        lot["big"], lot["hit"][30], lot["red"] = True, z["day"][i], None
    if lot["big"]:
        return (c, "EMA50") if c < z["ema"][2][i] else None
    if c >= z["ema"][1][i]:
        lot["red"] = None
    elif c < o and lot["days"] > 5:
        lot["red"], lot["redday"] = l, z["day"][i]
    return None


def stock_trades(sym, z, market, fno, seen=None):
    """All trades of one stock, one at a time. market(day): was Nifty 500 above its EMA 50. fno(sym, day): was it in F&O."""
    day, o, h, l, c, v = (z[k] for k in ("day", "o", "h", "l", "c", "v"))
    e10, e20 = z["ema"][0], z["ema"][1]
    size = (h - l) / np.maximum(h, 1) * 100
    first = bisect.bisect_left(day, TRADES_BOOK - dt.timedelta(days=150))
    b = p = None
    out, ready, lots, sold = [], {}, {}, {True: -1, False: -1}          # good and weak market buys are followed apart, so a weak one never blocks a good one

    def finish(i, price, why):
        gain = (price - lot["buy"]) / 100 * lot["qty"] - lot["money"] * COST / 100
        out.append({**lot, "end": day[i] if why else None, "price": price, "why": why, "profit": gain, "last": day[i]})

    for i in range(max(first, 11), len(day)):
        for good in (True, False):
            lot = lots.get(good)
            if not lot and ready.get(good) and not lots.get(True) and o[i] <= h[i - 1] * 1.02 and h[i] > h[i - 1] and day[i] >= TRADES_BOOK and not fno(sym, day[i]):
                buy = float(max(o[i], h[i - 1]))
                qty = int(PER_STOCK * 100 // buy)
                if qty:
                    near = [(n, l[i - 1] / e[i - 1] * 100 - 100) for n, e in (("EMA10", e10), ("EMA20", e20))]
                    k = b["i"]
                    lot = lots[good] = {
                        "sym": sym, "sig": day[k], "sigup": (c[k] / c[k - 1] - 1) * 100, "sigvol": float(v[k]) / max(1.0, float(np.mean(v[max(0, k - 19):k + 1]))),
                        "nth": b["n"], "wait": i - 1 - k, "bar": day[i - 1], "part": float(v[i - 1]) / max(1.0, float(v[k])) * 100, "near": min(near, key=lambda q: abs(q[1])),
                        "off": (1 - c[i - 1] / max(h[max(0, i - 252):i])) * 100, "good": good, "start": day[i], "buy": buy, "qty": qty, "money": buy / 100 * qty,
                        "sl0": buy * 0.93, "sl": buy * 0.93, "top": buy, "topday": day[i], "hit": {}, "big": False, "red": None, "redday": None, "days": 0, "old": b["low"] < b["l"]}
            if lot:
                done = trade_exit(z, i, lot)
                if done:
                    finish(i, *done)
                    lots[good], sold[good] = None, i
        up = bool(z["up"][i])
        for q in (b, p):
            if q:
                q["low"] = min(q["low"], int(l[i]))
                q["trend"] = q["trend"] and up
        age = i - b["i"] if b else 0
        tight = bool(b and b["ok"] and 3 <= age <= 60 and b["trend"]
                     and (b["low"] >= b["l"] or p and p["trend"] and p["low"] >= p["l"])
                     and h[i] <= h[i - 1] and l[i] >= l[i - 1] and size[i] <= size[i - 10:i].mean() and v[i] <= v[b["i"]] * 0.6
                     and c[i] >= e20[i] and min(abs(l[i] / e10[i] - 1), abs(l[i] / e20[i] - 1)) <= 0.03)
        if seen is not None and tight:
            seen.append(day[i])
        ready = {}
        if tight:                                                       # after an exit the stock needs a new Breakout
            good = market(day[i])
            ready[good] = b["i"] > (sold[True] if good else max(sold.values()))
        if z["hit"][i]:
            p, b = b, {"i": i, "l": int(l[i]), "low": 1 << 60, "trend": up, "n": int(z["count"][i]), "ok": int(z["count"][i]) <= 4}
    for lot in lots.values():
        if lot:
            finish(len(day) - 1, float(c[-1]), "")
    return out


REASON = {"SL": "Stop loss hit", "SL gap": "Opened below the stop loss", "EMA20": "EMA20 exit", "EMA20 gap": "EMA20 exit at the open", "EMA50": "EMA50 exit", "": "Still open"}


def trade_row(t, about):
    """One trade as plain values, ready for the sheet."""
    rs = lambda x: round(x / 100, 2)
    up = lambda x: round((x / t["buy"] - 1) * 100, 2)
    hit, why = t["hit"], t["why"]
    note = [f"Breakout {nice(t['sig'])} (+{t['sigup']:.1f}%), then a tight candle {t['wait']} trading days later, near {t['near'][0]}."]
    if t["old"]:
        note.append("The Breakout low broke, but the low of the Breakout before it held.")
    if t["days"] == 1 and why.startswith("SL"):
        note.append("Bought and stopped out on the same day.")
    for g, text in ((10, "SL moved to -3%"), (20, "SL moved to the buy price"), (30, "EMA20 exit stopped, EMA50 exit started")):
        if g in hit:
            note.append(f"Touched +{g}% on {nice(hit[g])}: {text}.")
    if why.startswith("EMA20"):
        note.append(f"Red candle of {nice(t['redday'])} closed below EMA20 and its low broke.")
    elif why == "EMA50":
        note.append("Closed below EMA50, sold at the close.")
    elif why == "SL gap":
        note.append("Gap down, so it was sold at the open price.")
    elif why == "SL":
        note.append("The moved SL hit." if 10 in hit else "The 7% SL hit.")
    elif not why:
        note.append(f"Holding. Red candle of {nice(t['redday'])} closed below EMA20: sell if {rs(t['red']):,.2f} breaks." if t["red"] is not None
                    else "Holding. Sell when a day closes below EMA50, or at the SL." if t["big"] else "Holding. The SL is active.")
    if not t["good"]:
        note.append("WEAK MARKET: Nifty 500 was below its EMA50, so your rules say no buy.")
    name, sector = about
    return {"sym": t["sym"], "name": name, "sector": sector, "status": "OPEN" if not why else "PROFIT" if t["profit"] > 0 else "LOSS", "market": "Good" if t["good"] else "WEAK",
            "start": t["start"].isoformat(), "buy": rs(t["buy"]), "qty": t["qty"], "money": round(t["money"], 2), "sl0": rs(t["sl0"]), "sl": rs(t["sl"]),
            "end": t["end"].isoformat() if t["end"] else "", "price": rs(t["price"]), "last": t["last"].isoformat(), "pct": up(t["price"]), "profit": round(t["profit"], 2), "days": t["days"], "why": REASON[why],
            "top": rs(t["top"]), "toppct": up(t["top"]), "topday": t["topday"].isoformat(), "sig": t["sig"].isoformat(), "sigup": round(float(t["sigup"]), 2), "sigvol": round(t["sigvol"], 1), "nth": t["nth"],
            "bar": t["bar"].isoformat(), "wait": t["wait"], "part": round(t["part"]), "off": round(float(t["off"]), 1), "rr": round(t["profit"] / (t["money"] * 0.07), 2), "note": " ".join(note)}


def all_trades(series, rows, past, fno, old, today):
    """Every trade bought since TRADES_FROM. Older years than the last one are kept as they were, and so are stocks without fresh prices."""
    days, five = past["days"], pd.Series(past["close"]["Nifty 500"], dtype=float)
    above = list(five > five.ewm(span=50, adjust=False).mean())
    market = lambda d: above[max(0, bisect.bisect_right(days, d.isoformat()) - 1)]
    base, moves = set(fno["base"].split()) if fno else set(), {}
    for d, plus, minus in (fno or {}).get("log", []):
        for text, yes in ((plus, True), (minus, False)):
            for s in text.split():
                moves.setdefault(s, []).append((d, yes))

    def in_fno(s, d):
        on = s in base
        for day, yes in moves.get(s, ()):
            if day <= d.isoformat():
                on = yes
        return on

    about, out = {x[0]: (x[1], x[2]) for x in rows}, []
    frozen = f"{today.year - 1}-01-01"
    for s, z in series.items():
        out += [trade_row(t, about[s]) for t in stock_trades(s, z, market, in_fno) if t["start"] >= max(TRADES_FROM, dt.date(today.year - 1, 1, 1))]
    out += [t for t in old if t["start"] < frozen or t["sym"] not in series]
    return sorted(out, key=lambda t: (t["start"], t["sym"]))


# ---------- the three trade lists: at most 3 stocks open, at most 5 stocks open, and all setups ----------
TRADE_LISTS = {"max3": ("Max 3", 3), "max5": ("Max 5", 5), "all": ("All setups", 10 ** 6)}
LISTS_START = "trade-lists-start.json"                                  # trades of 2016 to 23 December 2026, from the final backtest. Never changes
LIST_COLS = ["sym", "name", "start", "buy", "qty", "end", "price", "why", "days", "sig", "big", "profit", "last", "ref"]
LIST_WHY = {"SL": "7% SL hit", "EMA20": "EMA20 exit", "EMA50": "EMA50 exit"}
LIST_REDO = 3                                                                # the last days are worked out again on every run, in case a price came late


def list_rules(past, fno):
    """market(day): did Nifty 500 close above its EMA 50. in_fno(sym, day): was the stock in F&O."""
    days, five = past["days"], pd.Series(past["close"]["Nifty 500"], dtype=float)
    above = list(five > five.ewm(span=50, adjust=False).mean())
    base, moves = set(fno["base"].split()), {}
    for d, plus, minus in fno.get("log", []):
        for text, yes in ((plus, True), (minus, False)):
            for s in text.split():
                moves.setdefault(s, []).append((d, yes))

    def in_fno(s, d):
        on = s in base
        for day, yes in moves.get(s, ()):
            if day <= d.isoformat():
                on = yes
        return on

    return (lambda d: above[max(0, bisect.bisect_right(days, d.isoformat()) - 1)]), in_fno


def new_lot(z, i, sym, buy, qty):
    """A trade bought on day i, before its first day is checked. buy is in paise."""
    return {"sym": sym, "start": z["day"][i], "buy": buy, "qty": qty, "sl": buy * 0.93, "top": buy, "topday": z["day"][i], "hit": {}, "big": False, "red": None, "redday": None, "days": 0}


def stock_setups(sym, z, in_fno, start, end):
    """Every buy the rules allow from start to end, whether the stock is held or not. Market and free places are checked later."""
    day, o, h, l, c, v = (z[k] for k in ("day", "o", "h", "l", "c", "v"))
    e10, e20 = z["ema"][0], z["ema"][1]
    size = (h - l) / np.maximum(h, 1) * 100
    b, p, out = None, None, []
    for i in range(max(11, bisect.bisect_left(day, start - dt.timedelta(days=600))), len(day)):
        if day[i] > end:
            break
        if b and b["tight"] and day[i] >= start and o[i] <= h[i - 1] * 1.02 and h[i] > h[i - 1] and not in_fno(sym, day[i]):
            buy = float(max(o[i], h[i - 1]))
            qty = int(PER_STOCK * 100 // buy)
            if qty:
                off = (1 - c[i - 1] / max(h[max(0, i - 252):i])) * 100
                out.append({"i": i, "sym": sym, "buy": buy, "qty": qty, "day": day[i], "bar": day[i - 1], "sig": day[b["i"]], "off": float(off)})
        up = bool(z["up"][i])
        for q in (b, p):
            if q:
                q["low"] = min(q["low"], int(l[i]))
                q["trend"] = q["trend"] and up
        if b:
            b["tight"] = bool(b["ok"] and 3 <= i - b["i"] <= 60 and b["trend"] and (b["low"] >= b["l"] or p and p["trend"] and p["low"] >= p["l"])
                              and h[i] <= h[i - 1] and l[i] >= l[i - 1] and size[i] <= size[i - 10:i].mean() and v[i] <= v[b["i"]] * 0.6
                              and c[i] >= e20[i] and min(abs(l[i] / e10[i] - 1), abs(l[i] / e20[i] - 1)) <= 0.03)
        if z["hit"][i]:
            p, b = b, {"i": i, "l": int(l[i]), "low": 1 << 60, "trend": up, "ok": int(z["count"][i]) <= 4, "tight": False}
    return out


def follow(t, z, end):
    """Works out one trade again from its buy day up to end. Fills in the exit, or the last price when it is still open."""
    i = bisect.bisect_left(z["day"], dt.date.fromisoformat(t["start"]))
    if i >= len(z["day"]) or z["day"][i] > end:
        return t
    close = float(z["c"][i]) / 100
    if t["ref"] and abs(close / t["ref"] - 1) > 0.02:                   # a split or bonus after the buy changed all older prices
        f = close / t["ref"]
        t["buy"], t["qty"] = round(t["buy"] * f, 2), max(1, round(t["qty"] / f))
    t["ref"] = round(close, 2)
    lot, done, k = new_lot(z, i, t["sym"], t["buy"] * 100, t["qty"]), None, i
    for k in range(i, len(z["day"])):
        if z["day"][k] > end:
            k -= 1
            break
        done = trade_exit(z, k, lot)
        if done:
            break
    price, why = done or (float(z["c"][k]), "")
    base = why.replace(" gap", "")
    text = ("SL at cost hit" if 20 in lot["hit"] else "SL at -3% hit") if base == "SL" and 10 in lot["hit"] else LIST_WHY.get(base, "")
    t.update(end=z["day"][k].isoformat() if done else "", price=round(price / 100, 2), why=text, days=lot["days"], big=int(lot["big"]), last=z["day"][k].isoformat(), at_close=base == "EMA50",
             profit=round((price / 100 - t["buy"]) * t["qty"] - t["buy"] * t["qty"] * COST / 100, 2))
    return t


def one_list(trades, setups, series, market, places, cut, end):
    """Goes on from the trades before the day cut. Sales come first. If there are more buys than free places, the stock nearest to its 52-week high is bought first."""
    c = cut.isoformat()
    keep = [t for t in trades if t["start"] < c]
    for t in keep:                                                      # open trades, and trades sold on the days that are worked out again
        if not t["end"] or t["end"] >= c:
            if t["sym"] in series:
                follow(t, series[t["sym"]], end)
            elif t["last"] < (end - dt.timedelta(days=30)).isoformat():
                t.update(end=t["last"], why="No prices any more")       # left NSE or got a new symbol: free its place
    sold, day = {}, {}
    for t in keep:
        if t["end"]:
            sold[t["sym"]] = max(sold.get(t["sym"], ""), t["end"])
    for s in setups:
        day.setdefault(s["day"], []).append(s)
    for d in sorted(day):
        now = d.isoformat()
        # sold at the close (EMA50): the place is free from the next day. Any other sale frees it on the same day
        held = {t["sym"] for t in keep if not t["end"] or t["end"] > now or t["end"] == now and t.get("at_close")}
        for new in sorted(day[d], key=lambda s: s["off"]):
            s = new["sym"]
            if len(held) >= places:
                break
            if s in held or not market(new["bar"]) or new["sig"].isoformat() <= sold.get(s, ""):      # after an exit the stock needs a new Breakout
                continue
            t = follow({"sym": s, "name": "", "start": now, "buy": round(new["buy"] / 100, 2), "qty": new["qty"], "sig": new["sig"].isoformat(), "ref": None}, series[s], end)
            keep.append(t)
            if t["end"]:
                sold[s] = t["end"]
            if t["end"] != now:
                held.add(s)
    return keep


def trade_lists(series, rows, past, fno, today):
    """{"upto": day, "max3": [trades], "max5": [...], "all": [...]}: the finished past, continued with every new day."""
    with open(LISTS_START) as f:
        start = json.load(f)
    saved = json.loads(branch_file("trade-lists.json") or b"{}")
    was = saved if saved.get("upto", "") >= start["upto"] and all(k in saved for k in TRADE_LISTS) else start
    market, in_fno = list_rules(past, fno)
    done = [d for d in past["days"] if d <= was["upto"]][-LIST_REDO:]
    cut = max(dt.date.fromisoformat(done[0]), dt.date.fromisoformat(start["upto"]) + dt.timedelta(days=1)) if done else dt.date.fromisoformat(start["upto"]) + dt.timedelta(days=1)
    setups = [x for s, z in series.items() for x in stock_setups(s, z, in_fno, cut, today)]
    names, out = {x[0]: x[1] for x in rows}, {"upto": max(today.isoformat(), was["upto"]), "cols": LIST_COLS}
    for k, (_, places) in TRADE_LISTS.items():
        trades = one_list([dict(zip(was["cols"], t)) for t in was[k]], setups, series, market, places, cut, today)
        for t in trades:
            t["name"] = t["name"] or names.get(t["sym"], "")
        out[k] = [[t.get(x) for x in LIST_COLS] for t in sorted(trades, key=lambda t: (t["start"], t["sym"]))]
    return out


def last_lists():
    """The lists of the last good run, used when today's can't be worked out."""
    saved = json.loads(branch_file("trade-lists.json") or b"{}")
    return saved if all(k in saved for k in ("upto", "cols", *TRADE_LISTS)) else None


def list_sums(lists):
    """The totals of the three lists, for the page."""
    out = {"upto": lists["upto"]}
    for k in TRADE_LISTS:
        ts = [dict(zip(lists["cols"], t)) for t in lists[k]]
        done, still = [t for t in ts if t["end"]], [t for t in ts if not t["end"]]
        win = sum(t["profit"] > 0 for t in done)
        out[k] = {"n": len(ts), "open": len(still), "win": win, "loss": len(done) - win, "booked": round(sum(t["profit"] for t in done)), "paper": round(sum(t["profit"] for t in ts)) - round(sum(t["profit"] for t in done))}
    return out


def list_sheets(book, lists):
    """Adds the sheets Max 3, Max 5 and All setups to the Excel file, newest buy on top."""
    from openpyxl.styles import Alignment, Font, PatternFill
    head = [("Stock", 15), ("Status", 10), ("Profit ₹", 12), ("Price move %", 10), ("Buy date", 13), ("Buy price", 11), ("Sell date", 13), ("Sell or last price", 12), ("Why sold", 20), ("Qty", 8), ("Days held", 8), ("Breakout date", 13), ("Touched +30%", 10), ("Company", 38)]
    ink, bg = {"PROFIT": "0B7A52", "LOSS": "C0392B", "OPEN": "1F63B5"}, PatternFill("solid", fgColor="E3EFE9")
    text, total = {"max3": "at most 3 stocks open at one time", "max5": "at most 5 stocks open at one time", "all": "every good-market setup, with no limit on places"}, list_sums(lists)
    day, words = lambda x: dt.date.fromisoformat(x) if x else None, (1, 2, 9, 13, 14)               # words: the columns with text
    for n, (k, (name, _)) in enumerate(TRADE_LISTS.items(), 1):
        w, a = book.create_sheet(name, n), total[k]
        w["A1"], w["A1"].font = f"{name}: {text[k]}", Font(name="Calibri", bold=True, size=14)
        w["A2"] = f"{a['n']:,} trades since 2016: {a['win']:,} won, {a['loss']:,} lost, {a['open']} open. Profit ₹{(a['booked'] + a['paper']) / 1e5:.2f} lakh after {COST}% charges, with about ₹{PER_STOCK:,} in each trade. Past prices, not real orders."
        for i, (h, wide) in enumerate(head, 1):
            x = w.cell(3, i, h)
            x.font, x.fill, x.alignment = Font(name="Calibri", bold=True), bg, Alignment(wrap_text=True, vertical="top", horizontal="left" if i in words else "right", indent=int(i in words[2:]))
            w.column_dimensions[x.column_letter].width = wide
        for r, t in enumerate((dict(zip(lists["cols"], t)) for t in reversed(lists[k])), 4):
            status = "OPEN" if not t["end"] else "PROFIT" if t["profit"] > 0 else "LOSS"
            for i, v in enumerate((t["sym"], status, t["profit"], t["price"] / t["buy"] - 1, day(t["start"]), t["buy"], day(t["end"]), t["price"], t["why"] or "Still open", t["qty"], t["days"], day(t["sig"]), "Yes" if t["big"] else "No", t["name"]), 1):
                x = w.cell(r, i, v)
                x.alignment = Alignment(horizontal="left" if i in words else "right", indent=int(i in words[2:]))
                if i in (2, 3, 4):
                    x.font = Font(name="Calibri", color=ink[status], bold=i == 2)
                if i in (3, 4, 5, 6, 7, 8, 12):
                    x.number_format = {3: "+#,##0;-#,##0;0", 4: "+0.0%;-0.0%;0.0%", 6: "#,##0.00", 8: "#,##0.00"}.get(i, "d mmm yyyy")
        w.freeze_panes, w.auto_filter.ref = "B4", f"A3:N{len(lists[k]) + 3}"


# ---------- the tradesheet: one Excel file with a sheet for every year, grouped by month ----------
SHEET = [   # heading, field, width, kind
    ("No.", "no", 6, "int"), ("Stock", "sym", 15, ""), ("Status", "status", 10, ""), ("Market", "market", 10, ""), ("Buy date", "start", 12, "date"), ("Buy price", "buy", 11, "rs"), ("Qty", "qty", 7, "int"),
    ("Invested ₹", "money", 12, "rs0"), ("SL now", "sl", 11, "rs"), ("Exit date", "end", 12, "date"), ("Exit or last price", "price", 12, "rs"), ("Profit ₹", "profit", 12, "pl"), ("Profit %", "pct", 10, "pct"),
    ("Days held", "days", 8, "int"), ("Exit reason", "why", 25, ""), ("Highest price", "top", 11, "rs"), ("Highest gain %", "toppct", 11, "pct"), ("Highest on", "topday", 12, "date"), ("First SL", "sl0", 11, "rs"),
    ("Profit in R", "rr", 9, "r"), ("Breakout date", "sig", 12, "date"), ("Breakout day %", "sigup", 11, "pct"), ("Breakout volume ×", "sigvol", 11, "x"), ("Breakout no.", "nth", 10, "int"),
    ("Tight candle date", "bar", 12, "date"), ("Wait (days)", "wait", 9, "int"), ("Volume vs Breakout %", "part", 11, "int"), ("Below 52W high %", "off", 11, "x"), ("Sector", "sector", 24, ""), ("Company", "name", 34, ""), ("Remarks", "note", 110, "")]
MONTHS = "January February March April May June July August September October November December".split()


def sums(part):
    """Totals of some trades: count, open, winners, losers, booked profit, open profit."""
    done, still = [t for t in part if t["end"]], [t for t in part if not t["end"]]
    win = sum(t["profit"] > 0 for t in done)
    return {"n": len(part), "open": len(still), "win": win, "loss": len(done) - win, "rate": win / len(done) if done else None, "booked": round(sum(t["profit"] for t in done)), "paper": round(sum(t["profit"] for t in still))}


def by_month(part):
    out = {}
    for t in part:
        out.setdefault(int(t["start"][5:7]), []).append(t)
    return sorted(out.items(), reverse=True)


def most_open(part):
    """The most stocks held on one day."""
    steps = sorted([(t["start"], 1) for t in part] + [(t["end"], -1) for t in part if t["end"]], key=lambda x: (x[0], -x[1]))
    now = best = 0
    for _, s in steps:
        now += s
        best = max(best, now)
    return best


def tradesheet(trades, path, made, lists=None):
    try:
        import openpyxl
    except ImportError:
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl"], check=True)
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter as col
    fill = lambda c: PatternFill("solid", fgColor=c)
    INK, NAVY, BAND, LINE = "15242B", "12323D", "D5E6EA", Side(style="thin", color="D3DDE0")
    GREEN, RED, BLUE = ("0B6B43", "E0F4EA"), ("B3261E", "FBE6E4"), ("0F5AA8", "DFEDFC")
    base, right, left, mid = Font(name="Arial", size=10, color=INK), Alignment(horizontal="right", vertical="top"), Alignment(vertical="top", wrap_text=False), Alignment(horizontal="center", vertical="center", wrap_text=True)
    form = {"int": "0", "rs": "#,##0.00", "rs0": "#,##0", "pl": "+#,##0;-#,##0;0", "pct": '+0.0"%";-0.0"%"', "x": "0.0", "r": "+0.0;-0.0;0.0", "date": "dd-mmm-yy"}
    day = lambda s: dt.date.fromisoformat(s) if s else None
    book, last = Workbook(), max((t["last"] for t in trades), default="")
    years = sorted({t["start"][:4] for t in trades}, reverse=True) or [str(TRADES_FROM.year)]

    def put(w, r, c, v, bold=False, color=INK, bg=None, size=10, kind=None, how=None):
        x = w.cell(r, c, v)
        x.font = Font(name="Arial", size=size, bold=bold, color=color)
        if bg:
            x.fill = fill(bg)
        if kind:
            x.number_format = form[kind]
        if how:
            x.alignment = how
        return x

    def heads(w, r, names):
        for i, n in enumerate(names, 1):
            put(w, r, i, n, True, "FFFFFF", NAVY, how=mid)
        w.row_dimensions[r].height = 32

    def rows_of(w, r, part, month=None):
        for t in part:
            text, soft = BLUE if not t["end"] else GREEN if t["profit"] > 0 else RED
            for i, (_, k, _, kind) in enumerate(SHEET, 1):
                v = day(t[k]) if kind == "date" else t[k]
                x = w.cell(r, i, v)
                x.font, x.alignment, x.border = base, right if kind else left, Border(bottom=LINE)
                if kind:
                    x.number_format = form[kind]
                if k in ("status", "profit", "pct"):
                    x.font = Font(name="Arial", size=10, bold=True, color=text)
                if k == "status" or not t["end"]:
                    x.fill = fill(soft)
                if k == "market" and v == "WEAK":
                    x.font, x.fill = Font(name="Arial", size=10, bold=True, color="7A4B00"), fill("FFE3A8")
                if k == "sym":
                    x.font = Font(name="Arial", size=10, bold=True, color=INK)
            if month:
                w.row_dimensions[r].outlineLevel = 1
            r += 1
        return r

    def trade_page(w, title, note, tab):
        w.sheet_properties.tabColor, w.sheet_view.showGridLines, w.sheet_properties.outlinePr.summaryBelow = tab, False, False
        put(w, 1, 1, title, True, size=16)
        put(w, 2, 1, note, color="4A5F67")
        heads(w, 3, [c[0] for c in SHEET])
        for i, c in enumerate(SHEET, 1):
            w.column_dimensions[col(i)].width = c[2]
        w.freeze_panes = "C4"

    # summary
    s = book.active
    s.title = "Summary"
    s.sheet_properties.tabColor, s.sheet_view.showGridLines = "E3B341", False
    put(s, 1, 1, "Final Swing Strategy: tradesheet", True, size=16)
    put(s, 2, 1, f"Every buy the rules gave since 1 January 2026. Prices up to {day(last):%d %b %Y}. File made on {made}." if last else "No trades yet.", color="4A5F67")
    put(s, 3, 1, f"Each trade uses ₹{PER_STOCK:,} and {COST}% charges. This page counts every buy since 1 January 2026, in good and weak markets. The sheets Max 3, Max 5 and All setups follow your rules since 2016. Worked out from past prices, not real orders.", color="4A5F67")
    r, names = 5, ["Month of buying", "Trades", "Open", "Winners", "Losers", "Win rate", "Booked profit ₹", "Open profit ₹", "Total ₹", "Good market ₹", "Weak market ₹"]

    def line(r, label, part, bold=False, bg=None):
        a = sums(part)
        good, weak = (sums([t for t in part if t["market"] == m]) for m in ("Good", "WEAK"))
        vals = [label, a["n"], a["open"], a["win"], a["loss"], a["rate"], a["booked"], a["paper"], a["booked"] + a["paper"], good["booked"] + good["paper"], weak["booked"] + weak["paper"]]
        for i, v in enumerate(vals, 1):
            x = put(s, r, i, v, bold, GREEN[0] if i > 6 and v and v > 0 else RED[0] if i > 6 and v and v < 0 else INK, bg, how=left if i == 1 else right)
            x.border = Border(bottom=LINE)
            x.number_format = "0%" if i == 6 else "+#,##0;-#,##0;0" if i > 6 else "0"

    for y in years:
        part = [t for t in trades if t["start"][:4] == y]
        put(s, r, 1, y, True, size=14)
        heads(s, r + 1, names)
        r += 2
        for m, some in by_month(part):
            line(r, MONTHS[m - 1], some)
            r += 1
        line(r, f"Total {y}", part, True, BAND)
        r += 2
        for label, m in (("Only good market (as your rules say)", "Good"), ("Only weak market (rules say no buy)", "WEAK")):
            line(r, label, [t for t in part if t["market"] == m], True)
            r += 1
        most = most_open([t for t in part if t["market"] == "Good"])
        put(s, r, 1, f"Most good-market stocks open on one day: {most}. Taking all of them would need about ₹{most * PER_STOCK / 1e5:.1f} lakh at once.", color="4A5F67")
        r += 3
        put(s, r, 1, f"How the {y} trades ended", True, size=12)
        heads(s, r + 1, ["Exit reason", "Trades", "Winners", "Average profit %", "Profit ₹"])
        r += 2
        for why in [w for w in dict.fromkeys(REASON.values()) if any(t["why"] == w for t in part)]:
            some = [t for t in part if t["why"] == why]
            for i, (v, f) in enumerate(((why, None), (len(some), "0"), (sum(t["profit"] > 0 for t in some), "0"), (round(sum(t["pct"] for t in some) / len(some), 1), form["pct"]), (round(sum(t["profit"] for t in some)), "+#,##0;-#,##0;0")), 1):
                x = put(s, r, i, v, how=left if i == 1 else right)
                x.border = Border(bottom=LINE)
                if f:
                    x.number_format = f
            r += 1
        r += 2
    for i, n in enumerate((38, 10, 10, 15, 12, 12, 15, 15, 14, 15, 15), 1):
        s.column_dimensions[col(i)].width = n
    s.freeze_panes = "B5"

    # open trades, then one sheet for each year
    still = sorted((t for t in trades if not t["end"]), key=lambda t: t["start"], reverse=True)
    w = book.create_sheet("Open trades")
    trade_page(w, f"Open trades: {len(still)}", "Trades not sold yet. The last price is the latest closing price. SL now is the stop loss for the next day.", "2F7FD6")
    rows_of(w, 4, still)
    for y in years:
        part = [t for t in trades if t["start"][:4] == y]
        w = book.create_sheet(y)
        trade_page(w, f"All trades bought in {y}: {len(part)}", "Newest month on top. Blue: open. Green: profit. Red: loss. Amber WEAK: Nifty 500 was below its EMA50, so the rules say no buy.", "1E9E6A")
        r = 4
        for m, some in by_month(part):
            a = sums(some)
            text = f"{MONTHS[m - 1]} {y}    {a['n']} trades, {a['open']} open, {a['win']} won, {a['loss']} lost"
            for i in range(1, len(SHEET) + 1):
                put(w, r, i, None, True, bg=BAND)
            put(w, r, 1, text, True, bg=BAND, size=12)
            total = a["booked"] + a["paper"]
            put(w, r, 12, total, True, GREEN[0] if total >= 0 else RED[0], BAND, 12, "pl", right)
            w.row_dimensions[r].height = 24
            r = rows_of(w, r + 1, sorted(some, key=lambda t: (t["start"], t["sym"]), reverse=True), m)
        w.auto_filter.ref = f"A3:{col(len(SHEET))}{r - 1}"

    g = book.create_sheet("How to read")
    g.sheet_view.showGridLines, g.column_dimensions["A"].width, g.column_dimensions["B"].width = False, 26, 120
    put(g, 1, 1, "How to read this file", True, size=16)
    for r, (a, b) in enumerate(GUIDE, 3):
        put(g, r, 1, a, True, how=left)
        put(g, r, 2, b, how=Alignment(vertical="top", wrap_text=True))
    if lists:
        list_sheets(book, lists)
    book.save(path)


GUIDE = [("Max 3, Max 5, All setups", "Good-market trades since 2016. Max 3 never holds more than 3 stocks, Max 5 never more than 5. When a place is free, the stock nearest to its 52-week high is bought. All setups has no limit. Up to 23 December 2026 they come from the final backtest, then new days are added daily."),
    ("Test part ended", "The backtest ran in 3 parts. Trades still open at the end of a part were closed on that day."), ("Status", "OPEN: not sold yet. PROFIT or LOSS: sold, after charges."), ("Market", "Good: Nifty 500 closed above its EMA50 on the evening before the buy. WEAK: it closed below, so your rules say no buy. Weak trades are listed only for study."),
    ("Buy price", "The high of the tight candle, crossed on the next trading day. If the stock opened above it, the open price. If it opened more than 2% above, there was no buy."), ("Qty", f"₹{PER_STOCK:,} divided by the buy price, rounded down. A stock that costs more than this for one share is left out."),
    ("First SL and SL now", "The first SL is 7% below the buy price. After +10% it moves to 3% below the buy price. After +20% it moves to the buy price. Each move works from the next day."),
    ("EMA20 exit", "Used before +30%, and only after the first 5 days. A red candle closes below EMA20, then its low breaks. Cancelled if a day closes back above EMA20."), ("EMA50 exit", "Used after +30%. A day closes below EMA50, sold at that close."),
    ("Profit ₹", f"After {COST}% charges on the buy value. For an open trade it is the profit at the last closing price."), ("Profit in R", "Profit divided by the first risk, which is 7% of the money invested. +2 means twice the risk was earned."),
    ("Breakout no.", "Which Breakout it was since EMA50 crossed above EMA200. Only the first 4 are used."), ("Same stock twice", "A stock is not bought again while its trade is open. After an exit it needs a new Breakout. A weak market trade never blocks a good market trade."),
    ("Same-day stop", "Daily candles don't show what came first inside a day. If the SL price was touched on the buy day, it is counted as a stop loss."), ("Limits", "Past results only. Companies that left NSE are missing, prices are adjusted for splits, and real buying prices can differ. This is not investment advice.")]


def trade_csv(trades, year):
    """The same trades of one year as plain text, for a Google Sheet that updates itself."""
    f = io.StringIO()
    w = csv.writer(f, lineterminator="\n")
    w.writerow([c[0] for c in SHEET])
    for m, some in by_month([t for t in trades if t["start"][:4] == year]):
        a = sums(some)
        w.writerow([f"{MONTHS[m - 1]} {year}", f"{a['n']} trades", f"{a['open']} open", f"{a['win']} won", f"{a['loss']} lost", "", "", "", "", "", "", a["booked"] + a["paper"]] + [""] * (len(SHEET) - 12))
        for t in sorted(some, key=lambda t: (t["start"], t["sym"]), reverse=True):
            w.writerow([t[c[1]] for c in SHEET])
    return f.getvalue()


def make_trades(series, rows, past, fno, today, folder):
    """Works out all trades and writes the files. Returns ({file name: path}, short summary for the page)."""
    old = json.loads(branch_file("trades.json") or b"[]")
    trades = all_trades(series, rows, past, fno, old, today)
    lists = attempt("Three trade lists", lambda: trade_lists(series, rows, past, fno, today), None) or attempt("Last good trade lists", last_lists, None) or None
    seq = Counter()
    for t in trades:
        seq[t["start"][:4]] += 1
        t["no"] = seq[t["start"][:4]]
    made = {n: os.path.join(folder, n) for n in ("trades.json", "Tradesheet.xlsx", *(f"trades-{y}.csv" for y in seq))}
    with open(made["trades.json"], "w") as f:
        json.dump(trades, f, separators=(",", ":"))
    for y in seq:
        with open(made[f"trades-{y}.csv"], "w", encoding="utf-8") as f:
            f.write(trade_csv(trades, y))
    tradesheet(trades, made["Tradesheet.xlsx"], f"{dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30))):%d %b %Y, %H:%M}", lists)
    if lists:
        made["trade-lists.json"] = os.path.join(folder, "trade-lists.json")
        with open(made["trade-lists.json"], "w") as f:
            json.dump(lists, f, separators=(",", ":"), ensure_ascii=False)
    good = [t for t in trades if t["market"] == "Good"]
    brief = {"years": sorted(seq, reverse=True), "last": max((t["last"] for t in trades), default=""), "all": sums(trades), "good": sums(good), "weak": sums([t for t in trades if t["market"] != "Good"])}
    if lists:
        brief["lists"] = list_sums(lists)
        print("Trade lists up to", lists["upto"] + ":", ", ".join(f"{n} {len(lists[k])}" for k, (n, _) in TRADE_LISTS.items()))
    print("Trades:", len(trades), "open:", brief["all"]["open"])
    return made, brief


def past_scans(names, data, big, series):
    """Writes days-1.bin (the last year) and days-2.bin (the year before)."""
    seen = Counter(x.date() for r in big for x in data[r[0]].index[-560:])
    days = sorted(d for d, n in seen.items() if n > len(big) * 0.4)
    past = OLD["past"]
    five = pd.Series(past["close"]["Nifty 500"], index=past["days"], dtype=float)
    line = five.ewm(span=50, adjust=False).mean()

    def extra(part):
        keys = [d.isoformat() for d in part]
        spot = [bisect.bisect_right(past["days"], k) - 1 for k in keys]
        look = lambda t: [round(float(t[i]), 2) if i >= 0 and t[i] else None for i in spot]
        return {"index": {k: look(a) for k, a in past["close"].items()}, "ema50": look(list(line)), "quad": quads(big, data, part)}

    folder = os.path.dirname(OUT) or "."
    made = {}
    for name, part in (("days-1.bin", days[-YEAR - WARM:]), ("days-2.bin", days[-2 * YEAR - WARM:-YEAR])):
        if len(part) > 100:
            packed = past_file(names, series, part, extra)
            made[name] = os.path.join(folder, name)
            with open(made[name], "wb") as f:
                f.write(packed)
            print("  ", name, part[0], "to", part[-1], os.path.getsize(made[name]) // 1024, "KB")
    return made


def git(*a, text=None, raw=False):
    who = {**os.environ, **{f"GIT_{x}_{y}": c for x in ("AUTHOR", "COMMITTER") for y, c in (("NAME", "history-bot"), ("EMAIL", "history-bot@users.noreply.github.com"))}}
    r = subprocess.run(["git", *a], input=text.encode() if text else None, env=who, capture_output=True)
    if r.returncode:
        raise RuntimeError(f"git {a[0]}: {r.stderr.decode('utf-8', 'replace').strip()[-90:]}")
    return r.stdout if raw else r.stdout.decode().strip()


def branch_files():
    """{file name: git id} of what is on the branch "history" now."""
    if not os.environ.get("GITHUB_ACTIONS") or not git("ls-remote", "--heads", "origin", "history"):
        return {}
    git("fetch", "-q", "--depth", "1", "origin", "history")
    return {x.split("\t")[1]: x.split()[2] for x in git("ls-tree", "FETCH_HEAD").splitlines()}


def branch_file(name):
    """The content of one file on the branch "history", or None."""
    at = branch_files().get(name)
    return git("cat-file", "blob", at, raw=True) if at else None


def publish(made):
    """Puts the files on the branch "history" as its only commit, so nothing piles up. A file that wasn't made today stays as it was."""
    if not os.environ.get("GITHUB_ACTIONS"):
        return {}
    tree = {**branch_files(), **{name: git("hash-object", "-w", path) for name, path in made.items()}}
    top = git("mktree", text="".join(f"100644 blob {at}\t{name}\n" for name, at in sorted(tree.items())))
    git("push", "--force", "origin", git("commit-tree", top, "-m", "Past scans and trades") + ":refs/heads/history")
    return made


def main():
    began = time.time()
    now = dt.datetime.now(dt.timezone(dt.timedelta(hours=5, minutes=30)))
    try:
        with open(OUT) as f:
            OLD.update(json.load(f))
    except (OSError, ValueError):
        pass
    old = OLD
    main_name, stocks = stock_list()
    tokens = token_map()
    token = lambda s: next((tokens[s + z] for z in ("", "-BE", "-BZ") if s + z in tokens), None)
    main_set = {r["Symbol"] for r in stocks}
    names_all, shares = attempt("NSE shares", share_names, None) or ({}, set())
    before = {x[0]: x for x in old.get("rows", [])}
    if len(shares) < 1000:                 # NSE's full list can't be read today: use the stocks of the last run
        shares = set(before)
    about = {r["Symbol"]: [r["Company Name"], r["Industry"]] for r in stocks}
    known = {s: k for k, v in SECTOR_OF.items() for s in v.split()}
    for s in sorted(shares - main_set):
        if token(s):
            was = before.get(s, [s, s, "Other"])
            about[s] = [names_all.get(s) or was[1], known.get(s) or was[2]]
    print("NSE shares to screen:", len(about))

    data = download(list(main_set))
    if len(data) < len(main_set) * 0.6:
        sys.exit(f"FAILED: Yahoo gave prices for only {len(data)} of {len(main_set)} stocks")
    try:
        data.update(download([s for s in about if s not in main_set], began + TIME_LIMIT))
    except Exception as e:
        print("  smaller stocks incomplete:", type(e).__name__, str(e)[:100])
    data = {s: drop_unfinished_day(d, now) for s, d in data.items()}
    data = {s: d for s, d in data.items() if len(d) >= 2}
    files_day, shut = attempt("NSE day files", lambda: late_days(data, main_set, now), None) or ({}, [])
    day = Counter(data[s].index[-1].date() for s in main_set if s in data).most_common(1)[0][0]

    rows, skipped = [], []
    for s, (company, sector) in about.items():
        d = data.get(s)
        if d is None or not token(s) or d.index[-1].date() != day:
            skipped.append(s)
            continue
        b = d.iloc[-1]
        bar = [round(float(b[k]), 2) for k in ("Open", "High", "Low", "Close")] + [int(b["Volume"])]
        rows.append([s, company, sector, int(token(s)), bar, state(d.iloc[:-1]), state(d)])
    if old.get("date") == day.isoformat() and len(rows) < len(old.get("rows", [])) * 0.9:
        sys.exit(f"FAILED: prices of {day} for only {len(rows)} stocks. The last copy has {len(old['rows'])}, so it is kept")
    unknown = [x[0] for x in rows if x[2] == "Other"]
    if unknown:
        found = attempt("New sectors", lambda: new_sectors(unknown), {})
        for x in rows:
            x[2] = (found or {}).get(x[0], x[2])
    rows.sort(key=lambda x: -x[4][3] * x[4][4])
    names = [x[0] for x in rows]
    big = [x for x in rows if x[0] in main_set]
    seen = Counter(x.date() for r in big for x in data[r[0]].index[-200:])
    days = sorted(d for d, n in seen.items() if n > len(big) * 0.5)
    rank = strength(names, data)
    for x in rows:
        x += [rank[x[0]], pack_candles(data[x[0]], days[-CANDLES:])]
    groups = {}
    for x in big:
        groups.setdefault(x[2], []).append(x[7][1:])
    group_change = {g: [round(sum(v) / len(v), 2) if (v := [m[i] for m in ms if m[i] is not None]) else None for i in range(3)]
                    for g, ms in groups.items()}
    files = attempt("Index files", lambda: {d: v for d, v in index_history(days).items() if v}, {}) or {}
    table = attempt("NSE indices", lambda: index_table(days, files, index_codes()), old.get("idx"))
    main_indices = indices(days, files)
    sensex = next((x for x in main_indices if x[0] == "Sensex"), None)
    if sensex and not any(x[0] == "Sensex" for x in table):
        c = attempt("Sensex", lambda: [round(float(v), 2) for v in yf.Ticker("^BSESN").history(period="3mo", auto_adjust=False)["Close"].dropna().iloc[-SPARK:]], [])
        table.insert(1, ["Sensex", "major", 99919000, c or [sensex[1]], sensex[2]])
    table = [x for x in table if x[0] != "All NSE stocks"]
    market = attempt("All NSE stocks", lambda: whole_market(names, data, days), None)
    if market:
        at = next((i for i, x in enumerate(table) if x[0] == "India VIX"), len(table))
        table.insert(at, ["All NSE stocks", "major", 0, *market])
    cons = attempt("Index stock lists", lambda: index_stocks(table, main_name, [r["Symbol"] for r in stocks], names_all), old.get("cons")) or {}
    have, part = {x[0] for x in rows}, {}
    for t in tokens:                       # shares of other kinds, such as SME stocks and REITs, end in -SM, -ST, -RR, -IV
        if re.search(r"-(SM|ST|RR|IV)$", t):
            part.setdefault(t[:-3], tokens[t])
    inside = {s for v in cons.values() for s in v.split()}
    more = [[s, int(token(s) or part.get(s)), n] for s, n in sorted(names_all.items()) if s not in have and (token(s) or (s in inside and s in part))]
    fno = attempt("F&O list", lambda: fno_table(day), old.get("fno"))
    past = attempt("Index history", lambda: index_past(files), old.get("past"))
    OLD["past"] = past
    five = pd.Series(past["close"]["Nifty 500"], dtype=float) if past else None
    market = [round(float(five.iloc[-1]), 2), round(float(five.ewm(span=50, adjust=False).mean().iloc[-1]), 2), past["days"][-1]] if past else None
    series = attempt("Candles", lambda: all_series(names, data), {}) or {}
    made, trades = (attempt("Tradesheet", lambda: make_trades(series, rows, past, fno, day, os.path.dirname(OUT) or "."), None) or ({}, OLD.get("trades"))) if series and past and fno else ({}, OLD.get("trades"))
    out = {"v": 11, "shut": shut, "trades": trades, "date": day.isoformat(), "fno": fno or None, "past": past or None, "market": market, "made": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"), "universe": "All NSE stocks", "total": len(about),
           "days": [d.isoformat() for d in days[-CANDLES:]], "indices": main_indices, "groups": group_change, "sectors": sectors(big, data), "rot": attempt("Rotation of stock groups", lambda: rotations(rows, data, cons), {}),
           "idx": table, "world": attempt("Global markets", world_table, old.get("world")),
           "mcx": attempt("MCX", lambda: mcx_table(now.date().isoformat()), old.get("mcx")),
           "ipo": attempt("IPO list", lambda: ipo_table(day, tokens, names_all, data, files_day), old.get("ipo")),
           "main": main_name, "cons": cons, "consday": CONS_DAY[0] or old.get("consday", ""), "more": more or old.get("more", []), "rows": rows}
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(out, f, separators=(",", ":"))
    made = {**made, **(attempt("Past scans", lambda: past_scans(names, data, big, series), {}) or {})}
    if made:
        attempt("Files published", lambda: publish(made), {})
    print("Skipped", len(skipped), skipped[:40])
    print(f"HISTORY SUCCESS: {len(rows)} of {len(about)} stocks, last day {day}, {os.path.getsize(OUT) // 1024} KB, {int(time.time() - began) // 60} minutes")


if __name__ == "__main__":
    main()
