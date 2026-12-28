"""Builds data/history.json: the daily numbers that the Trade Terminal page needs (Version 14).

Runs on GitHub every evening. It uses no login and no secrets.
Prices: Yahoo Finance (daily, split-adjusted). Stock list, index values, index stock lists and IPO list: NSE. MCX contracts: Kite.
The screeners cover every NSE share. Sector averages use the main stocks (Nifty Total Market).
"""
import csv, datetime as dt, io, json, os, re, sys, time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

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
    for sym, *_, sme in found:             # asked again even if already downloaded, because this answer includes splits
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
    out = {"v": 10, "date": day.isoformat(), "made": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"), "universe": "All NSE stocks", "total": len(about),
           "days": [d.isoformat() for d in days[-CANDLES:]], "indices": main_indices, "groups": group_change, "sectors": sectors(big, data), "rot": attempt("Rotation of stock groups", lambda: rotations(rows, data, cons), {}),
           "idx": table, "world": attempt("Global markets", world_table, old.get("world")),
           "mcx": attempt("MCX", lambda: mcx_table(now.date().isoformat()), old.get("mcx")),
           "ipo": attempt("IPO list", lambda: ipo_table(day, tokens, names_all, data), old.get("ipo")),
           "main": main_name, "cons": cons, "consday": CONS_DAY[0] or old.get("consday", ""), "more": more or old.get("more", []), "rows": rows}
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(out, f, separators=(",", ":"))
    print("Skipped", len(skipped), skipped[:40])
    print(f"HISTORY SUCCESS: {len(rows)} of {len(about)} stocks, last day {day}, {os.path.getsize(OUT) // 1024} KB, {int(time.time() - began) // 60} minutes")


if __name__ == "__main__":
    main()
