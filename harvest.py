#!/usr/bin/env python3
"""Daily job-lead harvester.

Pulls public job-board feeds (Greenhouse, Lever, Ashby, SmartRecruiters, Workday,
Amazon), keeps entry-level business roles in his target regions posted in the last
LOOKBACK_DAYS days, and writes data/leads.json + data/leads.csv + data/run_log.json.

Read-only: it only downloads public job listings. Never applies to anything.
"""
import concurrent.futures as cf
import csv
import datetime as dt
import html
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(ROOT, "data")
LOOKBACK_DAYS = int(os.environ.get("LOOKBACK_DAYS", "10"))
NOW = dt.datetime.now(dt.timezone.utc)
UA = {"User-Agent": "Mozilla/5.0 (job-lead-harvester; personal use)", "Accept": "application/json"}

# ----------------------------------------------------------------------------- HTTP

def get(url, data=None, timeout=25, retries=2):
    body = None
    headers = dict(UA)
    if data is not None:
        body = json.dumps(data).encode()
        headers["Content-Type"] = "application/json"
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, data=body, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.loads(r.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as e:
            if e.code in (404, 400, 410, 403):
                return e.code, None
            if attempt == retries:
                return e.code, None
        except Exception:
            if attempt == retries:
                return 0, None
        time.sleep(1.5 * (attempt + 1))
    return 0, None

# ----------------------------------------------------------------------------- FILTERS

INCLUDE = re.compile(r"""(
    coordinator|associate|assistant\ (product|program|project)\ manager|specialist|analyst|
    sales\ development|business\ development|\bsdr\b|\bbdr\b|development\ rep|
    account\ executive|account\ manager|customer\ success|client\ success|implementation|onboarding|
    recruit|sourcer|talent|people\ (ops|operations|partner|coordinator)|\bhr\b|human\ resources|
    product\ manager|\bapm\b|product\ operations|product\ ops|program\ manager|project\ manager|
    operations|\bops\b|strategy|chief\ of\ staff|bizops|revops|revenue|\bgtm\b|go-to-market|
    marketing|growth|lifecycle|crm|partnership|partner|community|events?\b|brand|demand\ gen|
    social\ media|influencer|content\ (and|&)\ events|inside\ sales|sales\ representative|
    solutions?\ (consultant|associate)|deployment|enablement|rotational|new\ grad|early\ career|graduate
)""", re.I | re.X)

EXCLUDE = re.compile(r"""(
    \bsenior\b|\bsr\.?\b|\bstaff\b(?<!of\ staff)|\bprincipal\b|\blead\b|\bhead\b|director|\bvp\b|vice\ president|
    \bchief\b(?!\ of\ staff)|\bii\b|\biii\b|\biv\b|\b[2-5]\b(?=\s*$)|level\ [3-9]|
    engineer|engineering|developer|scientist|research(er)?\b(?!\ coordinator)|architect|
    intern\b|internship|co-op|apprentice|fellow(ship)?\b(?!.*claude)|
    counsel|attorney|paralegal|lawyer|nurse|\brn\b|\blvn\b|physician|clinician|therapist|pharmac|
    technician|mechanic|machinist|driver|warehouse|forklift|janitor|custodian|cook|chef|barista|
    part[-\ ]time|seasonal|temporary|\btemp\b|per\ diem|contract(or)?\b|
    accountant|accounting|payroll|tax\b|audit|actuar|underwrit|loan\ officer|mortgage|
    insurance\ agent|financial\ advisor|wealth\ advisor|security\ officer|guard|
    designer|design\b|illustrator|animator|video\ editor|copywriter|writer|editor|
    data\ engineer|data\ analyst|financial\ analyst|fp&a|security\ analyst|soc\ analyst|credit\ analyst|quant|machine\ learning|\bml\b|\bai\ engineer|devops|\bsre\b|it\ support|help\ ?desk|
    store\ (manager|associate)|enterprise|strategic\ account|hiring\ event|safety|\behs\b|hazmat|data\ center|network\ specialist|propulsion|structures|vulnerab|\bkyc\b|credit\ policy|general\ manager|front\ desk|support\ specialist|robotics\ data|\bgroup\b|technical\ program|security|\baml\b|compliance|licensing|investigat|risk|pricing|banking|\bseo\b|\baeo\b|test\ specialist|manufactur|additive|receivable|payable|supervisor|buyer|planner|procurement|purchasing|quality|clinical|medical|lab\b|laboratory|field\ service|installer|install|\bsite\ |logistics\ specialist|supply\ chain|tax|legal|privacy|trust\ &|fraud|underwriting|claims|retail\ (sales\ )?associate|cashier|stocker|crew\ member|
    call\ center|customer\ service\ representative|collections?\ (agent|specialist)|
    \bmanager\b(?<!account\ manager)(?<!product\ manager)(?<!program\ manager)(?<!project\ manager)(?<!success\ manager)
)""", re.I | re.X)

# Explicitly allow these "manager" titles only when junior/associate
MANAGER_OK = re.compile(r"(associate|junior|jr\.?|entry|new grad|apm|assistant)\b.*\b(manager)|\baccount manager\b|customer success manager", re.I)

# --- Regions. Bay Area + ~2-3h (incl. Sacramento), LA + ~2-3h (incl. San Diego, SB, SLO), NYC, Remote-US.
SF_CITIES = r"""san\ francisco|\bsf\b|bay\ area|oakland|berkeley|emeryville|alameda|richmond,\ ca|el\ cerrito|
    san\ jose|palo\ alto|mountain\ view|sunnyvale|santa\ clara|cupertino|menlo\ park|redwood\ city|redwood\ shores|
    san\ mateo|burlingame|south\ san\ francisco|foster\ city|san\ carlos|belmont|millbrae|san\ bruno|daly\ city|
    milpitas|fremont|newark,\ ca|union\ city|hayward|san\ leandro|pleasanton|dublin,\ ca|livermore|san\ ramon|
    walnut\ creek|concord,\ ca|danville|lafayette,\ ca|orinda|martinez|vallejo|benicia|
    los\ gatos|campbell|saratoga|morgan\ hill|gilroy|santa\ cruz|scotts\ valley|watsonville|
    monterey|carmel(-by-the-sea|,\ ca)|salinas|marina,\ ca|seaside|
    san\ rafael|novato|mill\ valley|sausalito|larkspur|corte\ madera|petaluma|santa\ rosa|sonoma|napa|
    healdsburg|rohnert\ park|fairfield,\ ca|vacaville|
    sacramento|west\ sacramento|davis|woodland,\ ca|roseville|rocklin|folsom|el\ dorado\ hills|
    rancho\ cordova|elk\ grove|citrus\ heights|auburn,\ ca|granite\ bay|lincoln,\ ca|placerville|
    peninsula|silicon\ valley|south\ bay"""
LA_CITIES = r"""los\ angeles|l\.a\.|santa\ monica|venice|marina\ del\ rey|playa\ vista|playa\ del\ rey|culver\ city|
    el\ segundo|hawthorne|manhattan\ beach|hermosa\ beach|redondo\ beach|torrance|gardena|carson(?!\ city)|long\ beach|
    lakewood,\ ca|cerritos|downey|norwalk|whittier|la\ mirada|commerce,\ ca|vernon,\ ca|el\ monte|
    pasadena|glendale|burbank|north\ hollywood|studio\ city|sherman\ oaks|encino|van\ nuys|universal\ city|
    hollywood|west\ hollywood|beverly\ hills|century\ city|westwood|brentwood|malibu|calabasas|
    woodland\ hills|chatsworth|northridge|san\ fernando|valencia|santa\ clarita|lancaster,\ ca|palmdale|
    arcadia|monrovia|alhambra|san\ gabriel|rosemead|west\ covina|covina|pomona|diamond\ bar|walnut,\ ca|
    city\ of\ industry|claremont|azusa|irwindale|
    orange\ county|irvine|newport\ beach|costa\ mesa|santa\ ana|anaheim|tustin|orange,\ ca|fullerton|
    huntington\ beach|lake\ forest|mission\ viejo|laguna|aliso\ viejo|san\ clemente|rancho\ santa\ margarita|
    foothill\ ranch|brea|buena\ park|cypress,\ ca|garden\ grove|fountain\ valley|seal\ beach|yorba\ linda|
    inland\ empire|riverside|san\ bernardino|ontario,\ ca\b|rancho\ cucamonga|upland|chino|corona|fontana|
    redlands|temecula|murrieta|moreno\ valley|palm\ springs|palm\ desert|indio|
    ventura|oxnard|camarillo|thousand\ oaks|westlake\ village|simi\ valley|moorpark|agoura\ hills|newbury\ park|
    santa\ barbara|goleta|carpinteria|montecito|santa\ maria|lompoc|san\ luis\ obispo|paso\ robles|
    arroyo\ grande|pismo|atascadero|morro\ bay|
    san\ diego|la\ jolla|carlsbad|oceanside|encinitas|del\ mar|solana\ beach|escondido|san\ marcos|vista,\ ca|
    chula\ vista|national\ city|poway|sorrento|rancho\ bernardo|el\ cajon|santee|la\ mesa|coronado|
    southern\ california|socal"""
NYC_CITIES = r"new\ york\ city|new\ york,\ (ny|new\ york)|^\s*new\ york\s*(;|$)|\bnyc\b|ny\ office|manhattan|brooklyn|queens\b|bronx|staten\ island|jersey\ city|hoboken"
CENTRAL_VALLEY = re.compile(r"fresno|visalia|bakersfield|modesto|stockton|merced|turlock|tracy|manteca|hanford|tulare|porterville|madera|lodi|delano|clovis|yuba|chico|redding", re.I)
RE_SF = re.compile(SF_CITIES, re.I | re.X)
RE_LA = re.compile(LA_CITIES, re.I | re.X)
RE_NYC = re.compile(NYC_CITIES, re.I | re.X)
RE_REMOTE = re.compile(r"remote|anywhere|distributed|work from home|wfh", re.I)
RE_NON_US = re.compile(r"""canada|toronto|vancouver|montreal|ontario(?!,\ ca)|\buk\b|united\ kingdom|london|england|ireland|dublin(?!,\ ca)|
    germany|berlin|munich|france|paris|spain|madrid|barcelona|portugal|lisbon|netherlands|amsterdam|poland|warsaw|
    india|bangalore|bengaluru|hyderabad|pune|mumbai|delhi|gurgaon|noida|chennai|singapore|australia|sydney|melbourne|
    japan|tokyo|korea|seoul|china|shanghai|beijing|hong\ kong|taiwan|philippines|manila|brazil|mexico|argentina|
    colombia|chile|\bcan\b|m[eé]x|heredia|nantes|\bfr\b\s*$|\bcr\b\s*$|\bmx\b\s*$|\baus\b|\bcri\b|queensland|brisbane|perth|israel|tel\ aviv|pakistan|islamabad|lahore|karachi|ukraine|kyiv|romania|bucharest|serbia|belgrade|vietnam|egypt|cairo|turkey|istanbul|greece|athens|czech|prague|hungary|budapest|sweden|stockholm|norway|denmark|copenhagen|finland|switzerland|zurich|austria|vienna|italy|milan|rome|belgium|brussels|estonia|lithuania|latvia|indonesia|jakarta|malaysia|thailand|bangkok|new\ zealand|auckland|costa\ rica|uruguay|peru|guatemala|emea|apac|latam|europe|\beu\b|uae|dubai|south\ africa|nigeria|kenya""", re.I | re.X)
RE_OTHER_STATE = re.compile(r"""(?:,|(?i:\bremote)\s*-)\s*(AL|AK|AZ|AR|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|NM|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC)\b|
    (?i:\b(texas|washington|colorado|illinois|georgia|florida|massachusetts|arizona|oregon|utah|tennessee|virginia|ohio|michigan|minnesota|
    north\ carolina|pennsylvania|new\ jersey|seattle|austin|dallas|houston|denver|chicago|atlanta|boston|miami|phoenix|portland|
    nashville|salt\ lake|raleigh|philadelphia|pittsburgh|detroit|minneapolis|charlotte|st\.?\ louis|kansas\ city|columbus|tampa|orlando|tempe|scottsdale|indianapolis|cincinnati|cleveland|baltimore|richmond,\ va|las\ vegas|reno|boise|albuquerque|omaha|milwaukee|louisville|memphis|new\ orleans|oklahoma|tucson|el\ paso)\b)""", re.X)
RE_STATE_ONLY = re.compile(r",\s*(ca|california)\b", re.I)


def _segment_bucket(seg):
    if not seg.strip():
        return None
    if RE_NON_US.search(seg) or RE_OTHER_STATE.search(seg):
        return None
    if CENTRAL_VALLEY.search(seg):
        return None
    if RE_LA.search(seg):
        return "LA"
    if RE_SF.search(seg):
        return "SF Bay Area"
    if RE_NYC.search(seg):
        return "NYC"
    return None


def bucket_for(location, remote_flag=False):
    loc = location or ""
    segs = [x for x in re.split(r"\s*(?:;|\|)\s*", loc) if x.strip()]
    found = [b for b in (_segment_bucket(x) for x in segs) if b]
    for pref in ("LA", "SF Bay Area", "NYC"):
        if pref in found:
            return pref
    if RE_NON_US.search(loc) and not re.search(r"united states|\busa?\b|remote.{0,6}us", loc, re.I):
        return None
    other_state = RE_OTHER_STATE.search(loc)
    if RE_REMOTE.search(loc) and not other_state:
        return "Remote"
    if remote_flag and not other_state and re.search(r"united states|\busa?\b|north america|^\s*;?\s*$", loc, re.I):
        return "Remote"
    return None


HARD_EXCLUDE = re.compile(r"""general\ manager|asbestos|\btem\b|materials\ analyst|housekeeping|dispatcher|animal|data\ entry|annotation|
    behavioral|teacher|tutor|producer|regulatory|da\ vinci|document\ control|operator|equipment\ associate|social\ worker|home\ care|
    docketing|application\ analyst|epic\ systems|facilities|maintenance|inventory|working\ student|executive\ assistant|chemist|
    p&id|\bleader\b|specialist\ [2-5]\b|construction|aviation|sustainability|finops|billing|payment\ integrity|authorization|
    servicing|mobility\ specialist|orientation|enrollment|patient|caregiver|warehouse|courier|\bdriver\b|at&t""", re.I | re.X)


def title_ok(title):
    t = title or ""
    if HARD_EXCLUDE.search(t):
        return False
    if not INCLUDE.search(t):
        return False
    if RE_NON_US.search(t):
        return False
    if EXCLUDE.search(t):
        if re.search(r"\bmanager\b", t, re.I) and MANAGER_OK.search(t) and not re.search(
                r"\bsenior\b|\bsr\b|\bstaff\b|\bprincipal\b|\blead\b|director|\bii\b|\biii\b|engineer", t, re.I):
            return True
        return False
    return True


def track_guess(title):
    t = title.lower()
    if re.search(r"recruit|sourcer|talent|people|\bhr\b|human resources|onboarding coordinator", t):
        return "Recruiting"
    if re.search(r"marketing|growth|lifecycle|crm|brand|community|social|influencer|events?\b|content|demand gen", t):
        return "Marketing"
    if re.search(r"sales development|business development|\bsdr\b|\bbdr\b|account executive|inside sales|sales rep|development rep|partnership", t):
        return "Sales"
    return "Project/Ops"


def text_of(h):
    if not h:
        return ""
    s = html.unescape(h)
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", html.unescape(s))


RE_YEARS = re.compile(r"(\d{1,2})\s*(?:\+|-\s*\d{1,2}|to\s*\d{1,2})?\s*\+?\s*years?", re.I)
RE_SAL = re.compile(r"\$\s?\d{2,3}(?:,\d{3}|\.\d+)?\s*[kK]?(?:\s*(?:-|–|—|to)\s*\$?\s?\d{2,3}(?:,\d{3}|\.\d+)?\s*[kK]?)?(?:\s*(?:per|/)\s*(?:hour|hr|year|yr|annum))?")


def min_years(text):
    yrs = [int(m.group(1)) for m in RE_YEARS.finditer(text or "") if int(m.group(1)) <= 15]
    return min(yrs) if yrs else None


def salary_of(text):
    m = RE_SAL.search(text or "")
    return m.group(0).strip() if m else ""


def top_pay_ok(sal):
    """False only when we can read a clear top-of-range under the floor."""
    if not sal:
        return True
    nums = []
    for n in re.findall(r"\d{2,3}(?:,\d{3}|\.\d+)?\s*[kK]?", sal):
        v = float(n.replace(",", "").replace("k", "").replace("K", "").strip())
        if re.search(r"[kK]", n):
            v *= 1000
        nums.append(v)
    if not nums:
        return True
    top, bottom = max(nums), min(nums)
    if re.search(r"hour|hr", sal, re.I) or top < 300:
        return top >= 25
    if bottom > 120000:
        return False
    return top >= 60000


def days_old(d):
    if not d:
        return None
    return (NOW - d).total_seconds() / 86400.0


def iso(d):
    return d.astimezone(dt.timezone.utc).date().isoformat() if d else None


def parse_iso(s):
    if not s:
        return None
    try:
        s = s.replace("Z", "+00:00")
        d = dt.datetime.fromisoformat(s)
        if d.tzinfo is None:
            d = d.replace(tzinfo=dt.timezone.utc)
        return d
    except Exception:
        return None

# ----------------------------------------------------------------------------- SOURCES

def greenhouse(slug, company):
    st, js = get(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true")
    if st != 200 or not js:
        return None
    out = []
    for j in js.get("jobs", []):
        title = j.get("title", "")
        loc = (j.get("location") or {}).get("name", "")
        offices = " ; ".join(o.get("name", "") for o in j.get("offices", []) if o.get("name"))
        posted = parse_iso(j.get("first_published")) or parse_iso(j.get("updated_at"))
        body = text_of(j.get("content"))
        out.append(dict(company=company, ats="Greenhouse", slug=slug, title=title, location=loc or offices,
                        alt_location=offices, url=j.get("absolute_url"), posted=posted, body=body))
    return out


def lever(slug, company):
    st, js = get(f"https://api.lever.co/v0/postings/{slug}?mode=json")
    if st != 200 or js is None or not isinstance(js, list):
        return None
    out = []
    for j in js:
        cats = j.get("categories") or {}
        loc = cats.get("location", "") or ""
        alls = " ; ".join(cats.get("allLocations") or [])
        posted = dt.datetime.fromtimestamp(j["createdAt"] / 1000, dt.timezone.utc) if j.get("createdAt") else None
        sal = ""
        sr = j.get("salaryRange") or {}
        if sr.get("min"):
            sal = f"${sr.get('min'):,}-${sr.get('max'):,} {sr.get('interval','')}".strip()
        body = (j.get("descriptionPlain") or "") + " " + " ".join(text_of(l.get("content")) for l in j.get("lists", []))
        out.append(dict(company=company, ats="Lever", slug=slug, title=j.get("text", ""),
                        location=loc + (" ; " + alls if alls else ""), url=j.get("hostedUrl"), posted=posted,
                        body=body, salary=sal, remote=(j.get("workplaceType") == "remote")))
    return out


def ashby(slug, company):
    st, js = get(f"https://api.ashbyhq.com/posting-api/job-board/{urllib.parse.quote(slug)}?includeCompensation=true")
    if st != 200 or not js:
        return None
    out = []
    for j in js.get("jobs", []):
        if j.get("isListed") is False:
            continue
        locs = [j.get("location") or ""]
        for s in j.get("secondaryLocations") or []:
            locs.append(s.get("location") or "")
        addr = ((j.get("address") or {}).get("postalAddress") or {})
        if addr.get("addressLocality"):
            locs.append(f"{addr.get('addressLocality')}, {addr.get('addressRegion','')}")
        comp = (j.get("compensation") or {}).get("compensationTierSummary") or ""
        out.append(dict(company=company, ats="Ashby", slug=slug, title=j.get("title", ""),
                        location=" ; ".join(l for l in locs if l), url=j.get("jobUrl"),
                        posted=parse_iso(j.get("publishedAt")), body=j.get("descriptionPlain") or "",
                        salary=comp, remote=bool(j.get("isRemote"))))
    return out


def smartrecruiters(slug, company):
    out, offset = [], 0
    while True:
        st, js = get(f"https://api.smartrecruiters.com/v1/companies/{slug}/postings?limit=100&offset={offset}")
        if st != 200 or not js:
            return None if offset == 0 else out
        content = js.get("content", [])
        if offset == 0 and not content:
            return None
        for j in content:
            l = j.get("location") or {}
            if (l.get("country") or "us").lower() not in ("us", "usa", "united states"):
                continue
            loc = ", ".join(x for x in [l.get("city"), l.get("region"), l.get("country")] if x)
            out.append(dict(company=company, ats="SmartRecruiters", slug=slug, title=j.get("name", ""),
                            location=loc, url=f"https://jobs.smartrecruiters.com/{slug}/{j.get('id')}",
                            posted=parse_iso(j.get("releasedDate")), body="", remote=bool(l.get("remote"))))
        offset += 100
        if offset >= js.get("totalFound", 0) or offset > 1500:
            return out


def workday_posted(txt):
    t = (txt or "").lower()
    if "today" in t:
        return NOW
    if "yesterday" in t:
        return NOW - dt.timedelta(days=1)
    m = re.search(r"(\d+)\+?\s*day", t)
    if m:
        return NOW - dt.timedelta(days=int(m.group(1)) + (1 if "+" in t else 0))
    return None


import threading
WD_SEM = threading.Semaphore(4)


def wd_post(url, body):
    for attempt in range(4):
        with WD_SEM:
            st, js = get(url, data=body, retries=1)
        if st == 200 and js:
            return st, js
        if st in (404, 400, 410):
            return st, None
        time.sleep(2 + 3 * attempt)
    return st, None


def workday(spec, company):
    # spec: "tenant:wdN:site"
    tenant, wd, site = spec.split(":")
    base = f"https://{tenant}.{wd}.myworkdayjobs.com"
    api = f"{base}/wday/cxs/{tenant}/{site}/jobs"
    out = []
    queries = ["coordinator", "associate", "representative", "specialist", "analyst"]
    seen = set()
    for q in queries:
        st, js = wd_post(api, {"appliedFacets": {}, "limit": 20, "offset": 0, "searchText": q})
        if st != 200 or not js:
            if not out and q == queries[0]:
                return None
            continue
        for j in js.get("jobPostings", []):
            path = j.get("externalPath", "")
            if path in seen:
                continue
            seen.add(path)
            out.append(dict(company=company, ats="Workday", slug=spec, title=j.get("title", ""),
                            location=j.get("locationsText", ""), url=f"{base}/en-US/{site}{path}",
                            posted=workday_posted(j.get("postedOn")), body=""))
    return out


def amazon():
    out, seen = [], set()
    for q in ["coordinator", "program manager associate", "marketing", "recruiting", "operations",
              "account executive", "business development", "sales development", "analyst", "specialist"]:
        for loc in ["California, USA", "New York, USA"]:
            url = ("https://www.amazon.jobs/en/search.json?" + urllib.parse.urlencode(
                {"base_query": q, "loc_query": loc, "sort": "recent", "result_limit": 100}))
            st, js = get(url)
            if st != 200 or not js:
                continue
            for j in js.get("jobs", []):
                if j.get("id_icims") in seen:
                    continue
                seen.add(j.get("id_icims"))
                try:
                    posted = dt.datetime.strptime(j.get("posted_date", ""), "%B %d, %Y").replace(tzinfo=dt.timezone.utc)
                except Exception:
                    posted = None
                body = (j.get("basic_qualifications") or "") + " " + (j.get("preferred_qualifications") or "")
                out.append(dict(company="Amazon", ats="Amazon", slug="amazon", title=j.get("title", ""),
                                location=j.get("normalized_location") or j.get("location", ""),
                                url="https://www.amazon.jobs" + j.get("job_path", ""), posted=posted,
                                body=text_of(body)))
    return out

# ----------------------------------------------------------------------------- MAIN

def load_companies():
    """companies.txt lines: 'Company Name | slug-or-guess | ats(optional)'"""
    rows = []
    with open(os.path.join(ROOT, "companies.txt")) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = [p.strip() for p in line.split("|")]
            name = parts[0]
            slug = parts[1] if len(parts) > 1 and parts[1] else re.sub(r"[^a-z0-9]", "", name.lower())
            ats = parts[2].lower() if len(parts) > 2 and parts[2] else ""
            rows.append((name, slug, ats))
    return rows


DISCOVERY_SOURCES = [
    "https://raw.githubusercontent.com/SimplifyJobs/New-Grad-Positions/dev/.github/scripts/listings.json",
    "https://raw.githubusercontent.com/SimplifyJobs/Summer2026-Internships/dev/.github/scripts/listings.json",
]
SLUG_PATTERNS = [
    ("greenhouse", r"(?:boards|job-boards)(?:\.eu)?\.greenhouse\.io/(?:embed/job_board\?for=)?([A-Za-z0-9_-]+)"),
    ("lever", r"jobs\.lever\.co/([A-Za-z0-9_.-]+)"),
    ("ashby", r"jobs\.ashbyhq\.com/([A-Za-z0-9_.%-]+)"),
    ("smartrecruiters", r"jobs\.smartrecruiters\.com/([A-Za-z0-9_-]+)"),
    ("workday", r"https?://([a-z0-9-]+)\.(wd\d+)\.myworkdayjobs\.com/(?:[a-z]{2}-[A-Z]{2}/)?([A-Za-z0-9_-]+)"),
]
RE_TARGET_LOC = re.compile(r", CA\b|California|San Francisco|Los Angeles|San Diego|San Jose|Palo Alto|Mountain View|"
                           r"Sunnyvale|Irvine|Santa Monica|Sacramento|Oakland|Santa Barbara|New York|NYC|Remote", re.I)


def discover_companies(known_slugs):
    """Grow the company list automatically: read public job-tracker lists and keep every company
    that has posted a California, NYC or remote job. Saved to data/auto_companies.txt."""
    path = os.path.join(DATA, "auto_companies.txt")
    rows = {}
    if os.path.exists(path):
        for line in open(path):
            p = [x.strip() for x in line.split("|")]
            if len(p) == 3:
                rows[p[1].lower()] = tuple(p)
    added = 0
    for src in DISCOVERY_SOURCES:
        try:
            req = urllib.request.Request(src, headers={"User-Agent": UA["User-Agent"]})
            with urllib.request.urlopen(req, timeout=60) as r:
                items = json.loads(r.read().decode("utf-8", "replace"))
        except Exception:
            continue
        for j in items:
            if not any(RE_TARGET_LOC.search(l or "") for l in (j.get("locations") or [])):
                continue
            u = j.get("url") or ""
            for a, p in SLUG_PATTERNS:
                m = re.search(p, u)
                if not m:
                    continue
                slug = f"{m.group(1)}:{m.group(2)}:{m.group(3)}" if a == "workday" else m.group(1)
                if slug.lower() in ("jobs", "embed") or slug.split(":")[-1].lower() in ("job", "details"):
                    break
                k = slug.lower()
                if k not in known_slugs and k not in rows:
                    name = re.sub(r"[|\n]", " ", j.get("company_name") or slug).strip()
                    rows[k] = (name, slug, a)
                    added += 1
                break
    with open(path, "w") as f:
        for name, slug, a in sorted(rows.values(), key=lambda x: x[0].lower()):
            f.write(f"{name} | {slug} | {a}\n")
    return [(n, s, a) for n, s, a in rows.values()], added


def resolve(name, slug, ats, cache):
    """Return list of postings for a company, trying ATSs until one answers. Caches the winner."""
    key = f"{name}|{slug}"
    order = [cache[key]] if key in cache and cache[key] else []
    if ats:
        order = [ats]
    for a in ["greenhouse", "ashby", "lever", "smartrecruiters"]:
        if a not in order:
            order.append(a)
    fns = {"greenhouse": greenhouse, "lever": lever, "ashby": ashby, "smartrecruiters": smartrecruiters,
           "workday": workday}
    variants = [slug]
    if "-" in slug:
        variants.append(slug.replace("-", ""))
    if ats == "workday":
        order = ["workday"]
    for a in order:
        for v in variants:
            if a == "workday" and ":" not in v:
                continue
            if a != "workday" and ":" in v:
                continue
            res = fns[a](v, name)
            if res is not None:
                cache[key] = a
                return a, v, res
    cache[key] = ""
    return None, slug, []


def main():
    os.makedirs(DATA, exist_ok=True)
    cache_path = os.path.join(DATA, "ats_cache.json")
    cache = json.load(open(cache_path)) if os.path.exists(cache_path) else {}
    companies = load_companies()
    known = {s.lower() for _, s, _ in companies}
    auto, auto_added = discover_companies(known)
    companies += auto
    raw, failures, per_company = [], [], {}
    with cf.ThreadPoolExecutor(max_workers=24) as ex:
        futs = {ex.submit(resolve, n, s, a, cache): (n, s) for n, s, a in companies}
        for f in cf.as_completed(futs):
            n, s = futs[f]
            try:
                a, v, res = f.result()
            except Exception as e:  # noqa
                a, v, res = None, s, []
            if a is None:
                failures.append(f"{n} | {s}")
            else:
                per_company[n] = (a, v, len(res))
                raw.extend(res)
    try:
        amz = amazon()
        raw.extend(amz)
        per_company["Amazon"] = ("amazon", "amazon", len(amz))
    except Exception:
        failures.append("Amazon | search.json")

    leads, counts = [], {"raw": len(raw), "title": 0, "region": 0, "date": 0, "seniority": 0, "pay": 0}
    seen = set()
    for j in raw:
        if not title_ok(j["title"]):
            continue
        counts["title"] += 1
        loc_all = (j.get("location") or "") + " ; " + (j.get("alt_location") or "")
        b = bucket_for(loc_all, j.get("remote", False))
        if not b:
            continue
        counts["region"] += 1
        age = days_old(j.get("posted"))
        if age is None or age > LOOKBACK_DAYS:
            continue
        counts["date"] += 1
        yrs = min_years(j.get("body", ""))
        if yrs is not None and yrs >= 4:
            continue
        counts["seniority"] += 1
        sal = j.get("salary") or salary_of(j.get("body", ""))
        if not top_pay_ok(sal):
            continue
        counts["pay"] += 1
        k = (j["company"].lower(), j["title"].lower())
        if k in seen:
            continue
        seen.add(k)
        leads.append(dict(company=j["company"], title=j["title"], location=j.get("location", "")[:200],
                          bucket=b, url=j.get("url"), ats=j["ats"], posted=iso(j.get("posted")),
                          days_old=round(age, 1), salary=sal[:80], min_years=yrs, track=track_guess(j["title"]),
                          snippet=(j.get("body") or "")[:600]))
    leads.sort(key=lambda x: (x["days_old"], x["company"]))
    json.dump(leads, open(os.path.join(DATA, "leads.json"), "w"), indent=1)
    with open(os.path.join(DATA, "leads.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["company", "title", "bucket", "location", "posted", "days_old", "salary",
                                          "min_years", "track", "ats", "url"], extrasaction="ignore")
        w.writeheader()
        w.writerows(leads)
    json.dump(cache, open(cache_path, "w"), indent=1, sort_keys=True)
    log = dict(run_at=NOW.isoformat(), lookback_days=LOOKBACK_DAYS, companies=len(companies),
               auto_companies=len(auto), auto_added_today=auto_added,
               resolved=len(per_company), unresolved=sorted(failures), funnel=counts, leads=len(leads),
               by_bucket={b: sum(1 for l in leads if l["bucket"] == b) for b in ["LA", "SF Bay Area", "NYC", "Remote"]},
               by_track={t: sum(1 for l in leads if l["track"] == t) for t in ["Project/Ops", "Marketing", "Sales", "Recruiting"]})
    json.dump(log, open(os.path.join(DATA, "run_log.json"), "w"), indent=1)
    # Human-readable summary that GitHub shows nicely when you open data/LEADS.md
    central = NOW - dt.timedelta(hours=6)
    md = [f"# Job leads: {central.strftime('%a %b %d, %Y %I:%M %p')} Central", "",
          f"Checked **{len(per_company)}** company job boards ({counts['raw']:,} open jobs). "
          f"**{len(leads)}** match your titles, regions, pay and the last {LOOKBACK_DAYS} days.", "",
          "| Region | Leads |", "|---|---|"] + [f"| {b} | {n} |" for b, n in log["by_bucket"].items()] + [
          "", "| Track | Leads |", "|---|---|"] + [f"| {t} | {n} |" for t, n in log["by_track"].items()] + [
          "", "These are raw leads. The 5:30 AM queue build removes duplicates and jobs you already applied to,",
          "checks each one, and adds the best ones to Airtable.", "",
          "| Posted | Company | Title | Region | Location | Pay | Link |", "|---|---|---|---|---|---|---|"]
    for l in leads:
        cell = lambda x: str(x or "").replace("|", "/").replace("\n", " ")[:60]
        md.append(f"| {l['posted']} | {cell(l['company'])} | {cell(l['title'])} | {l['bucket']} | {cell(l['location'])} | {cell(l['salary'])} | [open]({l['url']}) |")
    open(os.path.join(DATA, "LEADS.md"), "w").write("\n".join(md) + "\n")
    print(json.dumps({k: v for k, v in log.items() if k != "unresolved"}, indent=1))
    print(f"unresolved companies: {len(failures)}")


if __name__ == "__main__":
    sys.exit(main())
