import html
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:  # optional: lets you keep the two Telegram values in a local .env file
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:  # e.g. GitHub Actions, where only `requests` is installed
    pass

TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"].strip().strip("\"'")
TELEGRAM_CHAT_ID = os.environ["TELEGRAM_CHAT_ID"].strip().strip("\"'")
STATE_FILE = "seen_jobs.json"
MAX_ALERTS_PER_RUN = 25      # leftovers are sent on the next run (avoids Telegram rate limits)
MAX_RETRIES = 3              # give up on a job whose description keeps failing to load
FAIL_ALERT_AFTER = 3         # Telegram alert when a source fails this many runs in a row
PRUNE_AFTER_DAYS = 45        # forget job IDs not seen in any successful fetch for this long
WORKDAY_MAX_JOBS = 60        # max postings read per Workday query (20 per page)
RUN_BUDGET_SECONDS = 360     # after this, no new job-description downloads (rest wait for next run)
WORKDAY_BUDGET_SECONDS = 120 # max time spent listing Workday companies per run
WORKDAY_PER_RUN = 10         # Workday companies fetched per run (oldest first, round-robin). Workday
                             # rate-limits GitHub's shared IPs, so we spread the load across runs.
WORKDAY_DELAY = 2.0          # seconds between Workday requests
BACKFILL_EXISTING = True     # True: alert for matching roles that ALREADY exist when a company is
                             # first seen. False: silently record them, alert only on new postings.
MAX_DESC_FETCHES_PER_RUN = 150  # cap on description downloads per run; the rest wait for the next run

# ---------- EXPERIENCE FILTER ----------
MIN_YEARS = 1          # skip jobs whose MAXIMUM stated experience is below this ("0-2 years" still passes)
MAX_YEARS = 4          # skip jobs whose MINIMUM stated experience is above this (99 = no limit)
ALLOW_UNKNOWN = True   # True: still alert when the posting doesn't state years of experience

# ---------- HTTP session with retries ----------
session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0 (compatible; PersonalJobMonitor/1.0)"})
_retry = Retry(total=3, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504],
               allowed_methods=frozenset(["GET", "POST"]))
session.mount("https://", HTTPAdapter(max_retries=_retry))

# Workday gets its own session: 429s are handled by hand (wait, then give up for this run)
# instead of burning through automatic retries.
wd_session = requests.Session()
wd_session.headers.update(session.headers)
wd_session.mount("https://", HTTPAdapter(max_retries=Retry(
    total=2, backoff_factor=2, status_forcelist=[500, 502, 503, 504],
    allowed_methods=frozenset(["GET", "POST"]))))


class RateLimited(Exception):
    """The site answered 429 repeatedly. Not a real failure: try again next run."""

# ---------- FILTERS (regex, word-boundary aware) ----------
# Stage 1 (title): Backend, Full-Stack, Java/Spring, or general SWE/SDE.
# Every matched job MUST ALSO pass Stage 2 (matches_java_stack) on its description.
ROLE_REGEX = re.compile(
    r"\bjava\b|spring\s*boot|\bspring\b|\bj2ee\b|jakarta\s+ee|"
    r"back-?end|full[\s-]?stack|microservices?|"
    r"software\s+(engineer|developer|development\s+engineer)|\bsde\b|\bswe\b|"
    r"application\s+(engineer|developer)|api\s+(engineer|developer)",
    re.I,
)
EXCLUDE_REGEX = re.compile(
    r"\b(sales|account\s+executive|marketing|recruit\w*|counsel|legal|payroll|"
    r"customer\s+success|solutions?\s+(architect|consultant)|"
    r"front-?end|ui\s+(engineer|developer)|ux\b|ios|android|mobile|flutter|swift|react\s+native|"
    r"embedded|firmware|hardware|silicon|asic|vlsi|rtl|bios|kernel|driver|fpga|"
    r"qa|sdet|quality\s+assurance|in\s+test|test\s+automation|testing|automation\s+tester|"
    r"data\s+(analyst|scientist|engineer|platform)|business\s+analyst|analytics|bi\s+engineer|etl\b|"
    r"machine\s+learning|\bml\b|mlops|ai\s+(research|scientist|trainer)|nlp\b|computer\s+vision|"
    r"sre|site\s+reliability|devops|devsecops|cloud\s+ops|infra(structure)?|release\s+engineer|build\s+engineer|"
    r"security\s+(engineer|analyst)|appsec|infosec|network\s+engineer|system\s+admin|sysadmin|"
    r"support\s+engineer|technical\s+support|production\s+support|application\s+support|customer\s+support|l[123]\s+support|"
    r"salesforce|sap\b|abap|servicenow|workday\s+(consultant|developer|analyst)|peoplesoft|siebel|mulesoft|pega|guidewire|mainframe|cobol|"
    r"ruby|rails|php|laravel|wordpress|drupal|sharepoint|power\s*bi|tableau|oracle\s+apps|dba|database\s+admin\w*)\b|"
    r"(?<!\w)\.net\b",
    re.I,
)
JAVA_TITLE_REGEX = re.compile(r"\b(java|spring\s*boot|spring|j2ee|jakarta\s+ee)\b", re.I)
NON_JAVA_LANG_TITLE = re.compile(
    r"\b(python|django|flask|fastapi|golang|go\s+developer|go\s+engineer|"
    r"rust|scala|elixir|perl|c#|csharp|node\.?js|typescript|angular\s+(developer|engineer)|"
    r"react\s+(developer|engineer)|vue\.?js|kotlin)\b|(?:^|[\s(/,-])c\+\+(?:$|[\s)/,-])",
    re.I,
)
JAVA_ECOSYSTEM_REGEX = re.compile(
    r"spring\s*boot|spring\s+(framework|mvc|security|cloud|data|batch|webflux)|"
    r"\b(j2ee|jakarta\s+ee|hibernate|jpa|maven|gradle|quarkus|micronaut|dropwizard|struts|servlet)\b|"
    r"\bjava\s*(8|11|17|21)\b|\bcore\s+java\b|"
    r"\bjava\s+(back-?end|full[\s-]?stack|developer|engineer|microservices?)\b",
    re.I,
)
JAVA_WORD_REGEX = re.compile(r"\bjava\b", re.I)
BACKEND_SIGNAL_REGEX = re.compile(
    r"\b(microservices?|rest(ful)?\s*apis?|distributed\s+systems?|spring|kafka|redis|"
    r"postgresql|mysql|sql|back-?end|full[\s-]?stack)\b",
    re.I,
)
STACK_TAG_PATTERNS = [
    ("Java", re.compile(r"\bjava\b", re.I)),
    ("Spring Boot", re.compile(r"spring\s*boot", re.I)),
    ("Spring", re.compile(r"\bspring\s+(framework|mvc|security|cloud|data)\b", re.I)),
    ("Microservices", re.compile(r"\bmicroservices?\b", re.I)),
    ("Hibernate/JPA", re.compile(r"\b(hibernate|jpa)\b", re.I)),
    ("Kafka", re.compile(r"\bkafka\b", re.I)),
    ("Redis", re.compile(r"\bredis\b", re.I)),
    ("REST API", re.compile(r"\brest(ful)?\s*apis?\b", re.I)),
    ("React", re.compile(r"\breact(\.?js)?\b", re.I)),
    ("Angular", re.compile(r"\bangular\b", re.I)),
    ("PostgreSQL/MySQL", re.compile(r"\b(postgresql|postgres|mysql)\b", re.I)),
    ("Docker/K8s", re.compile(r"\b(docker|kubernetes|k8s)\b", re.I)),
]
# Titles that signal fresher / entry level
JUNIOR_TITLE = re.compile(
    r"\b(intern|internship|trainee|graduate|fresher|apprentice|junior|entry[\s-]level|"
    r"new\s+grad|campus)\b", re.I)
# Titles that signal very senior roles ("Senior"/"Sr." allowed; filtered by MAX_YEARS)
TOO_SENIOR_TITLE = re.compile(
    r"\b(principal|distinguished|director|vice\s+president|vp|head\s+of|fellow|"
    r"lead|manager|architect)\b|"
    r"\bstaff\s+(software|engineer|data|backend|java|platform|machine|ai|ml)", re.I)

# NOTE: "remote" is intentionally NOT here: it matches "Remote - US", "Remote - Germany", etc.
# Roles like "Remote - India" are still caught by "india".
LOCATION_REGEX = re.compile(
    r"\b(india|bengaluru|bangalore|hyderabad|pune|gurugram|gurgaon|chennai|noida|mumbai|navi\s+mumbai|delhi|ncr)\b",
    re.I,
)
PUNE_REGEX = re.compile(r"\bpune\b", re.I)
INDIA_ELIGIBLE_REMOTE = re.compile(r"\b(india|worldwide|anywhere|global|apac|asia)\b", re.I)
MULTI_LOCATION = re.compile(r"^\d+\s+locations?$", re.I)  # Workday shows "3 Locations"

# ---------- COMPANY CONFIGS (slug -> display name) ----------
GREENHOUSE = {
    "stripe": "Stripe",
    "anthropic": "Anthropic",
    "databricks": "Databricks",
    "mongodb": "MongoDB",
    "twilio": "Twilio",
    "razorpaysoftwareprivatelimited": "Razorpay",
    "groww": "Groww",
    "okta": "Okta",
    "rubrik": "Rubrik",
    "gitlab": "GitLab",
    "elastic": "Elastic",
    "airbnb": "Airbnb",
    "coinbase": "Coinbase",
    "datadog": "Datadog",
    "observeai": "Observe.AI",
    "figma": "Figma",
    "scaleai": "Scale AI",
    "coupang": "Coupang",
    "ethoslife": "Ethos",
    "zscaler": "Zscaler",
    "samsara": "Samsara",
    "newrelic": "New Relic",
    "legion": "Legion",
    "cleoindia": "Cleo",
    "superapp": "SuperApp",
    "coursera": "Coursera",
    # Pune service, product & startup additions
    "capco": "Capco",
    "connectwise": "ConnectWise",
    "pubmatic": "PubMatic",
    "druva": "Druva",
    "highradius": "HighRadius",
    "toast": "Toast",
    "conga": "Conga",
    "yugabyte": "YugabyteDB",
}
LEVER = {
    "cred": "CRED",
    "meesho": "Meesho",
    "zeta": "Zeta",
    "hevodata": "Hevo Data",
    "paytm": "Paytm",
    "fampay": "FamPay",
    # Pune startup/unicorn addition
    "mindtickle": "Mindtickle",
}
ASHBY = {
    "openai": "OpenAI",
    "sarvam": "Sarvam AI",
    "snowflake": "Snowflake",
    "notion": "Notion",
    "composio": "Composio",
    "aiprise": "AiPrise",
    "elevenlabs": "ElevenLabs",
    "Kognitos": "Kognitos",
    "harvey": "Harvey",
    "supa": "Supa",
    "overview": "Overview",
    # Java/Spring Boot India startups
    "oscilar": "Oscilar",
    "sophos": "Sophos",
}
SMARTRECRUITERS = {
    "SWIGGY": "Swiggy",
    "Freshworks": "Freshworks",
    "grab": "Grab",
    "unacademy": "Unacademy",
    "cars24": "Cars24",
    "PHONEPELIMITED": "PhonePe",
    "BoschGroup": "Bosch",
    # Pune/India product & enterprise additions
    "NielsenIQ": "NielsenIQ",
    "Experian": "Experian",
    "AveryDennison": "Avery Dennison",
}
# (Display Name, host, tenant, site_name)
WORKDAY = [
    ("NVIDIA", "nvidia.wd5.myworkdayjobs.com", "nvidia", "NVIDIAExternalCareerSite"),
    ("Salesforce", "salesforce.wd12.myworkdayjobs.com", "salesforce", "External_Career_Site"),
    ("Mastercard", "mastercard.wd1.myworkdayjobs.com", "mastercard", "CorporateCareers"),
    ("Workday", "workday.wd5.myworkdayjobs.com", "workday", "Workday"),
    ("Walmart", "walmart.wd504.myworkdayjobs.com", "walmart", "WalmartExternal"),
    ("Intel", "intel.wd1.myworkdayjobs.com", "intel", "External"),
    ("PayPal", "paypal.wd1.myworkdayjobs.com", "paypal", "jobs"),
    ("Adobe", "adobe.wd5.myworkdayjobs.com", "adobe", "external_experienced"),
    ("Target", "target.wd5.myworkdayjobs.com", "target", "targetcareers"),
    ("Cisco", "cisco.wd5.myworkdayjobs.com", "cisco", "Cisco_Careers"),
    ("JioStar", "jiostar.wd102.myworkdayjobs.com", "jiostar", "JioStar"),
    ("Sabre", "sabre.wd1.myworkdayjobs.com", "sabre", "confidential"),
    ("BlackLine", "blackline.wd108.myworkdayjobs.com", "blackline", "blacklinecareers"),
    ("Vertex", "vertexinc.wd1.myworkdayjobs.com", "vertexinc", "VertexInc"),
    ("Accenture", "accenture.wd103.myworkdayjobs.com", "accenture", "AccentureCareers"),
    ("Visa", "visa.wd5.myworkdayjobs.com", "visa", "Visa"),
    ("Morgan Stanley", "ms.wd5.myworkdayjobs.com", "ms", "private"),
    # Verified Pune service-based, banking GCC & product additions
    ("Citi", "citi.wd5.myworkdayjobs.com", "citi", "2"),
    ("Barclays", "barclays.wd3.myworkdayjobs.com", "barclays", "External_Career_Site_Barclays"),
    ("Deutsche Bank", "db.wd3.myworkdayjobs.com", "db", "DBWebsite"),
    ("Northern Trust", "ntrs.wd1.myworkdayjobs.com", "ntrs", "northerntrust"),
    ("FIS", "fis.wd5.myworkdayjobs.com", "fis", "SearchJobs"),
    ("PTC", "ptc.wd1.myworkdayjobs.com", "ptc", "PTC"),
    ("Cadence", "cadence.wd1.myworkdayjobs.com", "cadence", "External_Careers"),
    ("GlobalLogic", "hitachi.wd1.myworkdayjobs.com", "hitachi", "hitachi"),
    ("PwC", "pwc.wd3.myworkdayjobs.com", "pwc", "Global_Experienced_Careers"),
    ("Fiserv", "fiserv.wd5.myworkdayjobs.com", "fiserv", "EXT"),
    ("HPE", "hpe.wd5.myworkdayjobs.com", "hpe", "Jobsathpe"),
    ("CrowdStrike", "crowdstrike.wd5.myworkdayjobs.com", "crowdstrike", "crowdstrikecareers"),
    ("State Street", "statestreet.wd1.myworkdayjobs.com", "statestreet", "Global"),
    ("Broadcom", "broadcom.wd1.myworkdayjobs.com", "broadcom", "External_Career"),
    ("Avalara", "avalara.wd1.myworkdayjobs.com", "avalara", "Avalara_Careers"),
    ("Red Hat", "redhat.wd5.myworkdayjobs.com", "redhat", "jobs"),
    ("F5", "ffive.wd5.myworkdayjobs.com", "ffive", "f5jobs"),
    ("HP", "hp.wd5.myworkdayjobs.com", "hp", "ExternalCareerSite"),
]
# (slug, Display Name, host, site_number)
ORACLE_HCM = [
    ("jpmc", "JPMorgan Chase", "jpmc.fa.oraclecloud.com", "CX_1001"),
    ("oracle", "Oracle", "eeho.fa.us2.oraclecloud.com", "CX_45001"),
    ("bnym", "BNY Mellon", "eofe.fa.us2.oraclecloud.com", "CX_1001"),
]
# (slug, Display Name, base_url)
SUCCESSFACTORS = [
    ("capgemini", "Capgemini", "https://careers.capgemini.com"),
    ("ey", "EY", "https://careers.ey.com"),
]


# ---------- SAFETY ----------
def redact(text: str) -> str:
    """Never let the bot token reach the logs."""
    return str(text).replace(TELEGRAM_BOT_TOKEN, "***") if TELEGRAM_BOT_TOKEN else str(text)


# ---------- TEXT HELPERS ----------
def to_text(raw: str) -> str:
    s = html.unescape(raw or "")
    s = re.sub(r"<(script|style)\b[^>]*>.*?</\1>", " ", s, flags=re.I | re.S)
    s = re.sub(r"<[^>]+>", " ", s)
    s = html.unescape(s)
    return re.sub(r"\s+", " ", s).strip()


_NUM_WORDS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5,
              "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10}
_WORD_RE = re.compile(r"\b(" + "|".join(_NUM_WORDS) + r")\b(?=[\s-]*(?:\+|plus)?[\s-]*(?:years?|yrs?|yoe)\b)", re.I)
_EXP_RE = re.compile(
    r"(?<!\d)(\d{1,2})\s*(?:\+|plus)?\s*(?:(?:-|–|—|to)\s*(\d{1,2}))?\s*\+?\s*(?:\)\s*)?(?:years?|yrs?|yoe)\b",
    re.I)
_OPTIONAL_RE = re.compile(
    r"prefer|nice[\s-]to[\s-]have|bonus|a\s+plus|desirable|good\s+to\s+have|added\s+advantage", re.I)


def _is_optional(text: str, m) -> bool:
    """True if this 'N years' mention is marked as preferred / nice-to-have."""
    before = re.split(r"[.;•|]", text[max(0, m.start() - 40): m.start()])[-1]
    after = re.split(r"[.;,•|]", text[m.end(): m.end() + 30])[0]
    return bool(_OPTIONAL_RE.search(before) or _OPTIONAL_RE.search(after))


def years_required_from_title(title: str):
    """(low, high) if the title explicitly states years/YOE (e.g. 'Backend (5-7) YOE')."""
    if not title:
        return None
    title = _WORD_RE.sub(lambda m: str(_NUM_WORDS[m.group(1).lower()]), title)
    for m in _EXP_RE.finditer(title):
        lo = int(m.group(1))
        hi = int(m.group(2)) if m.group(2) else lo
        if 0 <= lo <= 15 and hi >= lo:
            return lo, hi
    return None


def years_required(text: str):
    """(low, high) of the first REQUIRED 'N years' mention near the word 'experience', or None.
    'Preferred' / 'nice to have' mentions are ignored."""
    if not text:
        return None
    text = _WORD_RE.sub(lambda m: str(_NUM_WORDS[m.group(1).lower()]), text)
    for m in _EXP_RE.finditer(text):
        window = text[max(0, m.start() - 100): m.end() + 100].lower()
        if "experience" not in window and "exp." not in window:
            continue
        lo = int(m.group(1))
        hi = int(m.group(2)) if m.group(2) else lo
        if not (0 <= lo <= 15) or hi < lo:  # ignore "25 years of experience" in company blurbs
            continue
        if _is_optional(text, m):
            continue
        return lo, hi
    return None


def matches_java_stack(title: str, desc: str) -> tuple[bool, list[str]]:
    """Stage 2 strict filter: job must genuinely target Java Backend or Java Full-Stack."""
    combined = f"{title} {desc or ''}"
    tags = [label for label, pat in STACK_TAG_PATTERNS if pat.search(combined)]
    if JAVA_TITLE_REGEX.search(title):
        return True, tags
    if not desc:
        return False, []
    if JAVA_ECOSYSTEM_REGEX.search(desc):
        return True, tags
    if len(JAVA_WORD_REGEX.findall(desc)) >= 2 and BACKEND_SIGNAL_REGEX.search(desc):
        return True, tags
    return False, []


# ---------- FILTER LOGIC ----------
def matches_filters(job: dict) -> bool:
    title, loc = job["title"], job["location"]
    if EXCLUDE_REGEX.search(title) or not ROLE_REGEX.search(title):
        return False
    if JUNIOR_TITLE.search(title) or TOO_SENIOR_TITLE.search(title):
        return False
    if NON_JAVA_LANG_TITLE.search(title) and not JAVA_TITLE_REGEX.search(title):
        return False
    if LOCATION_REGEX.search(loc):
        return True
    # Workday hides the real locations behind "N Locations"; searchText already narrowed to Pune/India
    return job["id"].startswith("wd:") and bool(MULTI_LOCATION.match(loc.strip()))


def fetch_description(job: dict) -> str:
    m = job.get("meta")
    if not m:
        return ""
    time.sleep(1.5 if m[0] == "wd" else 0.5)
    if m[0] == "gh":
        r = session.get(f"https://boards-api.greenhouse.io/v1/boards/{m[1]}/jobs/{m[2]}", timeout=20)
        r.raise_for_status()
        return to_text(r.json().get("content"))
    if m[0] == "sr":
        r = session.get(f"https://api.smartrecruiters.com/v1/companies/{m[1]}/postings/{m[2]}", timeout=20)
        r.raise_for_status()
        sections = (r.json().get("jobAd") or {}).get("sections") or {}
        return to_text(" ".join((s or {}).get("text", "") for s in sections.values()))
    if m[0] == "wd":
        r = wd_session.get(f"https://{m[1]}/wday/cxs/{m[2]}/{m[3]}{m[4]}", timeout=25)
        r.raise_for_status()
        return to_text((r.json().get("jobPostingInfo") or {}).get("jobDescription"))
    if m[0] == "ohcm":
        r = session.get(
            f"https://{m[1]}/hcmRestApi/resources/latest/recruitingCEJobRequisitionDetails",
            params={"onlyData": "true", "finder": f'ById;Id="{m[3]}",siteNumber={m[2]}'},
            timeout=20)
        r.raise_for_status()
        it = (r.json().get("items") or [{}])[0]
        parts = [it.get(k) or "" for k in (
            "ShortDescriptionStr", "ExternalDescriptionStr",
            "ExternalQualificationsStr", "ExternalResponsibilitiesStr",
        )]
        return to_text(" ".join(parts))
    if m[0] == "sf":
        r = session.get(m[1], headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}, timeout=20)
        r.raise_for_status()
        return to_text(r.text)
    return ""


def check_experience(job: dict):
    """Returns (status, label). status: 'ok' | 'skip' | 'retry' | 'defer'.
    Also enforces strict Java Backend / Java Full-Stack verification on the job description."""
    desc = job.get("desc")
    if desc is None:
        try:
            desc = fetch_description(job)
        except requests.HTTPError as e:
            code = e.response.status_code if e.response is not None else None
            if code in (404, 410):  # posting was closed/removed, don't retry
                return "skip", ""
            if code == 429:  # rate-limited: not the job's fault, so don't count it as a retry
                return "defer", ""
            print(f"::warning::description fetch failed for {job['company']} - {job['title']}: HTTP {code}")
            return "retry", ""
        except requests.exceptions.RetryError:  # automatic retries ran out on 429/5xx
            return "defer", ""
        except Exception as e:
            print(f"::warning::description fetch failed for {job['company']} - {job['title']}: "
                  f"{type(e).__name__}")
            return "retry", ""  # leave unseen, try again next run (up to MAX_RETRIES)
    ok_java, stack_tags = matches_java_stack(job["title"], desc)
    if not ok_java:
        return "skip", ""
    job["stack"] = stack_tags
    rng = years_required_from_title(job["title"]) or years_required(desc)
    if rng is None:
        return ("ok", "not specified") if ALLOW_UNKNOWN else ("skip", "")
    lo, hi = rng
    if lo > MAX_YEARS or hi < MIN_YEARS:
        return "skip", ""
    return "ok", (f"{lo}-{hi} years" if hi != lo else f"{lo}+ years")


# ---------- FETCHERS ----------
def _date_from_ms(ms):
    try:
        return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc).date().isoformat()
    except (TypeError, ValueError, OSError):
        return ""


def fetch_greenhouse(slug, name):
    r = session.get(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs", timeout=20)
    r.raise_for_status()
    return [{
        "id": f"gh:{slug}:{j['id']}",
        "company": name,
        "title": j.get("title") or "",
        "location": (j.get("location") or {}).get("name") or "Unknown",
        "url": j.get("absolute_url") or "",
        "date": (j.get("updated_at") or "")[:10],
        "meta": ("gh", slug, j["id"]),
    } for j in r.json().get("jobs", [])]


def fetch_lever(slug, name):
    r = session.get(f"https://api.lever.co/v0/postings/{slug}?mode=json", timeout=20)
    r.raise_for_status()
    out = []
    for j in r.json():
        cats = j.get("categories") or {}
        locs = cats.get("allLocations") or [cats.get("location")]
        parts = [j.get("descriptionPlain") or ""]
        for lst in j.get("lists") or []:
            parts.append(lst.get("text") or "")
            parts.append(to_text(lst.get("content")))
        parts.append(j.get("additionalPlain") or "")
        out.append({
            "id": f"lv:{slug}:{j['id']}",
            "company": name,
            "title": j.get("text") or "",
            "location": ", ".join(l for l in locs if l) or "Unknown",
            "url": j.get("hostedUrl") or "",
            "date": _date_from_ms(j.get("createdAt")),
            "desc": " ".join(parts),
        })
    return out


def fetch_ashby(slug, name):
    r = session.get(f"https://api.ashbyhq.com/posting-api/job-board/{slug}", timeout=20)
    r.raise_for_status()
    out = []
    for j in r.json().get("jobs", []):
        if j.get("isListed") is False:
            continue
        locs = [j.get("location")] + [s.get("location") for s in (j.get("secondaryLocations") or [])]
        out.append({
            "id": f"as:{slug}:{j['id']}",
            "company": name,
            "title": j.get("title") or "",
            "location": ", ".join(l for l in locs if l) or "Unknown",
            "url": j.get("jobUrl") or "",
            "date": (j.get("publishedAt") or "")[:10],
            "desc": j.get("descriptionPlain") or to_text(j.get("descriptionHtml")),
        })
    return out


def fetch_smartrecruiters(slug, name):
    out, offset = [], 0
    while offset < 500:
        r = session.get(
            f"https://api.smartrecruiters.com/v1/companies/{slug}/postings",
            params={"limit": 100, "offset": offset, "country": "in"}, timeout=20)
        r.raise_for_status()
        data = r.json()
        content = data.get("content", [])
        for j in content:
            loc = j.get("location") or {}
            loc_str = ", ".join(p for p in [loc.get("city"), loc.get("country")] if p) or "Unknown"
            out.append({
                "id": f"sr:{slug}:{j['id']}",
                "company": name,
                "title": j.get("name") or "",
                "location": loc_str,
                "url": f"https://jobs.smartrecruiters.com/{slug}/{j['id']}",
                "date": (j.get("releasedDate") or "")[:10],
                "meta": ("sr", slug, j["id"]),
            })
        offset += 100
        if not content or offset >= data.get("totalFound", 0):
            break
    return out


def fetch_workday(name, host, tenant, site):
    url = f"https://{host}/wday/cxs/{tenant}/{site}/jobs"
    out, seen_paths = [], set()
    for term in ("Pune Java", "India Java"):
        offset, total = 0, None
        while offset < WORKDAY_MAX_JOBS:
            r = None
            for attempt in range(2):
                time.sleep(WORKDAY_DELAY)  # be gentle: Workday rate-limits shared GitHub IPs
                r = wd_session.post(url, json={"appliedFacets": {}, "limit": 20, "offset": offset,
                                               "searchText": term}, timeout=25)
                if r.status_code != 429:
                    break
                if attempt == 0:  # one bounded wait, then try once more
                    try:
                        wait = int(r.headers.get("Retry-After", ""))
                    except ValueError:
                        wait = 20
                    time.sleep(min(wait, 30))
            if r.status_code == 429:
                if out:  # keep what we already read; the rest is picked up on a later run
                    return out
                raise RateLimited(f"{name}: Workday answered 429")
            r.raise_for_status()
            data = r.json()
            postings = data.get("jobPostings", [])
            if total is None:  # Workday only reports "total" reliably on the first page
                total = data.get("total", 0)
            for j in postings:
                path = j.get("externalPath") or ""
                if not path or path in seen_paths:
                    continue
                seen_paths.add(path)
                out.append({
                    "id": f"wd:{tenant}:{path}",
                    "company": name,
                    "title": j.get("title") or "",
                    "location": j.get("locationsText") or "Unknown",
                    "url": f"https://{host}/{site}{path}",
                    "date": j.get("postedOn") or "",
                    "meta": ("wd", host, tenant, site, path),
                })
            offset += 20
            if not postings or offset >= total:
                break
    return out


def _normalize_remote_loc(loc: str) -> str:
    loc = (loc or "").strip()
    if loc and INDIA_ELIGIBLE_REMOTE.search(loc):
        return f"Remote - India ({loc})"
    return loc or "Unknown"


def fetch_oracle_hcm(slug, name, host, site):
    url = f"https://{host}/hcmRestApi/resources/latest/recruitingCEJobRequisitions"
    out, seen_ids = [], set()
    for offset in (0, 25, 50):
        r = session.get(
            url,
            params={
                "onlyData": "true",
                "expand": "requisitionList.secondaryLocations",
                "finder": f"findReqs;siteNumber={site},limit=25,offset={offset},keyword=Java,location=India",
            },
            timeout=20,
        )
        r.raise_for_status()
        item = (r.json().get("items") or [{}])[0]
        reqs = item.get("requisitionList") or []
        total = item.get("TotalJobsCount") or 0
        for j in reqs:
            jid = str(j.get("Id") or "")
            if not jid or jid in seen_ids:
                continue
            seen_ids.add(jid)
            locs = [j.get("PrimaryLocation") or ""] + [
                s.get("Name") or "" for s in (j.get("secondaryLocations") or [])
            ]
            loc_str = ", ".join(l for l in locs if l) or "India"
            out.append({
                "id": f"ohcm:{slug}:{jid}",
                "company": name,
                "title": j.get("Title") or "",
                "location": loc_str,
                "url": f"https://{host}/hcmUI/CandidateExperience/en/sites/{site}/job/{jid}",
                "date": (j.get("PostedDate") or "")[:10],
                "meta": ("ohcm", host, site, jid),
            })
        if not reqs or offset + 25 >= total:
            break
    return out


_SF_LINK_RE_1 = re.compile(r'<a[^>]+href="([^"]+)"[^>]+class="jobTitle-link"[^>]*>([^<]+)</a>', re.I)
_SF_LINK_RE_2 = re.compile(r'<a[^>]+class="jobTitle-link"[^>]+href="([^"]+)"[^>]*>([^<]+)</a>', re.I)


def fetch_successfactors(slug, name, base_url):
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    out, seen_hrefs = [], set()
    for loc in ("Pune", "India"):
        r = session.get(
            f"{base_url}/search/",
            params={"q": "Java", "locationsearch": loc},
            headers=headers,
            timeout=20,
        )
        r.raise_for_status()
        matches = _SF_LINK_RE_1.findall(r.text) or _SF_LINK_RE_2.findall(r.text)
        for href, raw_title in matches:
            if href in seen_hrefs:
                continue
            seen_hrefs.add(href)
            id_m = re.search(r"/(\d{5,})/?$", href)
            jid = id_m.group(1) if id_m else href.strip("/")
            full_url = href if href.startswith("http") else f"{base_url}{href}"
            loc_label = "Pune, India" if loc == "Pune" or "pune" in href.lower() else "India"
            out.append({
                "id": f"sf:{slug}:{jid}",
                "company": name,
                "title": html.unescape(raw_title).strip(),
                "location": loc_label,
                "url": full_url,
                "date": "",
                "meta": ("sf", full_url),
            })
    return out


def fetch_amazon():
    out, seen_ids = [], set()
    for offset in (0, 100):
        r = session.get(
            "https://www.amazon.jobs/en/search.json",
            params={"base_query": "Java", "country": "IND", "result_limit": 100, "offset": offset},
            timeout=20,
        )
        r.raise_for_status()
        jobs = r.json().get("jobs") or []
        for j in jobs:
            jid = str(j.get("id_icims") or j.get("id") or "")
            if not jid or jid in seen_ids:
                continue
            seen_ids.add(jid)
            out.append({
                "id": f"amz:{jid}",
                "company": "Amazon",
                "title": j.get("title") or "",
                "location": j.get("normalized_location") or j.get("location") or "India",
                "url": f"https://www.amazon.jobs{j.get('job_path') or ''}",
                "date": j.get("posted_date") or "",
                "desc": to_text(" ".join([
                    j.get("description") or "",
                    j.get("basic_qualifications") or "",
                    j.get("preferred_qualifications") or "",
                ])),
            })
        if len(jobs) < 100:
            break
    return out


def fetch_atlassian():
    r = session.get("https://www.atlassian.com/endpoint/careers/listings", timeout=20)
    r.raise_for_status()
    out = []
    for j in r.json():
        pjp = j.get("portalJobPost") or {}
        out.append({
            "id": f"atl:{j['id']}",
            "company": "Atlassian",
            "title": j.get("title") or "",
            "location": ", ".join(j.get("locations") or []) or "Unknown",
            "url": pjp.get("portalUrl") or j.get("applyUrl") or "",
            "date": (pjp.get("updatedDate") or "")[:10],
            "desc": to_text(" ".join([
                j.get("overview") or "",
                j.get("qualifications") or "",
                j.get("responsibilities") or "",
            ])),
        })
    return out


def fetch_remotive():
    r = session.get(
        "https://remotive.com/api/remote-jobs",
        params={"category": "software-dev", "search": "java"},
        timeout=20,
    )
    r.raise_for_status()
    return [{
        "id": f"rmv:{j['id']}",
        "company": j.get("company_name") or "Unknown",
        "title": j.get("title") or "",
        "location": _normalize_remote_loc(j.get("candidate_required_location") or ""),
        "url": j.get("url") or "",
        "date": (j.get("publication_date") or "")[:10],
        "desc": to_text(j.get("description") or ""),
    } for j in r.json().get("jobs") or []]


def fetch_jobicy():
    r = session.get(
        "https://jobicy.com/api/v2/remote-jobs",
        params={"tag": "java", "count": 50},
        timeout=20,
    )
    r.raise_for_status()
    return [{
        "id": f"jbc:{j['id']}",
        "company": j.get("companyName") or "Unknown",
        "title": j.get("jobTitle") or "",
        "location": _normalize_remote_loc(j.get("jobGeo") or ""),
        "url": j.get("url") or "",
        "date": (j.get("pubDate") or "")[:10],
        "desc": to_text(j.get("jobDescription") or j.get("jobExcerpt") or ""),
    } for j in r.json().get("jobs") or []]


def fetch_remoteok():
    r = session.get("https://remoteok.com/api", params={"tag": "java"}, timeout=20)
    r.raise_for_status()
    out = []
    for j in r.json():
        if not isinstance(j, dict) or not j.get("id") or not j.get("position"):
            continue
        out.append({
            "id": f"rok:{j['id']}",
            "company": j.get("company") or "Unknown",
            "title": j.get("position") or "",
            "location": _normalize_remote_loc(j.get("location") or ""),
            "url": j.get("url") or "",
            "date": (j.get("date") or "")[:10],
            "desc": to_text(j.get("description") or ""),
        })
    return out


# ---------- TELEGRAM ----------
def send_telegram(text: str) -> None:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": text, "parse_mode": "HTML",
               "disable_web_page_preview": True}
    for _ in range(3):
        try:
            r = requests.post(url, json=payload, timeout=15)
        except requests.RequestException as e:
            # `from None` + no str(e): request errors can contain the URL (and the bot token)
            raise RuntimeError(f"Telegram request failed: {type(e).__name__}") from None
        if r.status_code == 429:
            try:
                wait = r.json().get("parameters", {}).get("retry_after", 5)
            except ValueError:
                wait = 5
            time.sleep(wait + 1)
            continue
        if not r.ok:
            raise RuntimeError(f"Telegram HTTP {r.status_code}: {redact(r.text[:200])}") from None
        return
    raise RuntimeError("Telegram rate-limited")


def format_job(job: dict) -> str:
    e = html.escape
    locs = job["locations"]
    loc_text = ", ".join(locs[:3]) + (f" +{len(locs) - 3} more" if len(locs) > 3 else "")
    lines = [f"<b>{e(job['company'])}</b>", e(job["title"]),
             f"Location: {e(loc_text)}",
             f"Experience: {e(job.get('exp', 'not specified'))}"]
    if job.get("stack"):
        lines.append(f"Stack: {e(', '.join(job['stack']))}")
    if job.get("match"):
        lines.append(f"Matched: {e(job['match'])}")
    if job.get("date"):
        lines.append(f"Date: {e(job['date'])}")
    lines.append(f"<a href=\"{html.escape(job['url'], quote=True)}\">Apply here</a>")
    return "\n".join(lines)


def group_pending(pending: list) -> list:
    """Same role listed once per city -> one alert with all locations.
    Prioritizes Pune jobs first, then explicit Java/Spring titles."""
    groups = {}
    for j in pending:
        key = (j["company"], j["title"].strip().lower())
        g = groups.setdefault(key, {**j, "ids": [], "locations": []})
        g["ids"].append(j["id"])
        if j["location"] not in g["locations"]:
            g["locations"].append(j["location"])
    return sorted(
        groups.values(),
        key=lambda j: (
            not any(PUNE_REGEX.search(l) for l in j["locations"]),
            not JAVA_TITLE_REGEX.search(j["title"]),
        ),
    )


# ---------- STATE ----------
def load_state(today: date) -> dict:
    empty = {"seen": {}, "baselined": [], "fail_counts": {}, "retries": {},
             "last_fetched": {}, "initialized": False}
    if not os.path.exists(STATE_FILE):
        return empty
    with open(STATE_FILE, encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, list):  # oldest format: plain list of IDs
        data = {"seen": data, "baselined": [], "initialized": True}
    if isinstance(data.get("seen"), list):  # previous format: list -> {id: last_seen_date}
        data["seen"] = {i: today.isoformat() for i in data["seen"]}
    data.setdefault("seen", {})
    data.setdefault("baselined", [])
    data.setdefault("fail_counts", {})
    data.setdefault("retries", {})
    data.setdefault("last_fetched", {})
    data.setdefault("initialized", True)
    return data


def save_state(seen: dict, baselined: set, fail_counts: dict, retries: dict,
               last_fetched: dict) -> None:
    retries = {k: v for k, v in retries.items() if k not in seen}
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"seen": dict(sorted(seen.items())), "baselined": sorted(baselined),
                   "fail_counts": fail_counts, "retries": retries,
                   "last_fetched": last_fetched, "initialized": True},
                  f, indent=1)
    os.replace(tmp, STATE_FILE)  # atomic: never leaves a half-written state file


# ---------- SOURCES ----------
def build_sources() -> list:
    s = []
    s += [{"fn": fetch_greenhouse, "args": (k, n), "label": f"gh/{k}", "prefix": f"gh:{k}:"}
          for k, n in GREENHOUSE.items()]
    s += [{"fn": fetch_lever, "args": (k, n), "label": f"lv/{k}", "prefix": f"lv:{k}:"}
          for k, n in LEVER.items()]
    s += [{"fn": fetch_ashby, "args": (k, n), "label": f"as/{k}", "prefix": f"as:{k}:"}
          for k, n in ASHBY.items()]
    s += [{"fn": fetch_smartrecruiters, "args": (k, n), "label": f"sr/{k}", "prefix": f"sr:{k}:"}
          for k, n in SMARTRECRUITERS.items()]
    s += [{"fn": fetch_oracle_hcm, "args": cfg, "label": f"ohcm/{cfg[0]}", "prefix": f"ohcm:{cfg[0]}:"}
          for cfg in ORACLE_HCM]
    s += [{"fn": fetch_successfactors, "args": cfg, "label": f"sf/{cfg[0]}", "prefix": f"sf:{cfg[0]}:"}
          for cfg in SUCCESSFACTORS]
    s += [
        {"fn": fetch_amazon, "args": (), "label": "amz/amazon", "prefix": "amz:"},
        {"fn": fetch_atlassian, "args": (), "label": "atl/atlassian", "prefix": "atl:"},
        {"fn": fetch_remotive, "args": (), "label": "rmv/remotive", "prefix": "rmv:"},
        {"fn": fetch_jobicy, "args": (), "label": "jbc/jobicy", "prefix": "jbc:"},
        {"fn": fetch_remoteok, "args": (), "label": "rok/remoteok", "prefix": "rok:"},
    ]
    # "wd2/" (not "wd/"): Workday runs targeted Pune Java & India Java queries with round-robin batching.
    s += [{"fn": fetch_workday, "args": cfg, "label": f"wd2/{cfg[0]}", "prefix": f"wd:{cfg[2]}:"}
          for cfg in WORKDAY]
    return s


def run_source(src: dict):
    try:
        return src, src["fn"](*src["args"]), None
    except Exception as e:
        return src, None, e


def run_workday_batch(batch: list, deadline: float) -> list:
    """Workday companies one after another. Stops early if we run out of time or Workday
    starts rate-limiting this IP (the other companies would just be rate-limited too)."""
    results = []
    for src in batch:
        if time.monotonic() > deadline:
            print("::notice::Workday time budget used up, remaining companies wait for next run")
            break
        res = run_source(src)
        results.append(res)
        if isinstance(res[2], RateLimited):
            print("::notice::Workday is rate-limiting this IP, skipping the rest this run")
            break
    return results


def main():
    start = time.monotonic()
    today = date.today()
    today_s = today.isoformat()
    state = load_state(today)
    first_run = not state["initialized"]
    seen, baselined = state["seen"], set(state["baselined"])
    fail_counts, retries = state["fail_counts"], state["retries"]
    last_fetched = state["last_fetched"]

    sources = build_sources()
    # Workday is slow and rate-limited: one thread, a few companies per run (least recently
    # fetched first). Everything else is fetched in parallel.
    wd_all = [s for s in sources if s["label"].startswith("wd2/")]
    others = [s for s in sources if not s["label"].startswith("wd2/")]
    wd_batch = sorted(wd_all, key=lambda s: last_fetched.get(s["label"], ""))[:WORKDAY_PER_RUN]
    with ThreadPoolExecutor(max_workers=10) as ex:
        wd_future = ex.submit(run_workday_batch, wd_batch, start + WORKDAY_BUDGET_SECONDS)
        results = list(ex.map(run_source, others))
        results += wd_future.result()

    pending, failed = [], []
    desc_fetches = 0
    ok_labels, rate_limited_hosts = set(), set()
    for src, jobs, err in results:
        label = src["label"]
        if isinstance(err, RateLimited):  # not a failure: retried first on the next run
            print(f"::notice::{label} rate-limited by Workday, will retry next run")
            continue
        if err is not None:
            failed.append(src)
            fail_counts[label] = fail_counts.get(label, 0) + 1
            print(f"::warning::{label} failed ({fail_counts[label]} in a row): "
                  f"{type(err).__name__}: {redact(err)}")
            continue
        fail_counts[label] = 0
        ok_labels.add(label)
        if label.startswith("wd2/"):
            last_fetched[label] = datetime.now(timezone.utc).isoformat()

        for j in jobs:  # refresh "last seen" so active postings are never pruned
            if j["id"] in seen:
                seen[j["id"]] = today_s
        new = [j for j in jobs if j["id"] not in seen]

        if label not in baselined and not BACKFILL_EXISTING:
            # first time we see this source: silently baseline it (no alert flood)
            for j in new:
                seen[j["id"]] = today_s
            baselined.add(label)
            continue
        baselined.add(label)

        for j in new:
            if not matches_filters(j):
                seen[j["id"]] = today_s
                continue
            # Enough alerts are already queued for this run: leave the rest unseen for next run
            if len(pending) >= MAX_ALERTS_PER_RUN:
                continue
            host = j["meta"][1] if j.get("meta") and j["meta"][0] == "wd" else None
            if host in rate_limited_hosts:  # Workday already said "slow down" this run
                continue
            if "desc" not in j:  # this job needs a description download
                if desc_fetches >= MAX_DESC_FETCHES_PER_RUN:
                    continue
                if time.monotonic() - start > RUN_BUDGET_SECONDS:
                    continue  # out of time: leave unseen, picked up next run
                desc_fetches += 1
            status, exp = check_experience(j)
            if status == "skip":
                seen[j["id"]] = today_s
                retries.pop(j["id"], None)
            elif status == "ok":
                j["exp"] = exp
                j["match"] = ROLE_REGEX.search(j["title"]).group(0).strip().lower()
                pending.append(j)  # marked seen only after the alert is sent
            elif status == "defer":  # rate-limited: leave unseen, no retry penalty
                if host:
                    rate_limited_hosts.add(host)
            else:  # "retry": try again next run, but give up after MAX_RETRIES
                n = retries.get(j["id"], 0) + 1
                if n >= MAX_RETRIES:
                    seen[j["id"]] = today_s
                    retries.pop(j["id"], None)
                    print(f"::warning::giving up on {j['company']} - {j['title']} after {n} tries")
                else:
                    retries[j["id"]] = n

    # prune old IDs, but never from a source that failed this run
    failed_prefixes = tuple(s["prefix"] for s in sources if s["label"] not in ok_labels)
    cutoff = (today - timedelta(days=PRUNE_AFTER_DAYS)).isoformat()
    seen = {k: v for k, v in seen.items() if v >= cutoff or k.startswith(failed_prefixes)}

    if first_run and not BACKFILL_EXISTING:
        save_state(seen, baselined, fail_counts, retries, last_fetched)
        send_telegram(f"Job monitor initialized. Tracking {len(seen)} existing roles "
                      f"across {len(sources) - len(failed)} companies.")
        return

    alerts = group_pending(pending)
    if first_run:
        try:
            send_telegram(f"Job monitor started on {len(sources) - len(failed)} companies. "
                          f"Sending matching roles that already exist, up to {MAX_ALERTS_PER_RUN} "
                          f"per run until all are delivered.")
        except Exception as e:
            print(f"::warning::Telegram send failed: {redact(e)}")
    sent = 0
    for job in alerts[:MAX_ALERTS_PER_RUN]:
        try:
            send_telegram(format_job(job))
        except Exception as e:
            print(f"::warning::Telegram send failed: {redact(e)}")
            break
        for jid in job["ids"]:
            seen[jid] = today_s
            retries.pop(jid, None)
        sent += 1
        time.sleep(1.1)

    # tell me when a source has been broken for several runs (slug changed, API moved, ...)
    for src in failed:
        n = fail_counts[src["label"]]
        if n == FAIL_ALERT_AFTER:
            try:
                send_telegram(f"Job monitor: source <b>{html.escape(src['label'])}</b> has failed "
                              f"{n} runs in a row. Check its slug/API.")
            except Exception as e:
                print(f"::warning::Telegram send failed: {redact(e)}")

    save_state(seen, baselined, fail_counts, retries, last_fetched)
    print(f"Done. Sent {sent} alerts, {len(alerts) - sent} queued, {len(failed)} sources failed.")
    if failed and len(failed) == len(sources):
        raise SystemExit("All sources failed")


if __name__ == "__main__":
    main()
