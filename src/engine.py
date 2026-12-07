"""Multi-source Remote Tech & AI Jobs aggregation & normalization engine.

Uses strictly public, official JSON/RSS APIs with full source attribution and
direct canonical links back to every originating board. Pure Python 3.12 stdlib
for sub-second cold starts and tiny 128 MB RAM footprint.
"""

from __future__ import annotations

import hashlib
import html
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any

USER_AGENT = "RemoteTechAIJobsAPI/1.0 (+https://apify.com)"

# Approximate FX rates to USD for salary floor filtering (non-accounting estimate).
FX_TO_USD: dict[str, float] = {
    "USD": 1.0,
    "EUR": 1.08,
    "GBP": 1.27,
    "CAD": 0.72,
    "AUD": 0.65,
    "CHF": 1.13,
    "SGD": 0.74,
    "JPY": 0.0066,
    "CNY": 0.14,
    "INR": 0.012,
    "PLN": 0.25,
    "SEK": 0.094,
}

TECH_SKILL_PATTERNS: dict[str, str] = {
    "python": r"\bpython\b",
    "typescript": r"\btypescript\b",
    "javascript": r"\bjavascript\b",
    "rust": r"\brust\b",
    "go": r"\bgolang\b|\bgo\b",
    "java": r"\bjava\b",
    "csharp": r"\bc#|\bcsharp\b|\.net\b",
    "cpp": r"\bc\+\+",
    "sql": r"\bsql\b",
    "postgres": r"\bpostgres(?:ql)?\b",
    "redis": r"\bredis\b",
    "kafka": r"\bkafka\b",
    "spark": r"\b(?:py)?spark\b",
    "react": r"\breact(?:js)?\b",
    "nextjs": r"\bnext\.?js\b",
    "vue": r"\bvue(?:\.js)?\b",
    "nodejs": r"\bnode\.?js\b",
    "fastapi": r"\bfastapi\b",
    "django": r"\bdjango\b",
    "docker": r"\bdocker\b",
    "kubernetes": r"\bkubernetes\b|\bk8s\b",
    "terraform": r"\bterraform\b",
    "aws": r"\baws\b|\bamazon web services\b",
    "gcp": r"\bgcp\b|\bgoogle cloud\b",
    "azure": r"\bazure\b",
    "pytorch": r"\bpytorch\b",
    "tensorflow": r"\btensorflow\b",
    "jax": r"\bjax\b",
    "cuda": r"\bcuda\b|\btriton\b",
    "llm": r"\bllms?\b|\blarge language model",
    "rag": r"\brag\b|\bretrieval[- ]augmented",
    "ai-agents": r"\bai agents?\b|\bagentic\b|\blanggraph\b|\blangchain\b",
    "mcp": r"\bmcp\b|\bmodel context protocol\b",
    "rlhf": r"\brlhf\b|\breinforcement learning\b|\bpost[- ]training\b",
    "mlops": r"\bmlops\b|\bml platform\b|\bvllm\b|\binference\b",
    "nlp": r"\bnlp\b|\bnatural language processing\b",
    "computer-vision": r"\bcomputer vision\b|\bmultimodal\b|\bdiffusion\b",
    "openai": r"\bopenai\b",
    "anthropic": r"\banthropic\b|\bclaude\b",
    "swift": r"\bswift\b|\bios\b",
    "kotlin": r"\bkotlin\b|\bandroid\b",
    "unity": r"\bunity\b",
    "unreal": r"\bunreal\b",
    "graphql": r"\bgraphql\b",
    "snowflake": r"\bsnowflake\b",
    "dbt": r"\bdbt\b",
}

COMPILED_SKILLS = {k: re.compile(pat, re.IGNORECASE) for k, pat in TECH_SKILL_PATTERNS.items()}

AI_ML_TITLE_RE = re.compile(
    r"\b(ai|ml|machine learning|deep learning|llm|genai|generative ai|nlp|"
    r"computer vision|research scientist|applied scientist|mlops|ai engineer|"
    r"agentic|prompt engineer|reinforcement learning|data scientist|inference|"
    r"post[- ]training|foundation model|alignment|multimodal)\b",
    re.IGNORECASE,
)

TAG_STRIP_RE = re.compile(r"<[^>]+>")
WS_RE = re.compile(r"\s+")


def _http_get(url: str, timeout: float = 15.0, retries: int = 2) -> bytes:
    last_err: Exception | None = None
    for attempt in range(retries):
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": USER_AGENT,
                "Accept": "application/json, application/rss+xml, application/xml, text/xml, */*",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            last_err = exc
            if exc.code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                time.sleep(0.8 * (2**attempt))
                continue
            raise RuntimeError(f"HTTP {exc.code} for {url}") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_err = exc
            if attempt < retries - 1:
                time.sleep(0.8 * (2**attempt))
                continue
            raise RuntimeError(f"Network error for {url}: {exc}") from exc
    raise RuntimeError(f"Failed fetching {url}: {last_err}")


def clean_html_text(raw: str | None, max_len: int = 1200) -> str:
    if not raw:
        return ""
    text = html.unescape(str(raw))
    text = re.sub(r"<(br|p|div|li|h[1-6])[^>]*>", " ", text, flags=re.IGNORECASE)
    text = TAG_STRIP_RE.sub(" ", text)
    text = html.unescape(text)
    text = WS_RE.sub(" ", text).strip()
    if len(text) > max_len:
        return text[: max_len - 3].rstrip() + "..."
    return text


def parse_timestamp(val: Any) -> str | None:
    if val is None or val == "":
        return None
    if isinstance(val, (int, float)):
        ts = float(val)
        if ts > 1e12:
            ts /= 1000.0
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
        except (ValueError, OSError):
            return None
    s = str(val).strip()
    if s.isdigit():
        return parse_timestamp(int(s))
    iso_s = s[:-1] + "+00:00" if s.endswith("Z") else s
    try:
        dt = datetime.fromisoformat(iso_s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except (TypeError, ValueError):
        return None


def compute_job_key(company: str, title: str) -> str:
    def norm(x: str) -> str:
        x = (x or "").lower().strip()
        x = re.sub(r"\b(inc|llc|ltd|corp|co|gmbh|labs|technologies|remote)\b", "", x)
        x = re.sub(r"[^a-z0-9]+", "", x)
        return x

    base = f"{norm(company)}::{norm(title)}"
    return hashlib.sha1(base.encode("utf-8")).hexdigest()[:16]


def classify_seniority(title: str, explicit: list[str] | str | None = None) -> str:
    joined = title or ""
    if isinstance(explicit, list):
        joined += " " + " ".join(str(x) for x in explicit)
    elif explicit:
        joined += " " + str(explicit)
    low = joined.lower()
    if re.search(r"\b(intern|internship|co-op|apprentice)\b", low):
        return "intern"
    if re.search(r"\b(cto|ceo|vp|vice president|chief|svp|evp|head of|director)\b", low):
        return "executive"
    if re.search(r"\b(staff|principal|distinguished|fellow|architect)\b", low):
        return "staff_principal"
    if re.search(r"\b(lead|manager|team lead|tech lead|engineering manager)\b", low):
        return "lead_manager"
    if re.search(r"\b(senior|sr\.?|iii|iv|l5|l6)\b", low):
        return "senior"
    if re.search(r"\b(junior|jr\.?|entry[- ]level|new grad|graduate|associate|i)\b", low):
        return "junior"
    if re.search(r"\b(mid[- ]?level|intermediate|ii)\b", low):
        return "mid"
    return "unspecified"


def classify_remote_scope(location: str | None) -> str:
    low = (location or "").lower().strip()
    if not low or low in ("remote", "remote only", "fully remote"):
        return "worldwide"
    if any(k in low for k in ("worldwide", "anywhere", "global", "everywhere", "work from anywhere")):
        return "worldwide"
    has_us = bool(re.search(r"\b(usa|u\.s\.|united states|us only|north america|americas|san francisco|new york|seattle|austin|boston)\b", low)) or low == "us"
    has_eu = bool(re.search(r"\b(europe|european|emea|eu|germany|berlin|france|paris|netherlands|amsterdam|spain|poland|portugal|ireland|sweden|switzerland)\b", low))
    has_uk = bool(re.search(r"\b(uk|u\.k\.|united kingdom|london|britain)\b", low))
    has_ca = bool(re.search(r"\b(canada|toronto|vancouver|montreal)\b", low))
    has_apac = bool(re.search(r"\b(apac|asia|australia|singapore|japan|tokyo|india|korea|china|hong kong|taiwan|new zealand)\b", low))
    has_latam = bool(re.search(r"\b(latam|latin america|brazil|mexico|argentina|colombia|south america)\b", low))

    hits = [name for name, flag in (("us", has_us), ("eu", has_eu), ("uk", has_uk), ("canada", has_ca), ("apac", has_apac), ("latam", has_latam)) if flag]
    if len(hits) >= 3:
        return "worldwide"
    if len(hits) == 1:
        return hits[0]
    if len(hits) == 2:
        return "regional"
    return "unspecified"


def is_remote_friendly(location: str | None, title: str = "", extra_text: str = "", default_remote: bool = False) -> bool:
    if default_remote:
        return True
    blob = f"{location or ''} {title} {extra_text[:300]}".lower()
    if any(k in blob for k in ("remote", "anywhere", "worldwide", "distributed", "work from home", "wfh")):
        if "not remote" in blob or "no remote" in blob:
            return False
        return True
    return False


def parse_salary_usd(
    raw_text: str | None = None,
    min_val: float | int | None = None,
    max_val: float | int | None = None,
    currency: str | None = None,
    period: str | None = None,
) -> tuple[int | None, int | None, str | None]:
    """Normalize explicit or text-based salary range into approximate annual USD."""
    cur = (currency or "USD").upper().strip()
    if cur == "$":
        cur = "USD"
    elif cur == "€":
        cur = "EUR"
    elif cur == "£":
        cur = "GBP"

    lo = float(min_val) if min_val not in (None, "", 0) else None
    hi = float(max_val) if max_val not in (None, "", 0) else None

    if lo is None and hi is None and raw_text:
        t = str(raw_text).strip()
        if "€" in t or "EUR" in t.upper():
            cur = "EUR"
        elif "£" in t or "GBP" in t.upper():
            cur = "GBP"
        elif "CAD" in t.upper() or "C$" in t:
            cur = "CAD"
        elif "AUD" in t.upper() or "A$" in t:
            cur = "AUD"
        m = re.search(
            r"[\$€£]?\s*(\d{2,3}(?:,\d{3})+|\d+(?:\.\d+)?\s*[kK])\s*(?:-|–|—|to)\s*[\$€£]?\s*(\d{2,3}(?:,\d{3})+|\d+(?:\.\d+)?\s*[kK])",
            t,
        )
        if m:
            def to_num(tok: str) -> float:
                s = tok.replace(",", "").strip().lower()
                return float(s[:-1]) * 1000.0 if s.endswith("k") else float(s)
            lo, hi = to_num(m.group(1)), to_num(m.group(2))
            if not period:
                if re.search(r"/\s*h|hourly|per hour", t, re.IGNORECASE):
                    period = "hour"
                elif re.search(r"/\s*mo|monthly|per month", t, re.IGNORECASE):
                    period = "month"
        else:
            m1 = re.search(r"[\$€£]\s*(\d{2,3}(?:,\d{3})+|\d{2,3}\s*[kK])", t)
            if m1:
                s = m1.group(1).replace(",", "").strip().lower()
                lo = float(s[:-1]) * 1000.0 if s.endswith("k") else float(s)
                hi = lo

    if lo is None and hi is None:
        return None, None, None

    p = (period or "year").lower()
    mult = 1.0
    if "hour" in p:
        mult = 2000.0
    elif "month" in p:
        mult = 12.0
    elif "week" in p:
        mult = 50.0
    elif "day" in p:
        mult = 250.0

    fx = FX_TO_USD.get(cur, 1.0)
    usd_lo = int(round(lo * mult * fx)) if lo is not None else None
    usd_hi = int(round(hi * mult * fx)) if hi is not None else None
    if usd_lo and usd_lo < 5000 and usd_hi and usd_hi < 5000 and p == "year":
        # Likely hourly rate mislabeled as yearly or truncated
        return None, None, cur
    if usd_lo and usd_hi and usd_lo > usd_hi:
        usd_lo, usd_hi = usd_hi, usd_lo
    return usd_lo, usd_hi, cur


def extract_tech_tags(title: str, raw_tags: list[str], description: str) -> list[str]:
    blob = f"{title} {' '.join(raw_tags)} {description[:1500]}"
    found = [name for name, rx in COMPILED_SKILLS.items() if rx.search(blob)]
    return found[:20]


def make_job(
    *,
    source: str,
    source_attribution: str,
    source_id: str,
    title: str,
    company: str,
    url: str,
    apply_url: str | None = None,
    location: str | None = None,
    employment_type: str | None = None,
    seniority_raw: list[str] | str | None = None,
    raw_tags: list[str] | None = None,
    salary_raw: str | None = None,
    salary_min: float | int | None = None,
    salary_max: float | int | None = None,
    salary_currency: str | None = None,
    salary_period: str | None = None,
    published_at: Any = None,
    description_html: str | None = None,
    default_remote: bool = True,
    include_description: bool = True,
) -> dict[str, Any]:
    clean_title = WS_RE.sub(" ", html.unescape(title or "")).strip()
    clean_company = WS_RE.sub(" ", html.unescape(company or "")).strip()
    desc = clean_html_text(description_html, max_len=1200)
    tags_list = [str(t).strip() for t in (raw_tags or []) if str(t).strip()]
    tech_tags = extract_tech_tags(clean_title, tags_list, desc)
    s_lo, s_hi, s_cur = parse_salary_usd(
        raw_text=salary_raw or desc[:500],
        min_val=salary_min,
        max_val=salary_max,
        currency=salary_currency,
        period=salary_period,
    )
    ai_flag = bool(AI_ML_TITLE_RE.search(clean_title)) or any(
        t in tech_tags for t in ("pytorch", "tensorflow", "jax", "llm", "rag", "ai-agents", "mcp", "rlhf", "mlops", "nlp", "computer-vision")
    )
    is_rem = is_remote_friendly(location, clean_title, desc, default_remote=default_remote)
    pub_iso = parse_timestamp(published_at)

    rec: dict[str, Any] = {
        "jobKey": compute_job_key(clean_company, clean_title),
        "source": source,
        "sourceAttribution": source_attribution,
        "sourceId": str(source_id),
        "title": clean_title,
        "company": clean_company,
        "location": (location or "Remote").strip() or "Remote",
        "isRemote": is_rem,
        "remoteScope": classify_remote_scope(location),
        "seniority": classify_seniority(clean_title, seniority_raw),
        "employmentType": employment_type or None,
        "isAiMlRole": ai_flag,
        "salaryMinUsd": s_lo,
        "salaryMaxUsd": s_hi,
        "salaryCurrency": s_cur,
        "salaryRaw": salary_raw or None,
        "techTags": tech_tags,
        "boardTags": tags_list[:12],
        "url": url,
        "applyUrl": apply_url or url,
        "publishedAt": pub_iso,
        "fetchedAt": datetime.now(timezone.utc).isoformat(),
    }
    if include_description:
        rec["descriptionExcerpt"] = desc
    return rec


def fetch_himalayas(limit: int, include_description: bool) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    cursor: str | None = None
    while len(out) < limit:
        batch = min(20, limit - len(out))
        params: dict[str, Any] = {"limit": batch}
        if cursor:
            params["cursor"] = cursor
        url = "https://himalayas.app/jobs/api?" + urllib.parse.urlencode(params)
        data = json.loads(_http_get(url).decode("utf-8"))
        jobs = data.get("jobs") or []
        if not jobs:
            break
        for j in jobs:
            locs = j.get("locationRestrictions") or []
            loc_str = ", ".join(str(x) for x in locs) if locs else "Worldwide"
            link = j.get("guid") or j.get("applicationLink") or "https://himalayas.app/jobs"
            out.append(make_job(
                source="himalayas",
                source_attribution="Himalayas (https://himalayas.app)",
                source_id=str(j.get("guid") or j.get("title")),
                title=j.get("title") or "",
                company=j.get("companyName") or "",
                url=link,
                apply_url=j.get("applicationLink") or link,
                location=loc_str,
                employment_type=j.get("employmentType"),
                seniority_raw=j.get("seniority"),
                raw_tags=(j.get("categories") or []) + (j.get("parentCategories") or []),
                salary_min=j.get("minSalary"),
                salary_max=j.get("maxSalary"),
                salary_currency=j.get("currency"),
                salary_period=j.get("salaryPeriod"),
                published_at=j.get("pubDate"),
                description_html=j.get("description") or j.get("excerpt"),
                default_remote=True,
                include_description=include_description,
            ))
        cursor = data.get("nextCursor")
        if not cursor or len(out) >= limit:
            break
    return out[:limit]


def fetch_jobicy(limit: int, include_description: bool) -> list[dict[str, Any]]:
    count = max(1, min(100, limit))
    url = f"https://jobicy.com/api/jobs?count={count}"
    data = json.loads(_http_get(url).decode("utf-8"))
    out: list[dict[str, Any]] = []
    for j in (data.get("jobs") or [])[:limit]:
        s_min = j.get("salaryMin") or j.get("annualSalaryMin")
        s_max = j.get("salaryMax") or j.get("annualSalaryMax")
        s_cur = j.get("salaryCurrency")
        jtypes = j.get("jobType") or []
        jtype = ", ".join(jtypes) if isinstance(jtypes, list) else str(jtypes)
        ind = j.get("jobIndustry") or []
        tags = ind if isinstance(ind, list) else [str(ind)]
        out.append(make_job(
            source="jobicy",
            source_attribution="Jobicy (https://jobicy.com)",
            source_id=str(j.get("id") or j.get("url")),
            title=j.get("jobTitle") or "",
            company=j.get("companyName") or "",
            url=j.get("url") or "https://jobicy.com",
            apply_url=j.get("url") or "https://jobicy.com",
            location=j.get("jobGeo") or "Anywhere",
            employment_type=jtype or None,
            seniority_raw=j.get("jobLevel"),
            raw_tags=tags,
            salary_min=s_min,
            salary_max=s_max,
            salary_currency=s_cur,
            salary_period=j.get("salaryPeriod") or "year",
            published_at=j.get("pubDate"),
            description_html=j.get("jobDescription") or j.get("jobExcerpt"),
            default_remote=True,
            include_description=include_description,
        ))
    return out


def fetch_arbeitnow(limit: int, include_description: bool) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    page = 1
    while len(out) < limit and page <= 3:
        url = f"https://www.arbeitnow.com/api/job-board-api?page={page}"
        data = json.loads(_http_get(url).decode("utf-8"))
        rows = data.get("data") or []
        if not rows:
            break
        for j in rows:
            jtypes = j.get("job_types") or []
            out.append(make_job(
                source="arbeitnow",
                source_attribution="Arbeitnow (https://www.arbeitnow.com)",
                source_id=str(j.get("slug") or j.get("url")),
                title=j.get("title") or "",
                company=j.get("company_name") or "",
                url=j.get("url") or "https://www.arbeitnow.com",
                location=j.get("location") or ("Remote" if j.get("remote") else ""),
                employment_type=", ".join(jtypes) if isinstance(jtypes, list) else None,
                raw_tags=j.get("tags") or [],
                published_at=j.get("created_at"),
                description_html=j.get("description"),
                default_remote=bool(j.get("remote")),
                include_description=include_description,
            ))
            if len(out) >= limit:
                break
        page += 1
    return out


def fetch_remoteok(limit: int, include_description: bool) -> list[dict[str, Any]]:
    data = json.loads(_http_get("https://remoteok.com/api").decode("utf-8"))
    rows = data[1:] if isinstance(data, list) and data and "legal" in data[0] else (data if isinstance(data, list) else [])
    out: list[dict[str, Any]] = []
    for j in rows[:limit]:
        if not isinstance(j, dict) or not j.get("position"):
            continue
        rok_url = j.get("url") or f"https://remoteok.com/remote-jobs/{j.get('slug', j.get('id', ''))}"
        out.append(make_job(
            source="remoteok",
            source_attribution="Remote OK (https://remoteok.com)",
            source_id=str(j.get("id") or j.get("slug")),
            title=j.get("position") or "",
            company=j.get("company") or "",
            url=rok_url,
            apply_url=rok_url,  # Respect Remote OK attribution link requirement
            location=j.get("location") or "Worldwide",
            raw_tags=j.get("tags") or [],
            salary_min=j.get("salary_min"),
            salary_max=j.get("salary_max"),
            salary_currency="USD",
            published_at=j.get("date") or j.get("epoch"),
            description_html=j.get("description"),
            default_remote=True,
            include_description=include_description,
        ))
    return out


def fetch_weworkremotely(limit: int, include_description: bool) -> list[dict[str, Any]]:
    raw = _http_get("https://weworkremotely.com/remote-jobs.rss")
    root = ET.fromstring(raw)
    items = root.findall("./channel/item")
    out: list[dict[str, Any]] = []
    for it in items[:limit]:
        full_title = (it.findtext("title") or "").strip()
        if ":" in full_title:
            company, title = [p.strip() for p in full_title.split(":", 1)]
        else:
            company, title = "", full_title
        link = (it.findtext("link") or "").strip()
        region = (it.findtext("region") or "").strip() or "Remote"
        category = (it.findtext("category") or "").strip()
        jtype = (it.findtext("type") or "").strip() or None
        pub = it.findtext("pubDate")
        desc = it.findtext("description")
        guid = it.findtext("guid") or link
        out.append(make_job(
            source="weworkremotely",
            source_attribution="We Work Remotely (https://weworkremotely.com)",
            source_id=str(guid),
            title=title,
            company=company,
            url=link,
            location=region,
            employment_type=jtype,
            raw_tags=[category] if category else [],
            published_at=pub,
            description_html=desc,
            default_remote=True,
            include_description=include_description,
        ))
    return out


def fetch_hn_hiring(limit: int, include_description: bool) -> list[dict[str, Any]]:
    story_url = (
        "https://hn.algolia.com/api/v1/search_by_date?"
        + urllib.parse.urlencode({
            "query": '"Ask HN: Who is hiring?"',
            "tags": "story,author_whoishiring",
            "hitsPerPage": 1,
        })
    )
    story_data = json.loads(_http_get(story_url).decode("utf-8"))
    hits = story_data.get("hits") or []
    if not hits:
        return []
    story_id = hits[0].get("objectID")
    comments_url = (
        "https://hn.algolia.com/api/v1/search_by_date?"
        + urllib.parse.urlencode({
            "tags": f"comment,story_{story_id}",
            "hitsPerPage": min(200, max(20, limit)),
        })
    )
    cdata = json.loads(_http_get(comments_url).decode("utf-8"))
    out: list[dict[str, Any]] = []
    for c in cdata.get("hits") or []:
        # Top-level comments only (direct job posts, not replies)
        if str(c.get("parent_id")) != str(story_id):
            continue
        raw_html = c.get("comment_text") or ""
        first_line = clean_html_text(re.split(r"<p>|\n", raw_html, maxsplit=1)[0], max_len=240)
        if not first_line or "|" not in first_line:
            continue
        parts = [p.strip() for p in first_line.split("|") if p.strip()]
        company = parts[0][:80]
        title = parts[1][:120] if len(parts) > 1 else "Software / AI Engineer"
        loc = " | ".join(parts[2:])[:120] if len(parts) > 2 else ""
        cid = str(c.get("objectID"))
        hn_link = f"https://news.ycombinator.com/item?id={cid}"
        out.append(make_job(
            source="hn_hiring",
            source_attribution="Hacker News Who's Hiring (https://news.ycombinator.com)",
            source_id=cid,
            title=title,
            company=company,
            url=hn_link,
            location=loc,
            salary_raw=first_line,
            published_at=c.get("created_at"),
            description_html=raw_html,
            default_remote=False,
            include_description=include_description,
        ))
        if len(out) >= limit:
            break
    return out


def fetch_greenhouse(slugs: list[str], limit: int, include_description: bool) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    per_board = max(15, limit // max(1, len(slugs)) + 20)
    for slug in slugs:
        s = slug.strip().lower()
        if not s:
            continue
        url = f"https://boards-api.greenhouse.io/v1/boards/{urllib.parse.quote(s)}/jobs"
        try:
            data = json.loads(_http_get(url, timeout=12.0).decode("utf-8"))
        except Exception:
            continue
        for j in (data.get("jobs") or [])[:per_board]:
            loc = (j.get("location") or {}).get("name") or ""
            depts = [d.get("name") for d in (j.get("departments") or []) if d.get("name")]
            out.append(make_job(
                source=f"greenhouse:{s}",
                source_attribution=f"Greenhouse Board ({s})",
                source_id=str(j.get("id")),
                title=j.get("title") or "",
                company=j.get("company_name") or s.capitalize(),
                url=j.get("absolute_url") or f"https://boards.greenhouse.io/{s}",
                location=loc,
                raw_tags=depts,
                published_at=j.get("first_published") or j.get("updated_at"),
                description_html=j.get("content") or "",
                default_remote=False,
                include_description=include_description,
            ))
    return out[:limit]


def fetch_ashby(slugs: list[str], limit: int, include_description: bool) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    per_board = max(15, limit // max(1, len(slugs)) + 20)
    for slug in slugs:
        s = slug.strip().lower()
        if not s:
            continue
        url = f"https://api.ashbyhq.com/posting-api/job-board/{urllib.parse.quote(s)}"
        try:
            data = json.loads(_http_get(url, timeout=12.0).decode("utf-8"))
        except Exception:
            continue
        for j in (data.get("jobs") or [])[:per_board]:
            loc = j.get("location") or ""
            workplace = str(j.get("workplaceType") or "")
            is_rem_flag = bool(j.get("isRemote")) or workplace.lower() == "remote"
            if is_rem_flag and "remote" not in loc.lower():
                loc = f"Remote ({loc})" if loc else "Remote"
            tags = [x for x in (j.get("department"), j.get("team")) if x]
            out.append(make_job(
                source=f"ashby:{s}",
                source_attribution=f"Ashby Job Board ({s})",
                source_id=str(j.get("id") or j.get("jobUrl")),
                title=j.get("title") or "",
                company=s.capitalize(),
                url=j.get("jobUrl") or f"https://jobs.ashbyhq.com/{s}",
                apply_url=j.get("applyUrl") or j.get("jobUrl"),
                location=loc,
                employment_type=j.get("employmentType"),
                raw_tags=tags,
                published_at=j.get("publishedAt"),
                description_html=j.get("descriptionPlain") or j.get("descriptionHtml") or "",
                default_remote=is_rem_flag,
                include_description=include_description,
            ))
    return out[:limit]


def fetch_remotive(limit: int, include_description: bool) -> list[dict[str, Any]]:
    url = f"https://remotive.com/api/remote-jobs?limit={min(100, limit)}"
    data = json.loads(_http_get(url).decode("utf-8"))
    out: list[dict[str, Any]] = []
    for j in (data.get("jobs") or [])[:limit]:
        r_url = j.get("url") or "https://remotive.com"
        out.append(make_job(
            source="remotive",
            source_attribution="Remotive (https://remotive.com)",
            source_id=str(j.get("id") or r_url),
            title=j.get("title") or "",
            company=j.get("company_name") or "",
            url=r_url,
            apply_url=r_url,
            location=j.get("candidate_required_location") or "Worldwide",
            employment_type=j.get("job_type"),
            raw_tags=([j["category"]] if j.get("category") else []) + (j.get("tags") or []),
            salary_raw=j.get("salary"),
            published_at=j.get("publication_date"),
            description_html=j.get("description"),
            default_remote=True,
            include_description=include_description,
        ))
    return out


def aggregate_jobs(
    *,
    sources: list[str],
    greenhouse_boards: list[str] | None = None,
    ashby_boards: list[str] | None = None,
    keywords: list[str] | None = None,
    exclude_keywords: list[str] | None = None,
    ai_ml_only: bool = False,
    remote_only: bool = True,
    remote_scopes: list[str] | None = None,
    seniority_levels: list[str] | None = None,
    min_salary_usd: int = 0,
    published_within_days: int = 14,
    include_description: bool = True,
    per_source_limit: int = 100,
    max_items: int = 150,
    seen_keys: set[str] | None = None,
) -> tuple[list[dict[str, Any]], list[str], dict[str, Any]]:
    """Fetch selected boards in parallel, deduplicate, filter, and sort newest-first."""
    gh_slugs = greenhouse_boards or ["anthropic", "stripe", "cloudflare", "figma", "databricks", "scaleai"]
    ash_slugs = ashby_boards or ["linear", "openai", "notion", "ramp", "perplexity", "cohere"]

    dispatch = {
        "himalayas": lambda: fetch_himalayas(per_source_limit, include_description),
        "jobicy": lambda: fetch_jobicy(per_source_limit, include_description),
        "arbeitnow": lambda: fetch_arbeitnow(per_source_limit, include_description),
        "remoteok": lambda: fetch_remoteok(per_source_limit, include_description),
        "weworkremotely": lambda: fetch_weworkremotely(per_source_limit, include_description),
        "hn_hiring": lambda: fetch_hn_hiring(per_source_limit, include_description),
        "greenhouse": lambda: fetch_greenhouse(gh_slugs, per_source_limit * 2, include_description),
        "ashby": lambda: fetch_ashby(ash_slugs, per_source_limit * 2, include_description),
        "remotive": lambda: fetch_remotive(per_source_limit, include_description),
    }

    enabled = [s.strip().lower() for s in sources if s.strip().lower() in dispatch]
    raw_jobs: list[dict[str, Any]] = []
    source_stats: dict[str, int] = {}
    source_errors: dict[str, str] = {}

    with ThreadPoolExecutor(max_workers=min(8, max(1, len(enabled)))) as pool:
        futs = {pool.submit(dispatch[s]): s for s in enabled}
        for fut in as_completed(futs):
            src = futs[fut]
            try:
                rows = fut.result()
                source_stats[src] = len(rows)
                raw_jobs.extend(rows)
            except Exception as exc:
                source_errors[src] = str(exc)
                source_stats[src] = 0

    # Sort newest first before dedupe so fresher / richer records survive.
    raw_jobs.sort(
        key=lambda j: (
            j.get("publishedAt") or "1970-01-01T00:00:00+00:00",
            1 if j.get("salaryMaxUsd") else 0,
        ),
        reverse=True,
    )

    inc_kws = [k.strip().lower() for k in (keywords or []) if k.strip()]
    exc_kws = [k.strip().lower() for k in (exclude_keywords or []) if k.strip()]
    allowed_scopes = {x.strip().lower() for x in (remote_scopes or []) if x.strip()}
    allowed_sen = {x.strip().lower() for x in (seniority_levels or []) if x.strip()}
    cutoff_dt = (
        datetime.now(timezone.utc) - timedelta(days=published_within_days)
        if published_within_days and published_within_days > 0
        else None
    )

    deduped: list[dict[str, Any]] = []
    local_seen: set[str] = set()
    all_keys: list[str] = []

    for job in raw_jobs:
        jk = job["jobKey"]
        if jk in local_seen:
            continue
        local_seen.add(jk)
        all_keys.append(jk)

        if seen_keys and jk in seen_keys:
            continue
        if remote_only and not job["isRemote"]:
            continue
        if ai_ml_only and not job["isAiMlRole"]:
            continue
        if allowed_scopes and job["remoteScope"] not in allowed_scopes:
            continue
        if allowed_sen and job["seniority"] not in allowed_sen:
            continue

        if min_salary_usd and min_salary_usd > 0:
            hi = job.get("salaryMaxUsd") or job.get("salaryMinUsd") or 0
            if hi < min_salary_usd:
                continue

        if cutoff_dt and job.get("publishedAt"):
            try:
                pdt = datetime.fromisoformat(job["publishedAt"])
                if pdt < cutoff_dt:
                    continue
            except ValueError:
                pass

        title_low = job["title"].lower()
        if exc_kws and any(ek in title_low for ek in exc_kws):
            continue

        if inc_kws:
            hay = " ".join([
                title_low,
                job["company"].lower(),
                " ".join(job["techTags"]).lower(),
                " ".join(job["boardTags"]).lower(),
                (job.get("descriptionExcerpt") or "").lower(),
            ])
            if not any(
                (re.search(rf"\b{re.escape(ik)}\b", hay) if len(ik) <= 3 and ik.isalnum() else ik in hay)
                for ik in inc_kws
            ):
                continue

        deduped.append(job)
        if len(deduped) >= max_items:
            break

    meta = {
        "sourcesEnabled": enabled,
        "sourceRawCounts": source_stats,
        "sourceErrors": source_errors,
        "totalRawFetched": len(raw_jobs),
        "uniqueFetched": len(local_seen),
        "returnedCount": len(deduped),
    }
    return deduped, all_keys, meta
