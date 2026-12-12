#!/usr/bin/env python3
"""
Бот «Барич» / Barič bot

Следит за новостями о взрыве на заводе «Prva iskra – Namenska» в Бариче (12.12.2026):
  1) поиск Google News (латиница и кириллица);
  2) RSS-ленты (СМИ, Google Trends);
  3) страницы сайтов: главные страницы ~30 сербских СМИ, агрегатор Naslovi.net,
     официальные сайты (община Обреновац, Дом здоровья, Минздрав, МВД, водоканал и др.).

Пишет листы:
  «Новости (бот)»      — все найденные материалы с временем публикации;
  «Призывы (бот)»      — те из них, что похожи на призыв о помощи;
  «По изданиям (бот)»  — колонка на каждое издание, его материалы по времени.
Прошлые статьи: при первом запуске переносит ручные записи (bot/seed/) и ищет
по новостным картам сайтов (news sitemap) и Google News с начала события.

Хранилище: Google Sheets (если заданы GOOGLE_CREDENTIALS и SHEET_ID), иначе папка data/.
По желанию: краткое содержание RU/EN, тема, NCD и разбор призывов через Claude API
(если задан ANTHROPIC_API_KEY).

Запуск: python bot/baric_bot.py
"""

from __future__ import annotations

import calendar
import concurrent.futures as cf
import csv
import gzip
import html
import json
import os
import re
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import quote_plus, urljoin, urlsplit, urlunsplit, parse_qsl, urlencode
from zoneinfo import ZoneInfo

import feedparser
import requests
from bs4 import BeautifulSoup

# ===========================================================================
# НАСТРОЙКИ — меняй здесь
# ===========================================================================

TZ = ZoneInfo("Europe/Belgrade")
START = datetime(2026, 12, 12, 3, 0, tzinfo=TZ)   # раньше этого — не брать

# --- 1. Поиск Google News -------------------------------------------------
QUERIES = [
    # латиница
    "Barič", "Barič eksplozija", "Prva iskra Barič", "Obrenovac eksplozija",
    "Dom zdravlja Obrenovac", "Obrenovac dijaliza", "Obrenovac voda cisterne",
    "Barič pomoć donacije", "Barič davanje krvi", "Barič apel", "Barič volonteri",
    "Crveni krst Obrenovac",
    # кириллица
    "Барич", "Барич експлозија", "Прва искра Барич", "Обреновац експлозија",
    "Дом здравља Обреновац", "Обреновац дијализа", "Обреновац вода цистерне",
    "Барич помоћ", "Барич апел", "Црвени крст Обреновац",
]

# --- 2. RSS-ленты ---------------------------------------------------------
# (название, адрес, тип источника). Неработающие ленты бот пропускает.
FEEDS = [
    ("N1", "https://n1info.rs/feed/", "СМИ / Media"),
    ("Nova.rs", "https://nova.rs/feed/", "СМИ / Media"),
    ("Danas", "https://www.danas.rs/feed/", "СМИ / Media"),
    ("Google Trends (Srbija)", "https://trends.google.com/trending/rss?geo=RS", "Тренды / Trends"),
]

# --- 3. Страницы сайтов ---------------------------------------------------
# режим «event»  — берём ссылки, где есть слова о событии (см. ниже);
# режим «place»  — берём ссылки, где упомянуты Барич или Обреновац;
# режим «all_new» — берём ЛЮБУЮ новую ссылку (первый запуск запоминает,
#                   что уже было на странице, и ничего не пишет).
MEDIA = "СМИ / Media"
OFFICIAL = "Официальный / Official"
AGGREGATOR = "Агрегатор / Aggregator"

PAGES = [
    # официальные источники
    ("Opština Obrenovac", "https://www.obrenovac.rs", OFFICIAL, "all_new"),
    ("Dom zdravlja Obrenovac", "https://domzdravljaobrenovac.com", OFFICIAL, "all_new"),
    ("Ministarstvo zdravlja", "https://www.zdravlje.gov.rs", OFFICIAL, "place"),
    ("Gradski zavod za javno zdravlje Beograd", "https://www.zdravlje.org.rs", OFFICIAL, "place"),
    ("Institut Batut", "https://www.batut.org.rs", OFFICIAL, "place"),
    ("MUP Srbije", "https://www.mup.gov.rs", OFFICIAL, "place"),
    ("Beogradski vodovod (BVK)", "https://www.bvk.rs", OFFICIAL, "place"),
    ("Elektrodistribucija Srbije", "https://elektrodistribucija.rs", OFFICIAL, "place"),  # адрес не проверен
    # агрегатор почти всех сербских СМИ
    ("Naslovi.net", "https://naslovi.net", AGGREGATOR, "event"),
    # СМИ
    ("RTS", "https://www.rts.rs", MEDIA, "event"),
    ("N1", "https://n1info.rs", MEDIA, "event"),
    ("Nova.rs", "https://nova.rs", MEDIA, "event"),
    ("Danas", "https://www.danas.rs", MEDIA, "event"),
    ("Blic", "https://www.blic.rs", MEDIA, "event"),
    ("Kurir", "https://www.kurir.rs", MEDIA, "event"),
    ("Telegraf", "https://www.telegraf.rs", MEDIA, "event"),
    ("Novosti", "https://www.novosti.rs", MEDIA, "event"),
    ("Politika", "https://www.politika.rs", MEDIA, "event"),
    ("B92", "https://www.b92.net", MEDIA, "event"),
    ("Informer", "https://informer.rs", MEDIA, "event"),
    ("Alo", "https://www.alo.rs", MEDIA, "event"),
    ("Espreso", "https://www.espreso.co.rs", MEDIA, "event"),
    ("Mondo", "https://mondo.rs", MEDIA, "event"),
    ("Srbija Danas", "https://www.srbijadanas.com", MEDIA, "event"),
    ("Republika", "https://www.republika.rs", MEDIA, "event"),
    ("SD.rs", "https://www.sd.rs", MEDIA, "event"),
    ("021.rs", "https://www.021.rs", MEDIA, "event"),
    ("013info", "https://013info.rs", MEDIA, "event"),
    ("RTV", "https://rtv.rs", MEDIA, "event"),
    ("Tanjug", "https://www.tanjug.rs", MEDIA, "event"),
    ("Beta", "https://beta.rs", MEDIA, "event"),
    ("Vreme", "https://vreme.com", MEDIA, "event"),
    ("Euronews Srbija", "https://www.euronews.rs", MEDIA, "event"),
    ("Pink", "https://pink.rs", MEDIA, "event"),
    ("Happy TV", "https://happytv.rs", MEDIA, "event"),
    ("Sputnik Srbija", "https://lat.sputnikportal.rs", MEDIA, "event"),
    ("Al Jazeera Balkans", "https://balkans.aljazeera.net", MEDIA, "event"),
    ("Radio Slobodna Evropa", "https://www.slobodnaevropa.org", MEDIA, "event"),
    ("SAGA media (Obrenovac)", "https://sagamedia.rs", MEDIA, "place"),
]

# --- Слова-фильтры (строчными; части слов тоже работают) ------------------
KEYWORDS = ["barič", "baric", "prva iskra", "барич", "прва искра"]
PLACE_WORDS = ["obrenovac", "obrenovc", "mislođin", "mislodjin",
               "обреновац", "обреновц", "мислођин"]
EVENT_WORDS = [
    "eksploz", "detonac", "evaku", "dijaliz", "voda", "cistern", "struj", "gas",
    "pomoć", "pomoc", "donac", "krv", "povre", "vanredn", "dom zdravlja", "hitn", "namensk",
    "експлоз", "детонац", "евак", "дијализ", "вода", "цистерн", "струј", "гас",
    "помоћ", "донац", "крв", "повре", "ванредн", "дом здравља", "хитн", "наменск",
]
CALL_WORDS = [
    "apel", "poziv", "potrebn", "donac", "donir", "prikuplj", "davanje krvi", "davaoc",
    "dobrovolj", "volonter", "crveni krst", "humanitar", "uplat", "pomozimo", "pomoć za", "pomoc za",
    "апел", "позив", "потребн", "донац", "донир", "прикупљ", "давање крви", "даваоц",
    "добровољ", "волонтер", "црвени крст", "хуманитар", "уплат", "помозимо", "помоћ за",
]

TOPICS = [
    "Взрыв и пострадавшие / Blast & casualties",
    "Эвакуация / Evacuation",
    "Здравоохранение / Health services",
    "Вода, воздух, свет, газ / Utilities & environment",
    "Призыв о помощи / Call for support",
    "Официальные заявления / Official statements",
    "Причина и расследование / Cause & investigation",
    "Другое / Other",
]
NCD_VALUES = ["Да / Yes", "Косвенно / Indirectly", "Нет / No"]

NEWS_HEADER = [
    "Дата / Date", "Опубликовано / Published", "Издание / Outlet", "Тип источника / Source type",
    "Заголовок (оригинал) / Headline (original)", "Кратко (RU)", "Summary (EN)",
    "Тема / Topic", "Связано с NCD? / NCD-related?", "Призыв? / Call for support?",
    "Ссылка / Link", "Найдено ботом / Found by bot", "Как найдено / Found via",
    "Копия текста / Text copy", "Снимок в архиве / Wayback snapshot",
    "Домен / Domain",
]
CALLS_HEADER = [
    "Дата / Date", "Опубликовано / Published", "Кто призывает / Who",
    "Заголовок (оригинал) / Headline (original)", "Что просят (RU)", "What is requested (EN)",
    "Связано с NCD? / NCD-related?", "Ссылка / Link", "Найдено ботом / Found by bot",
]
NEWS_TAB, CALLS_TAB, STATE_TAB = "Новости (бот)", "Призывы (бот)", "_bot_state"
BY_OUTLET_TAB = "По изданиям (бот)"
DATA_DIR = Path(__file__).resolve().parent.parent / "data"
SEED_DIR = Path(__file__).resolve().parent / "seed"   # новости, собранные вручную до запуска бота

# Новостные карты сайтов (news sitemap): по ним бот находит и прошлые статьи.
# Сначала ищет адрес в robots.txt, если нет — пробует эти стандартные адреса.
USE_SITEMAPS = True

# --- Копии статей ----------------------------------------------------------
# Текст (.txt) и исходная страница (.html.gz) сохраняются в папку ARCHIVE_DIR —
# это закрытый репозиторий-архив (см. README). Если папка не задана, копии не пишутся.
ARCHIVE_DIR = os.environ.get("ARCHIVE_DIR", "")
MAX_ARCHIVE_FETCH = 60   # сколько страниц для копий открывать за запуск
# Снимок страницы в Интернет-архиве (web.archive.org): постоянная ссылка на то,
# как страница выглядела в момент сохранения. Подходит для цитирования в статье.
USE_WAYBACK = True
MAX_WAYBACK = 20         # сколько снимков заказывать за запуск
SITEMAP_CANDIDATES = ["/sitemap_news.xml", "/news-sitemap.xml", "/sitemap-news.xml",
                      "/news_sitemap.xml", "/sitemaps/news.xml"]

MAX_ARTICLE_FETCH = 80   # сколько новых страниц статей открывать за запуск
MAX_AI_CALLS = 60        # сколько вызовов Claude API за запуск
# Повтор от того же издания: заголовки считаются одинаковыми, если похожи хотя бы на столько
SIMILAR_RATIO = 0.85     # похожесть строк (0–1)
SIMILAR_WORDS = 0.75     # доля общих слов (0–1)
CLAUDE_MODEL = os.environ.get("CLAUDE_MODEL", "claude-haiku-5-5")
TIMEOUT = 15
USER_AGENT = "Mozilla/5.0 (compatible; BaricNewsBot/2.0; public-health research)"

# ===========================================================================
# Вспомогательное
# ===========================================================================

def log(msg: str) -> None:
    print(msg, file=sys.stderr)


def fetch(url: str) -> str:
    r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=TIMEOUT)
    r.raise_for_status()
    if not r.encoding or r.encoding.lower() == "iso-8859-1":
        r.encoding = r.apparent_encoding
    return r.text


def fetch_bytes(url: str) -> bytes:
    r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=TIMEOUT)
    r.raise_for_status()
    return r.content


def clean(s: str | None) -> str:
    s = html.unescape(s or "")
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def norm_title(t: str) -> str:
    return re.sub(r"[^\w]+", " ", (t or "").lower()).strip()


def norm_url(u: str) -> str:
    p = urlsplit(u)
    q = [(k, v) for k, v in parse_qsl(p.query) if not k.lower().startswith("utm_")]
    return urlunsplit((p.scheme, p.netloc.lower(), p.path.rstrip("/") or "/", urlencode(q), ""))


def has_any(text: str, words: list[str]) -> bool:
    return any(w in text for w in words)


def domain_of(url: str) -> str:
    host = urlsplit(url or "").netloc.lower().split(":")[0]
    for prefix in ("www.", "lat.", "cir.", "m.", "amp."):
        if host.startswith(prefix):
            host = host[len(prefix):]
    return host


def outlet_key(it: dict) -> str:
    """Ключ издания: домен сайта (для агрегатора — название издания-источника)."""
    if it.get("source_type") == AGGREGATOR and it.get("site_name"):
        return "site:" + norm_title(it["site_name"])
    return it.get("domain") or domain_of(it.get("link", "")) or norm_title(it.get("outlet", ""))


def similar(a: str, b: str) -> bool:
    if not a or not b:
        return False
    if a == b:
        return True
    from difflib import SequenceMatcher
    if SequenceMatcher(None, a, b).ratio() >= SIMILAR_RATIO:
        return True
    wa = {w for w in a.split() if len(w) > 2}
    wb = {w for w in b.split() if len(w) > 2}
    return bool(wa and wb) and len(wa & wb) / len(wa | wb) >= SIMILAR_WORDS


def is_repeat(state: dict, it: dict) -> bool:
    """Тот же материал от того же издания уже записан?"""
    titles = state["by_outlet"].get(outlet_key(it), [])
    t = norm_title(it["title"])
    return any(similar(t, old) for old in titles)


def remember_title(state: dict, it: dict) -> None:
    state["by_outlet"].setdefault(outlet_key(it), []).append(norm_title(it["title"]))


def matches(text: str, mode: str) -> bool:
    t = text.lower()
    if mode == "event":
        return has_any(t, KEYWORDS) or (has_any(t, PLACE_WORDS) and has_any(t, EVENT_WORDS))
    if mode == "place":
        return has_any(t, KEYWORDS) or has_any(t, PLACE_WORDS)
    return True  # all_new


def to_local(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=TZ)
    return dt.astimezone(TZ)


def parse_any_time(s: str) -> datetime | None:
    s = (s or "").strip()
    if not s:
        return None
    try:
        return to_local(datetime.fromisoformat(s.replace("Z", "+00:00")))
    except ValueError:
        pass
    try:
        return to_local(parsedate_to_datetime(s))
    except (TypeError, ValueError):
        return None


def entry_time(e) -> datetime | None:
    t = parse_any_time(e.get("published") or e.get("updated") or "")
    if t:
        return t
    parsed = e.get("published_parsed") or e.get("updated_parsed")
    if parsed:
        return datetime.fromtimestamp(calendar.timegm(parsed), tz=timezone.utc).astimezone(TZ)
    return None


def new_item(**kw) -> dict:
    base = {"published": None, "outlet": "", "source_type": MEDIA, "title": "", "description": "",
            "link": "", "via": "", "domain": "", "site_name": "", "html": "",
            "copy_path": "", "wayback": "", "summary_ru": "", "summary_en": "", "topic": "", "ncd": "",
            "is_call": False, "who": "", "request_ru": "", "request_en": ""}
    base.update(kw)
    return base

# ===========================================================================
# 1–2. Google News и RSS
# ===========================================================================

def google_news_url(q: str) -> str:
    return f"https://news.google.com/rss/search?q={quote_plus(q)}&hl=sr&gl=RS&ceid=RS:sr"


def read_feed(name: str, url: str) -> list:
    try:
        return feedparser.parse(fetch(url)).entries
    except Exception as exc:
        log(f"[пропуск] {name}: {exc.__class__.__name__}")
        return []


def from_google_news() -> list[dict]:
    items = []
    for q in QUERIES:
        for e in read_feed(f"Google News «{q}»", google_news_url(q)):
            title = clean(e.get("title"))
            src = e.get("source") or {}
            outlet = clean(src.get("title", "")) if hasattr(src, "get") else ""
            domain = domain_of(src.get("href", "")) if hasattr(src, "get") else ""
            if outlet and title.endswith(" - " + outlet):
                title = title[: -len(" - " + outlet)]
            items.append(new_item(published=entry_time(e), outlet=outlet or "Google News",
                                  source_type=MEDIA, title=title,
                                  description=clean(e.get("summary")), link=e.get("link", ""),
                                  domain=domain, via=f"Google News: {q}"))
    return items


def from_feeds() -> list[dict]:
    items = []
    for name, url, stype in FEEDS:
        for e in read_feed(name, url):
            title, desc = clean(e.get("title")), clean(e.get("summary"))
            if not matches(f"{title} {desc}", "event" if stype != "Тренды / Trends" else "place"):
                continue
            items.append(new_item(published=entry_time(e), outlet=name, source_type=stype,
                                  title=title, description=desc, link=e.get("link", ""),
                                  via=f"RSS: {name}"))
    return items

# ===========================================================================
# 3. Страницы сайтов
# ===========================================================================

def links_on_page(base_url: str, page_html: str) -> list[tuple[str, str]]:
    soup = BeautifulSoup(page_html, "html.parser")
    out, seen = [], set()
    for a in soup.find_all("a", href=True):
        text = clean(a.get_text(" ", strip=True) or a.get("title", ""))
        if len(text) < 12:
            continue
        url = urljoin(base_url, a["href"])
        if not url.startswith(("http://", "https://")):
            continue
        key = norm_url(url)
        if key in seen:
            continue
        seen.add(key)
        out.append((url, text))
    return out


def watch_pages(state: dict) -> tuple[list[dict], list[tuple[str, str]]]:
    """Возвращает кандидатов (ещё без времени публикации) и новые URL для запоминания."""
    candidates, remember = [], []

    def one(page):
        name, url, stype, mode = page
        try:
            return page, links_on_page(url, fetch(url))
        except Exception as exc:
            log(f"[пропуск] страница {name}: {exc.__class__.__name__}")
            return page, []

    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(one, PAGES))

    for (name, url, stype, mode), links in results:
        if not links:
            continue
        if mode == "all_new" and name not in state["baselined"]:
            # первый запуск: запоминаем, что уже есть, ничего не пишем
            for link, _ in links:
                remember.append((norm_url(link), name))
            remember.append((f"__baseline__:{name}", name))
            state["baselined"].add(name)
            log(f"[база] {name}: запомнено {len(links)} ссылок")
            continue
        for link, text in links:
            key = norm_url(link)
            if key in state["seen_urls"] or not matches(text, mode):
                continue
            cand = new_item(outlet=name, source_type=stype, title=text, link=link,
                            via=f"Страница / Page: {name}")
            if stype != AGGREGATOR and is_repeat(state, cand):
                continue  # это издание уже писало то же самое — не открываем
            candidates.append(cand)
    return candidates, remember


# ===========================================================================
# 4. Новостные карты сайтов (прошлые статьи)
# ===========================================================================

def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def sitemap_addresses(site: str) -> list[str]:
    root = site.rstrip("/")
    found = []
    try:
        for line in fetch(root + "/robots.txt").splitlines():
            if line.lower().startswith("sitemap:"):
                u = line.split(":", 1)[1].strip()
                if "news" in u.lower():
                    found.append(u)
    except Exception:
        pass
    return found or [root + p for p in SITEMAP_CANDIDATES]


def read_sitemap(url: str, depth: int = 0) -> list[tuple[str, str, str]]:
    """(адрес, заголовок, дата публикации) из news sitemap; индекс разворачивает на 1 уровень."""
    try:
        root = ET.fromstring(fetch_bytes(url))
    except Exception:
        return []
    if _local(root.tag) == "sitemapindex":
        if depth:
            return []
        locs = [c.text.strip() for c in root.iter() if _local(c.tag) == "loc" and c.text]
        out = []
        for loc in ([l for l in locs if "news" in l.lower()] or locs[:3])[:5]:
            out += read_sitemap(loc, depth + 1)
        return out
    out = []
    for u in root:
        if _local(u.tag) != "url":
            continue
        loc = title = date = ""
        for c in u.iter():
            name, text = _local(c.tag), (c.text or "").strip()
            if name == "loc" and not loc:
                loc = text
            elif name == "title" and text:
                title = text
            elif name == "publication_date" and text:
                date = text
            elif name == "lastmod" and text and not date:
                date = text
        if loc:
            out.append((loc, title, date))
    return out


def from_sitemaps(state: dict) -> tuple[list[dict], list[dict]]:
    """Готовые материалы (с заголовком) и кандидаты, которые надо открыть."""
    if not USE_SITEMAPS:
        return [], []
    sites = {}
    for name, url, stype, mode in PAGES:
        if stype == MEDIA:
            p = urlsplit(url)
            sites.setdefault(f"{p.scheme}://{p.netloc}", (name, mode))

    def one(site):
        entries = []
        for sm in sitemap_addresses(site):
            entries += read_sitemap(sm)
        return site, entries

    ready, to_open = [], []
    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        for site, entries in ex.map(one, sites):
            name, mode = sites[site]
            for loc, title, date in entries:
                key = norm_url(loc)
                if key in state["seen_urls"]:
                    continue
                slug = re.sub(r"[-_/]+", " ", urlsplit(loc).path)
                if not matches(f"{title} {slug}", mode):
                    continue
                published = parse_any_time(date)
                if published and published < START:
                    continue
                it = new_item(published=published, outlet=name, source_type=MEDIA,
                              title=clean(title), link=loc, domain=domain_of(loc),
                              via=f"Карта сайта / Sitemap: {name}")
                (ready if it["title"] else to_open).append(it)
    return ready, to_open


META_TIME = [
    r'<meta[^>]+(?:property|name|itemprop)=["\'](?:article:published_time|datePublished|pubdate|publishdate|date)["\'][^>]*content=["\']([^"\']+)',
    r'<meta[^>]+content=["\']([^"\']+)["\'][^>]*(?:property|name|itemprop)=["\'](?:article:published_time|datePublished)["\']',
    r'"datePublished"\s*:\s*"([^"]+)"',
    r'<time[^>]+datetime=["\']([^"\']+)',
]


def enrich(item: dict) -> dict:
    """Открывает статью: точный заголовок, анонс, издание и время публикации."""
    try:
        page = fetch(item["link"])
    except Exception as exc:
        log(f"[статья не открылась] {item['link']}: {exc.__class__.__name__}")
        return item
    item["html"] = page
    soup = BeautifulSoup(page, "html.parser")

    def meta(prop):
        tag = soup.find("meta", attrs={"property": prop}) or soup.find("meta", attrs={"name": prop})
        return clean(tag.get("content")) if tag and tag.get("content") else ""

    item["title"] = meta("og:title") or item["title"]
    item["description"] = meta("og:description") or meta("description") or item["description"]
    site = meta("og:site_name")
    item["site_name"] = site
    if site and item["source_type"] == AGGREGATOR:
        item["outlet"] = f"{site} (via {item['outlet']})"
    for pattern in META_TIME:
        m = re.search(pattern, page, re.I)
        if m:
            item["published"] = parse_any_time(m.group(1))
            if item["published"]:
                break
    return item

# ===========================================================================
# 5. Копии статей
# ===========================================================================

def is_google_link(url: str) -> bool:
    return domain_of(url).endswith("news.google.com")


def article_text(page: str, url: str) -> str:
    try:
        import trafilatura
        text = trafilatura.extract(page, url=url, include_comments=False, include_tables=True)
        if text:
            return text
    except Exception:
        pass
    soup = BeautifulSoup(page, "html.parser")
    for tag in soup(["script", "style", "nav", "header", "footer", "aside", "form"]):
        tag.decompose()
    node = soup.find("article") or soup.body or soup
    return re.sub(r"\n{3,}", "\n\n", node.get_text("\n", strip=True))


def slugify(text: str, limit: int = 60) -> str:
    s = re.sub(r"[^\w]+", "-", (text or "").lower(), flags=re.U).strip("-")
    return s[:limit] or "bez-naslova"


def save_copy(it: dict, found_at: datetime) -> None:
    root = Path(ARCHIVE_DIR)
    when = it["published"] or found_at
    folder = root / when.strftime("%Y-%m-%d") / (outlet_key(it).replace("site:", "") or "unknown")
    folder.mkdir(parents=True, exist_ok=True)
    base = f"{when:%H%M}_{slugify(it['title'])}"
    n = 1
    while (folder / f"{base}.txt").exists():
        n += 1
        base = f"{when:%H%M}_{slugify(it['title'])}_{n}"
    header = (f"Заголовок / Title: {it['title']}\n"
              f"Издание / Outlet: {it['outlet']}\n"
              f"Опубликовано / Published: {fmt(it['published'], '%Y-%m-%d %H:%M') or 'нет данных / n/a'}\n"
              f"Сохранено / Saved: {found_at:%Y-%m-%d %H:%M} (Europe/Belgrade)\n"
              f"Ссылка / URL: {it['link']}\n" + "-" * 60 + "\n\n")
    (folder / f"{base}.txt").write_text(header + article_text(it["html"], it["link"]), encoding="utf-8")
    with gzip.open(folder / f"{base}.html.gz", "wt", encoding="utf-8") as f:
        f.write(it["html"])
    it["copy_path"] = str((folder / f"{base}.txt").relative_to(root))


def wayback(url: str) -> str:
    """Заказывает снимок в web.archive.org и возвращает ссылку на него."""
    try:
        r = requests.get(f"https://web.archive.org/save/{url}", timeout=90,
                         headers={"User-Agent": USER_AGENT})
        loc = r.headers.get("Content-Location", "")
        if loc.startswith("/web/"):
            return "https://web.archive.org" + loc
        for resp in [r, *r.history]:
            if "/web/" in resp.url and "/save/" not in resp.url:
                return resp.url
            l = resp.headers.get("Location", "")
            if "/web/" in l:
                return l if l.startswith("http") else "https://web.archive.org" + l
    except Exception as exc:
        log(f"[архив] снимок не сделан: {exc.__class__.__name__}")
    return ""


def archive_items(items: list[dict], found_at: datetime) -> None:
    targets = [it for it in items if it["link"] and not is_google_link(it["link"])]
    if ARCHIVE_DIR:
        need = [it for it in targets if not it["html"]][:MAX_ARCHIVE_FETCH]

        def get(it):
            try:
                it["html"] = fetch(it["link"])
            except Exception as exc:
                log(f"[копия] не открылась {it['link']}: {exc.__class__.__name__}")
        with cf.ThreadPoolExecutor(max_workers=8) as ex:
            list(ex.map(get, need))
        for it in targets:
            if it["html"]:
                try:
                    save_copy(it, found_at)
                except Exception as exc:
                    log(f"[копия] не сохранена {it['link']}: {exc}")
    if USE_WAYBACK:
        todo = targets[:MAX_WAYBACK]

        def snap(it):
            it["wayback"] = wayback(it["link"])
        with cf.ThreadPoolExecutor(max_workers=3) as ex:
            list(ex.map(snap, todo))


# ===========================================================================
# Разбор: Claude API или ключевые слова
# ===========================================================================

PROMPT = """Ты помогаешь исследователю общественного здоровья. 12.12.2026 около 3:40 взорвался завод \
«Prva iskra – Namenska» в Бариче (община Обреновац, Сербия). Исследователь изучает, как сохраняется помощь \
пациентам с неинфекционными заболеваниями (NCD), а также собирает новости и призывы о помощи.

Материал:
Источник: {outlet}
Заголовок: {title}
Анонс: {description}

Ответь ТОЛЬКО JSON-объектом с ключами:
"relevant": true, если материал о взрыве в Бариче и его последствиях, иначе false;
"summary_ru": одно короткое предложение по-русски своими словами;
"summary_en": то же по-английски;
"topic": строго одно значение из {topics};
"ncd": строго одно значение из {ncd} — «Да / Yes», если прямо о хронических пациентах, лекарствах, \
инсулине, диализе, кислороде; «Косвенно / Indirectly», если о воде, свете, газе, отоплении, работе Дома \
здоровья или пунктах эвакуации; иначе «Нет / No»;
"is_call": true, если это публичный призыв о помощи (кровь, вещи, еда, вода, лекарства, волонтёры, деньги), иначе false;
"who": кто призывает (организация или инициатива), если is_call, иначе "";
"request_ru": что просят, коротко по-русски, если is_call, иначе "";
"request_en": то же по-английски.
Не придумывай фактов, которых нет в заголовке и анонсе."""


def classify(items: list[dict]) -> list[dict]:
    """С ключом API — разбор Claude; без ключа — призывы по ключевым словам."""
    for it in items:
        it["is_call"] = has_any(f"{it['title']} {it['description']}".lower(), CALL_WORDS)
        if it["is_call"]:
            it["who"] = it["outlet"]

    if not os.environ.get("ANTHROPIC_API_KEY"):
        return items
    try:
        import anthropic
    except ImportError:
        log("[предупреждение] пакет anthropic не установлен")
        return items

    client = anthropic.Anthropic()
    kept = []
    for n, it in enumerate(items):
        if n >= MAX_AI_CALLS:
            kept.append(it)
            continue
        prompt = PROMPT.format(outlet=it["outlet"], title=it["title"],
                               description=it["description"][:1500],
                               topics=json.dumps(TOPICS, ensure_ascii=False),
                               ncd=json.dumps(NCD_VALUES, ensure_ascii=False))
        try:
            msg = client.messages.create(model=CLAUDE_MODEL, max_tokens=500,
                                         messages=[{"role": "user", "content": prompt}])
            text = "".join(b.text for b in msg.content if getattr(b, "type", "") == "text")
            m = re.search(r"\{.*\}", text, re.S)
            d = json.loads(m.group(0)) if m else {}
        except Exception as exc:
            log(f"[предупреждение] Claude API: {exc}")
            kept.append(it)
            continue
        if d.get("relevant") is False and it["source_type"] != OFFICIAL:
            continue  # не про Барич — не записываем
        it["summary_ru"] = str(d.get("summary_ru", ""))[:500]
        it["summary_en"] = str(d.get("summary_en", ""))[:500]
        it["topic"] = d.get("topic") if d.get("topic") in TOPICS else "Другое / Other"
        it["ncd"] = d.get("ncd") if d.get("ncd") in NCD_VALUES else "Нет / No"
        it["is_call"] = bool(d.get("is_call"))
        it["who"] = str(d.get("who", "")) or it["outlet"]
        it["request_ru"] = str(d.get("request_ru", ""))[:500]
        it["request_en"] = str(d.get("request_en", ""))[:500]
        kept.append(it)
    return kept


def fmt(dt: datetime | None, f: str) -> str:
    return dt.strftime(f) if dt else ""


def news_row(it: dict, found: datetime) -> list[str]:
    return [fmt(it["published"], "%Y-%m-%d") or fmt(found, "%Y-%m-%d"), fmt(it["published"], "%H:%M"),
            it["outlet"], it["source_type"], it["title"], it["summary_ru"], it["summary_en"],
            it["topic"], it["ncd"], "Да / Yes" if it["is_call"] else "Нет / No",
            it["link"], fmt(found, "%Y-%m-%d %H:%M"), it["via"],
            it["copy_path"], it["wayback"], outlet_key(it)]


def call_row(it: dict, found: datetime) -> list[str]:
    return [fmt(it["published"], "%Y-%m-%d") or fmt(found, "%Y-%m-%d"), fmt(it["published"], "%H:%M"),
            it["who"] or it["outlet"], it["title"], it["request_ru"], it["request_en"], it["ncd"],
            it["link"], fmt(found, "%Y-%m-%d %H:%M")]

def clean_outlet(name: str) -> str:
    name = re.sub(r"\s*\((блог|via)[^)]*\)\s*$", "", name or "")
    return name.strip()


def build_by_outlet(rows: list[list[str]]) -> list[list[str]]:
    """Лист «По изданиям»: колонка на каждое издание, материалы по времени."""
    i_date, i_time = 0, 1
    i_out = NEWS_HEADER.index("Издание / Outlet")
    i_title = NEWS_HEADER.index("Заголовок (оригинал) / Headline (original)")
    i_dom = NEWS_HEADER.index("Домен / Domain")
    groups: dict[str, list[list[str]]] = {}
    for r in rows:
        r = list(r) + [""] * (len(NEWS_HEADER) - len(r))
        if not r[i_title]:
            continue
        groups.setdefault(r[i_dom] or clean_outlet(r[i_out]), []).append(r)
    if not groups:
        return [["Пока нет материалов / No items yet"]]
    cols = []
    for key, rs in groups.items():
        rs.sort(key=lambda r: (r[i_date], r[i_time] or "99:99"))
        name = Counter(clean_outlet(r[i_out]) for r in rs).most_common(1)[0][0] or key
        first = next((f"{r[i_date]} {r[i_time]}" for r in rs if r[i_time]), rs[0][i_date])
        lines = [f"{r[i_date][8:10]}.{r[i_date][5:7]} {r[i_time] or '--:--'} — {r[i_title]}" for r in rs]
        cols.append((first, name, key, lines))
    cols.sort(key=lambda c: c[0])   # слева — кто написал первым
    height = max(len(c[3]) for c in cols)
    matrix = [
        [c[1] for c in cols],
        [f"Материалов / Items: {len(c[3])}" for c in cols],
        [f"Первый / First: {c[0]}" for c in cols],
        [c[2] for c in cols],
    ]
    for i in range(height):
        matrix.append([c[3][i] if i < len(c[3]) else "" for c in cols])
    return matrix


def seed_rows(found_at: datetime) -> tuple[list[list[str]], list[list[str]]]:
    """Новости и призывы, собранные вручную 12.12 до запуска бота (+ их копии)."""
    news, calls = [], []
    try:
        raw = json.loads((SEED_DIR / "news_seed.json").read_text(encoding="utf-8"))
        # копии и снимки — по одной на каждую уникальную ссылку
        firsts = {}
        for d, t, outlet, title, *_rest in raw:
            link = _rest[-1]
            if link not in firsts:
                firsts[link] = new_item(published=parse_any_time(f"{d}T{t}"), outlet=outlet,
                                        title=title, link=link, domain=domain_of(link))
        archive_items(list(firsts.values()), found_at)
        for d, t, outlet, title, ru, en, topic, ncd, link in raw:
            is_call = "Да / Yes" if topic.startswith("Призыв") else "Нет / No"
            src = firsts[link]
            news.append([d, t, outlet, MEDIA, title, ru, en, topic, ncd, is_call, link,
                         "вручную / manual", "Ручной сбор / Manual (Claude)",
                         src["copy_path"], src["wayback"], domain_of(link)])
        for d, t, who, ru, en, ncd, link in json.loads(
                (SEED_DIR / "calls_seed.json").read_text(encoding="utf-8")):
            calls.append([d, t, who, "", ru, en, ncd, link, "вручную / manual"])
    except FileNotFoundError:
        pass
    return news, calls

# ===========================================================================
# Хранилища
# ===========================================================================

class SheetStore:
    def __init__(self, creds_json: str, sheet_id: str):
        import gspread
        self.gspread = gspread
        self.sh = gspread.service_account_from_dict(json.loads(creds_json)).open_by_key(sheet_id)
        self.news = self._tab(NEWS_TAB, NEWS_HEADER)
        self.calls = self._tab(CALLS_TAB, CALLS_HEADER)
        self.state = self._tab(STATE_TAB, ["url", "source"])

    def _tab(self, title, header):
        try:
            return self.sh.worksheet(title)
        except self.gspread.WorksheetNotFound:
            ws = self.sh.add_worksheet(title=title, rows=2000, cols=len(header))
            ws.append_row(header, value_input_option="RAW")
            ws.freeze(rows=1)
            return ws

    def load_state(self) -> dict:
        urls = self.state.col_values(1)[1:]
        links = self.news.col_values(NEWS_HEADER.index("Ссылка / Link") + 1)[1:]
        titles = self.news.col_values(NEWS_HEADER.index("Заголовок (оригинал) / Headline (original)") + 1)[1:]
        keys = self.news.col_values(NEWS_HEADER.index("Домен / Domain") + 1)[1:]
        by_outlet: dict[str, list[str]] = {}
        for k, t in zip(keys, titles):
            by_outlet.setdefault(k, []).append(norm_title(t))
        return {"seen_urls": {u for u in urls if not u.startswith("__baseline__:")} | {norm_url(l) for l in links if l},
                "baselined": {u.split(":", 1)[1] for u in urls if u.startswith("__baseline__:")},
                "by_outlet": by_outlet}

    def is_empty(self) -> bool:
        return len(self.news.col_values(1)) <= 1

    def all_news(self) -> list[list[str]]:
        return self.news.get_all_values()[1:]

    def write_by_outlet(self, matrix):
        rows, cols = len(matrix), max(len(r) for r in matrix)
        try:
            ws = self.sh.worksheet(BY_OUTLET_TAB)
        except self.gspread.WorksheetNotFound:
            ws = self.sh.add_worksheet(title=BY_OUTLET_TAB, rows=max(rows, 100), cols=max(cols, 26))
        ws.clear()
        if ws.row_count < rows or ws.col_count < cols:
            ws.resize(rows=max(rows, ws.row_count), cols=max(cols, ws.col_count))
        ws.update(values=matrix, range_name="A1", value_input_option="RAW")
        ws.freeze(rows=4)

    def save(self, news_rows, call_rows, remember):
        # RAW — чтобы заголовок, начинающийся с «=», не стал формулой
        if news_rows:
            self.news.append_rows(news_rows, value_input_option="RAW")
        if call_rows:
            self.calls.append_rows(call_rows, value_input_option="RAW")
        if remember:
            self.state.append_rows([list(r) for r in remember], value_input_option="RAW")


class CsvStore:
    def __init__(self, folder: Path):
        folder.mkdir(parents=True, exist_ok=True)
        self.news = self._file(folder / "news.csv", NEWS_HEADER)
        self.calls = self._file(folder / "calls.csv", CALLS_HEADER)
        self.state = self._file(folder / "seen.csv", ["url", "source"])

    @staticmethod
    def _file(path, header):
        if not path.exists():
            with path.open("w", newline="", encoding="utf-8-sig") as f:
                csv.writer(f).writerow(header)
        return path

    @staticmethod
    def _rows(path):
        with path.open(newline="", encoding="utf-8-sig") as f:
            return list(csv.reader(f))[1:]

    def load_state(self) -> dict:
        urls = [r[0] for r in self._rows(self.state) if r]
        news = self._rows(self.news)
        li = NEWS_HEADER.index("Ссылка / Link")
        ti = NEWS_HEADER.index("Заголовок (оригинал) / Headline (original)")
        di = NEWS_HEADER.index("Домен / Domain")
        by_outlet: dict[str, list[str]] = {}
        for r in news:
            if len(r) > di:
                by_outlet.setdefault(r[di], []).append(norm_title(r[ti]))
        return {"seen_urls": {u for u in urls if not u.startswith("__baseline__:")}
                             | {norm_url(r[li]) for r in news if len(r) > li and r[li]},
                "baselined": {u.split(":", 1)[1] for u in urls if u.startswith("__baseline__:")},
                "by_outlet": by_outlet}

    def is_empty(self) -> bool:
        return not self._rows(self.news)

    def all_news(self) -> list[list[str]]:
        return self._rows(self.news)

    def write_by_outlet(self, matrix):
        with (self.news.parent / "by_outlet.csv").open("w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerows(matrix)

    def save(self, news_rows, call_rows, remember):
        for path, rows in ((self.news, news_rows), (self.calls, call_rows),
                           (self.state, [list(r) for r in remember])):
            if rows:
                with path.open("a", newline="", encoding="utf-8-sig") as f:
                    csv.writer(f).writerows(rows)


def open_store():
    creds, sheet_id = os.environ.get("GOOGLE_CREDENTIALS"), os.environ.get("SHEET_ID")
    if creds and sheet_id:
        print("Пишу в Google Sheets")
        return SheetStore(creds, sheet_id)
    print(f"Google Sheets не настроен — пишу в {DATA_DIR}")
    return CsvStore(DATA_DIR)

# ===========================================================================

def main() -> int:
    store = open_store()
    if store.is_empty():
        seed_news, seed_calls = seed_rows(datetime.now(TZ))
        if seed_news or seed_calls:
            store.save(seed_news, seed_calls, [])
            print(f"Перенесены ручные записи: новостей {len(seed_news)}, призывов {len(seed_calls)}")
    state = store.load_state()
    found_at = datetime.now(TZ)

    items = from_google_news() + from_feeds()
    sitemap_ready, sitemap_to_open = from_sitemaps(state)
    items += sitemap_ready
    candidates, remember = watch_pages(state)
    candidates = sitemap_to_open + candidates

    # открыть новые статьи со страниц (параллельно, с лимитом)
    fresh, seen_now = [], set()
    for c in candidates:
        key = norm_url(c["link"])
        if key not in seen_now:
            seen_now.add(key)
            fresh.append(c)
    to_open, later = fresh[:MAX_ARTICLE_FETCH], fresh[MAX_ARTICLE_FETCH:]
    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        items += list(ex.map(enrich, to_open))
    if later:
        log(f"[лимит] {len(later)} статей откроются в следующий запуск")

    # фильтр по времени и повторам
    new = []
    # при одинаковом времени прямые ссылки идут раньше ссылок Google News
    for it in sorted(items, key=lambda x: (x["published"] or found_at, is_google_link(x["link"]))):
        if not it["title"] or not it["link"]:
            continue
        key = norm_url(it["link"])
        if key in state["seen_urls"]:
            continue
        state["seen_urls"].add(key)
        if it["via"].startswith("Страница"):
            remember.append((key, it["outlet"]))   # не открывать повторно
        if it["published"] and it["published"] < START:
            continue
        if is_repeat(state, it):
            continue                               # то же издание, тот же материал
        remember_title(state, it)
        new.append(it)

    new = classify(new)
    archive_items(new, found_at)
    news_rows = [news_row(it, found_at) for it in new]
    call_rows = [call_row(it, found_at) for it in new if it["is_call"]]
    store.save(news_rows, call_rows, remember)
    try:
        store.write_by_outlet(build_by_outlet(store.all_news()))
    except Exception as exc:
        log(f"[предупреждение] лист «По изданиям» не обновился: {exc}")

    print(f"Новых материалов: {len(news_rows)}, из них призывов: {len(call_rows)}")
    for it in new[:15]:
        print(f"  {fmt(it['published'], '%H:%M') or '--:--'} | {it['outlet']} | {it['title'][:90]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
