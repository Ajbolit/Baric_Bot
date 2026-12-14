#!/usr/bin/env python3
"""
Бот «Барич» / Barič bot

Следит за новостями о взрыве на заводе «Prva iskra – Namenska» в Бариче (12.12.2026):
  1) поиск Google News (латиница и кириллица);
  2) RSS-ленты (СМИ, Google Trends);
  3) страницы сайтов: главные страницы ~30 сербских СМИ, агрегатор Naslovi.net,
     официальные сайты (община Обреновац, Дом здоровья, Минздрав, МВД, водоканал и др.).

Пишет листы:
  «Vesti (bot)»      — все найденные материалы с временем публикации;
  «Pozivi za pomoć (bot)»      — те из них, что похожи на призыв о помощи;
  «Po medijima (bot)»  — колонка на каждое издание, его материалы по времени.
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
    ("N1", "https://n1info.rs/feed/", "Mediji / Media"),
    ("Nova.rs", "https://nova.rs/feed/", "Mediji / Media"),
    ("Danas", "https://www.danas.rs/feed/", "Mediji / Media"),
    ("Google Trends (Srbija)", "https://trends.google.com/trending/rss?geo=RS", "Trendovi / Trends"),
]

# --- 3. Страницы сайтов ---------------------------------------------------
# режим «event»  — берём ссылки, где есть слова о событии (см. ниже);
# режим «place»  — берём ссылки, где упомянуты Барич или Обреновац;
# режим «all_new» — берём ЛЮБУЮ новую ссылку (первый запуск запоминает,
#                   что уже было на странице, и ничего не пишет).
MEDIA = "Mediji / Media"
OFFICIAL = "Zvanični / Official"
AGGREGATOR = "Agregator / Aggregator"

PAGES = [
    # официальные источники
    ("Opština Obrenovac", "https://www.obrenovac.rs", OFFICIAL, "all_new"),
    ("Dom zdravlja Obrenovac", "https://domzdravljaobrenovac.com", OFFICIAL, "all_new"),
    ("Ministarstvo zdravlja", "https://www.zdravlje.gov.rs", OFFICIAL, "official"),
    ("Gradski zavod za javno zdravlje Beograd", "https://www.zdravlje.org.rs", OFFICIAL, "official"),
    ("Institut Batut", "https://www.batut.org.rs", OFFICIAL, "official"),
    ("MUP Srbije", "https://www.mup.gov.rs", OFFICIAL, "official"),
    ("Beogradski vodovod (BVK)", "https://www.bvk.rs", OFFICIAL, "official"),
    ("Elektrodistribucija Srbije", "https://elektrodistribucija.rs", OFFICIAL, "official"),  # адрес не проверен
    ("Vlada Republike Srbije", "https://www.srbija.gov.rs", OFFICIAL, "official"),
    ("Grad Beograd", "https://www.beograd.rs", OFFICIAL, "official"),
    ("Crveni krst Srbije", "https://www.redcross.org.rs", OFFICIAL, "official"),
    ("Srbijagas", "https://www.srbijagas.com", OFFICIAL, "official"),
    ("Ministarstvo zaštite životne sredine", "https://www.ekologija.gov.rs", OFFICIAL, "official"),
    ("Agencija za zaštitu životne sredine (SEPA)", "https://www.sepa.gov.rs", OFFICIAL, "official"),
    ("RHMZ", "https://www.hidmet.gov.rs", OFFICIAL, "official"),
    ("Ministarstvo odbrane", "https://www.mod.gov.rs", OFFICIAL, "official"),
    ("RFZO", "https://www.rfzo.rs", OFFICIAL, "official"),
    ("ALIMS", "https://www.alims.gov.rs", OFFICIAL, "official"),
    ("Ministarstvo prosvete", "https://prosveta.gov.rs", OFFICIAL, "official"),
    ("Institut za transfuziju krvi Srbije", "https://www.nbti.org.rs", OFFICIAL, "official"),
    ("MUP Srbije – saopštenja", "https://www.mup.gov.rs/wps/portal/sr/aktuelno/saopstenja", OFFICIAL, "official"),
    ("JKP Vodovod i kanalizacija Obrenovac", "https://www.vikobrenovac.rs", OFFICIAL, "official"),  # nije provereno
    ("UKCS", "https://www.kcs.ac.rs", OFFICIAL, "official"),
    ("KBC Zemun", "https://www.kbczemun.bg.ac.rs", OFFICIAL, "official"),
    ("KBC Dragiša Mišović", "https://www.dragisamisovic.bg.ac.rs", OFFICIAL, "official"),
    ("KBC Bežanijska kosa", "https://www.bkosa.edu.rs", OFFICIAL, "official"),
    ("Institut za majku i dete", "https://www.imd.org.rs", OFFICIAL, "official"),
    ("Univerzitetska dečja klinika", "https://www.udk.bg.ac.rs", OFFICIAL, "official"),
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
# Za zvanične sajtove: objava može da ne pominje Barič (npr. Batut "Preporuke stanovništvu...")
ALERT_WORDS = ["preporu", "upozor", "saopšt", "saopst", "akcident", "hemijsk", "eksploz", "zagađ", "zagad",
               "vanredn", "evaku", "voda za piće", "vode za piće", "pijaća voda", "zabran", "obaveštenj", "obavestenj",
               "препору", "упозор", "саопшт", "акцидент", "хемијск", "експлоз", "загађ", "ванредн", "евак",
               "забран", "обавештењ"]
CALL_WORDS = [
    "apel", "poziv", "potrebn", "donac", "donir", "prikuplj", "davanje krvi", "davaoc",
    "dobrovolj", "volonter", "crveni krst", "humanitar", "uplat", "pomozimo", "pomoć za", "pomoc za",
    "апел", "позив", "потребн", "донац", "донир", "прикупљ", "давање крви", "даваоц",
    "добровољ", "волонтер", "црвени крст", "хуманитар", "уплат", "помозимо", "помоћ за",
]

TOPICS = [
    "Eksplozija i povređeni / Blast & casualties",
    "Evakuacija / Evacuation",
    "Zdravstvo / Health services",
    "Voda, vazduh, struja, gas / Utilities & environment",
    "Poziv za pomoć / Call for support",
    "Zvanične izjave / Official statements",
    "Uzrok i istraga / Cause & investigation",
    "Ostalo / Other",
]
NCD_VALUES = ["Da / Yes", "Indirektno / Indirectly", "Ne / No"]

# --- Реестр официальных учреждений -----------------------------------------
# (название, роль, сайт, слова, по которым учреждение узнаётся в тексте СМИ)
INSTITUTIONS = [
    ("Krizni štab GO Obrenovac", "Krizni štab opštine: evakuacija, prihvat, voda / Municipal crisis staff",
     "https://www.obrenovac.rs", ["krizni štab", "krizni stab", "кризни штаб", "opština obrenovac", "општина обреновац",
                                  "opštine obrenovac", "go obrenovac", "gradska opština obrenovac", "гo обреновац",
                                  "го обреновац", "градска општина обреновац", "општине обреновац"]),
    ("Dom zdravlja Obrenovac", "Primarna zaštita, Hitna pomoć, dijaliza / Primary care, emergency, dialysis",
     "https://domzdravljaobrenovac.com", ["dom zdravlja", "дом здравља"]),
    ("Ministarstvo zdravlja", "Bolnice, broj povređenih / Ministry of Health",
     "https://www.zdravlje.gov.rs", ["ministarstvo zdravlja", "министарство здравља"]),
    ("Gradski zavod za javno zdravlje Beograd", "Voda i vazduh, sanitarne preporuke / City Public Health Institute",
     "https://www.zdravlje.org.rs", ["zavod za javno zdravlje", "zavoda za javno zdravlje", "zavodu za javno zdravlje", "завод за јавно здравље",
                                     "завода за јавно здравље", "gzzjz"]),
    ("Institut Batut", "Nacionalni institut za javno zdravlje / National Public Health Institute",
     "https://www.batut.org.rs", ["batut", "батут", "institut za javno zdravlje", "instituta za javno zdravlje", "institutu za javno zdravlje",
                                    "институт за јавно здравље", "института за јавно здравље"]),
    ("MUP – Sektor za vanredne situacije", "Sektor za vanredne situacije: evakuacija, opasnost / Interior Ministry, Emergency Sector",
     "https://www.mup.gov.rs", ["mup", "муп", "sektor za vanredne", "сектор за ванредне", "čaušić", "чаушић"]),
    ("Beogradski vodovod i kanalizacija", "Vodosnabdevanje / Water utility",
     "https://www.bvk.rs", ["beogradski vodovod", "beogradskog vodovod", "београдски водовод", "bvk", "бвк"]),
    ("Elektrodistribucija Srbije", "Snabdevanje strujom / Power distribution",
     "https://elektrodistribucija.rs", ["elektrodistribucij", "електродистрибуциј", "elektroprivred", "електропривред"]),
    ("Srbijagas", "Snabdevanje gasom / Gas supply", "https://www.srbijagas.com", ["srbijagas", "србијагас"]),
    ("Vlada Republike Srbije", "Vlada / Government",
     "https://www.srbija.gov.rs", ["vlada", "влада"]),
    ("Grad Beograd", "Grad Beograd / City of Belgrade",
     "https://www.beograd.rs", ["grad beograd", "grada beograda", "град београд", "града београда",
                                "gradonačelnik beograd", "gradonačelnika beograd", "градоначелник београд"]),
    ("Institut za transfuziju krvi Srbije", "Krv i davaoci / Blood Transfusion Institute",
     "https://www.nbti.org.rs", ["transfuzij", "трансфузиј"]),
    ("Crveni krst", "Pomoć, punktovi za prikupljanje / Red Cross",
     "https://www.redcross.org.rs", ["crveni krst", "црвени крст"]),
    ("Gradski zavod za hitnu medicinsku pomoć Beograd", "Hitna pomoć / Emergency medical service",
     "", ["hitna pomoć", "hitna pomoc", "хитна помоћ", "zavod za hitnu", "завод за хитну"]),
    ("Ministarstvo zaštite životne sredine", "Životna sredina, zagađenje / Ministry of Environmental Protection",
     "https://www.ekologija.gov.rs", ["ministarstvo zaštite životne", "министарство заштите животне",
                                       "ministarka zaštite životne", "министарка заштите животне"]),
    ("Agencija za zaštitu životne sredine (SEPA)", "Kvalitet vazduha / Environmental Protection Agency, air quality",
     "https://www.sepa.gov.rs", ["agencija za zaštitu životne", "агенција за заштиту животне", " sepa",
                                  ]),
    ("Republički hidrometeorološki zavod (RHMZ)", "Vetar, širenje dima / Hydrometeorological Service",
     "https://www.hidmet.gov.rs", ["rhmz", "рхмз", "hidrometeorolo", "хидрометеоролош"]),
    ("Ministarstvo odbrane", "Namenska industrija, fabrika / Ministry of Defence (defence industry)",
     "https://www.mod.gov.rs", ["ministarstvo odbrane", "министарство одбране", "ministar odbrane", "министар одбране"]),
    ("Republički fond za zdravstveno osiguranje (RFZO)", "Lekovi, recepti, osiguranje / Health Insurance Fund",
     "https://www.rfzo.rs", ["rfzo", "рфзо", "fond za zdravstveno", "фонд за здравствено"]),
    ("Agencija za lekove i medicinska sredstva (ALIMS)", "Lekovi / Medicines Agency",
     "https://www.alims.gov.rs", ["alims", "алимс", "agencija za lekove", "агенција за лекове"]),
    ("Ministarstvo prosvete", "Škole, nastava / Ministry of Education",
     "https://prosveta.gov.rs", ["ministarstvo prosvete", "министарство просвете"]),
    ("Gradski centar za socijalni rad Beograd", "Socijalna pomoć, ugroženi / Social welfare centre",
     "", ["centar za socijalni rad", "центар за социјални рад"]),
    ("Tužilaštvo", "Istraga / Prosecutor's office, investigation",
     "", ["tužilaštv", "tuzilastv", "тужилашт"]),
    ("JKP Vodovod i kanalizacija Obrenovac", "Obrenovački vodovod (zabrana vode) / Obrenovac water utility",
     "https://www.vikobrenovac.rs", ["vodovod i kanalizacija obrenovac", "vodovod obrenovac", "obrenovački vodovod",
                                     "obrenovackog vodovod", "obrenovačkog vodovod", "vik obrenovac",
                                     "водовод и канализација обреновац", "обреновачки водовод", "обреновачког водовод"]),
    ("Gradski štab za vanredne situacije Beograd", "Gradski štab za vanredne situacije / City emergency HQ",
     "", ["gradski štab za vanredne", "gradskog štaba za vanredne", "gradski stab za vanredne",
          "градски штаб за ванредне", "градског штаба за ванредне"]),
    ("Republički štab za vanredne situacije", "Republički štab / National emergency HQ",
     "", ["republički štab za vanredne", "republičkog štaba za vanredne", "републички штаб за ванредне"]),
    ("Univerzitetski klinički centar Srbije (UKCS)", "Bolnica, Urgentni centar / University Clinical Centre",
     "https://www.kcs.ac.rs", ["klinički centar srbije", "kliničkog centra srbije", "klinicki centar srbije", "ukcs",
                               "urgentni centar", "urgentnom centru", "urgentnog centra", "клинички центар србије",
                               "ургентни центар", "ургентном центру"]),
    ("KBC Zemun", "Bolnica / Hospital", "https://www.kbczemun.bg.ac.rs",
     ["kbc zemun", "zemunskoj bolnici", "кбц земун", "земунској болници"]),
    ("KBC Dragiša Mišović", "Bolnica / Hospital", "https://www.dragisamisovic.bg.ac.rs",
     ["dragiša mišović", "dragisa misovic", "dragiši mišović", "драгиша мишовић", "драгиши мишовић"]),
    ("KBC Zvezdara", "Bolnica / Hospital", "", ["kbc zvezdara", "кбц звездара"]),
    ("KBC Bežanijska kosa", "Bolnica / Hospital", "https://www.bkosa.edu.rs",
     ["bežanijska kosa", "bežanijskoj kosi", "bezanijska kosa", "бежанијска коса", "бежанијској коси"]),
    ("Institut za majku i dete", "Dečja bolnica / Mother and Child Institute", "https://www.imd.org.rs",
     ["institut za majku i dete", "institutu za majku i dete", "институт за мајку и дете"]),
    ("Univerzitetska dečja klinika (Tiršova)", "Dečja bolnica / University Children's Hospital",
     "https://www.udk.bg.ac.rs", ["tiršov", "tirsov", "dečja klinika", "dečjoj klinici", "тиршов", "дечја клиника"]),
]

# --- Кодирование официальных сообщений --------------------------------------
OFFICIAL_TYPES = {   # порядок важен: первое совпадение
    "Demanti / Denial": ["demant", "netačn", "netacn", "lažn", "lazn", "демант", "нетачн", "лажн"],
    "Upozorenje / Warning": ["upozor", "zabran", "ne koristi", "ne pijte", "ne prilaz", "opasn",
                                 "упозор", "забран", "не користи", "не пијте", "не прилаз", "опасн"],
    "Preporuka / Recommendation": ["preporu", "savet", "apel", "molimo", "pozivamo", "treba da", "obratite", "obrate",
                                      "препору", "савет", "апел", "молимо", "позивамо", "обратите", "обрате"],
}
OFFICIAL_DEFAULT_TYPE = "Informacija / Information"
OFFICIAL_TOPICS = {
    "Voda / Water": [" voda", " vodu", " vode ", " vodom", " vodi ", "vodovod", " za piće", " za pice", " за пиће", "vodosnabd", "cistern", "pijać", "pijac",
                     " česm", " cesm", " вода", " воду", " воде ", " водом", " води ", "водовод", "водоснабд",
                     "цистерн", "пијаћ", " чесм"],
    "Vazduh / Air": ["vazduh", "zagađ", "zagad", "ваздух", "загађ"],
    "Evakuacija i prihvat / Evacuation & shelter": ["evaku", "prihvat", "smeštaj", "smestaj", "евак", "прихват", "смештај"],
    "Bolnice i zdravstvena pomoć / Health services": ["dom zdravlja", "bolnic", "hitna pomo", "hitnoj pomo", "hitne pomo",
                                            "hitnoj", "urgent", "lekar", "zdravstv", "дом здравља", "болниц",
                                            "хитна помоћ", "хитној", "ургент", "лекар", "здравств"],
    "Lekovi i hronični pacijenti / Medicines & chronic care": ["lekov", "lekova", "terapij", "insulin", "dijaliz", "hronič",
                                                          "hronic", "kiseonik", "apotek", "recept", "лекови", "лекова",
                                                          "терапиј", "инсулин", "дијализ", "хронич", "кисеоник",
                                                          "апотек", "рецепт"],
    "Krv / Blood": ["krv", "transfuz", "davaoc", "крв", "трансфуз", "даваоц"],
    "Pomoć i donacije / Aid & donations": ["donac", "donir", "humanitar", "crveni krst", "prikuplj", "potrepšt",
                                                 "донац", "донир", "хуманитар",
                                                 "црвени крст", "прикупљ"],
    "Saobraćaj / Transport": ["saobraćaj", "saobracaj", "autobus", "zatvoren put", "obustav",
                                       "саобраћај", "аутобус", "обустав"],
    "Struja i gas / Power & gas": ["struj", "elektrodistrib", "isporuk", " gasa", " gasom", " gas ", " gas,", " gas.",
                                          "gasovod", "grejanj", "струј", "електродистриб", "испорук", " гаса", " гасом",
                                          " гас ", "гасовод", "грејањ"],
    "Psihološka pomoć / Mental health": ["psiholo", "психоло"],
    "Povređeni i žrtve / Casualties": ["povređen", "povredjen", "poginu", "stradal", "žrtv", "zrtv", "hospitalizov",
                                       "zbrinut", "premin", "nastrad", "smrtn", "premin", "настрад", "премин", "смртн", "повређен", "погину", "страдал", "жртв", "хоспитализов", "збринут"],
}
OFFICIAL_AREA = {      # područje (gde), odvojeno od ciljne grupe (kome)
    "Barič": ["barič", "baric", "барич"],
    "Mislođin": ["mislođin", "mislodjin", "мислођин"],
    "Obrenovac": ["obrenovac", "obrenovc", "обреновац", "обреновц"],
    "Beograd": ["beograd", "београд"],
    "Srbija": ["srbij", "србиј"],
}
OFFICIAL_AUDIENCE = {
    "Stanovnici pogođenog područja / Affected residents": ["meštan", "mestan", "stanovni", "evakuisan", "мештан",
                                                           "становни", "евакуисан"],
    "Hronični pacijenti / Chronic patients": ["hronič", "hronic", "dijaliz", "insulin", "хронич", "дијализ", "инсулин"],
    "Deca i škole / Children & schools": [" deca ", " dece ", " deci ", " decu ", " decom ", " đaci", " đake", " učenic",
                                          "nastava", "vrtić", "vrtic", " деца ", " деце ", " деци ", " децу ", " децом ",
                                          " ђаци", " ученик", "настава", "вртић"],
    "Davaoci i volonteri / Donors & volunteers": ["davaoc", "volonter", "даваоц", "волонтер"],
    "Trudnice i stariji / Pregnant women & elderly": ["trudnic", "starij", "penzioner", "трудниц", "старији", "пензионер"],
}
OFFICIAL_DEFAULT_AUDIENCE = "Svi građani / General public"
OFFICIAL_STATUS = {
    "Povučeno / Withdrawn": ["ukinut", "povučen", "povucen", "ponovo ispravn", "ispravna za piće", "bezbedna za piće",
                             "prestaje", "укинут", "повучен", "поново исправн"],
    "Ažurirano / Updated": ["ažurir", "azurir", "nove informacije", "izmenjen", "ажурир", "нове информације", "измењен"],
}
OFFICIAL_DEFAULT_STATUS = "Važi / Active"

NEWS_HEADER = [
    "Datum / Date", "Objavljeno / Published", "Medij / Outlet", "Tip izvora / Source type",
    "Naslov (original) / Headline (original)", "Sažetak (SR)", "Summary (EN)",
    "Tema / Topic", "Vezano za NCD? / NCD-related?", "Poziv za pomoć? / Call for support?",
    "Link", "Pronašao bot / Found by bot", "Kako pronađeno / Found via",
    "Kopija teksta / Text copy", "Snimak u arhivi / Wayback snapshot",
    "Domen / Domain", "NCD ključne reči / NCD keywords",
]
CALLS_HEADER = [
    "Datum / Date", "Objavljeno / Published", "Ko poziva / Who",
    "Naslov (original) / Headline (original)", "Šta se traži (SR)", "What is requested (EN)",
    "Vezano za NCD? / NCD-related?", "Link", "Pronašao bot / Found by bot",
]
NEWS_TAB, CALLS_TAB, STATE_TAB = "Vesti (bot)", "Pozivi za pomoć (bot)", "_bot_state"
OFFICIAL_TAB = "Zvanične preporuke (bot)"
INSTITUTIONS_TAB = "Institucije (bot)"
OFFICIAL_HEADER = [
    "ID", "Datum / Date", "Objavljeno / Published", "Ko je izdao / Issued by", "Lokalni ogranak / Local branch",
    "Institucija po ključnoj reči / Matched institution", "Gde je objavljeno / Published by",
    "Naslov (original) / Headline (original)", "Tip / Type", "Tema / Topic", "Područje / Area",
    "Kome je namenjeno / Audience", "Status", "Važi do / Valid until", "Zamenjuje poruku / Supersedes",
    "Sažetak (SR)", "Summary (EN)", "Link", "Originalni URL institucije / Institution's original URL",
    "Snimak u arhivi / Wayback snapshot", "Kompletnost zapisa / Record completeness",
    "Pronašao bot / Found by bot", "Proverio čovek / Checked by human",
    "Ista poruka kao / Same message as", "Broj prenosa u medijima / Media pickups",
    "Mediji koji su preneli / Outlets that reported it",
]
OFFICIAL_OLD_NAMES = {"Institucija / Institution": "Institucija po ključnoj reči / Matched institution"}
OFFICIAL_KEEP_IF_SET = {"Važi do / Valid until",
                        "Originalni URL institucije / Institution's original URL", "Proverio čovek / Checked by human",
                        "Sažetak (SR)", "Summary (EN)", "Snimak u arhivi / Wayback snapshot"}
INSTITUTIONS_HEADER = ["Institucija / Institution", "Uloga / Role", "Sajt / Website",
                       "Bot prati sajt / Website monitored", "Prepoznaje se u medijima po rečima / Matched in media by"]
BY_OUTLET_TAB = "Po medijima (bot)"
BY_HOUR_TAB = "Po satima (bot)"     # таблица для графика: часы × издания
BY_HOUR_TOP = 10                    # сколько изданий показывать отдельно, остальные — в «Ostali»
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


# Ćirilični "dvojnici" u latiničnom tekstu (npr. Batut: "prеporukе" sa ćiriličnim е)
_HOMO = str.maketrans({"а": "a", "е": "e", "о": "o", "р": "p", "с": "c", "х": "x", "у": "y", "к": "k",
                       "і": "i", "ј": "j", "ѕ": "s", "А": "A", "В": "B", "Е": "E", "К": "K", "М": "M",
                       "Н": "H", "О": "O", "Р": "P", "С": "C", "Т": "T", "Х": "X", "У": "Y", "Ј": "J", "І": "I"})
_LAT = re.compile(r"[A-Za-zČĆŠŽĐčćšžđ]")
_CYR_ANY = re.compile(r"[\u0400-\u04FF]")


def fix_homoglyphs(text: str) -> str:
    """Latinični tekst sa ponekim ćiriličnim slovom → čista latinica. Pravi ćirilični tekst ostaje."""
    if not text or not _CYR_ANY.search(text):
        return text
    lat, cyr = len(_LAT.findall(text)), len(_CYR_ANY.findall(text))
    if cyr * 10 < lat:                      # ćirilica je retka (pojedina slova) → svi dvojnici u latinicu
        return text.translate(_HOMO)
    # mešovit tekst: popravi samo reči koje imaju i latinična i ćirilična slova
    return re.sub(r"\w+", lambda m: m.group(0).translate(_HOMO)
                  if _LAT.search(m.group(0)) and _CYR_ANY.search(m.group(0)) else m.group(0), text)


def clean(s: str | None) -> str:
    s = re.sub(r"<[^>]+>", " ", html.unescape(s or ""))
    return re.sub(r"\s+", " ", fix_homoglyphs(s)).strip()


def norm_title(t: str) -> str:
    return re.sub(r"[^\w]+", " ", (t or "").lower()).strip()


def norm_url(u: str) -> str:
    p = urlsplit(u)
    q = [(k, v) for k, v in parse_qsl(p.query) if not k.lower().startswith("utm_")]
    return urlunsplit((p.scheme, p.netloc.lower(), p.path.rstrip("/") or "/", urlencode(q), ""))


# ---------------------------------------------------------------------------
# NCD: ključne reči po grupama MKB-10 / NCD keywords by ICD-10 group
# Tekst se prvo prevede u latinicu bez kvačica (č→c, š→s, ž→z, đ→dj), pa se traže
# POČECI reči: "dijaliz" nalazi dijaliza, dijalizu, dijaliznih, ДИЈАЛИЗА...
# Da dodate reč: dopišite je malim slovima, latinicom, bez kvačica.
# ---------------------------------------------------------------------------
NCD_TERMS = [
    ("Dijabetes / Diabetes (E10–E14)",
     ["dijabet", r"secern\w* bolest", "secer u krvi", "insulin", "inzulin", "glikemi", "hipoglikemi",
      "hiperglikemi", "metformin", "glukometar", "diabet"]),
    ("Hipertenzija / Hypertension (I10–I15)",
     ["hiperten", r"povisen\w* (krvn\w* )?pritis", r"visok\w* (krvn\w* )?pritis", r"krvn\w* pritis",
      "antihiperten", "hypertension", "high blood pressure"]),
    ("Bolesti srca / Heart disease (I20–I25, I48, I50)",
     ["srcan", "kardio", "infarkt", r"angin\w* pektoris", "aritmi", "fibrilacij", r"insuficijencij\w* srca",
      "pejsmejker", "pacemaker", "stent", "bajpas", "antikoagul", "varfarin", "heart attack", "heart disease",
      "heart failure", "cardiac", "cardiovascular"]),
    ("Moždani udar / Stroke (I60–I69)",
     [r"mozdan\w* udar", r"slog(a|om|u)?\b", "cerebrovaskular", "stroke"]),
    ("Hronične bolesti pluća / Chronic respiratory (J40–J47)",
     ["astm", r"hobp\b", r"hronicn\w* opstruktiv", "emfizem", "inhalator", "pumpic", r"koncentrator\w* kiseonik",
      r"kiseonicn\w* (terapij|aparat|boc)", r"copd\b", "asthma"]),
    ("Rak / Cancer (C00–D48)",
     ["karcinom", "kancer", r"rak(a|u|om|ovi|ova)?\b", "tumor", "onkolo", "hemioterap", "radioterap", "malign",
      "leukemi", "limfom", "metasta", "cancer", "oncolog", "chemotherap"]),
    ("Bolesti bubrega i dijaliza / Kidney disease, dialysis (N18)",
     ["dijaliz", "hemodijaliz", r"bubrezn\w* insuficij", r"bolest\w* bubreg", r"hronicn\w* bubre", "transplant",
      "dialysis", "kidney"]),
    ("Mentalno zdravlje / Mental health (F00–F99)",
     [r"mentaln\w* zdrav", "depresij", "anksioz", r"ptsp\b", "posttraumat", "psihijatr", "psihoz", "shizofren",
      "mental health", r"ptsd\b", "psychiatr"]),
    ("Neurološke / Neurological (G20, G30, G35, G40)",
     ["epilep", "demenc", "alchajmer", "alzheimer", "parkinson", r"multipl\w* skleroz", "dementia"]),
    ("Hronične bolesti opšte / Chronic disease, general",
     [r"hronicn\w* (bolesn|bolest|pacijent|terapij|oboljen|stanj)", "nezarazn", r"ncd\b", "noncommunicable",
      "non-communicable", r"chronic (disease|patient|condition|illness)", "gojaznost", "obesity"]),
]
# Slabiji znak (lekovi, apoteke, terapija) → "Indirektno / Indirectly"
NCD_WEAK = ["apotek", "lekov", r"lek(a|om)?\b", "recept", "terapij", "patronaz",
            r"kucn\w* (poset|lecenj|neg)", "pharmac", "medication", "prescription"]

_CYR = dict(zip("абвгдђежзијклљмнњопрстћуфхцчџш",
                ["a", "b", "v", "g", "d", "dj", "e", "z", "z", "i", "j", "k", "l", "lj", "m", "n", "nj", "o", "p",
                 "r", "s", "t", "c", "u", "f", "h", "c", "c", "dz", "s"]))
_PLAIN = str.maketrans({"č": "c", "ć": "c", "š": "s", "ž": "z", "đ": "dj"})
_NCD_RE = [(label, re.compile(r"\b(?:" + "|".join(frags) + r")\w*", re.I)) for label, frags in NCD_TERMS]
_WEAK_RE = re.compile(r"\b(?:" + "|".join(NCD_WEAK) + r")\w*", re.I)


def to_plain_latin(text: str) -> str:
    """ЋИРИЛИЦА / latinica sa kvačicama → plain latin, lowercase."""
    t = (text or "").lower()
    return "".join(_CYR.get(ch, ch) for ch in t).translate(_PLAIN)


def ncd_scan(text: str) -> tuple[dict[str, list[str]], list[str]]:
    """Vraća {grupa: [pronađene reči]} i listu slabijih reči."""
    t = to_plain_latin(text)
    strong = {}
    for label, rx in _NCD_RE:
        words = sorted({m.group(0) for m in rx.finditer(t)})
        if words:
            strong[label] = words[:5]
    weak = sorted({m.group(0) for m in _WEAK_RE.finditer(t)})[:5]
    return strong, weak


def ncd_decide(current: str, title: str, text: str, text_note: str) -> tuple[str, str]:
    """Ključne reči u naslovu+tekstu → (vrednost NCD kolone, opis pronađenih reči).
    Samo povećava: ako je čovek ili Claude već stavio "Da", ostaje "Da"."""
    current = MIGRATE_LABELS.get(current, current)
    s_title, w_title = ncd_scan(title)
    s_text, w_text = ncd_scan(text) if text else ({}, [])
    groups = {**s_text, **s_title}
    parts = []
    for label, words in groups.items():
        where = "naslov / headline" if label in s_title else "tekst / text"
        parts.append(f"{label}: {', '.join(words)} [{where}]")
    weak = sorted(set(w_title) | set(w_text))
    if groups:
        value = "Da / Yes"
    elif weak and current != "Da / Yes":
        value = "Indirektno / Indirectly"
        parts.append("slabiji znak / weak sign: " + ", ".join(weak[:5]))
    else:
        value = current if current in NCD_VALUES else "Ne / No"
    if not parts:
        parts.append("— nema / none")
    parts.append(f"({text_note})")
    return value, " ; ".join(parts)[:1000]


def has_any(text: str, words: list[str]) -> bool:
    text = " " + re.sub(r"[^\w\s]+", " ", fix_homoglyphs(text)) + " "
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
    if mode == "official":
        return has_any(t, KEYWORDS) or has_any(t, PLACE_WORDS) or has_any(t, ALERT_WORDS)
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
            "is_call": False, "who": "", "request_ru": "", "request_en": "", "date_only": False}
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
            if not matches(f"{title} {desc}", "event" if stype != "Trendovi / Trends" else "place"):
                continue
            items.append(new_item(published=entry_time(e), outlet=name, source_type=stype,
                                  title=title, description=desc, link=e.get("link", ""),
                                  via=f"RSS: {name}"))
    return items

# ===========================================================================
# 3. Страницы сайтов
# ===========================================================================

def is_homepage(url: str) -> bool:
    p = urlsplit(url or "")
    return p.path.rstrip("/") in ("", "/index.php", "/index.html", "/sr", "/lat", "/cir", "/en") and not p.query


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


# Objave koje je tim prijavio, a bot ih nije sam našao (otvaraju se svaki put dok ne uđu u tabelu)
MANUAL_URLS = [
    ("Institut Batut", "https://www.batut.org.rs/index.php?content=3284"),
]


def from_manual(state: dict) -> list[dict]:
    out = []
    for name, url in MANUAL_URLS:
        if norm_url(url) not in state["news_links"]:
            out.append(new_item(outlet=name, source_type=OFFICIAL, title=name, link=url,
                                via="Ručno prijavljeno / Reported by team", recheck=True))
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
        if mode == "all_new" and (name not in state["baselined"] or name not in state["rechecked"]):
            # первый раз: старые ссылки запоминаем, но объявления про Барич/взрыв всё равно открываем
            # (дата потом отсеет всё, что раньше 12.12 03:00)
            for link, text in links:
                key = norm_url(link)
                if matches(text, "place") and key not in state["news_links"] and not is_homepage(link):
                    candidates.append(new_item(outlet=name, source_type=stype, title=text, link=link,
                                               via=f"Stranica / Page: {name}", recheck=True))
                elif name not in state["baselined"]:
                    remember.append((key, name))
            if name not in state["baselined"]:
                remember.append((f"__baseline__:{name}", name))
                state["baselined"].add(name)
            remember.append((f"__recheck__:{name}", name))
            state["rechecked"].add(name)
            log(f"[база] {name}: проверено {len(links)} ссылок")
            continue
        for link, text in links:
            key = norm_url(link)
            if key in state["seen_urls"] or not matches(text, mode) or is_homepage(link):
                continue
            cand = new_item(outlet=name, source_type=stype, title=text, link=link,
                            via=f"Stranica / Page: {name}",
                            need_date=(mode == "official" and not matches(text, "place")))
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
                              via=f"Mapa sajta / Sitemap: {name}")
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
    if not item["published"]:
        item["published"], item["date_only"] = date_from_text(soup)
    return item


_DATE_TXT = re.compile(r"(?<!\d)(\d{1,2})\.\s?(\d{1,2})\.\s?(20\d{2})\.?(?:\s*(?:u|у|-|,)?\s*(\d{1,2})[:.](\d{2}))?")


_MONTHS = {"januar": 1, "februar": 2, "mart": 3, "april": 4, "maj": 5, "jun": 6, "jul": 7, "avgust": 8,
           "septembar": 9, "oktobar": 10, "novembar": 11, "decembar": 12}
_DATE_WORD = re.compile(r"(?<!\d)(\d{1,2})\.?\s+(januar\w*|februar\w*|mart\w*|april\w*|maj\w*|jun\w*|jul\w*|avgust\w*|"
                        r"septemb\w*|oktob\w*|novemb\w*|decemb\w*)\s+(20\d{2})\.?"
                        r"(?:\s*(?:godine)?\s*(?:u|-|,)?\s*(\d{1,2})[:.](\d{2}))?", re.I)


def date_from_text(soup) -> tuple[datetime | None, bool]:
    """Datum iz teksta stranice ("12.12.2026." ili "12. децембар 2026."). Vraća (datum, samo_datum)."""
    node = soup.find("article") or soup.find("main") or soup.body or soup
    txt = node.get_text(" ", strip=True)[:4000]
    lat = latin_keep_case(txt)
    for m in _DATE_WORD.finditer(lat):
        d, mon, y, hh, mm = m.groups()
        mo = next((v for k, v in _MONTHS.items() if mon.lower().startswith(k[:3])), 0)
        try:
            dt = datetime(int(y), mo, int(d), int(hh or 0), int(mm or 0), tzinfo=TZ)
        except ValueError:
            continue
        if dt.year >= 2026:
            return dt, hh is None
    for m in _DATE_TXT.finditer(txt):
        d, mo, y, hh, mm = m.groups()
        try:
            dt = datetime(int(y), int(mo), int(d), int(hh or 0), int(mm or 0), tzinfo=TZ)
        except ValueError:
            continue
        if dt.year >= 2026:
            return dt, hh is None
    return None, False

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
            return fix_homoglyphs(text)
    except Exception:
        pass
    soup = BeautifulSoup(page, "html.parser")
    for tag in soup(["script", "style", "nav", "header", "footer", "aside", "form"]):
        tag.decompose()
    for tag in soup.find_all(attrs={"class": re.compile(r"menu|nav|sidebar|widget|footer|header", re.I)}):
        tag.decompose()
    for tag in soup.find_all(attrs={"id": re.compile(r"menu|nav|sidebar|widget|footer|header", re.I)}):
        tag.decompose()
    node = soup.find("article") or soup.body or soup
    return fix_homoglyphs(re.sub(r"\n{3,}", "\n\n", node.get_text("\n", strip=True)))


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
    header = (f"Naslov / Title: {it['title']}\n"
              f"Medij / Outlet: {it['outlet']}\n"
              f"Objavljeno / Published: {fmt(it['published'], '%Y-%m-%d %H:%M') or 'nema podataka / n/a'}\n"
              f"Sačuvano / Saved: {found_at:%Y-%m-%d %H:%M} (Europe/Belgrade)\n"
              f"Link / URL: {it['link']}\n" + "-" * 60 + "\n\n")
    (folder / f"{base}.txt").write_text(header + (it.get("text") or article_text(it["html"], it["link"])),
                                         encoding="utf-8")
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


def load_texts(items: list[dict]) -> None:
    """Открывает статьи и достаёт полный текст (для NCD, Claude и архива)."""
    targets = [it for it in items if it["link"] and not is_google_link(it["link"])]
    need = [it for it in targets if not it["html"]][:MAX_ARCHIVE_FETCH]

    def get(it):
        try:
            it["html"] = fetch(it["link"])
        except Exception as exc:
            log(f"[текст] не открылась {it['link']}: {exc.__class__.__name__}")
    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(get, need))
    for it in items:
        if it.get("html") and not it.get("text"):
            try:
                it["text"] = article_text(it["html"], it["link"])[:30000]
            except Exception:
                it["text"] = ""


def looks_like_menu(text: str) -> bool:
    """Tekst sa mnogo kratkih redova = meni ili spisak linkova (npr. "Klinike Obrenovac"), ne članak."""
    lines = [l for l in (text or "").splitlines() if l.strip()]
    if len(lines) < 8:
        return False
    short = sum(1 for l in lines if len(l) < 45)
    return short / len(lines) > 0.7


def apply_ncd(items: list[dict]) -> None:
    for it in items:
        text = it.get("text", "")
        if is_homepage(it["link"]) or looks_like_menu(text):
            text = ""
            note = "samo naslov: početna strana ili meni, nije članak / headline only: homepage or menu"
        elif text:
            note = "provereno: ceo tekst / checked: full text"
        elif is_google_link(it["link"]):
            note = "samo naslov, Google News link / headline only"
        else:
            note = "samo naslov, tekst nije otvoren / headline only"
        it["ncd"], it["ncd_words"] = ncd_decide(it.get("ncd", ""), f"{it['title']} {it['description']}", text, note)


def archive_items(items: list[dict], found_at: datetime) -> None:
    targets = [it for it in items if it["link"] and not is_google_link(it["link"])]
    if ARCHIVE_DIR:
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

PROMPT = """You help a public-health researcher. On 12 Dec 2026 at about 03:40 the explosives plant \
"Prva iskra – Namenska" in Barič (Obrenovac municipality, Serbia) exploded. The researcher studies how care for \
patients with noncommunicable diseases (NCD) continues, and collects news, official recommendations and calls for support.

Item:
Source: {outlet}
Headline: {title}
Teaser: {description}

Answer ONLY with a JSON object with keys:
"relevant": true if the item is about the Barič explosion and its consequences, else false;
"summary_ru": ONE short sentence in SERBIAN (Latin script), in your own words;
"summary_en": the same sentence in English;
"topic": exactly one value from {topics};
"ncd": exactly one value from {ncd}: "Da / Yes" if directly about chronic patients, medicines, insulin, dialysis, \
oxygen; "Indirektno / Indirectly" if about water, power, gas, heating, the Health Centre or shelters; else "Ne / No";
"is_call": true if it is a public call for support (blood, goods, food, water, medicines, volunteers, money), else false;
"who": who is calling (organisation or initiative) if is_call, else "";
"request_ru": what is requested, short, in SERBIAN (Latin script), if is_call, else "";
"request_en": the same in English;
"official_type": if this is a message from an official body, exactly one of {otypes}, else "";
"official_topics": list of topics from {otopics} (can be several), else [];
"official_audience": list of audiences from {oaud}, else [];
"official_status": exactly one of {ostatus} if it is an official message, else "".
Do not invent facts that are not in the headline and teaser."""


def find_institution(it: dict) -> str:
    """Учреждение: для официального сайта — само; для СМИ — по упоминанию в заголовке/анонсе."""
    if it["source_type"] == OFFICIAL:
        for name, _role, site, _words in INSTITUTIONS:
            if site and domain_of(site) == domain_of(it["link"]):
                return name
        return it["outlet"]
    text = f"{it['title']} {it['description']}".lower()
    found = [name for name, _r, _s, words in INSTITUTIONS if has_any(text, words)]
    return "; ".join(found)


def code_official(it: dict) -> None:
    """Кодирует официальное сообщение по ключевым словам (Claude API может уточнить)."""
    text = f"{it['title']} {it['description']} {it.get('text', '')[:1500]}".lower()
    it["off_type"] = next((k for k, w in OFFICIAL_TYPES.items() if has_any(text, w)), OFFICIAL_DEFAULT_TYPE)
    it["off_topics"] = "; ".join(k for k, w in OFFICIAL_TOPICS.items() if has_any(text, w)) or "Ostalo / Other"
    short = f"{it['title']} {it['description']}".lower()       # kome: samo naslov i anons (tekst daje šum)
    it["off_audience"] = "; ".join(k for k, w in OFFICIAL_AUDIENCE.items() if has_any(short, w)) \
        or OFFICIAL_DEFAULT_AUDIENCE
    it["off_status"] = status_of(f"{it['title']} {it['description']}")


_NEG = re.compile(r"(nije|nisu|ne |još|jos|i dalje|samo za tehni|није|нису|не |још|и даље|само за техни)[^.;:!?]{0,25}$")


def status_of(text: str) -> str:
    """Status iz naslova i anonsa. "Voda NIJE ispravna" ili "samo za tehničku upotrebu" nije povlačenje."""
    t = " " + fix_homoglyphs(text or "").lower() + " "
    still = ("samo za tehni", "samo za sanitar", "ostaje na snazi", "i dalje važi", "zabrana ostaje", "nije za piće",
             "ne koristiti", "не користити", "само за техни", "само за санитар", "остаје на снази", "није за пиће")
    if any(x in t for x in still):              # npr. "u Beogradu ispravna, u Obrenovcu zabrana ostaje"
        return OFFICIAL_DEFAULT_STATUS
    for status, words in OFFICIAL_STATUS.items():
        for w in words:
            for m in re.finditer(re.escape(w), t):
                if not _NEG.search(t[max(0, m.start() - 40):m.start()]):
                    return status
    return OFFICIAL_DEFAULT_STATUS


def is_official_message(it: dict) -> bool:
    """С официального сайта — всегда; из СМИ — если назван орган и это не просто информация."""
    if it["source_type"] == OFFICIAL:
        return True
    return bool(it.get("institution")) and it.get("off_type") != OFFICIAL_DEFAULT_TYPE


def classify(items: list[dict]) -> list[dict]:
    """С ключом API — разбор Claude; без ключа — призывы по ключевым словам."""
    for it in items:
        it["is_call"] = has_any(f"{it['title']} {it['description']}".lower(), CALL_WORDS)
        if it["is_call"]:
            it["who"] = it["outlet"]
        it["institution"] = find_institution(it)
        code_official(it)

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
                               description=(it["description"] + "\n\n" + it.get("text", ""))[:3000],
                               topics=json.dumps(TOPICS, ensure_ascii=False),
                               ncd=json.dumps(NCD_VALUES, ensure_ascii=False),
                               otypes=json.dumps(list(OFFICIAL_TYPES) + [OFFICIAL_DEFAULT_TYPE], ensure_ascii=False),
                               otopics=json.dumps(list(OFFICIAL_TOPICS), ensure_ascii=False),
                               oaud=json.dumps(list(OFFICIAL_AUDIENCE) + [OFFICIAL_DEFAULT_AUDIENCE], ensure_ascii=False),
                               ostatus=json.dumps(list(OFFICIAL_STATUS) + [OFFICIAL_DEFAULT_STATUS], ensure_ascii=False))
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
        it["topic"] = d.get("topic") if d.get("topic") in TOPICS else "Ostalo / Other"
        it["ncd"] = d.get("ncd") if d.get("ncd") in NCD_VALUES else "Ne / No"
        it["is_call"] = bool(d.get("is_call"))
        it["who"] = str(d.get("who", "")) or it["outlet"]
        it["request_ru"] = str(d.get("request_ru", ""))[:500]
        it["request_en"] = str(d.get("request_en", ""))[:500]
        valid_types = list(OFFICIAL_TYPES) + [OFFICIAL_DEFAULT_TYPE]
        if d.get("official_type") in valid_types:
            it["off_type"] = d["official_type"]
        tops = [t for t in (d.get("official_topics") or []) if t in OFFICIAL_TOPICS]
        if tops:
            it["off_topics"] = "; ".join(tops)
        auds = [a for a in (d.get("official_audience") or [])
                if a in OFFICIAL_AUDIENCE or a == OFFICIAL_DEFAULT_AUDIENCE]
        if auds:
            it["off_audience"] = "; ".join(auds)
        if d.get("official_status") in list(OFFICIAL_STATUS) + [OFFICIAL_DEFAULT_STATUS]:
            it["off_status"] = d["official_status"]
        kept.append(it)
    return kept


def fmt(dt: datetime | None, f: str) -> str:
    return dt.strftime(f) if dt else ""


def pub_time(it: dict) -> str:
    return "" if it.get("date_only") else fmt(it["published"], "%H:%M")


def news_row(it: dict, found: datetime) -> list[str]:
    return [fmt(it["published"], "%Y-%m-%d") or fmt(found, "%Y-%m-%d"), pub_time(it),
            it["outlet"], it["source_type"], it["title"], it["summary_ru"], it["summary_en"],
            it["topic"], it["ncd"], "Da / Yes" if it["is_call"] else "Ne / No",
            it["link"], fmt(found, "%Y-%m-%d %H:%M"), it["via"],
            it["copy_path"], it["wayback"], outlet_key(it), it.get("ncd_words", "")]


def official_row(it: dict, found: datetime) -> dict:
    """Nova zvanična objava kao rečnik (kolone OFFICIAL_HEADER); izvedena polja računa derive_official."""
    where = "Zvanični sajt / Official website" if it["source_type"] == OFFICIAL \
        else f"Mediji / Media: {it['outlet']}"
    return {
        "Datum / Date": fmt(it["published"], "%Y-%m-%d") or fmt(found, "%Y-%m-%d"),
        "Objavljeno / Published": pub_time(it),
        "Institucija po ključnoj reči / Matched institution": it.get("institution") or "",
        "Gde je objavljeno / Published by": where,
        "Naslov (original) / Headline (original)": it["title"],
        "Tip / Type": it.get("off_type", ""), "Tema / Topic": it.get("off_topics", ""),
        "Kome je namenjeno / Audience": it.get("off_audience", ""), "Status": it.get("off_status", ""),
        "Sažetak (SR)": it["summary_ru"], "Summary (EN)": it["summary_en"], "Link": it["link"],
        "Originalni URL institucije / Institution's original URL": official_link_in(it),
        "Snimak u arhivi / Wayback snapshot": it["wayback"],
        "Pronašao bot / Found by bot": fmt(found, "%Y-%m-%d %H:%M"),
        "_text": (it.get("text") or "")[:3000], "_date_only": it.get("date_only", False),
    }


def official_link_in(it: dict) -> str:
    """Ako je objava iz medija: prvi link u članku ka sajtu neke institucije (ne početna strana)."""
    if it["source_type"] == OFFICIAL or not it.get("html"):
        return ""
    sites = {domain_of(site) for _n, _r, site, _w in INSTITUTIONS if site}
    try:
        soup = BeautifulSoup(it["html"], "html.parser")
        node = soup.find("article") or soup.body or soup
        for a in node.find_all("a", href=True):
            u = urljoin(it["link"], a["href"])
            if domain_of(u) in sites and not is_homepage(u):
                return u
    except Exception:
        pass
    return ""


# --- Ko je izdao: lokalni ogranci i drugi gradovi ---------------------------
_CYR2LAT_CASE = {**{k: v for k, v in _CYR.items()}, **{k.upper(): v.capitalize() for k, v in _CYR.items()}}
_CAP = r"(CG|BiH|RS|RH|SAD|[A-ZČĆŠŽĐ][a-zčćšžđ]+(?:\s[A-ZČĆŠŽĐ][a-zčćšžđ]+)?)"
PLACE_ABBR = {"CG": "Crna Gora", "BiH": "BiH", "RS": "Republika Srpska", "RH": "Hrvatska", "SAD": "SAD"}
BRANCH_RULES = [
    # (institucija u registru, regex na latinici sa velikim slovima, mesta koja znače "ta" institucija, naziv za drugo mesto)
    ("Crveni krst", r"[Cc]rven\w*\s+[Kk]rst\w*\s+(?:u\s+|grada\s+|opštine\s+)?" + _CAP,
     ("Srbij",), "Crveni krst {place} (lokalni ogranak)"),
    ("Dom zdravlja Obrenovac", r"[Dd]om\w*\s+zdravlja\s+(?:u\s+)?" + _CAP, ("Obrenov",), "Dom zdravlja {place}"),
    ("Gradski centar za socijalni rad Beograd", r"[Cc]ent\w*\s+za\s+socijaln\w*\s+rad\w*\s+(?:u\s+)?" + _CAP,
     ("Beograd",), "Centar za socijalni rad {place}"),
    ("Grad Beograd", r"[Gg]radonačelni\w*\s+(?:grada\s+)?" + _CAP, ("Beograd",), "Lokalna samouprava: {place}"),
]
NOT_PLACE = {"Srbije", "Srbija", "Republike", "Ministarstvo", "Vlade", "Vlada"}


def latin_keep_case(text: str) -> str:
    return "".join(_CYR2LAT_CASE.get(ch, ch) for ch in fix_homoglyphs(text or ""))


FOREIGN = r"(Crne Gore|Crna Gora|CG|BiH|Bosne i Hercegovine|Republike Srpske|Hrvatske|Severne Makedonije)"
FOREIGN_BODY = re.compile(r"((?:Vojska|Vlada|Ministarstvo\s+\w+|Crveni\s+krst|Policija|Uprava\s+policije|"
                          r"Direktorat\s+za\s+\w+(?:\s+\w+)?|Hitna\s+pomoć|Predsednik|Premijer)\s+" + FOREIGN + r")")
FOREIGN_CITIES = {"Bar", "Podgorica", "Podgorice", "Nikšić", "Budva", "Kotor", "Cetinje", "Herceg", "Tivat", "Ulcinj",
                  "Pljevlja", "Bijelo", "Banja", "Banjaluka", "Sarajevo", "Bijeljina", "Trebinje", "Zvornik", "Mostar",
                  "Zagreb", "Skoplje", "Skopje"}


def detect_issuer(title: str, body: str) -> tuple[str, str]:
    """(ko je izdao, lokalni ogranak) za objavu iz medija, iz naslova pa iz teksta."""
    t0 = latin_keep_case(title)
    if re.search(r"\b(Prijestonic|Cetinj|Podgoric)", t0):
        return "Inostranstvo / Abroad", "Ne, inostranstvo / No, abroad (Crna Gora)"
    m = FOREIGN_BODY.search(t0)
    if m:                                         # npr. "Vojska Crne Gore", "Vlada CG"
        country = {"CG": "Crne Gore"}.get(m.group(2), m.group(2))
        who = m.group(1)[:m.start(2) - m.start(1)].strip()
        return f"{who} {country} (inostranstvo / abroad)", f"Ne, inostranstvo / No, abroad ({country})"
    for k, text in enumerate((title, body)):
        t = latin_keep_case(text)
        tl = t.lower()
        hits = []
        for inst, rx, home, other in BRANCH_RULES:
            m = re.search(rx, t)
            if not m:
                continue
            place = m.group(1) if m.group(1) in PLACE_ABBR else m.group(1).split()[0]
            place = PLACE_ABBR.get(place, place)
            if place == "Crne" and "Crne Gore" in m.group(1):
                place = "Crna Gora"
            if place in NOT_PLACE or place.startswith(home):
                if inst == "Crveni krst" and place.startswith("Srbij"):
                    hits.append((m.start(), "Crveni krst Srbije", "Ne / No"))
                elif inst == "Crveni krst" and place.startswith(("Obrenov", "Beograd")):
                    hits.append((m.start(), f"Crveni krst {place}", f"Da / Yes ({place})"))
                else:
                    hits.append((m.start(), inst, "Ne / No"))
            elif place in ("Crna Gora", "BiH", "Republika Srpska", "Hrvatska", "SAD") or place in FOREIGN_CITIES:
                label = f"Crveni krst {place} (inostranstvo / abroad)" if inst == "Crveni krst" else f"{inst} ({place})"
                hits.append((m.start(), label, f"Ne, inostranstvo / No, abroad ({place})"))
            else:
                hits.append((m.start(), other.format(place=place), f"Da / Yes ({place})"))
        for name, _r, _s, words in INSTITUTIONS:
            if name in ("Crveni krst", "Dom zdravlja Obrenovac", "Gradski centar za socijalni rad Beograd"):
                continue     # ove samo kroz pravila iznad (da Inđija ne postane Obrenovac)
            pos = [tl.find(w) for w in words if w in tl]
            if pos:
                hits.append((min(pos), name, "Ne / No"))
        # "Dom zdravlja" bez mesta u tekstu o Bariču = Dom zdravlja Obrenovac
        if not any(h[1].startswith("Dom zdravlja") for h in hits) and "dom zdravlja" in tl:
            hits.append((tl.find("dom zdravlja"), "Dom zdravlja Obrenovac", "Ne / No"))
        if not any(h[1].startswith("Crveni krst") for h in hits) and "crveni krst" in tl:
            hits.append((tl.find("crveni krst"), "Crveni krst (nije navedeno koji / unspecified)", ""))
        # ko GOVORI: "MUP naredio", "oglasio se BVK", "saopštio je Batut", "Batut:", "preporuke Batuta"
        def speaks(h):
            after = tl[h[0]:h[0] + 70]
            if re.match(r"\w+-a\b", after) and not re.match(r"\w+-a\s*[:\"„]", after):
                return False                     # "upozorenja MUP-a" = o MUP-u, ne govori MUP
            return bool(_SAID.search(tl[max(0, h[0] - 45):h[0]]) or _SAID.search(after) or
                        (k == 0 and re.match(r"[^.!?]{0,45}?[:\"„“]", after)))
        speaking = [h for h in hits if speaks(h)]
        if speaking:
            speaking.sort()
            return speaking[0][1], speaking[0][2]
        if k == 0:                               # bolnice: podaci o povređenima i bez glagola
            hosp = [h for h in hits if h[1] in HOSPITALS]
            if hosp:
                hosp.sort()
                return hosp[0][1], hosp[0][2]
    return "", ""


HOSPITALS = {"Univerzitetski klinički centar Srbije (UKCS)", "KBC Zemun", "KBC Dragiša Mišović", "KBC Zvezdara",
             "KBC Bežanijska kosa", "Institut za majku i dete", "Univerzitetska dečja klinika (Tiršova)"}


_SAID = re.compile(r"\b(saopšti\w*|saopsti\w*|oglasi[olj]\w*|oglasio|izda[olj]\w*|objavi[olj]\w*|naredi[olj]\w*|"
                   r"naloži\w*|nalozi[olj]\w*|uputi[olj]\w*|apeluj\w*|apelova\w*|poziva\w*|upozorava\w*|"
                   r"preporučuj\w*|preporucuj\w*|savetuj\w*|obaveštava\w*|obavestava\w*|izjavi[olj]\w*|rekao|rekla|"
                   r"otvori[olj]\w*|uspostavi[olj]\w*|opisa[olj]\w*|objasni[olj]\w*|otkri[olj]\w*|upozori[olj]\w*|"
                   r"preporuk\w*|uputstv\w*|smernic\w*|saopštenj\w*|saopstenj\w*|apel\w*|reči|reci|izjav\w*|"
                   r"navodi|naveli|navela|naveo)\b")


def issuer_for_site(link: str, title: str) -> str:
    dom = domain_of(link)
    same = [n for n, _r, site, _w in INSTITUTIONS if site and domain_of(site) == dom]
    if not same:
        return ""
    t = fix_homoglyphs(title).lower()
    for n, _r, _s, words in INSTITUTIONS:          # npr. Gradski štab na beograd.rs
        if n not in same and not _s and has_any(t, words):
            return n
    return same[0]


_VALID_RX = [
    (re.compile(r"\bdo\s+(?:daljeg|daljnjeg|dalјeg)\b", re.I), "Do daljeg / Until further notice"),
    (re.compile(r"\bдо\s+(?:даљег|даљњег)\b", re.I), "Do daljeg / Until further notice"),
    (re.compile(r"\bdo\s+(\d{1,2}\.\s?\d{1,2}\.(?:\s?20\d{2}\.?)?(?:\s*(?:u|у)?\s*\d{1,2}[:.]\d{2})?)", re.I), "{0}"),
    (re.compile(r"\bdo\s+(\d{1,2}[:.]\d{2})\s*(?:č|h|sat)", re.I), "{0}"),
]


def valid_until(text: str) -> str:
    for rx, out in _VALID_RX:
        m = rx.search(text or "")
        if m:
            return out.format(*(g.strip() for g in m.groups())) if m.groups() else out
    return ""


_GENERIC = re.compile(r"dobro došli|dobrodošli|добро дошли|званичну веб|zvaničnu veb|zvanična veb|званична веб|"
                      r"official website of|your content goes here", re.I)


def is_generic_lead(d: str) -> bool:
    return bool(_GENERIC.search(d or "")) and len(re.sub(_GENERIC, "", d or "")) < 200


def lead_of(it: dict) -> str:
    """Sažetak bez AI: anons same objave (og:description), inače prve rečenice teksta."""
    d = re.sub(r"(?i)^\s*your content goes here\s*", "", clean(it.get("description", "")))
    if is_generic_lead(d):
        d = ""
    t = clean(it.get("title", ""))
    if len(d) >= 40 and not d.lower().startswith(t.lower()[:30]) and "news.google" not in d:
        return d[:400] + " [anons]"
    if it.get("text"):
        return excerpt(it["text"], it["title"]) + " [izvod iz teksta]"
    return ""


def excerpt(text: str, title: str, limit: int = 300) -> str:
    """Kratak izvod iz teksta (kad nema Claude API ključa): prve rečenice posle naslova."""
    t = re.sub(r"(?i)podeli vest|podijeli|слушај вест|slušaj vest|беоинфо вести", " ", text or "")
    m = re.search(r"\b[A-ZČĆŠŽĐА-Ш]{4,}(?:\s[A-ZČĆŠŽĐА-Ш]{2,})?\s+[-–—]\s+", t[:600])
    if m:                                   # agencijski "OBRENOVAC - ": vest počinje tu (pre su linkovi)
        t = t[m.end():]
    t = _DATE_WORD.sub(" ", _DATE_TXT.sub(" ", re.sub(r"\s+", " ", t))).strip()
    head = (title or "").lower()[:20]
    sents = re.split(r"(?<=[.!?])\s+", t)
    out = ""
    for sn in sents:
        sn = sn.strip(" .")
        if len(sn) < 25 or (head and sn.lower().startswith(head) and not out):
            if head and sn.lower().startswith(head):
                k = 0
                while k < min(len(sn), len(title)) and sn[k].lower() == title[k].lower():
                    k += 1
                sn = sn[k:].strip(" .")
            else:
                sn = ""
            if len(sn) < 25:
                continue
        sn += "."
        if len(out) + len(sn) > limit:
            break
        out += (" " if out else "") + sn
    return (out or t[:limit]).strip()


SUPERSEDE_TOPICS = ("Voda / Water", "Vazduh / Air", "Povređeni i žrtve / Casualties")


def derive_official(rows: list[dict]) -> list[dict]:
    """Izvedena polja za SVE redove (i stare): ko je izdao, ogranak, područje, kompletnost, ID, zamenjuje."""
    used = {r.get("ID") for r in rows if r.get("ID")}
    n = max([int(x[1:]) for x in used if x and x[1:].isdigit()] or [0])
    for r in rows:
        if not r.get("ID"):
            n += 1
            r["ID"] = f"Z{n:02d}"
        title = r.get("Naslov (original) / Headline (original)", "")
        body = " ".join([r.get("Sažetak (SR)", ""), r.get("_text", "")])
        text = f"{title} {body}"
        if r.get("Gde je objavljeno / Published by", "").startswith("Zvanični"):
            issuer, local = issuer_for_site(r.get("Link", ""), title), "Ne / No"
            if not issuer:
                issuer = r.get("Institucija po ključnoj reči / Matched institution", "")
        else:
            # "po ključnoj reči" se računa iznova, sa današnjim spiskom reči
            lowt = latin_keep_case(f"{title} {r.get('Sažetak (SR)', '')}").lower() + " " + \
                fix_homoglyphs(f"{title} {r.get('Sažetak (SR)', '')}").lower()
            fresh = [n for n, _r, _s, words in INSTITUTIONS if has_any(lowt, words)]
            r["Institucija po ključnoj reči / Matched institution"] = "; ".join(fresh)
            issuer, local = detect_issuer(title, body)
        r["Ko je izdao / Issued by"] = issuer or "Nepoznato / Unknown"
        r["Lokalni ogranak / Local branch"] = local
        low = fix_homoglyphs(text).lower()
        areas = [k for k, w in OFFICIAL_AREA.items() if has_any(low, w)]
        m = re.search(r"\(([^)]+)\)", local)
        if m and m.group(1) not in areas:
            areas.insert(0, m.group(1))
        r["Područje / Area"] = "; ".join(areas)
        aud = r.get("Kome je namenjeno / Audience", "")
        for a in ("Barič", "Obrenovac"):           # stari format: mesto je bilo u "kome"
            if a in aud.split("; ") and a not in areas:
                areas.append(a)
        r["Područje / Area"] = "; ".join(areas)
        short = fix_homoglyphs(latin_keep_case(f"{title} {r.get('Sažetak (SR)', '')}")).lower() + " " + \
            fix_homoglyphs(f"{title} {r.get('Sažetak (SR)', '')}").lower()
        # kome i tema: iz naslova i sažetka (ceo tekst je davao šum, npr. "deca" svuda)
        new_aud = [k for k, w in OFFICIAL_AUDIENCE.items() if has_any(short, w)]
        r["Kome je namenjeno / Audience"] = "; ".join(new_aud) or OFFICIAL_DEFAULT_AUDIENCE
        main_tops = [k for k, w in OFFICIAL_TOPICS.items() if has_any(short, w)]
        old_tops = [t for t in r.get("Tema / Topic", "").split("; ") if t and t != "Ostalo / Other"]
        # "zamenjuje poruku" samo po temi iz NASLOVA (sažetak pominje mnogo toga)
        tl = latin_keep_case(title).lower() + " " + fix_homoglyphs(title).lower()
        r["_main_topics"] = [k for k, w in OFFICIAL_TOPICS.items() if has_any(tl, w)]
        r["Status"] = status_of(f"{title} {r.get('Sažetak (SR)', '')}")
        r["Tema / Topic"] = "; ".join(main_tops) or "Ostalo / Other"
        if not r.get("Važi do / Valid until"):
            r["Važi do / Valid until"] = valid_until(text)
        if not r.get("Sažetak (SR)") and r.get("_text"):
            r["Sažetak (SR)"] = excerpt(r["_text"], title) + " [izvod iz teksta]"
        issues = []
        if is_homepage(r.get("Link", "")):
            issues.append("početna strana sajta, nije objava / website homepage, not a post")
        if not r.get("Objavljeno / Published"):
            issues.append("nema vremena objave / no publication time")
        r["Kompletnost zapisa / Record completeness"] = (
            "Nekompletan / Incomplete: " + "; ".join(issues)) if issues else "Kompletan / Complete"
    group_reposts(rows)
    adopt_official_heads(rows)
    # Zamenjuje poruku: ista institucija + ista tema (voda, vazduh, povređeni), prethodna objava po vremenu
    def when(r):
        return f"{r.get('Datum / Date', '')} {r.get('Objavljeno / Published') or r.get('Pronašao bot / Found by bot', '')[11:16]}"
    last: dict[tuple[str, str], str] = {}
    for r in rows:
        r["Zamenjuje poruku / Supersedes"] = ""
    for r in sorted(rows, key=when):
        if "početna strana" in r["Kompletnost zapisa / Record completeness"] or r.get("Ista poruka kao / Same message as"):
            continue
        if r["Ko je izdao / Issued by"].startswith("Nepoznato"):
            continue
        prev = []
        for t in r.get("_main_topics", []):
            if t in SUPERSEDE_TOPICS:
                key = (r["Ko je izdao / Issued by"], t)
                if key in last:
                    prev.append(last[key])
                last[key] = r["ID"]
        r["Zamenjuje poruku / Supersedes"] = "; ".join(dict.fromkeys(prev))      # bot ga računa uvek iznova
    return rows


_STOP = {"batut", "institut", "objavio", "objavila", "izdao", "izdala", "preporuke", "preporuka", "oglasio",
         "oglasila", "hitno", "važne", "vazne", "nakon", "posle", "zbog", "eksplozije", "eksplozija", "bariču", "baricu",
         "barič", "obrenovac", "obrenovcu", "građane", "građanima", "stanovnike", "stanovnicima", "sledeće", "detaljne",
         "čaušić", "causic", "čaušića", "dačić", "dacic", "macut", "šapić", "sapic", "vučić", "vucic", "baricu", "baric",
         "eksplozija", "eksplozije", "eksploziji", "tragedije", "tragediji", "posle", "nakon", "saopštio", "saopštila",
         "saopštilo", "saopstio", "izjavio", "izjavila", "rekao", "rekla", "oglasio", "oglasila", "danas", "jutros",
         "građani", "građana", "srbije", "fabrici", "fabrike", "prva", "iskra", "namenske", "industrije"}


def _words(t: str) -> set[str]:
    return {w for w in re.findall(r"\w{4,}", fix_homoglyphs(t).lower()) if w not in _STOP}


def adopt_official_heads(rows: list[dict]) -> None:
    """Zvanična objava (npr. Batut) + mediji koji na nju linkuju: zvanična postaje glavna u grupi.
    Ako bot nije mogao da otvori zvanični sajt, naslov i sažetak uzima iz medija (uz oznaku)."""
    O = "Originalni URL institucije / Institution's original URL"
    by_id = {r["ID"]: r for r in rows}
    for off in [r for r in rows if r.get("Gde je objavljeno / Published by", "").startswith("Zvanični")]:
        link = norm_url(off.get("Link", ""))
        media = [r for r in rows if r is not off and norm_url(r.get(O, "")) == link]
        if not media:
            continue
        src = media[0]
        if off.get("Naslov (original) / Headline (original)", "") in ("", off.get("Ko je izdao / Issued by", "")):
            off["Naslov (original) / Headline (original)"] = \
                src["Naslov (original) / Headline (original)"] + " [naslov iz medija / headline from media]"
            if not off.get("Sažetak (SR)"):
                off["Sažetak (SR)"] = re.sub(r"\s*\[(anons|izvod iz teksta)\]$", "", src.get("Sažetak (SR)", "")) \
                    + " [iz medija / from media]"
            for k in ("Tema / Topic", "Tip / Type", "Kome je namenjeno / Audience", "Područje / Area"):
                if off.get(k) in ("", "Ostalo / Other", "Informacija / Information", OFFICIAL_DEFAULT_AUDIENCE):
                    off[k] = src.get(k, off.get(k, ""))
            if "stranica se nije otvorila" not in off.get("Kompletnost zapisa / Record completeness", ""):
                off["Kompletnost zapisa / Record completeness"] = (
                    "Nekompletan / Incomplete: zvanična stranica se nije otvorila botu, naslov i sažetak iz medija / "
                    "official page not reachable, headline and summary from media")
        # glavna grupe medija → zvanična objava
        head_id = src.get("Ista poruka kao / Same message as") or src["ID"]
        head = by_id.get(head_id)
        if not head or head is off:
            continue
        members = [r for r in rows if r.get("Ista poruka kao / Same message as") == head_id] + [head]
        outlets = []
        for r in members:
            r["Ista poruka kao / Same message as"] = off["ID"]
            outlets.append(r.get("Gde je objavljeno / Published by", "").split(": ", 1)[-1])
        head["Broj prenosa u medijima / Media pickups"] = ""
        head["Mediji koji su preneli / Outlets that reported it"] = ""
        off["Broj prenosa u medijima / Media pickups"] = str(len(members))
        off["Mediji koji su preneli / Outlets that reported it"] = "; ".join(dict.fromkeys(outlets))
        tops = [t for r in [off] + members for t in r.get("Tema / Topic", "").split("; ") if t and t != "Ostalo / Other"]
        if tops:
            off["Tema / Topic"] = "; ".join(dict.fromkeys(tops))


def group_reposts(rows: list[dict]) -> None:
    """Ista poruka iste institucije, preneta u više medija → jedna glavna, ostale "Ista poruka kao Zxx".
    Pravilo: ista institucija, isti dan, u roku od 6 sati, ista tema ili iste reči u naslovu; samo mediji se pripajaju."""
    def t(r):
        return f"{r.get('Datum / Date', '')} {r.get('Objavljeno / Published') or r.get('Pronašao bot / Found by bot', '')[11:16] or '23:59'}"
    for r in rows:
        r["Ista poruka kao / Same message as"] = ""
        r["Broj prenosa u medijima / Media pickups"] = ""
        r["Mediji koji su preneli / Outlets that reported it"] = ""
    groups: dict[tuple, list[dict]] = {}
    for r in sorted(rows, key=lambda r: (not r.get("Gde je objavljeno / Published by", "").startswith("Zvanični"), t(r))):
        if "početna strana" in r.get("Kompletnost zapisa / Record completeness", ""):
            continue
        issuer = r.get("Ko je izdao / Issued by", "")
        if not issuer or issuer.startswith("Nepoznato"):
            continue
        key = (issuer, r.get("Datum / Date", ""))
        placed = False
        is_media = not r.get("Gde je objavljeno / Published by", "").startswith("Zvanični")
        name_words = _words(issuer) | {"krizni", "kriznog", "štab", "štaba", "stab", "sektor", "ministarstvo", "grad"}
        best, best_score = None, 0.0
        for g in (groups.get(key, []) if is_media else []):     # dve zvanične objave se nikad ne spajaju
            head = g[0]
            def mins(x):
                try:
                    return int(t(x)[11:13]) * 60 + int(t(x)[14:16])
                except ValueError:
                    return 0
            if abs(mins(r) - mins(head)) > 150:
                continue                       # novo saopštenje iste institucije posle 2,5 sata = nova poruka
            same_topic = set(r.get("Tema / Topic", "").split("; ")) & set(head.get("Tema / Topic", "").split("; ")) \
                - {"Ostalo / Other", ""}
            def tw(x):
                return _words(latin_keep_case(x.get("Naslov (original) / Headline (original)", "") + " " +
                                              x.get("Sažetak (SR)", "")[:300]))
            common = (tw(r) & set().union(*[tw(x) for x in g])) - name_words
            vague = "Ostalo / Other" in (r.get("Tema / Topic", ""), head.get("Tema / Topic", ""))
            if not ((same_topic and common) or len(common) >= (1 if vague else 2)):
                continue                       # različite izjave iste institucije se ne spajaju
            score = 2 * len(same_topic) + len(common)
            if score > best_score:
                best, best_score = g, score
        if best is not None:
            best.append(r)
            placed = True
        if not placed:
            groups.setdefault(key, []).append([r])
    for glist in groups.values():
        for g in glist:
            if len(g) < 2:
                continue
            head = g[0]
            outlets = []
            topics = [x for x in head.get("Tema / Topic", "").split("; ") if x and x != "Ostalo / Other"]
            for r in g[1:]:
                r["Ista poruka kao / Same message as"] = head["ID"]
                where = r.get("Gde je objavljeno / Published by", "")
                outlets.append(where.split(": ", 1)[-1])
                topics += [x for x in r.get("Tema / Topic", "").split("; ") if x and x != "Ostalo / Other" and x not in topics]
            head["Broj prenosa u medijima / Media pickups"] = str(len(g) - 1)
            head["Mediji koji su preneli / Outlets that reported it"] = "; ".join(dict.fromkeys(outlets))
            if topics:
                head["Tema / Topic"] = "; ".join(topics)       # tema glavne = sve teme iz prenosa


def merge_official(old_table: list[list[str]], new_rows: list[dict]) -> list[list[str]]:
    """Stari list (bilo kog formata zaglavlja) + nove objave → ceo list u novom formatu."""
    rows: list[dict] = []
    if old_table:
        head = [OFFICIAL_OLD_NAMES.get(h, h) for h in old_table[0]]
        for vals in old_table[1:]:
            if not any(vals):
                continue
            d = {h: v for h, v in zip(head, vals)}
            rows.append(d)
    links = {r.get("Link") for r in rows}
    for d in new_rows:
        if d["Link"] in links:
            continue
        links.add(d["Link"])
        rows.append(d)
    for r in rows:                                # loš sažetak → prazno, pa ga bot ponovo uzme
        sz = r.get("Sažetak (SR)", "")
        head = to_plain_latin(r.get("Naslov (original) / Headline (original)", ""))[:25]
        mixed = any(_LAT.search(w) and _CYR_ANY.search(w) for w in re.findall(r"\w+", sz))
        dateline = re.search(r".{20,}\b[A-ZČĆŠŽĐ]{4,}\s+[-–—]\s+", sz[:400]) is not None   # sažetak počeo pre "GRAD - "
        if (mixed or dateline or is_generic_lead(sz) or "podeli vest" in sz.lower() or "podijeli" in sz.lower()
                or (head and to_plain_latin(fix_homoglyphs(sz)).startswith(head))):
            r["Sažetak (SR)"] = ""
    fill_missing(rows)
    rows = derive_official(rows)
    # mediji bez institucije koja je nešto saopštila = nije zvanična objava (npr. lične priče, studenti)
    rows = [r for r in rows if r.get("Gde je objavljeno / Published by", "").startswith("Zvanični")
            or not r["Ko je izdao / Issued by"].startswith("Nepoznato")]
    # samo institucije Srbije: inostrane (Crna Gora, BiH...) se ne vode na ovom listu
    rows = [r for r in rows if not is_foreign(r)]
    return [OFFICIAL_HEADER] + [[str(r.get(h, "")) for h in OFFICIAL_HEADER] for r in rows]


FOREIGN_TITLE = re.compile(r"\b(Crn[aeoi] Gor[aeiu]|CG\b|BiH\b|Bosn[aeiu] i Hercegovin|Republik[aeiu] Srpsk|"
                           r"Prijestonic|Cetinj|Podgoric|Nikšić|Budv|Herceg Nov|Banjaluk|Banja Luk|Sarajev|Bijeljin|"
                           r"Trebinj|Hrvatsk|Severn[aeoi] Makedonij)", re.I)


def is_foreign(r: dict) -> bool:
    if r.get("Lokalni ogranak / Local branch", "").startswith("Ne, inostranstvo"):
        return True
    title = latin_keep_case(r.get("Naslov (original) / Headline (original)", ""))
    return bool(FOREIGN_TITLE.search(title)) and not r.get("Gde je objavljeno / Published by", "").startswith("Zvanični")


MAX_FILL = 20   # koliko starih objava bez sažetka/vremena da otvori po pokretanju


def fill_missing(rows: list[dict]) -> None:
    """Stare objave bez sažetka ili vremena: otvori stranicu i uzmi anons i vreme objave (ne Google News)."""
    media = lambda r: not r.get("Gde je objavljeno / Published by", "").startswith("Zvanični")
    todo = [r for r in rows if (not r.get("Sažetak (SR)") or not r.get("Objavljeno / Published")
                                or (media(r) and not r.get("Originalni URL institucije / Institution's original URL")))
            and r.get("Link") and not is_google_link(r["Link"]) and not is_homepage(r["Link"])
            and not r.get("_filled")][:MAX_FILL]

    def one(r):
        it = new_item(outlet="", source_type="", title=r.get("Naslov (original) / Headline (original)", ""),
                      link=r["Link"], via="")
        try:
            it = enrich(it)
            if it.get("html"):
                it["text"] = article_text(it["html"], it["link"])[:30000]
        except Exception:
            return
        if not r.get("Sažetak (SR)"):
            r["Sažetak (SR)"] = lead_of(it)
        if not r.get("Objavljeno / Published") and it["published"] and not it.get("date_only"):
            r["Objavljeno / Published"] = fmt(it["published"], "%H:%M")
        if not r.get("_text"):
            r["_text"] = (it.get("text") or "")[:3000]
        if media(r) and not r.get("Originalni URL institucije / Institution's original URL"):
            it["source_type"] = MEDIA
            r["Originalni URL institucije / Institution's original URL"] = official_link_in(it) or "— nema linka / no link"
    with cf.ThreadPoolExecutor(max_workers=6) as ex:
        list(ex.map(one, todo))


def institutions_matrix() -> list[list[str]]:
    monitored = {domain_of(u) for _n, u, t, _m in PAGES if t == OFFICIAL}
    rows = [INSTITUTIONS_HEADER]
    for name, role, site, words in INSTITUTIONS:
        rows.append([name, role, site, "Da / Yes" if site and domain_of(site) in monitored else "Ne / No",
                     ", ".join(words)])
    return rows


def call_row(it: dict, found: datetime) -> list[str]:
    return [fmt(it["published"], "%Y-%m-%d") or fmt(found, "%Y-%m-%d"), fmt(it["published"], "%H:%M"),
            it["who"] or it["outlet"], it["title"], it["request_ru"], it["request_en"], it["ncd"],
            it["link"], fmt(found, "%Y-%m-%d %H:%M")]

def clean_outlet(name: str) -> str:
    name = re.sub(r"\s*\((блог|blog|via)[^)]*\)\s*$", "", name or "")
    return name.strip()


def build_by_outlet(rows: list[list[str]]) -> list[list[str]]:
    """Лист «По изданиям»: колонка на каждое издание, материалы по времени."""
    i_date, i_time = 0, 1
    i_out = NEWS_HEADER.index("Medij / Outlet")
    i_title = NEWS_HEADER.index("Naslov (original) / Headline (original)")
    i_dom = NEWS_HEADER.index("Domen / Domain")
    groups: dict[str, list[list[str]]] = {}
    for r in rows:
        r = list(r) + [""] * (len(NEWS_HEADER) - len(r))
        if not r[i_title]:
            continue
        groups.setdefault(r[i_dom] or clean_outlet(r[i_out]), []).append(r)
    if not groups:
        return [["Još nema članaka / No items yet"]]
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
        [f"Članaka / Items: {len(c[3])}" for c in cols],
        [f"Prvi / First: {c[0]}" for c in cols],
        [c[2] for c in cols],
    ]
    for i in range(height):
        matrix.append([c[3][i] if i < len(c[3]) else "" for c in cols])
    return matrix


def build_by_hour(rows: list[list[str]]) -> list[list[str]]:
    """Сколько статей каждое издание опубликовало за каждый час (для столбчатого графика)."""
    i_out = NEWS_HEADER.index("Medij / Outlet")
    i_dom = NEWS_HEADER.index("Domen / Domain")
    pairs = []
    for r in rows:
        r = list(r) + [""] * (len(NEWS_HEADER) - len(r))
        pairs.append((r[0], r[1], r[i_dom] or clean_outlet(r[i_out]), clean_outlet(r[i_out])))
    return hour_matrix(pairs)


def build_official_by_hour(rows: list[list[str]]) -> list[list[str]]:
    """Сколько сообщений каждое учреждение опубликовало за каждый час."""
    i_inst = OFFICIAL_HEADER.index("Ko je izdao / Issued by")
    i_same = OFFICIAL_HEADER.index("Ista poruka kao / Same message as")
    pairs = []
    for r in rows:
        r = list(r) + [""] * (len(OFFICIAL_HEADER) - len(r))
        if r[i_same]:
            continue
        for inst in [x.strip() for x in r[i_inst].split(";") if x.strip()] or ["?"]:
            pairs.append((r[0], r[1], inst, inst))
    return hour_matrix(pairs)


def hour_matrix(pairs) -> list[list[str]]:
    """pairs: (дата, время, ключ, подпись) → часы × топ-10 + Ostali + Ukupno."""
    names: dict[str, Counter] = {}
    counts: dict[str, Counter] = {}
    for date, time_, key, name in pairs:
        if not date or not time_:
            continue
        names.setdefault(key, Counter())[name] += 1
        hour = f"{date[8:10]}.{date[5:7]} {time_[:2]}h"
        counts.setdefault(hour, Counter())[key] += 1
    if not counts:
        return [["Sat / Hour"] + [""] * BY_HOUR_TOP + ["Ostali / Other", "Ukupno / Total"]]
    totals = Counter()
    for c in counts.values():
        totals.update(c)
    top = [k for k, _ in totals.most_common(BY_HOUR_TOP)]
    label = {k: names[k].most_common(1)[0][0] or k for k in top}
    pad = BY_HOUR_TOP - len(top)                      # всегда одинаковое число колонок — для графика
    header = (["Sat / Hour"] + [label[k] for k in top] + [""] * pad
              + ["Ostali / Other", "Ukupno / Total"])
    matrix = [header]
    for hour in sorted(counts, key=lambda h: (h[3:5], h[0:2], h[6:8])):
        c = counts[hour]
        row = ([hour] + [c.get(k, 0) for k in top] + [0] * pad
               + [sum(v for k, v in c.items() if k not in top), sum(c.values())])
        matrix.append(row)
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
        load_texts(list(firsts.values()))
        archive_items(list(firsts.values()), found_at)
        for d, t, outlet, title, ru, en, topic, ncd, link in raw:
            ncd = MIGRATE_LABELS.get(ncd, ncd)
            is_call = "Da / Yes" if topic.startswith("Poziv") else "Ne / No"
            src = firsts[link]
            news.append([d, t, outlet, MEDIA, title, ru, en, topic, ncd, is_call, link,
                         "ručno / manual", "Ručno prikupljeno / Manual (Claude)",
                         src["copy_path"], src["wayback"], domain_of(link)])
        for d, t, who, ru, en, ncd, link in json.loads(
                (SEED_DIR / "calls_seed.json").read_text(encoding="utf-8")):
            calls.append([d, t, who, "", ru, en, ncd, link, "ručno / manual"])
    except FileNotFoundError:
        pass
    return news, calls

# --- Перевод уже записанных строк с русского на сербский (один раз) ---------
MIGRATE_LABELS = {
 "Дата / Date": "Datum / Date",
 "Опубликовано / Published": "Objavljeno / Published",
 "Издание / Outlet": "Medij / Outlet",
 "Тип источника / Source type": "Tip izvora / Source type",
 "Заголовок (оригинал) / Headline (original)": "Naslov (original) / Headline (original)",
 "Кратко (RU)": "Sažetak (SR)",
 "Тема / Topic": "Tema / Topic",
 "Связано с NCD? / NCD-related?": "Vezano za NCD? / NCD-related?",
 "Призыв? / Call for support?": "Poziv za pomoć? / Call for support?",
 "Ссылка / Link": "Link",
 "Найдено ботом / Found by bot": "Pronašao bot / Found by bot",
 "Как найдено / Found via": "Kako pronađeno / Found via",
 "Копия текста / Text copy": "Kopija teksta / Text copy",
 "Снимок в архиве / Wayback snapshot": "Snimak u arhivi / Wayback snapshot",
 "Домен / Domain": "Domen / Domain",
 "Кто призывает / Who": "Ko poziva / Who",
 "Что просят (RU)": "Šta se traži (SR)",
 "Учреждение / Institution": "Institucija / Institution",
 "Где опубликовано / Published by": "Gde je objavljeno / Published by",
 "Тип / Type": "Tip / Type",
 "Кому / Audience": "Kome je namenjeno / Audience",
 "Статус / Status": "Status",
 "Проверено человеком / Checked by human": "Proverio čovek / Checked by human",
 "Роль / Role": "Uloga / Role",
 "Сайт / Website": "Sajt / Website",
 "Бот следит за сайтом / Website monitored": "Bot prati sajt / Website monitored",
 "Узнаётся в СМИ по словам / Matched in media by": "Prepoznaje se u medijima po rečima / Matched in media by",
 "СМИ / Media": "Mediji / Media",
 "Официальный / Official": "Zvanični / Official",
 "Агрегатор / Aggregator": "Agregator / Aggregator",
 "Тренды / Trends": "Trendovi / Trends",
 "Да / Yes": "Da / Yes",
 "Нет / No": "Ne / No",
 "Косвенно / Indirectly": "Indirektno / Indirectly",
 "Взрыв и пострадавшие / Blast & casualties": "Eksplozija i povređeni / Blast & casualties",
 "Эвакуация / Evacuation": "Evakuacija / Evacuation",
 "Здравоохранение / Health services": "Zdravstvo / Health services",
 "Вода, воздух, свет, газ / Utilities & environment": "Voda, vazduh, struja, gas / Utilities & environment",
 "Призыв о помощи / Call for support": "Poziv za pomoć / Call for support",
 "Официальные заявления / Official statements": "Zvanične izjave / Official statements",
 "Причина и расследование / Cause & investigation": "Uzrok i istraga / Cause & investigation",
 "Другое / Other": "Ostalo / Other",
 "Опровержение / Denial": "Demanti / Denial",
 "Предупреждение / Warning": "Upozorenje / Warning",
 "Рекомендация / Recommendation": "Preporuka / Recommendation",
 "Информация / Information": "Informacija / Information",
 "Вода / Water": "Voda / Water",
 "Воздух / Air": "Vazduh / Air",
 "Эвакуация и приём / Evacuation & shelter": "Evakuacija i prihvat / Evacuation & shelter",
 "Больницы и помощь / Health services": "Bolnice i zdravstvena pomoć / Health services",
 "Лекарства и хронические / Medicines & chronic care": "Lekovi i hronični pacijenti / Medicines & chronic care",
 "Кровь / Blood": "Krv / Blood",
 "Помощь и пожертвования / Aid & donations": "Pomoć i donacije / Aid & donations",
 "Транспорт и дороги / Transport": "Saobraćaj / Transport",
 "Электричество и газ / Power & gas": "Struja i gas / Power & gas",
 "Психологическая помощь / Mental health": "Psihološka pomoć / Mental health",
 "Барич / Barič": "Barič",
 "Обреновац / Obrenovac": "Obrenovac",
 "Хронические пациенты / Chronic patients": "Hronični pacijenti / Chronic patients",
 "Дети и школы / Children & schools": "Deca i škole / Children & schools",
 "Доноры и волонтёры / Donors & volunteers": "Davaoci i volonteri / Donors & volunteers",
 "Все жители / General public": "Svi građani / General public",
 "Отменено / Withdrawn": "Povučeno / Withdrawn",
 "Обновлено / Updated": "Ažurirano / Updated",
 "Действует / Active": "Važi / Active",
 "вручную / manual": "ručno / manual",
 "Ручной сбор / Manual (Claude)": "Ručno prikupljeno / Manual (Claude)",
 "Официальный сайт / Official website": "Zvanični sajt / Official website",
 "Новости (бот)": "Vesti (bot)",
 "Призывы (бот)": "Pozivi za pomoć (bot)",
 "По изданиям (бот)": "Po medijima (bot)",
 "Официальные рекомендации (бот)": "Zvanične preporuke (bot)",
 "Учреждения (бот)": "Institucije (bot)"
}
MIGRATE_PARTS = {
 "Страница / Page: ": "Stranica / Page: ",
 "Карта сайта / Sitemap: ": "Mapa sajta / Sitemap: ",
 "(блог / live blog)": "(blog / live blog)",
 "Материалов / Items: ": "Članaka / Items: ",
 "Первый / First: ": "Prvi / First: ",
 "Пока нет материалов / No items yet": "Još nema članaka / No items yet",
 "Заголовок / Title: ": "Naslov / Title: ",
 "Сохранено / Saved: ": "Sačuvano / Saved: ",
 "Ссылка / URL: ": "Link / URL: ",
 "нет данных / n/a": "nema podataka / n/a"
}
OLD_TAB_NAMES = {
 "Vesti (bot)": [
  "Новости (бот)",
  "News",
  "News (bot)"
 ],
 "Pozivi za pomoć (bot)": [
  "Призывы (бот)",
  "Calls",
  "Calls (bot)"
 ],
 "Po medijima (bot)": [
  "По изданиям (бот)"
 ],
 "Zvanične preporuke (bot)": [
  "Официальные рекомендации (бот)"
 ],
 "Institucije (bot)": [
  "Учреждения (бот)"
 ]
}


def _ru_to_sr_seed() -> dict:
    try:
        return json.loads((SEED_DIR / "ru_to_sr.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}


def migrate_rows(rows: list[list[str]]) -> list[list[str]]:
    exact = {**MIGRATE_LABELS, **_ru_to_sr_seed()}
    out = []
    for row in rows:
        new = []
        for cell in row:
            c = exact.get(cell, cell)
            if c == cell and "; " in cell:   # несколько значений через «; »
                c = "; ".join(exact.get(x, x) for x in cell.split("; "))
            for old, nw in MIGRATE_PARTS.items():
                if old in c:
                    c = c.replace(old, nw)
            new.append(c)
        out.append(new)
    return out

# ===========================================================================
# Хранилища
# ===========================================================================

class SheetStore:
    def __init__(self, creds_json: str, sheet_id: str):
        import gspread
        self.gspread = gspread
        self.sh = gspread.service_account_from_dict(json.loads(creds_json)).open_by_key(sheet_id)
        self._rename_old_tabs()
        self.news = self._tab(NEWS_TAB, NEWS_HEADER)
        self.calls = self._tab(CALLS_TAB, CALLS_HEADER)
        self.official = self._tab(OFFICIAL_TAB, OFFICIAL_HEADER)
        self.state = self._tab(STATE_TAB, ["url", "source"])
        self._ensure_header(self.news, NEWS_HEADER)

    def _ensure_header(self, ws, header):
        """Дописывает новые колонки в заголовок, не трогая данные."""
        row1 = ws.row_values(1)
        if len(row1) >= len(header):
            return
        if ws.col_count < len(header):
            ws.add_cols(len(header) - ws.col_count)
        missing = header[len(row1):]
        ws.update(values=[missing], range_name=f"{col_letter(len(row1))}1", value_input_option="RAW")
        print(f"Лист «{ws.title}»: добавлены колонки {missing}")

    def update_ncd(self, updates, i_ncd, i_kw):
        if not updates:
            return
        data = []
        for n, value, words in updates:
            row = n + 2
            data.append({"range": f"{col_letter(i_ncd)}{row}", "values": [[value]]})
            data.append({"range": f"{col_letter(i_kw)}{row}", "values": [[words]]})
        for k in range(0, len(data), 400):
            self.news.batch_update(data[k:k + 400], value_input_option="RAW")

    def _rename_old_tabs(self):
        names = [ws.title for ws in self.sh.worksheets()]
        for new, olds in OLD_TAB_NAMES.items():
            if new in names:
                continue
            found = [self.sh.worksheet(o) for o in olds if o in names]
            if found:
                ws = max(found, key=lambda w: len(w.col_values(1)))   # берём лист, где больше строк
                old_title = ws.title
                ws.update_title(new)
                print(f"Лист «{old_title}» переименован в «{new}»")

    def migrate(self):
        for ws in (self.news, self.calls, self.official):
            vals = ws.get_all_values()
            new = migrate_rows(vals)
            if new != vals:
                ws.update(values=new, range_name="A1", value_input_option="RAW")
                print(f"Лист «{ws.title}»: строки переведены на сербский")

    def all_official(self):
        return self.official.get_all_values()[1:]

    def official_table(self):
        return self.official.get_all_values()

    def write_official(self, matrix):
        ws = self.official
        if ws.row_count < len(matrix) + 10 or ws.col_count < len(OFFICIAL_HEADER):
            ws.resize(rows=max(ws.row_count, len(matrix) + 200), cols=max(ws.col_count, len(OFFICIAL_HEADER)))
        ws.batch_clear([f"A1:{col_letter(max(ws.col_count, len(OFFICIAL_HEADER)) - 1)}{ws.row_count}"])
        ws.update(values=matrix, range_name="A1", value_input_option="RAW")
        ws.freeze(rows=1)

    def write_table(self, tab, matrix, freeze=1):
        rows, cols = len(matrix), max(len(r) for r in matrix)
        try:
            ws = self.sh.worksheet(tab)
        except self.gspread.WorksheetNotFound:
            ws = self.sh.add_worksheet(title=tab, rows=max(rows + 50, 200), cols=max(cols, 15))
        if ws.row_count < rows or ws.col_count < cols:
            ws.resize(rows=max(rows, ws.row_count), cols=max(cols, ws.col_count))
        ws.clear()
        ws.update(values=matrix, range_name="A1", value_input_option="RAW")
        ws.freeze(rows=freeze)

    def write_by_hour(self, matrix, tab=BY_HOUR_TAB,
                      title="Broj članaka o eksploziji u Bariču po satu objavljivanja, po portalu",
                      subtitle="Articles about the Barič explosion per hour of publication, by outlet"):
        rows, cols = len(matrix), max(len(r) for r in matrix)
        try:
            ws = self.sh.worksheet(tab)
        except self.gspread.WorksheetNotFound:
            ws = self.sh.add_worksheet(title=tab, rows=max(rows, 200), cols=max(cols, 15))
        if ws.row_count < rows or ws.col_count < cols:
            ws.resize(rows=max(rows, ws.row_count), cols=max(cols, ws.col_count))
        ws.batch_clear(["A1:Z1000"])
        # USER_ENTERED — чтобы числа были числами (для графика)
        ws.update(values=matrix, range_name="A1", value_input_option="USER_ENTERED")
        ws.freeze(rows=1)
        self._ensure_hour_chart(ws, title, subtitle)

    def _ensure_hour_chart(self, ws, title, subtitle):
        """Один раз создаёт столбчатый график с накоплением (часы × издания)."""
        meta = self.sh.fetch_sheet_metadata({"fields": "sheets(properties.sheetId,charts.chartId)"})
        for sh in meta.get("sheets", []):
            if sh["properties"]["sheetId"] == ws.id and sh.get("charts"):
                return
        sid = ws.id

        def rng(c0, c1):
            return {"sourceRange": {"sources": [{"sheetId": sid, "startRowIndex": 0, "endRowIndex": 1000,
                                                 "startColumnIndex": c0, "endColumnIndex": c1}]}}
        series = [{"series": rng(c, c + 1), "targetAxis": "LEFT_AXIS"} for c in range(1, BY_HOUR_TOP + 2)]
        chart = {"addChart": {"chart": {
            "spec": {
                "title": title,
                "subtitle": subtitle,
                "basicChart": {
                    "chartType": "COLUMN", "stackedType": "STACKED", "legendPosition": "TOP_LEGEND",
                    "headerCount": 1,
                    "axis": [{"position": "BOTTOM_AXIS", "title": "Sat objave / Hour of publication"},
                             {"position": "LEFT_AXIS", "title": "Broj / Count"}],
                    "domains": [{"domain": rng(0, 1)}],
                    "series": series,
                },
            },
            "position": {"overlayPosition": {"anchorCell": {"sheetId": sid, "rowIndex": 0,
                                                            "columnIndex": BY_HOUR_TOP + 4},
                                             "widthPixels": 1000, "heightPixels": 500}},
        }}}
        self.sh.batch_update({"requests": [chart]})
        print(f"График на листе «{ws.title}» создан")

    def read_ncd(self):
        try:
            return self.sh.worksheet(NCD_TAB).get_all_values()
        except self.gspread.WorksheetNotFound:
            return []

    def write_ncd(self, matrix):
        created = False
        try:
            ws = self.sh.worksheet(NCD_TAB)
        except self.gspread.WorksheetNotFound:
            ws = self.sh.add_worksheet(title=NCD_TAB, rows=max(len(matrix) + 50, 300), cols=len(NCD_HEADER))
            created = True
        if ws.row_count < len(matrix):
            ws.add_rows(len(matrix) - ws.row_count + 50)
        if ws.col_count < len(NCD_HEADER):
            ws.add_cols(len(NCD_HEADER) - ws.col_count)
        if created:
            ws.freeze(rows=1)
        # Обновляем данные и правила одной транзакцией, без предварительной очистки.
        # updateCells очищает остаток диапазона, если строк стало меньше.
        reqs = [{"updateCells": {
            "range": {"sheetId": ws.id, "startRowIndex": 0, "endRowIndex": ws.row_count,
                      "startColumnIndex": 0, "endColumnIndex": len(NCD_HEADER)},
            "rows": [{"values": [{"userEnteredValue": {"stringValue": str(v)}} if v is not None and v != "" else {}
                                 for v in row]} for row in matrix],
            "fields": "userEnteredValue"}}]
        # Списки нужны и на уже существующем листе.
        for name, opts in NCD_CHOICES.items():
            c = NCD_HEADER.index(name)
            reqs.append({"setDataValidation": {
                "range": {"sheetId": ws.id, "startRowIndex": 1, "endRowIndex": ws.row_count,
                          "startColumnIndex": c, "endColumnIndex": c + 1},
                "rule": {"condition": {"type": "ONE_OF_LIST",
                                       "values": [{"userEnteredValue": o} for o in opts]},
                         "showCustomUi": True, "strict": False}}})
        c0 = len(NCD_AUTO)
        reqs.append({"repeatCell": {
            "range": {"sheetId": ws.id, "startRowIndex": 0, "endRowIndex": 1,
                      "startColumnIndex": c0, "endColumnIndex": len(NCD_HEADER)},
            "cell": {"userEnteredFormat": {"backgroundColor": {"red": 1, "green": 0.95, "blue": 0.7},
                                           "textFormat": {"bold": True}}},
            "fields": "userEnteredFormat(backgroundColor,textFormat)"}})
        self.sh.batch_update({"requests": reqs})
        if created:
            print("Лист «NCD vesti» создан")

    def write_institutions(self, matrix):
        try:
            ws = self.sh.worksheet(INSTITUTIONS_TAB)
        except self.gspread.WorksheetNotFound:
            ws = self.sh.add_worksheet(title=INSTITUTIONS_TAB, rows=100, cols=len(INSTITUTIONS_HEADER))
        ws.clear()
        ws.update(values=matrix, range_name="A1", value_input_option="RAW")
        ws.freeze(rows=1)

    def save_official(self, rows):
        if rows:
            self.official.append_rows(rows, value_input_option="RAW")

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
        links = self.news.col_values(NEWS_HEADER.index("Link") + 1)[1:]
        titles = self.news.col_values(NEWS_HEADER.index("Naslov (original) / Headline (original)") + 1)[1:]
        keys = self.news.col_values(NEWS_HEADER.index("Domen / Domain") + 1)[1:]
        by_outlet: dict[str, list[str]] = {}
        for k, t in zip(keys, titles):
            by_outlet.setdefault(k, []).append(norm_title(t))
        news_links = {norm_url(l) for l in links if l}
        return {"seen_urls": {u for u in urls if not u.startswith("__")} | news_links,
                "news_links": news_links,
                "baselined": {u.split(":", 1)[1] for u in urls if u.startswith("__baseline__:")},
                "rechecked": {u.split(":", 1)[1] for u in urls if u.startswith("__recheck__:")},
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
        self.official = self._file(folder / "official.csv", OFFICIAL_HEADER)
        self.state = self._file(folder / "seen.csv", ["url", "source"])

    def migrate(self):
        for path in (self.news, self.calls, self.official):
            with path.open(newline="", encoding="utf-8-sig") as f:
                vals = list(csv.reader(f))
            new = migrate_rows(vals)
            if new != vals:
                with path.open("w", newline="", encoding="utf-8-sig") as f:
                    csv.writer(f).writerows(new)

    def read_ncd(self):
        path = self.news.parent / "ncd.csv"
        if not path.exists():
            return []
        with path.open(newline="", encoding="utf-8-sig") as f:
            return list(csv.reader(f))

    def write_ncd(self, matrix):
        with (self.news.parent / "ncd.csv").open("w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerows(matrix)

    def update_ncd(self, updates, i_ncd, i_kw):
        with self.news.open(newline="", encoding="utf-8-sig") as f:
            rows = list(csv.reader(f))
        rows[0] = list(NEWS_HEADER)
        for n, value, words in updates:
            r = rows[n + 1] + [""] * (len(NEWS_HEADER) - len(rows[n + 1]))
            r[i_ncd], r[i_kw] = value, words
            rows[n + 1] = r
        with self.news.open("w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerows(rows)

    def write_by_hour(self, matrix, tab=BY_HOUR_TAB, title="", subtitle=""):
        name = "by_hour.csv" if tab == BY_HOUR_TAB else "official_by_hour.csv"
        with (self.news.parent / name).open("w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerows(matrix)

    def all_official(self):
        return self._rows(self.official)

    def official_table(self):
        with self.official.open(newline="", encoding="utf-8-sig") as f:
            return list(csv.reader(f))

    def write_official(self, matrix):
        with self.official.open("w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerows(matrix)

    def write_table(self, tab, matrix, freeze=1):
        name = slugify(tab) + ".csv"
        with (self.news.parent / name).open("w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerows(matrix)

    def write_institutions(self, matrix):
        with (self.news.parent / "institutions.csv").open("w", newline="", encoding="utf-8-sig") as f:
            csv.writer(f).writerows(matrix)

    def save_official(self, rows):
        if rows:
            with self.official.open("a", newline="", encoding="utf-8-sig") as f:
                csv.writer(f).writerows(rows)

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
        li = NEWS_HEADER.index("Link")
        ti = NEWS_HEADER.index("Naslov (original) / Headline (original)")
        di = NEWS_HEADER.index("Domen / Domain")
        by_outlet: dict[str, list[str]] = {}
        for r in news:
            if len(r) > di:
                by_outlet.setdefault(r[di], []).append(norm_title(r[ti]))
        news_links = {norm_url(r[li]) for r in news if len(r) > li and r[li]}
        return {"seen_urls": {u for u in urls if not u.startswith("__")} | news_links,
                "news_links": news_links,
                "baselined": {u.split(":", 1)[1] for u in urls if u.startswith("__baseline__:")},
                "rechecked": {u.split(":", 1)[1] for u in urls if u.startswith("__recheck__:")},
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


MAX_NCD_RECHECK = 40   # сколько старых статей перепроверять на NCD за запуск


def recheck_old_ncd(store) -> None:
    """Старые строки без колонки «NCD ključne reči»: читаем копию из архива или открываем ссылку."""
    rows = store.all_news()
    i_kw = NEWS_HEADER.index("NCD ključne reči / NCD keywords")
    i_ncd = NEWS_HEADER.index("Vezano za NCD? / NCD-related?")
    i_link, i_copy = NEWS_HEADER.index("Link"), NEWS_HEADER.index("Kopija teksta / Text copy")
    i_title, i_sum = NEWS_HEADER.index("Naslov (original) / Headline (original)"), NEWS_HEADER.index("Sažetak (SR)")
    todo = []
    for n, r in enumerate(rows):
        r = list(r) + [""] * (len(NEWS_HEADER) - len(r))
        if not r[i_kw].strip() and (r[i_title] or r[i_link]):
            todo.append((n, r))
        elif r[i_link] and is_homepage(r[i_link]) and "početna strana" not in r[i_kw]:
            todo.append((n, r))           # stara greška: reči iz menija početne strane
        elif ("[tekst / text]" in r[i_kw] and "[naslov" not in r[i_kw] and "meni" not in r[i_kw]
              and ARCHIVE_DIR and r[i_copy] and (Path(ARCHIVE_DIR) / r[i_copy]).exists()
              and looks_like_menu((Path(ARCHIVE_DIR) / r[i_copy]).read_text(encoding="utf-8", errors="ignore"))):
            r[i_ncd] = ""                 # "Da" je došao iz menija → ponovo, sme da se spusti
            todo.append((n, r))
    if not todo:
        return
    opened = 0
    updates = []
    for n, r in todo:
        text, note = "", "samo naslov / headline only"
        if r[i_link] and is_homepage(r[i_link]):
            # početna strana: samo naslov, i SME da spusti raniji "Da" koji je došao iz menija
            value, words = ncd_decide("", f"{r[i_title]}", "",
                                      "samo naslov: početna strana, nije članak / headline only: homepage")
            updates.append((n, value, words))
            continue
        copy = Path(ARCHIVE_DIR) / r[i_copy] if ARCHIVE_DIR and r[i_copy] else None
        if copy and copy.exists():
            text, note = copy.read_text(encoding="utf-8", errors="ignore"), "provereno: kopija iz arhive / checked: archived text"
            if looks_like_menu(text):
                text, note = "", "samo naslov: meni, nije članak / headline only: menu"
        elif r[i_link] and not is_google_link(r[i_link]) and opened < MAX_NCD_RECHECK:
            opened += 1
            try:
                text = article_text(fetch(r[i_link]), r[i_link])[:30000]
                note = "provereno: ceo tekst / checked: full text"
            except requests.HTTPError:
                note = "samo naslov, stranica ne postoji / headline only, page gone"
            except Exception:
                continue      # сеть/таймаут — попробуем в следующий запуск
        elif r[i_link] and not is_google_link(r[i_link]):
            continue          # ostaje za sledeći put
        value, words = ncd_decide(r[i_ncd], f"{r[i_title]} {r[i_sum]}", text, note)
        updates.append((n, value, words))
    store.update_ncd(updates, i_ncd, i_kw)
    print(f"NCD: перепроверено старых строк {len(updates)}, "
          f"из них «Da» — {sum(1 for u in updates if u[1] == 'Da / Yes')}")


def col_letter(i: int) -> str:
    s = ""
    i += 1
    while i:
        i, rem = divmod(i - 1, 26)
        s = chr(65 + rem) + s
    return s


CURRENT_TAB = "Trenutno važi (bot)"
OFFICIAL_BY_HOUR_TAB = "Zvanične po satima (bot)"
CURRENT_HEADER = [
    "Institucija / Institution", "Uloga / Role", "Tema / Topic", "Status (poslednja objava) / Status (latest)",
    "Tip / Type", "Kome je namenjeno / Audience", "Poslednja objava / Latest message",
    "Sažetak (SR)", "Summary (EN)", "Objavljeno / Published", "Link",
    "Broj objava o temi / Messages on topic", "Prva objava o temi / First on topic",
    "Bot prati sajt? / Website monitored?", "Provereno (bot) / Checked by bot",
]


def build_current(official_rows: list[list[str]], now: datetime) -> list[list[str]]:
    """Что каждое учреждение сообщает СЕЙЧАС: последняя объява по каждой теме."""
    H = {h: OFFICIAL_HEADER.index(h) for h in OFFICIAL_HEADER}
    monitored = {domain_of(u) for _n, u, t, _m in PAGES if t == OFFICIAL}
    roles = {n: (r, site) for n, r, site, _w in INSTITUTIONS}
    by = {}
    for r in official_rows:
        r = list(r) + [""] * (len(OFFICIAL_HEADER) - len(r))
        when = f"{r[H['Datum / Date']]} {r[H['Objavljeno / Published']]}".strip()
        if "početna strana" in r[H["Kompletnost zapisa / Record completeness"]]:
            continue                               # početna strana sajta nije objava
        if r[H["Ista poruka kao / Same message as"]]:
            continue                               # prenos iste poruke u drugom mediju
        insts = [r[H["Ko je izdao / Issued by"]] or "Nepoznato / Unknown"]
        topics = [x.strip() for x in r[H["Tema / Topic"]].split(";") if x.strip()] or ["Ostalo / Other"]
        for inst in insts:
            for topic in topics:
                by.setdefault((inst, topic), []).append((when, r))
    stamp = now.strftime("%Y-%m-%d %H:%M")
    order = [n for n, *_ in INSTITUTIONS] + sorted({i for i, _t in by} - {n for n, *_ in INSTITUTIONS})
    out = [CURRENT_HEADER]
    for inst in order:
        role, site = roles.get(inst, ("", ""))
        watched = "Da / Yes" if site and domain_of(site) in monitored else "Ne, samo mediji / No, media only"
        keys = sorted([k for k in by if k[0] == inst], key=lambda k: max(w for w, _ in by[k]), reverse=True)
        if not keys:
            out.append([inst, role, "—", "", "", "", "Nema objava o Bariču do sada / Nothing published yet",
                        "", "", "", site, 0, "", watched, stamp])
            continue
        rows = []
        for k in keys:
            items = sorted(by[k], key=lambda x: x[0])
            when, r = items[-1]
            rows.append([inst, role, k[1], r[H["Status"]], r[H["Tip / Type"]], r[H["Kome je namenjeno / Audience"]],
                         r[H["Naslov (original) / Headline (original)"]], r[H["Sažetak (SR)"]], r[H["Summary (EN)"]],
                         when.strip(), r[H["Link"]], len(items), items[0][0].strip(), watched, stamp])
        rows.sort(key=lambda x: (x[3].startswith("Povučeno"),))       # сначала действующие
        out += rows
    return out


NCD_TAB = "NCD vesti (bot)"
NCD_AUTO = ["Datum / Date", "Objavljeno / Published", "Medij / Outlet",
            "Naslov (original) / Headline (original)", "Vezano za NCD? / NCD-related?",
            "NCD grupa / NCD group", "NCD ključne reči / NCD keywords", "Sažetak (SR)", "Summary (EN)",
            "Poziv za pomoć? / Call for support?", "Link", "Snimak u arhivi / Wayback snapshot"]
# колонки, которые заполняет человек — бот их не трогает
NCD_OLD = "Prekid NCD nege? / NCD care disrupted?"
NCD_BREAK = "Prijavljen prekid lečenja / Reported treatment interruption"
NCD_RISK = "Upozorenje na rizik / Risk warning"
NCD_ARCHIVE = "Ranija oznaka prekida NCD nege / Previous NCD disruption label"
NCD_MANUAL = ["Proverio čovek / Checked by human", NCD_BREAK, NCD_RISK,
              "Šta je pogođeno / What was affected", "Šta je urađeno / Response",
              "Beleška / Note", NCD_ARCHIVE]
NCD_HEADER = NCD_AUTO + NCD_MANUAL
NCD_CHOICES = {
    "Proverio čovek / Checked by human": ["Da, NCD / Yes, NCD", "Ne, nije NCD / No, not NCD"],
    NCD_BREAK: ["Da / Yes", "Ne / No", "Nije navedeno / Not reported"],
    NCD_RISK: ["Da / Yes", "Ne / No"],
    "Šta je pogođeno / What was affected": [
        "Dijaliza / Dialysis", "Lekovi, insulin / Medicines, insulin", "Kiseonik / Oxygen",
        "Pristup domu zdravlja / Access to primary care", "Voda, struja, gas / Water, power, gas",
        "Evakuacija / Evacuation", "Mentalno zdravlje / Mental health", "Drugo / Other"],
}


def ncd_groups(words: str) -> str:
    out = []
    for part in (words or "").split(" ; "):
        if ":" in part and not part.startswith(("slabiji", "(")):
            out.append(part.split(" / ")[0].strip())
    return "; ".join(dict.fromkeys(out))


def build_ncd(news_rows: list[list[str]], old: list[list[str]]) -> list[list[str]]:
    """Только новости с NCD «Da» или «Indirektno», новые сверху; ручные колонки сохраняются по ссылке."""
    idx = {h: NEWS_HEADER.index(h) for h in NEWS_HEADER}
    keep = {}
    if old:
        # Читаем по заголовкам, чтобы при переходе M:Q -> M:S не сдвинуть оценки.
        header = [str(h or "").strip() for h in old[0]]
        names = [h for h in header if h]
        if ("Link" not in names or len(names) != len(set(names))
                or set(names) - set(NCD_HEADER) - {NCD_OLD}):
            raise ValueError("NCD: неизвестные или повторные заголовки, запись отменена")
        for number, r in enumerate(old[1:], 2):
            if any(v for i, v in enumerate(r) if i >= len(header) or not header[i]):
                raise ValueError(f"NCD: данные без заголовка в строке {number}")
            record = dict(zip(header, r))
            legacy = record.get(NCD_OLD)
            if legacy:
                if record.get(NCD_ARCHIVE) and record[NCD_ARCHIVE] != legacy:
                    raise ValueError(f"NCD: конфликт старых отметок в строке {number}")
                record[NCD_ARCHIVE] = legacy
            manual = [record.get(h) or "" for h in NCD_MANUAL]
            if not any(manual):
                continue
            link = (record.get("Link") or "").strip()
            if not link or (link in keep and keep[link] != manual):
                raise ValueError(f"NCD: нет ссылки или разные оценки одного URL в строке {number}")
            keep[link] = manual
    rows, seen = [], set()
    for r in news_rows:
        r = list(r) + [""] * (len(NEWS_HEADER) - len(r))
        ncd = MIGRATE_LABELS.get(r[idx["Vezano za NCD? / NCD-related?"]], r[idx["Vezano za NCD? / NCD-related?"]])
        link = (r[idx["Link"]] or "").strip()
        if not link or ncd not in ("Da / Yes", "Indirektno / Indirectly") or link in seen:
            continue
        seen.add(link)
        kw = r[idx["NCD ključne reči / NCD keywords"]]
        auto = [r[idx["Datum / Date"]], r[idx["Objavljeno / Published"]], clean_outlet(r[idx["Medij / Outlet"]]),
                r[idx["Naslov (original) / Headline (original)"]], ncd, ncd_groups(kw), kw,
                r[idx["Sažetak (SR)"]], r[idx["Summary (EN)"]], r[idx["Poziv za pomoć? / Call for support?"]],
                link, r[idx["Snimak u arhivi / Wayback snapshot"]]]
        rows.append(auto + keep.pop(link, [""] * len(NCD_MANUAL)))
    rows.sort(key=lambda x: (x[0], x[1]), reverse=True)
    rows.sort(key=lambda x: x[4] != "Da / Yes")          # сначала «Da», внутри — новые сверху
    for link, manual in keep.items():                    # ручные заметки не теряем никогда
        rows.append([""] * 10 + [link, ""] + manual)
    return [NCD_HEADER] + rows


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
    try:
        store.migrate()
    except Exception as exc:
        log(f"[предупреждение] перевод старых строк не удался: {exc}")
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
    candidates = from_manual(state) + sitemap_to_open + candidates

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
        if key in state["seen_urls"] and not (it.get("recheck") and key not in state["news_links"]):
            continue
        state["seen_urls"].add(key)
        if it["via"].startswith("Stranica"):
            remember.append((key, it["outlet"]))   # не открывать повторно
        if it["published"] and it["published"] < START and not (
                it.get("date_only") and it["published"].date() >= START.date()):
            continue
        if it.get("need_date"):
            # zvanični sajt, naslov bez Bariča: upisujemo samo ako CEO TEKST pominje Barič/Prvu iskru/Obrenovac
            if not it["published"] or not it.get("html"):
                continue
            it["text"] = article_text(it["html"], it["link"])[:30000]
            if not (has_any(it["text"].lower(), KEYWORDS) or has_any(it["text"].lower(), PLACE_WORDS)):
                continue
        if is_repeat(state, it):
            continue                               # то же издание, тот же материал
        remember_title(state, it)
        new.append(it)

    load_texts(new)
    new = classify(new)
    apply_ncd(new)
    archive_items(new, found_at)
    news_rows = [news_row(it, found_at) for it in new]
    call_rows = [call_row(it, found_at) for it in new if it["is_call"]]
    store.save(news_rows, call_rows, remember)
    for it in new:                                   # izvod iz teksta kad nema Claude sažetka
        if not it["summary_ru"]:
            it["summary_ru"] = lead_of(it)
    official_rows = [official_row(it, found_at) for it in new if is_official_message(it)]
    try:
        recheck_old_ncd(store)
    except Exception as exc:
        log(f"[предупреждение] проверка старых строк на NCD: {exc}")
    try:
        store.write_official(merge_official(store.official_table(), official_rows))
    except Exception as exc:
        log(f"[предупреждение] лист «Zvanične preporuke» не обновился: {exc}")
    try:
        store.write_institutions(institutions_matrix())
    except Exception as exc:
        log(f"[предупреждение] лист «Учреждения» не обновился: {exc}")
    try:
        off = store.all_official()
        store.write_table(CURRENT_TAB, build_current(off, found_at))
        store.write_by_hour(build_official_by_hour(off), tab=OFFICIAL_BY_HOUR_TAB,
                            title="Broj zvaničnih objava o eksploziji u Bariču po satu, po instituciji",
                            subtitle="Official messages about the Barič explosion per hour, by institution")
    except Exception as exc:
        log(f"[предупреждение] листы официальных сообщений не обновились: {exc}")
    try:
        store.write_ncd(build_ncd(store.all_news(), store.read_ncd()))
    except Exception as exc:
        log(f"[предупреждение] лист «NCD vesti» не обновился: {exc}")
    try:
        all_news = store.all_news()
        store.write_by_hour(build_by_hour(all_news))
    except Exception as exc:
        log(f"[предупреждение] лист «Po satima» не обновился: {exc}")
    try:
        store.write_by_outlet(build_by_outlet(store.all_news()))
    except Exception as exc:
        log(f"[предупреждение] лист «По изданиям» не обновился: {exc}")

    print(f"Новых материалов: {len(news_rows)}, из них призывов: {len(call_rows)}, "
          f"официальных сообщений: {len(official_rows)}")
    for it in new[:15]:
        print(f"  {fmt(it['published'], '%H:%M') or '--:--'} | {it['outlet']} | {it['title'][:90]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
