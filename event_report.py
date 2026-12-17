#!/usr/bin/env python3
"""
Отчёт по вебинарам воронки «Медиаландшафт» (RoRe Group).

Считает по каждому ивенту (поле «Ивенты внутр», id 1190583):
  регистрации всего, сотрудников, участников, не участников,
  конверсии, разбивку по источнику лида (id 1202377),
  недельную динамику до даты вебинара включительно,
  план от факта предыдущего вебинара +30% и выполнение плана.

    export AMO_SUBDOMAIN=roregroup
    export AMO_TOKEN=<долгосрочный токен>
    python3 event_report.py

Первый запуск создаст events.json — впишите туда дату вебинара.
Посетители сайта подтянутся из Метрики, если задать METRIKA_*.
"""

import json
import os
import re
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

# Часовой пояс аккаунта amoCRM. Все даты (создание сделки, дата ивента)
# приходят таймстампами и должны читаться в нём, иначе полночь по Москве
# превращается в предыдущий день по UTC.
AMO_TZ = timezone(timedelta(hours=3))

import requests

# ── Конфигурация amoCRM ───────────────────────────────────────────────
PIPELINE_ID = 9658186              # Медиаландшафт

STAGES = {
    81155050: ("РЕГИСТРАЦИЯ", "pending"),   # ивент ещё не прошёл
    77043290: ("СОТРУДНИК",   "staff"),
    142:      ("УЧАСТИЕ",     "attended"),
    143:      ("НЕ УЧАСТИЕ",  "no_show"),
}

EVENT_FIELD_ID = 1190583           # Ивенты внутр
SOURCE_FIELD_ID = 1202377          # Источник лида
STAFF_TAG = "сотрудник"            # тег сотрудника внутри УЧАСТИЕ / НЕ УЧАСТИЕ

# Поле типа «Дата» в сделке, куда робот проставляет дату вебинара.
# Если поле пустое у всех сделок ивента — дата берётся из events.json.
# Если у сделок одного ивента даты разойдутся, берётся самая частая.
DATE_FIELD_ID = 1205191            # Дата ивента

# Как называется серия в заголовке отчёта. Ключ — префикс кода ивента.
SERIES_NAMES = {
    "ml": "Изменение медиаландшафта",
    "e-comm": "Изменение медиаландшафта. E-commerce",
    "conf": "Конференция",
}

# UTM-метки сделки. amoCRM хранит их в служебных полях с кодами
# UTM_SOURCE, UTM_MEDIUM и т.д.; если метки заведены обычными полями,
# они находятся по названию (utm_source, «UTM source»).
UTM_KEYS = ("source", "medium", "campaign", "content", "term")

# Какой «Источник лида» соответствует меткам — по листу «Унификатор UTM».
# Значения справа должны совпадать с вариантами поля в amoCRM.
SPEAKER_STORIES = "Спикеры, публикующие истории в своих каналах"
STAFF_STORIES = "Сотрудники, публикующие истории в своих каналах"
SOURCE_BY_UTM = {
    "email": "Email-рассылка",
    "sms": "SMS-рассылка",
    "partner": "PR-партнеры",
    "partner_paid": "Платные PR-публикации",
    "social": "Социальные сети и мессенджеры",
    "social_paid": "Платное продвижение в социальных сетях",
    "offline_event": "Офлайн-мероприятия",
    "webinar": "Вебинары",
    "speaker": "Спикеры",
    "speaker_invite": SPEAKER_STORIES,
    "employees_invite": STAFF_STORIES,
    "website": "Сайты",
    "yandex": "Поисковая реклама",
    "vk_ads": "Таргетированная реклама",
    "tg_ads": "Таргетированная реклама",
}
# Сотрудники, которых в унификаторе отмечают как partner + фамилия
STAFF_MEDIUMS = {"nikolyuk"}

# Порядок вывода источников; всё, чего нет в списке, уходит в конец.
SOURCE_ORDER = [
    "Email-рассылка", "PR-партнеры", "Платные PR-публикации",
    "Органический трафик", "Поисковая реклама", "Таргетированная реклама",
    "Платное продвижение в социальных сетях",
    "Социальные сети и мессенджеры", "Telegram-бот", "SMS-рассылка",
    "Сайты", "Вебинары", "Офлайн-мероприятия", "Спикеры", "Сотрудники",
    "Спикеры, публикующие истории в своих каналах",
    "Сотрудники, публикующие истории в своих каналах",
]

CURVE_DAYS = 60                    # сколько дней до вебинара на кривой набора

# Откуда берём историю человека для «впервые / уже был». Человек —
# основной контакт сделки. Конференция в историю не входит: считаем только
# прошлые вебинары этих серий (ключи серий как в SERIES_NAMES).
HISTORY_SERIES = ("ml", "e-comm")
VISIT_KINDS = ("new", "registered", "attended", "unknown")

PLAN_GROWTH = 1.30                 # план = факт прошлого вебинара + 30%

# Серия вебинара. План считается внутри своей серии: ML от предыдущего ML,
# E-comm от предыдущего E-comm — у них разные аудитории и масштаб.
# Серия берётся из кода ивента: ml0626 -> ml, e-comm0426 -> e-comm.
# Если код не подходит под шаблон, серию можно задать явно в events.json
# полем «серия».
SERIES_PATTERN = re.compile(r"^([a-zA-Zа-яА-Я\-]+)")

# Яндекс.Метрика — необязательно. Токен один на все счётчики (привязан
# к аккаунту), а счётчик можно задать индивидуально по каждому ивенту
# в events.json (поле «счётчик_метрики»). METRIKA_COUNTER — значение
# по умолчанию для тех ивентов, где счётчик не указан.
METRIKA_COUNTER = os.environ.get("METRIKA_COUNTER", "")
METRIKA_TOKEN = os.environ.get("METRIKA_TOKEN", "")

EVENTS_PATH = "events.json"
OUT_PATH = "dashboard.html"
RATE_DELAY = 0.18
# ──────────────────────────────────────────────────────────────────────

SUBDOMAIN = os.environ.get("AMO_SUBDOMAIN", "")
TOKEN = os.environ.get("AMO_TOKEN", "")
BASE = f"https://{SUBDOMAIN}.amocrm.ru/api/v4"
HEADERS = {"Authorization": f"Bearer {TOKEN}"}


def pct(part, whole):
    return round(100 * part / whole, 1) if whole else None


def api_get(path, params=None, retries=4):
    for attempt in range(retries):
        r = requests.get(f"{BASE}/{path}", headers=HEADERS,
                         params=params, timeout=60)
        time.sleep(RATE_DELAY)
        if r.status_code == 204:
            return None
        if r.status_code == 200:
            return r.json()
        if r.status_code == 401:
            sys.exit("401: токен не подошёл. Проверьте AMO_TOKEN.")
        if r.status_code in (429, 500, 502, 503, 504):
            time.sleep(2 ** attempt)
            continue
        r.raise_for_status()
    raise RuntimeError(f"не удалось получить {path}")


def paginate(path, params=None, key=None, limit=250):
    params = dict(params or {})
    params["limit"] = limit
    page = 1
    while True:
        params["page"] = page
        data = api_get(path, params)
        if not data:
            return
        items = data.get("_embedded", {}).get(key or path, [])
        if not items:
            return
        yield from items
        if "next" not in data.get("_links", {}):
            return
        page += 1


def field_map(lead):
    """{id поля: [значения]} — по id, а не по имени: имена переименовывают."""
    out = {}
    for cf in (lead.get("custom_fields_values") or []):
        out[cf.get("field_id")] = [v.get("value")
                                   for v in (cf.get("values") or [])]
    return out


def utm_values(lead):
    """[source, medium, campaign, content, term]; пустая строка — метки нет."""
    found = {}
    for cf in (lead.get("custom_fields_values") or []):
        for label in (cf.get("field_code"), cf.get("field_name")):
            key = re.sub(r"[\s\-]+", "_", str(label or "").strip().lower())
            if key.startswith("utm_") and key[4:] in UTM_KEYS:
                values = cf.get("values") or [{}]
                value = str(values[0].get("value") or "").strip()
                if value:
                    found.setdefault(key[4:], value)
    return [found.get(k, "") for k in UTM_KEYS]


def expected_source(utm):
    """«Источник лида», который следует из меток; "" — не определить."""
    source, medium = utm[0].lower(), utm[1].lower()
    if source == "partner" and medium == "speaker":
        return SPEAKER_STORIES
    if source == "partner" and medium in STAFF_MEDIUMS:
        return STAFF_STORIES
    if source.startswith("crm#") and medium == "email":   # метка системы рассылок
        return "Email-рассылка"
    if source == "employees":
        return "Сотрудники" if medium in ("", "rore") else STAFF_STORIES
    if source == "messenger":
        return ("Telegram-бот" if medium == "tg_bot"
                else "Социальные сети и мессенджеры")
    if source == "pop-up":
        return "Сайты" if medium == "mainpage" else ""
    return SOURCE_BY_UTM.get(source, "")


def fill_source(utm):
    """Чем заполнить пустое поле: по меткам, а без меток — «Органический трафик»."""
    found = expected_source(utm)
    if found:
        return found
    return "Органический трафик" if not (utm[0] or utm[1]) else ""


def utm_category(utm):
    if not any(utm):
        return "Без UTM-меток"
    return expected_source(utm) or "Другие метки"


def utm_date(utm):
    """Дата рассылки/публикации из метки в формате ДДММГГ.

    Обычно стоит в utm_term, в рассылках — в utm_content. Ведущий ноль
    иногда теряется (40926 = 04.09.26).
    """
    for value in (utm[4], utm[3]):
        if re.fullmatch(r"\d{5,6}", value):
            try:
                return datetime.strptime(
                    value.zfill(6), "%d%m%y").date().isoformat()
            except ValueError:
                pass
    return ""


def lead_tags(lead):
    return {(t.get("name") or "").strip().lower()
            for t in lead.get("_embedded", {}).get("tags", [])}


def parse_date_value(raw):
    """Дата из поля amoCRM. Обычно unix-таймстамп, но бывает и строка.

    Важно: amoCRM хранит дату как полночь по времени аккаунта (Москва, UTC+3).
    При переводе в UTC получилась бы предыдущая дата, поэтому считаем
    в московском поясе.
    """
    if raw in (None, "", 0):
        return None
    # unix-таймстамп (число или строка из цифр)
    try:
        ts = int(raw)
        if ts > 10_000_000:  # отсекаем случайные мелкие числа
            return datetime.fromtimestamp(ts, tz=AMO_TZ).date().isoformat()
    except (ValueError, TypeError, OSError, OverflowError):
        pass
    # строковые варианты: 2026-06-16, 16.06.2026, 16/06/2026
    text = str(raw).strip()[:10]
    for fmt in ("%Y-%m-%d", "%d.%m.%Y", "%d/%m/%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def week_monday(dt):
    return (dt - timedelta(days=dt.weekday())).date().isoformat()


def week_label(iso_monday):
    a = datetime.fromisoformat(iso_monday)
    b = a + timedelta(days=6)
    return f"{a.strftime('%d.%m')}–{b.strftime('%d.%m.%Y')}"


def load_meta():
    if os.path.exists(EVENTS_PATH):
        with open(EVENTS_PATH, encoding="utf-8") as f:
            return json.load(f)
    return {}


def save_meta(meta, codes):
    """Заготовка для новых ивентов.

    В штатном режиме заполнять её не нужно: дата приходит из amoCRM,
    название собирается из серии и даты, счётчик берётся из METRIKA_COUNTER.
    Поля ниже нужны только для исключений — старых ивентов без даты в CRM,
    другого счётчика или ручной корректировки факта.
    """
    changed = False
    for code in codes:
        if code not in meta:
            meta[code] = {
                "дата_вебинара": "",       # заполнять, только если нет в amoCRM
                "счётчик_метрики": "",     # пусто = METRIKA_COUNTER
            }
            changed = True
    if changed:
        with open(EVENTS_PATH, "w", encoding="utf-8") as f:
            json.dump(meta, f, ensure_ascii=False, indent=2)
        print(f"  {EVENTS_PATH}: добавлены новые ивенты")
    return meta


def fetch_metrika(date_from, date_to, counter=None):
    """Все визиты сайта за период, без фильтров, с разбивкой по неделям.

    counter — номер счётчика для этого ивента. Счётчик сайта могли
    пересоздать, тогда у старых и новых вебинаров он разный.
    """
    counter = counter or METRIKA_COUNTER
    if not (counter and METRIKA_TOKEN):
        return None

    # Метрика не отдаёт статистику за будущие даты. У предстоящих вебинаров
    # дата ещё не наступила — обрезаем период по сегодняшнему дню.
    today = datetime.now(tz=AMO_TZ).date().isoformat()
    if date_to > today:
        date_to = today
    if date_from > date_to:
        return None

    try:
        r = requests.get(
            "https://api-metrika.yandex.net/stat/v1/data",
            headers={"Authorization": f"OAuth {METRIKA_TOKEN}"},
            params={
                "ids": counter,
                "metrics": "ym:s:visits",
                "dimensions": "ym:s:date",
                "group": "day",      # без этого Метрика группирует по неделям
                "date1": date_from,
                "date2": date_to,
                "limit": 100000,     # дней в периоде может быть больше 100
                "accuracy": "full",
            }, timeout=30)
        if r.status_code != 200:
            reason = ""
            try:
                errs = r.json().get("errors") or []
                reason = "; ".join(e.get("message", "") for e in errs)
            except Exception:
                reason = r.text[:200]
            print(f"  Метрика вернула {r.status_code} за {date_from}..{date_to}"
                  f"{' — ' + reason if reason else ''}"
                  f" — беру посетителей из events.json")
            return None
        data = r.json()
        by_week = defaultdict(int)
        for row in data.get("data", []):
            day = row["dimensions"][0]["name"]
            by_week[week_monday(datetime.fromisoformat(day))] += row["metrics"][0]
        return {
            "total": int(data.get("totals", [0])[0]),
            "by_week": {k: int(v) for k, v in by_week.items()},
        }
    except Exception as exc:
        print(f"  Метрика недоступна ({exc}) — беру из events.json")
        return None


def check_source(lead, code, source, utm):
    """Строка для списка проблем или None, если источник в порядке."""
    expected = expected_source(utm)
    empty = source == "Не указан"
    if not empty and (not expected
                      or source.casefold() == expected.casefold()):
        return None
    if empty:
        expected = fill_source(utm)
        problem = ("Не заполнен" if expected
                   else "Не заполнен, по меткам не определить")
    else:
        problem = "Не совпадает с метками"
    day = datetime.fromtimestamp(lead.get("created_at") or 0, tz=AMO_TZ)
    return [problem, lead.get("id"), code or "", day.strftime("%d.%m.%Y"),
            "" if empty else source, expected, *utm]


def person_of(lead):
    """id основного контакта сделки; по нему узнаём, что человек уже был.

    Наружу не выводится: в отчёт попадают только счётчики.
    """
    contacts = (lead.get("_embedded") or {}).get("contacts") or []
    main = next((c for c in contacts if c.get("is_main")),
                contacts[0] if contacts else None)
    return main.get("id") if main else None


def collect():
    print(f"Загружаю сделки воронки {PIPELINE_ID}...")
    events = defaultdict(list)
    issues = []
    total = no_event = 0

    for lead in paginate("leads",
                         {"filter[pipeline_id]": PIPELINE_ID, "with": "tags,contacts"},
                         key="leads"):
        total += 1
        fields = field_map(lead)

        # Источник проверяем у всех сделок воронки, даже без ивента
        codes = fields.get(EVENT_FIELD_ID) or []
        code = str(codes[0]).strip() if codes and codes[0] else None
        srcs = fields.get(SOURCE_FIELD_ID) or []
        source = str(srcs[0]).strip() if srcs and srcs[0] else "Не указан"
        utm = utm_values(lead)
        issue = check_source(lead, code, source, utm)
        if issue:
            issues.append(issue)

        if not code:
            no_event += 1
            continue

        stage_name, role = STAGES.get(
            lead.get("status_id"), (f"этап {lead.get('status_id')}", "other"))

        created = datetime.fromtimestamp(
            lead.get("created_at") or 0, tz=AMO_TZ)

        # Дата вебинара из поля сделки (если заполнено)
        webinar_date = None
        if DATE_FIELD_ID:
            webinar_date = parse_date_value(
                (fields.get(DATE_FIELD_ID) or [None])[0])

        events[code].append({
            "role": role,
            "stage": stage_name,
            "source": source,
            "utm": utm,
            "staff": role == "staff" or STAFF_TAG in lead_tags(lead),
            "person": person_of(lead),
            "week": week_monday(created),
            "created": created.date().isoformat(),
            "webinar_date": webinar_date,
        })

        if total % 1000 == 0:
            print(f"  обработано {total}")

    with_utm = sum(1 for ls in events.values() for l in ls if any(l["utm"]))
    print(f"  сделок с UTM-метками: {with_utm}")
    print(f"  сделок: {total}, без поля ивента: {no_event}, "
          f"ивентов: {len(events)}")
    found = defaultdict(int)
    for i in issues:
        found[i[0]] += 1
    print(f"  проверка источников: {dict(found) or 'всё заполнено верно'}")
    return events, {"total": total, "rows": issues,
                    "url": f"https://{SUBDOMAIN}.amocrm.ru/leads/detail/"}


def series_of(code, meta_entry):
    """Серия вебинара: явная из events.json или префикс кода."""
    explicit = (meta_entry or {}).get("серия")
    if explicit:
        return str(explicit).strip().lower()
    m = SERIES_PATTERN.match(code)
    return m.group(1).lower() if m else code.lower()


def resolve_date(leads, meta_entry):
    """Дата вебинара: из поля сделок, иначе из events.json.

    Берём самую частую дату среди сделок ивента — одна опечатка
    в карточке не должна сдвигать весь отчёт.
    """
    dates = [l["webinar_date"] for l in leads if l.get("webinar_date")]
    fallback = (meta_entry or {}).get("дата_вебинара") or ""
    if not dates:
        return fallback, ("поле «Дата ивента» не заполнено, дата из events.json"
                          if fallback else None)

    counts = defaultdict(int)
    for d in dates:
        counts[d] += 1
    best = max(counts, key=lambda d: (counts[d], d))

    notes = []
    empty = len(leads) - len(dates)
    if empty:
        notes.append(f"у {empty} сделок дата не проставлена")
    odd = len(dates) - counts[best]
    if odd:
        others = ", ".join(sorted(d for d in counts if d != best)[:3])
        notes.append(f"{odd} сделок с другой датой ({others})")
    return best, ("; ".join(notes) if notes else None)


def build_name(series, event_date, meta_entry, code):
    """Заголовок: «Изменение медиаландшафта, 16.06.2026»."""
    explicit = (meta_entry or {}).get("название")
    if explicit and explicit != code:
        return explicit
    base = SERIES_NAMES.get(series, code)
    if event_date:
        return f"{base}, {'.'.join(reversed(event_date.split('-')))}"
    return base


def build(events, meta):
    # Даты берём из сделок (или из events.json), затем строим хронологию.
    dates = {}
    date_notes = {}
    for code, leads in events.items():
        d, note = resolve_date(leads, meta.get(code))
        dates[code] = d
        if note:
            date_notes[code] = note
            print(f"  {code}: {note}")

    # Хронология общая, но план тянется внутри своей серии:
    # предыдущий ML для ML, предыдущий E-comm для E-comm.
    # Ивенты без даты уезжают в конец и плана не получают.
    order = sorted(((dates[c], c) for c in events),
                   key=lambda x: (x[0] == "", x[0]))
    report = {}
    prev_by_series = {}

    # История людей: контакт -> [(дата вебинара, был ли на нём)], без сотрудников
    history = defaultdict(list)
    for code, leads in events.items():
        if (not dates[code]
                or series_of(code, meta.get(code)) not in HISTORY_SERIES):
            continue
        for l in leads:
            if l["person"] and not l["staff"]:
                history[l["person"]].append(
                    (dates[code], l["role"] == "attended"))

    def visit_kind(l, event_date):
        """new — впервые; registered — регистрировался раньше, но не приходил;
        attended — уже участвовал; unknown — нет даты вебинара или контакта."""
        if not event_date or not l["person"]:
            return "unknown"
        past = [att for d, att in history.get(l["person"], ()) if d < event_date]
        if not past:
            return "new"
        return "attended" if any(past) else "registered"

    for event_date, code in order:
        leads = events[code]
        m = meta.get(code, {})
        series = series_of(code, m)

        total_regs = len(leads)
        staff = sum(1 for l in leads if l["staff"])
        pending = sum(1 for l in leads if l["role"] == "pending")
        ext_regs = total_regs - staff
        ext_attended = sum(1 for l in leads
                           if l["role"] == "attended" and not l["staff"])
        ext_no_show = sum(1 for l in leads
                          if l["role"] == "no_show" and not l["staff"])
        attended_all = sum(1 for l in leads if l["role"] == "attended")
        no_show_all = sum(1 for l in leads if l["role"] == "no_show")

        # Недели: только до даты вебинара включительно
        weeks = defaultdict(lambda: defaultdict(int))
        late = 0
        for l in leads:
            if event_date and l["created"] > event_date:
                late += 1
                continue
            w = weeks[l["week"]]
            w["total"] += 1
            if l["staff"]:
                w["staff"] += 1
            if l["role"] == "attended":
                w["attended"] += 1
            elif l["role"] == "no_show":
                w["no_show"] += 1

        visits = None
        if event_date and weeks:
            visits = fetch_metrika(min(weeks), event_date,
                                   m.get("счётчик_метрики"))

        week_rows = [{
            "week": week_label(wk),
            "total": weeks[wk]["total"],
            "staff": weeks[wk]["staff"],
            "attended": weeks[wk]["attended"],
            "no_show": weeks[wk]["no_show"],
            "visits": (visits or {}).get("by_week", {}).get(wk),
        } for wk in sorted(weeks)]

        # Источники — по внешним регистрациям
        src = defaultdict(int)
        for l in leads:
            if not l["staff"]:
                src[l["source"]] += 1
        names = list(SOURCE_ORDER)     # нулевые тоже показываем
        names += sorted(s for s in src if s not in SOURCE_ORDER)
        by_src = defaultdict(lambda: dict.fromkeys(VISIT_KINDS, 0))
        kind_tot = {k: [0, 0] for k in VISIT_KINDS}        # регистраций, участий
        for l in leads:
            if l["staff"]:
                continue
            k = visit_kind(l, event_date)
            by_src[l["source"]][k] += 1
            kind_tot[k][0] += 1
            kind_tot[k][1] += l["role"] == "attended"
        sources = [{"name": s, "count": src.get(s, 0),
                    "pct": pct(src.get(s, 0), ext_regs), **by_src[s]}
                   for s in names]
        visits_by_kind = {k: {"regs": kind_tot[k][0],
                              "attended": kind_tot[k][1],
                              "rate": pct(kind_tot[k][1], kind_tot[k][0])}
                          for k in VISIT_KINDS}

        # Кривая набора: сколько внешних регистраций было накоплено
        # за N дней до вебинара (N = CURVE_DAYS … 0), для сравнения вебинаров.
        curve = None
        if event_date:
            ev = datetime.fromisoformat(event_date).date()
            before = [0] * (CURVE_DAYS + 1)
            for l in leads:
                if l["staff"] or l["created"] > event_date:
                    continue
                days = (ev - datetime.fromisoformat(l["created"]).date()).days
                before[min(days, CURVE_DAYS)] += 1
            curve, acc = [], 0
            for d in range(CURVE_DAYS, -1, -1):
                acc += before[d]
                curve.append(acc)

        # UTM: дата заявки + набор меток, тоже без сотрудников.
        # Только агрегаты: страница публичная, данных о людях в ней нет.
        utm_counts = defaultdict(lambda: [0, 0])
        for l in leads:
            if not l["staff"]:
                c = utm_counts[(l["created"], *l["utm"])]
                c[0] += 1
                c[1] += l["role"] == "attended"
        utm_rows = [{
            "day": day,
            "cat": utm_category(utm),
            "utm": utm,
            "tag_date": utm_date(utm),
            "count": c[0],
            "attended": c[1],
        } for (day, *utm), c in sorted(utm_counts.items())]

        # План: ручной приоритетнее, иначе от прошлого вебинара своей серии
        plan_reg = m.get("план_регистраций") or 0
        plan_att = m.get("план_участников") or 0
        prev = prev_by_series.get(series)
        if plan_reg or plan_att:
            plan_note = "задан вручную"
        elif prev:
            plan_reg = round(prev["regs"] * PLAN_GROWTH)
            plan_att = round(prev["attended"] * PLAN_GROWTH)
            fix = " (факт скорректирован вручную)" if prev.get("corrected") else ""
            plan_note = (f"факт «{prev['name']}» — {prev['regs']} рег. / "
                         f"{prev['attended']} уч.{fix} — плюс "
                         f"{int((PLAN_GROWTH - 1) * 100)}%")
        else:
            plan_note = (f"первый вебинар серии «{series}» в данных — "
                         f"не от чего считать")

        site = (visits or {}).get("total") or m.get("посетители_сайта") or 0

        report[code] = {
            "code": code,
            "name": build_name(series, event_date, m, code),
            "series_title": SERIES_NAMES.get(series, code),
            "date": event_date,
            "date_note": date_notes.get(code),
            "total_regs": total_regs,
            "staff": staff,
            "ext_regs": ext_regs,
            "ext_attended": ext_attended,
            "ext_no_show": ext_no_show,
            "attended_all": attended_all,
            "no_show_all": no_show_all,
            "pending": pending,
            "late": late,
            "site_visitors": site,
            "pct_staff": pct(staff, total_regs),
            "pct_attended": pct(ext_attended, ext_regs),
            "pct_no_show": pct(ext_no_show, ext_regs),
            "pct_site_to_reg": pct(ext_regs, site),
            "plan_reg": plan_reg,
            "plan_att": plan_att,
            "plan_note": plan_note,
            "pct_plan_reg": pct(ext_regs, plan_reg),
            "pct_plan_att": pct(ext_attended, plan_att),
            "weeks": week_rows,
            "sources": sources,
            "returning": visits_by_kind,
            "utm": utm_rows,
            "curve": curve,
        }

        report[code]["series"] = series

        # База для плана следующего вебинара ЭТОЙ ЖЕ серии.
        # Если в старых ивентах разметка в amoCRM была неполной, факт можно
        # поправить в events.json полями «факт_регистраций» / «факт_участников».
        # На отображаемые цифры это не влияет — только на план следующего.
        base_regs = m.get("факт_регистраций") or (ext_attended + ext_no_show)
        base_att = m.get("факт_участников") or ext_attended
        corrected = bool(m.get("факт_регистраций") or m.get("факт_участников"))
        report[code]["fact_corrected"] = corrected

        prev_by_series[series] = {"name": report[code]["name"],
                                  "regs": base_regs,
                                  "attended": base_att,
                                  "corrected": corrected}

    return report


TEMPLATE = """<!DOCTYPE html>
<html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Отчёт по вебинарам</title>
<style>
:root{--bg:#000;--card:#0e0e10;--card2:#17171a;--ink:#fff;
--muted:#8a8a92;--line:#232327;--sand:#c9a86a;
--accent:#9b7fd4;--accent2:#b9a7e4}
/* Тема серии: ML — сиреневая, E-comm — мятная, как в макетах */
body[data-series="ml"]{--accent:#9b7fd4;--accent2:#b9a7e4}
body[data-series="e-comm"]{--accent:#7ec9cd;--accent2:#a9dfe3}
body[data-series="conf"]{--accent:#c9a86a;--accent2:#e0c795}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);
font:15px/1.55 -apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
.wrap{max-width:1200px;margin:0 auto;padding:34px 20px 70px}
.brand{font:700 13px/1 ui-monospace,Menlo,monospace;letter-spacing:.32em;
color:var(--ink);margin-bottom:26px}
select{appearance:none;background:var(--card);border:1px solid var(--line);
border-radius:999px;padding:12px 36px 12px 20px;font:inherit;color:var(--ink);
min-width:280px;cursor:pointer;margin-bottom:24px}
select:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.eyebrow{font:500 13px/1 -apple-system,"Segoe UI",Roboto,sans-serif;
letter-spacing:.14em;text-transform:uppercase;color:var(--accent);margin-bottom:14px}
h1{font-size:40px;margin:0 0 12px;letter-spacing:-.035em;font-weight:500;line-height:1.05}
.tagline{font-size:13px;letter-spacing:.12em;text-transform:uppercase;
color:var(--sand);margin-bottom:26px}
h2{font-size:17px;margin:36px 0 13px;font-weight:500}
h2 span{font-size:12px;letter-spacing:.1em;text-transform:uppercase;
color:var(--muted);margin-left:10px}
.card{background:var(--card);border:1px solid var(--line);border-radius:20px;padding:24px 26px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(158px,1fr));gap:12px}
small{color:var(--muted);font-size:11px;margin-left:4px}
.kpi{background:var(--card2);border-radius:16px;padding:16px 18px}
.kpi b{display:block;font-size:28px;font-weight:500;letter-spacing:-.035em;
font-variant-numeric:tabular-nums}
.kpi em{font-style:normal;font-size:12px;color:var(--accent);font-weight:500;
display:block;margin-top:4px}
.kpi span{font-size:12px;color:var(--muted);display:block;margin-top:4px}
table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
th{text-align:right;font:500 11px/1.3 -apple-system,"Segoe UI",Roboto,sans-serif;
letter-spacing:.1em;text-transform:uppercase;color:var(--muted);
padding:0 8px 11px 0;border-bottom:1px solid var(--line);vertical-align:bottom}
th:first-child,td:first-child{text-align:left}
td{padding:11px 8px 11px 0;border-bottom:1px solid var(--line);text-align:right;font-size:14px}
tbody tr:last-child td{border-bottom:0}
tfoot td{font-weight:500;border-top:1px solid #34343a;border-bottom:0}
.track{background:#000;border-radius:999px;height:6px;overflow:hidden;min-width:70px}
.track i{display:block;height:100%;border-radius:999px;
background:linear-gradient(90deg,var(--accent),var(--accent2))}
.note{background:var(--card2);border:1px solid var(--line);border-radius:16px;
padding:13px 18px;font-size:13.5px;color:var(--muted);margin-top:16px}
.warn{background:#241d0f;border-color:#4a3c1c;color:var(--sand)}
.cmp{display:grid;grid-template-columns:repeat(auto-fit,minmax(380px,1fr));gap:22px}
.cmp h3{font:500 12px/1.3 -apple-system,"Segoe UI",Roboto,sans-serif;letter-spacing:.1em;
text-transform:uppercase;color:var(--muted);margin:0 0 10px}
.cmp svg{width:100%;height:auto;display:block;overflow:visible}
.cmp text{fill:var(--muted);font:11px -apple-system,"Segoe UI",Roboto,sans-serif}
.cmp .v{fill:var(--ink)}
.cmp .grid{stroke:var(--line);stroke-width:1}
.legend{display:flex;flex-wrap:wrap;gap:14px;margin-top:10px;font-size:12px;color:var(--muted)}
.legend i{display:inline-block;width:18px;height:3px;border-radius:2px;margin-right:6px;vertical-align:middle}
.up{color:#7fd6a0}.down{color:#e58f8f}
.bar{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:16px;align-items:center}
.bar button{background:var(--card2);border:1px solid var(--line);border-radius:999px;
padding:8px 16px;font:inherit;font-size:13px;color:var(--muted);cursor:pointer}
.bar button[aria-pressed="true"]{border-color:var(--accent);color:var(--ink)}
.bar select{min-width:230px;margin:0;padding:8px 32px 8px 16px;font-size:13px}
.scroll{overflow:auto;max-height:560px}
#utm th{position:sticky;top:0;background:var(--card)}
#utm td{font-size:13px;white-space:nowrap}
#utm th.l,#utm td.l{text-align:left}
.sum{margin-bottom:22px}
.built{margin-top:40px;font-size:12px;color:var(--muted)}
</style></head><body><div class="wrap">
<div class="brand">RORE</div>
<select id="ev"></select>
<div class="eyebrow" id="eyebrow"></div><h1 id="title"></h1>
<div class="tagline" id="tagline"></div>
<div class="card"><div class="kpis" id="kpis"></div><div id="notes"></div></div>
<h2>Сравнение с предыдущими вебинарами <span id="cmpnote"></span></h2>
<div class="card" id="cmp"></div>
<h2>Источники регистраций <span>без сотрудников</span></h2>
<div class="card" id="src"></div>
<h2>UTM-метки: откуда и когда пришли лиды <span>без сотрудников</span></h2>
<div class="card" id="utm"></div>
<h2>По неделям <span>до даты вебинара включительно</span></h2>
<div class="card" id="weeks"></div>
<h2>Проверка источников лида <span>вся воронка «Медиаландшафт»</span></h2>
<div class="card" id="check"></div>
<div class="built" id="built"></div></div>
<script>
const DATA=__DATA__;
const CHECK=__CHECK__;
const $=i=>document.getElementById(i);
const n=v=>v==null?"—":v.toLocaleString("ru-RU");
const p=v=>v==null?"—":String(v).replace(".",",")+"%";

function init(){
  const codes=Object.keys(DATA).sort((a,b)=>(DATA[b].date||"").localeCompare(DATA[a].date||""));
  $("ev").innerHTML=codes.map(c=>`<option value="${c}">${DATA[c].name} · ${c}</option>`).join("");
  $("ev").addEventListener("change",render);
  $("built").textContent="Обновлено __BUILT__";
  render();
  renderCheck();
}

function renderCheck(){
  const count={};
  CHECK.rows.forEach(r=>count[r[0]]=(count[r[0]]||0)+1);
  if(!CHECK.rows.length){$("check").innerHTML=
    `Проверено сделок: ${n(CHECK.total)}. Расхождений нет.`;return;}
  $("check").innerHTML=`<table><thead><tr><th>Проблема</th><th>Сделок</th></tr></thead>
    <tbody>${Object.entries(count).map(([k,v])=>`<tr><td>${k}</td><td>${n(v)}</td></tr>`).join("")}
    </tbody></table><div class="note">Проверено сделок: ${n(CHECK.total)}.
    Отчёт ничего не меняет в amoCRM.</div>
    <div class="bar" style="margin:16px 0 0"><button id="bad">⬇ Скачать список сделок (Excel)</button></div>`;
  $("bad").onclick=()=>saveCsv("proverka-istochnikov.csv",[
    ["Проблема","ID сделки","Ссылка","Ивент","Дата заявки","Источник сейчас",
     "Должен быть по меткам","utm_source","utm_medium","utm_campaign",
     "utm_content","utm_term"],
    ...CHECK.rows.map(([problem,id,...rest])=>[problem,id,CHECK.url+id,...rest])]);
}

function render(){
  const d=DATA[$("ev").value];
  const MONTHS=["января","февраля","марта","апреля","мая","июня","июля",
                "августа","сентября","октября","ноября","декабря"];
  let head=`код ${d.code}`;
  if(d.date){const[y,m,dd]=d.date.split("-");
    head=`${+dd} ${MONTHS[+m-1]} ${y}`;}
  $("eyebrow").textContent=head;
  $("title").textContent=d.series_title||d.name;

  // Тема оформления и подпись зависят от серии вебинара
  document.body.dataset.series=d.series||"ml";
  const TAGLINES={"ml":"Рекламные стратегии, аналитика, тренды",
    "e-comm":"Аналитика рынка, кейсы, новинки контента",
    "conf":"Конференция"};
  $("tagline").textContent=TAGLINES[d.series]||"";

  $("kpis").innerHTML=[
    ["Посетители сайта",n(d.site_visitors),d.pct_site_to_reg!=null?p(d.pct_site_to_reg)+" в регистрацию":""],
    ["Регистраций всего",n(d.total_regs),""],
    ["Сотрудники",n(d.staff),p(d.pct_staff)+" от всех"],
    ["Регистрации внешние",n(d.ext_regs),d.plan_reg?p(d.pct_plan_reg)+" от плана "+n(d.plan_reg):""],
    ["Участники",n(d.ext_attended),p(d.pct_attended)+" от регистраций"],
    ["Не участники",n(d.ext_no_show),p(d.pct_no_show)+" от регистраций"],
    ["Участники к плану",d.plan_att?p(d.pct_plan_att):"—",d.plan_att?"план "+n(d.plan_att):""],
    ["Ждут разметки",n(d.pending),d.pending?"вебинар ещё не прошёл":""],
  ].map(([l,v,e])=>`<div class="kpi"><b>${v}</b>${e?`<em>${e}</em>`:""}<span>${l}</span></div>`).join("");

  const notes=[`План: ${d.plan_note}.`];
  if(d.date_note)notes.push(`Дата вебинара взята из amoCRM: ${d.date_note}.`);
  if(d.late)notes.push(`${n(d.late)} регистраций после даты вебинара — в недельную разбивку не вошли.`);
  if(!d.site_visitors)notes.push(`Посетители сайта не заданы — конверсия в регистрацию не считается.`);
  $("notes").innerHTML=`<div class="note${d.site_visitors?"":" warn"}">${notes.join(" ")}</div>`;

  const max=Math.max(...d.sources.map(s=>s.count),1);
  const R=d.returning, known=R.new.regs+R.registered.regs+R.attended.regs>0;
  // 2 = 3 + 4: регистрировались ранее — это те, кто участвовал, и те, кто нет
  const G={new:R.new,
    prev:{regs:R.registered.regs+R.attended.regs,
          attended:R.registered.attended+R.attended.attended},
    att:R.attended, no:R.registered};
  G.prev.rate=G.prev.regs?Math.round(1000*G.prev.attended/G.prev.regs)/10:null;
  const cell=(v,tot)=>v?`${n(v)} <small>${Math.round(100*v/tot)}%</small>`:"·";
  const card=(label,g)=>`<div class="kpi"><b>${n(g.regs)}</b>
    <em>${p(Math.round(1000*g.regs/(d.ext_regs||1))/10)} · явка ${p(g.rate)}</em><span>${label}</span></div>`;
  $("src").innerHTML=(known?`<div class="kpis" style="margin-bottom:22px">
    ${card("1. Зарегистрировались впервые",G.new)}
    ${card("2. Регистрировались ранее (3 + 4)",G.prev)}
    ${card("3. Регистрировались и участвовали ранее",G.att)}
    ${card("4. Регистрировались, но не участвовали ранее",G.no)}</div>`:"")+
    `<table><thead><tr><th>Источник</th><th>Регистраций</th>
    <th style="width:150px"></th><th>Доля</th>
    ${known?"<th>1. Впервые</th><th>2. Регистрировались ранее</th><th>3. …и участвовали</th><th>4. …но не участвовали</th>":""}</tr></thead><tbody>
    ${d.sources.map(s=>`<tr><td>${s.name}</td><td>${n(s.count)}</td>
      <td><div class="track"><i style="width:${Math.round(100*s.count/max)}%"></i></div></td>
      <td>${p(s.pct)}</td>
      ${known?`<td>${cell(s.new,s.count)}</td><td>${cell(s.registered+s.attended,s.count)}</td><td>${cell(s.attended,s.count)}</td><td>${cell(s.registered,s.count)}</td>`:""}</tr>`).join("")}
    </tbody><tfoot><tr><td>Итого</td><td>${n(d.ext_regs)}</td><td></td><td>100%</td>
    ${known?`<td>${cell(G.new.regs,d.ext_regs)}</td><td>${cell(G.prev.regs,d.ext_regs)}</td><td>${cell(G.att.regs,d.ext_regs)}</td><td>${cell(G.no.regs,d.ext_regs)}</td>`:""}</tr></tfoot></table>
    <div class="note" style="margin-top:14px">${known?
      `Группы 1 и 2 вместе — все регистрации, кроме сделок без контакта (см. ниже), а 2 = 3 + 4. «Явка» — доля пришедших на этот вебинар внутри группы. «Участвовали ранее» — человек был отмечен «Участие» хотя бы на одном более раннем вебинаре «Изменения медиаландшафта» или «Медиаландшафта E-commerce»; «не участвовали» — регистрировался, но ни разу не пришёл. Человек определяется по контакту в amoCRM.`
      +(R.unknown.regs?` Не удалось определить (нет контакта в сделке): ${n(R.unknown.regs)}.`:"")
      :"Для вебинара нет даты или контактов в сделках — «впервые / ранее» не посчитать."}</div>`;

  renderUtm();
  renderCompare(d);

  let cum=0;
  $("weeks").innerHTML=d.weeks.length?`<table><thead><tr><th>Неделя</th>
    <th>Посетители сайта</th><th>Регистраций</th><th>Нарастающим</th>
    <th>Сотрудники</th><th>Участие</th><th>Не участие</th></tr></thead><tbody>
    ${d.weeks.map(w=>{cum+=w.total;return`<tr><td>${w.week}</td>
      <td>${w.visits==null?"·":n(w.visits)}</td><td>${n(w.total)}</td><td>${n(cum)}</td>
      <td>${w.staff||"·"}</td><td>${w.attended||"·"}</td><td>${w.no_show||"·"}</td></tr>`}).join("")}
    </tbody><tfoot><tr><td>Итого</td><td>${d.site_visitors?n(d.site_visitors):"·"}</td>
    <td>${n(cum)}</td><td>${n(cum)}</td><td>${n(d.staff)}</td>
    <td>${n(d.attended_all)}</td><td>${n(d.no_show_all)}</td></tr></tfoot></table>`
    :'<div style="color:var(--muted);text-align:center;padding:20px 0">Нет данных</div>';
}
// Сравнение: вебинары той же серии, начиная с текущего и назад по датам
function renderCompare(d){
  const same=Object.values(DATA).filter(e=>e.series===d.series&&e.date&&d.date&&e.date<=d.date)
    .sort((a,b)=>a.date.localeCompare(b.date));
  const hist=same.slice(-7);                       // до 6 предыдущих + текущий
  const prev=hist.filter(e=>e.code!==d.code);
  $("cmpnote").textContent="одна серия · без сотрудников";
  if(!d.date||!prev.length){
    $("cmp").innerHTML='<div style="color:var(--muted)">Предыдущих вебинаров этой серии с датой пока нет — сравнивать не с чем.</div>';
    return;}
  const short=e=>{const[y,m,dd]=e.date.split("-");return`${dd}.${m}.${y.slice(2)}`};
  const NS="http://www.w3.org/2000/svg";

  // 1. Столбцы: регистрации и участники
  const W=560,H=250,L=36,B=34,T=18,iw=W-L-10,ih=H-B-T;
  const maxV=Math.max(...hist.map(e=>e.ext_regs),1);
  const y=v=>T+ih-ih*v/maxV, gw=iw/hist.length, bw=Math.min(26,gw/2.6);
  let bars=[0,.5,1].map(f=>{const yy=T+ih-ih*f;
    return`<line class="grid" x1="${L}" x2="${W-10}" y1="${yy}" y2="${yy}"/>
    <text x="${L-6}" y="${yy+4}" text-anchor="end">${n(Math.round(maxV*f))}</text>`}).join("");
  hist.forEach((e,i)=>{
    const cur=e.code===d.code,cx=L+gw*i+gw/2,o=cur?1:.5;
    [[e.ext_regs,"var(--accent)",-bw-1],[e.ext_attended,"var(--accent2)",1]].forEach(([v,c,dx])=>{
      bars+=`<rect x="${cx+dx}" y="${y(v)}" width="${bw}" height="${T+ih-y(v)}" rx="3" fill="${c}" opacity="${o}"><title>${e.name}: ${n(v)}</title></rect>
      <text class="v" x="${cx+dx+bw/2}" y="${y(v)-4}" text-anchor="middle" opacity="${o}">${n(v)}</text>`;});
    bars+=`<text x="${cx}" y="${H-16}" text-anchor="middle" ${cur?'class="v"':""}>${short(e)}</text>
      <text x="${cx}" y="${H-3}" text-anchor="middle" ${cur?'class="v"':""}>${p(e.pct_attended)}</text>`;
  });

  // 2. Линии: накопленные регистрации за N дней до вебинара
  const lines=hist.filter(e=>e.curve).slice(-4);  // текущий + до 3 предыдущих
  const maxC=Math.max(...lines.map(e=>e.curve[e.curve.length-1]),1);
  const N=lines[0]?lines[0].curve.length-1:60;
  const X=i=>L+iw*i/N, Y=v=>T+ih-ih*v/maxC;
  const COLORS=["#8a8a92","#c9a86a","#6fb3b8","#b58fc9"];
  let lg=[0,.5,1].map(f=>{const yy=T+ih-ih*f;
    return`<line class="grid" x1="${L}" x2="${W-10}" y1="${yy}" y2="${yy}"/>
    <text x="${L-6}" y="${yy+4}" text-anchor="end">${n(Math.round(maxC*f))}</text>`}).join("");
  [0,15,30,45,60].forEach(dd=>{lg+=`<text x="${X(N-dd)}" y="${H-12}" text-anchor="middle">${dd?"−"+dd+" дн":"вебинар"}</text>`});
  let k=0;const legend=[];
  lines.forEach(e=>{
    const cur=e.code===d.code,col=cur?"var(--accent)":COLORS[k++%COLORS.length];
    const pts=e.curve.map((v,i)=>`${X(i).toFixed(1)},${Y(v).toFixed(1)}`).join(" ");
    lg+=`<polyline points="${pts}" fill="none" stroke="${col}" stroke-width="${cur?3:1.8}"
      stroke-linejoin="round" opacity="${cur?1:.85}"><title>${e.name}</title></polyline>
      <circle cx="${X(N)}" cy="${Y(e.curve[N])}" r="3.5" fill="${col}"/>`;
    legend.push(`<span><i style="background:${col}"></i>${short(e)} — ${n(e.curve[N])}${cur?" (текущий)":""}</span>`);
  });

  // Таблица: чем текущий отличается от предыдущих
  const delta=(a,b)=>{if(!b)return"·";const x=Math.round(100*(a-b)/b);
    return`<span class="${x>=0?"up":"down"}">${x>=0?"+":""}${x}%</span>`};
  const rows=[...prev].reverse().map(e=>`<tr><td>${e.name}</td><td>${n(e.ext_regs)}</td>
    <td>${n(e.ext_attended)}</td><td>${p(e.pct_attended)}</td>
    <td>${delta(d.ext_regs,e.ext_regs)}</td><td>${delta(d.ext_attended,e.ext_attended)}</td></tr>`).join("");

  $("cmp").innerHTML=`<div class="cmp">
    <div><h3>Регистрации и участники</h3>
      <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Регистрации и участники по вебинарам">${bars}</svg>
      <div class="legend"><span><i style="background:var(--accent)"></i>Регистрации</span>
      <span><i style="background:var(--accent2)"></i>Участники</span><span>под датой — доля участия</span></div></div>
    <div><h3>Набор регистраций за дни до вебинара</h3>
      <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Накопленные регистрации за дни до вебинара">${lg}</svg>
      <div class="legend">${legend.join("")}</div></div></div>
    <table style="margin-top:22px"><thead><tr><th>Предыдущий вебинар</th><th>Регистраций</th>
      <th>Участников</th><th>Доля участия</th><th>Регистрации сейчас к нему</th><th>Участники сейчас к нему</th></tr></thead>
      <tbody>${rows}</tbody></table>`;
}

let utmMode="days",utmCat="";
const esc=s=>String(s).replace(/[&<>"']/g,c=>`&#${c.charCodeAt(0)};`);
const dmy=s=>s?s.split("-").reverse().join("."):"—";

function group(rows,key){
  const m=new Map();
  rows.forEach(r=>{const k=key(r);
    const g=m.get(k)||{...r,count:0,attended:0,first:r.day,last:r.day};
    g.count+=r.count;g.attended+=r.attended;
    if(r.day<g.first)g.first=r.day;if(r.day>g.last)g.last=r.day;
    m.set(k,g);});
  return[...m.values()];
}

// Формат для русского Excel: «;» и BOM. Апостроф перед =+-@ не даёт
// значению метки выполниться как формуле.
function saveCsv(name,table){
  const cell=v=>{let s=String(v);if(/^[=+\\-@\\t\\r]/.test(s))s="'"+s;
    return`"${s.replace(/"/g,'""')}"`;};
  const text="\\ufeff"+table.map(r=>r.map(cell).join(";")).join("\\r\\n");
  const a=document.createElement("a");
  a.href=URL.createObjectURL(new Blob([text],{type:"text/csv;charset=utf-8"}));
  a.download=name;document.body.appendChild(a);a.click();a.remove();
  setTimeout(()=>URL.revokeObjectURL(a.href),1000);
}

function renderUtm(){
  const all=DATA[$("ev").value].utm;
  if(!all.length){$("utm").innerHTML='<div style="color:var(--muted)">Нет данных</div>';return;}
  const cats=group(all,r=>r.cat).sort((a,b)=>b.count-a.count);
  if(!cats.some(c=>c.cat===utmCat))utmCat="";
  const total=all.reduce((a,r)=>a+r.count,0);
  const shown=utmCat?all.filter(r=>r.cat===utmCat):all;
  const byDay=utmMode==="days";
  const rows=group(shown,r=>JSON.stringify(byDay?[r.day,r.utm]:r.utm))
    .sort((a,b)=>byDay?b.day.localeCompare(a.day)||b.count-a.count:b.count-a.count);
  const tags=r=>r.utm.map(v=>`<td class="l">${v?esc(v):"·"}</td>`).join("");
  const sum=k=>rows.reduce((a,r)=>a+r[k],0);

  $("utm").innerHTML=`<div class="scroll sum"><table><thead><tr><th>Откуда</th>
    <th>Лидов</th><th>Доля</th><th>Участие</th></tr></thead><tbody>
    ${cats.map(c=>`<tr><td class="l">${c.cat}</td><td>${n(c.count)}</td>
      <td>${p(Math.round(1000*c.count/total)/10)}</td><td>${n(c.attended)}</td></tr>`).join("")}
    </tbody></table></div>
    <div class="bar">
      <button data-mode="days" aria-pressed="${byDay}">По датам</button>
      <button data-mode="tags" aria-pressed="${!byDay}">По меткам</button>
      <select id="cat"><option value="">Все категории</option>
      ${cats.map(c=>`<option ${c.cat===utmCat?"selected":""}>${c.cat}</option>`).join("")}</select>
      <button id="csv">⬇ Скачать таблицу (Excel)</button>
    </div>
    <div class="scroll"><table><thead><tr>
      ${byDay?'<th class="l">Дата заявки</th>':""}<th class="l">Откуда</th>
      <th class="l">utm_source</th><th class="l">utm_medium</th><th class="l">utm_campaign</th>
      <th class="l">utm_content</th><th class="l">utm_term</th><th>Дата в метке</th>
      <th>Лидов</th><th>Участие</th>
      ${byDay?"":"<th>Первая заявка</th><th>Последняя</th>"}</tr></thead><tbody>
      ${rows.map(r=>`<tr>${byDay?`<td class="l">${dmy(r.day)}</td>`:""}
        <td class="l">${r.cat}</td>${tags(r)}<td>${dmy(r.tag_date)}</td>
        <td>${n(r.count)}</td><td>${r.attended||"·"}</td>
        ${byDay?"":`<td>${dmy(r.first)}</td><td>${dmy(r.last)}</td>`}</tr>`).join("")}
    </tbody><tfoot><tr><td class="l" colspan="${byDay?8:7}">Итого</td>
      <td>${n(sum("count"))}</td><td>${n(sum("attended"))}</td>
      ${byDay?"":"<td></td><td></td>"}</tr></tfoot></table></div>`;

  $("utm").querySelectorAll("button[data-mode]").forEach(b=>
    b.onclick=()=>{utmMode=b.dataset.mode;renderUtm();});
  $("cat").onchange=e=>{utmCat=e.target.value;renderUtm();};
  // Выгружается то, что выбрано сейчас: вебинар, вид и категория
  $("csv").onclick=()=>{
    const code=$("ev").value;
    const head=[...(byDay?["Дата заявки"]:[]),"Откуда","utm_source","utm_medium",
      "utm_campaign","utm_content","utm_term","Дата в метке","Лидов","Участие",
      ...(byDay?[]:["Первая заявка","Последняя"])];
    const date=s=>s?dmy(s):"";
    const body=rows.map(r=>[...(byDay?[date(r.day)]:[]),r.cat,...r.utm,
      date(r.tag_date),r.count,r.attended,
      ...(byDay?[]:[date(r.first),date(r.last)])]);
    saveCsv(`utm_${code}_${byDay?"po-datam":"po-metkam"}.csv`,[head,...body]);
  };
}
init();
</script></body></html>
"""


def main():
    if not SUBDOMAIN or not TOKEN:
        sys.exit("Задайте AMO_SUBDOMAIN и AMO_TOKEN.")

    events, check = collect()
    meta = save_meta(load_meta(), events.keys())
    report = build(events, meta)

    # Время сборки — по Москве: скрипт может выполняться на сервере в UTC
    built = datetime.now(tz=AMO_TZ).strftime("%d.%m.%Y %H:%M")
    html = (TEMPLATE
            .replace("__DATA__", json.dumps(report, ensure_ascii=False)
                                 .replace("<", "\\u003c"))
            .replace("__CHECK__", json.dumps(check, ensure_ascii=False)
                                 .replace("<", "\\u003c"))
            .replace("__BUILT__", built + " МСК"))
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        f.write(html)

    print(f"\nГотово: {os.path.abspath(OUT_PATH)}\n")
    for code, r in sorted(report.items(),
                          key=lambda x: x[1]["date"] or "", reverse=True):
        cr = r["pct_attended"]
        print(f"  {r['name']:<12} всего {r['total_regs']:>5}  "
              f"сотр. {r['staff']:>4}  внешних {r['ext_regs']:>5}  "
              f"участие {r['ext_attended']:>5}  "
              f"CR {cr if cr is not None else '—'}%")


if __name__ == "__main__":
    main()
