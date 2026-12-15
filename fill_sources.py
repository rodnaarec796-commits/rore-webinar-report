#!/usr/bin/env python3
"""
Заполняет и исправляет «Источник лида» в воронке «Медиаландшафт» по UTM-меткам.

Правила те же, что в отчёте (event_report.expected_source). Пустое поле
заполняется, расходящееся с метками исправляется; без меток — «Органический
трафик». Без MODE=apply ничего не пишет в amoCRM.

    MODE=preview|apply   LIMIT=0 (0 — все)   python3 fill_sources.py
"""

import csv
import os
import sys
import time
from collections import Counter

import requests

import event_report as er

BATCH = 50
OUT = "fill_sources.csv"


def source_enums():
    """{название варианта: enum_id} поля «Источник лида»."""
    field = er.api_get(f"leads/custom_fields/{er.SOURCE_FIELD_ID}")
    return {e["value"].strip().casefold(): e["id"] for e in field["enums"]}


def plan(leads):
    """[(id, новый источник, метки, что стояло)].

    Пустое поле заполняется по меткам (без меток — «Органический трафик»),
    а заполненное, но не совпадающее с метками, исправляется на значение
    из меток.
    """
    todo = []
    for lead in leads:
        fields = er.field_map(lead)
        current = next((str(v).strip() for v in
                        (fields.get(er.SOURCE_FIELD_ID) or []) if v), "")
        utm = er.utm_values(lead)
        if current:
            source = er.expected_source(utm)
            if source and source.casefold() != current.casefold():
                todo.append((lead["id"], source, utm, current))
        else:
            source = er.fill_source(utm)
            if source:
                todo.append((lead["id"], source, utm, ""))
    return todo


def patch(items):
    for attempt in range(4):
        r = requests.patch(f"{er.BASE}/leads", headers=er.HEADERS,
                           json=items, timeout=60)
        time.sleep(er.RATE_DELAY)
        if r.status_code == 200:
            return
        if r.status_code not in (429, 500, 502, 503, 504):
            break
        time.sleep(2 ** attempt)
    # тело ответа не печатаем: журнал запуска виден посторонним
    sys.exit(f"amoCRM ответила {r.status_code}, остановка. "
             "Уже записанное перечислено в файле со статусом «записано».")


def save(todo, done):
    with open(OUT, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["Статус", "ID сделки", "Ссылка", "Было", "Новый источник",
                    *(f"utm_{k}" for k in er.UTM_KEYS)])
        for i, (lead_id, source, utm, old) in enumerate(todo):
            safe = ["'" + v if v and v[0] in "=+-@" else v for v in utm]
            w.writerow(["записано" if i < done else "не записано", lead_id,
                        f"https://{er.SUBDOMAIN}.amocrm.ru/leads/detail/{lead_id}",
                        old, source, *safe])


def main():
    if not er.SUBDOMAIN or not er.TOKEN:
        sys.exit("Задайте AMO_SUBDOMAIN и AMO_TOKEN.")
    apply = os.environ.get("MODE") == "apply"
    limit = int(os.environ.get("LIMIT") or 0)
    if limit < 0:
        sys.exit("LIMIT не может быть отрицательным.")

    todo = plan(er.paginate("leads",
                            {"filter[pipeline_id]": er.PIPELINE_ID},
                            key="leads"))
    enums = source_enums()
    missing = sorted({t[1] for t in todo if t[1].casefold() not in enums})
    if missing:
        sys.exit(f"В поле amoCRM нет вариантов: {missing}. Ничего не записано.")

    fix = sum(1 for t in todo if t[3])
    print(f"К записи: {len(todo)} (заполнить пустые {len(todo) - fix}, "
          f"исправить расхождения {fix})")
    for source, count in Counter(t[1] for t in todo).most_common():
        print(f"  {source}: {count}")

    if limit:
        todo = todo[:limit]
    done = 0
    save(todo, done)
    if not apply:
        print("Режим просмотра: в amoCRM ничего не изменено.")
        return
    try:
        for i in range(0, len(todo), BATCH):
            chunk = todo[i:i + BATCH]
            patch([{"id": lead_id, "custom_fields_values": [{
                "field_id": er.SOURCE_FIELD_ID,
                "values": [{"enum_id": enums[source.casefold()]}],
            }]} for lead_id, source, _, _ in chunk])
            done += len(chunk)
            print(f"  записано {done} из {len(todo)}")
    finally:
        save(todo, done)


if __name__ == "__main__":
    main()
