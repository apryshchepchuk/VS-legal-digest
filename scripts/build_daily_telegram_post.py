from __future__ import annotations

import logging
import os
import sys
from datetime import datetime
from html import escape
from html.parser import HTMLParser
from urllib.parse import urlsplit
from pathlib import Path
from zoneinfo import ZoneInfo

from common import ROOT_DIR, load_json, load_settings, parse_date, save_json, setup_logging


TELEGRAM_TARGET_LENGTH = 4000
TELEGRAM_MAX_LENGTH = 4096


def safe_text(value: object, fallback: str = "—") -> str:
    text = str(value or "").strip()
    return text if text else fallback


def format_iso_datetime(value: str, timezone_name: str) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""

    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return raw

    try:
        tz = ZoneInfo(timezone_name)
        if dt.tzinfo is not None:
            dt = dt.astimezone(tz)
    except Exception:
        pass

    return dt.strftime("%d.%m.%Y %H:%M")


def format_date_only(value: str) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""

    date_obj = parse_date(raw)
    if not date_obj:
        return raw

    return date_obj.strftime("%d.%m.%Y")


def structured_analysis(item: dict) -> bool:
    # Новий формат визначаємо за полями, а не за датою аналізу.
    return "key_positions" in item or "title" in item


def analysis_body(item: dict) -> list[str]:
    """Єдине джерело перевірки та формування змісту для обох форматів JSON."""
    if not structured_analysis(item):
        # Старі аналізи відтворюємо без змін: сумісність із чергою публікації.
        legacy = item.get("telegram_line")
        if not isinstance(legacy, str) or not legacy.strip():
            raise RuntimeError("Відсутній або некоректний telegram_line")
        return [legacy.strip()]

    title = item.get("title")
    summary = item.get("short_summary")
    positions = item.get("key_positions")
    if not isinstance(title, str) or not title.strip():
        raise RuntimeError("Відсутній або некоректний title")
    if not isinstance(summary, str) or not summary.strip():
        raise RuntimeError("Відсутній або некоректний short_summary")
    if not isinstance(positions, list) or any(
        not isinstance(position, str) or not position.strip() for position in positions
    ):
        raise RuntimeError("Відсутній або некоректний key_positions")

    lines = [" ".join(summary.split())]
    if len(positions) == 1:
        lines.extend(["", "Ключовий висновок:", " ".join(positions[0].split())])
    elif positions:
        lines.extend(["", "Ключові висновки:"])
        lines.extend(f"– {' '.join(position.split())}" for position in positions)
    return lines


def short_court_name(item: dict) -> str:
    names = {
        "9951": "ВП ВС",
        "9911": "КГС ВС",
        "9921": "КАС ВС",
        "9931": "КЦС ВС",
    }
    return names.get(str(item.get("court_code", "")).strip()) or safe_text(
        item.get("court_name"), ""
    )


def digest_date(value: str, timezone_name: str) -> str:
    display = format_iso_datetime(value, timezone_name)
    try:
        date = datetime.strptime(display, "%d.%m.%Y %H:%M")
    except ValueError:
        return display
    months = (
        "січня", "лютого", "березня", "квітня", "травня", "червня",
        "липня", "серпня", "вересня", "жовтня", "листопада", "грудня",
    )
    return f"{date.day} {months[date.month - 1]} {date.year} року"


class VisibleTextParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []

    def handle_data(self, data: str) -> None:
        self.parts.append(data)


def telegram_length(html_text: str) -> int:
    parser = VisibleTextParser()
    parser.feed(html_text)
    parser.close()
    return len("".join(parser.parts).encode("utf-16-le")) // 2


def build_post(
    items: list[dict],
    run_at: str,
    timezone_name: str,
    source_stream: str,
    *,
    html_mode: bool = False,
) -> str:
    def fmt(value: str, tag: str = "") -> str:
        if not html_mode:
            return value
        escaped = escape(value, quote=False)
        return f"<{tag}>{escaped}</{tag}>" if tag else escaped

    separator = "━━━━━━━━━━━━━━"
    title = (
        "⚖ Судова практика Великої Палати ВС"
        if source_stream == "vp"
        else "⚖ Судова практика Верховного Суду"
    )
    header = [fmt(title, "b")]
    if date := digest_date(run_at, timezone_name):
        header.append(fmt(date, "i"))

    blocks: list[str] = []
    for item in items:
        body = analysis_body(item)  # Валідація обох форматів.
        cause_num = safe_text(item.get("cause_num"))
        court = short_court_name(item)
        if not court and source_stream == "vp":
            court = "ВП ВС"
        decision_date = format_date_only(str(item.get("adjudication_date", "")))
        metadata = " · ".join(part for part in (court, decision_date, f"№ {cause_num}") if part)
        structured = structured_analysis(item)
        heading = " ".join(item["title"].split()) if structured else f"Справа № {cause_num}"
        parts = [fmt(heading, "b") + "\n" + fmt(metadata, "i")]
        parts.append(fmt(body[0]))
        if structured and item["key_positions"]:
            positions = item["key_positions"]
            label = "Ключовий висновок" if len(positions) == 1 else "Ключові висновки"
            parts.append(fmt(label, "b"))
            parts.extend(fmt("▸ " + " ".join(position.split())) for position in positions)

        url = safe_text(item.get("doc_url"), "")
        if url:
            parsed = urlsplit(url)
            if html_mode and parsed.scheme in ("http", "https") and parsed.hostname:
                parts.append(f'<a href="{escape(url, quote=True)}">↗ Повний текст постанови</a>')
            else:
                parts.append(fmt(f"↗ Повний текст постанови: {url}"))
        blocks.append("\n\n".join(parts))

    header_text = "\n".join(header)
    body_text = ("\n\n" + separator + "\n\n").join(blocks)
    return "\n\n".join(part for part in (header_text, body_text) if part) + "\n"


def publication_path() -> Path:
    return ROOT_DIR / "data" / "state" / "posted_doc_ids.json"


def processed_ids() -> set[str]:
    state = load_json(ROOT_DIR / "data" / "state" / "processed_doc_ids.json", default={})
    return read_ids(state.get("processed_doc_ids", []), "processed_doc_ids")


def read_ids(values, name: str) -> set[str]:
    if not isinstance(values, list) or any(not isinstance(value, str) or not value.isascii() or not value.isdecimal() for value in values):
        raise RuntimeError(f"Некоректне поле {name}")
    return {str(value).strip() for value in values}


def save_publication_state(state: dict) -> None:
    path = publication_path()
    temp = path.with_suffix(".tmp")
    save_json(temp, state)
    temp.replace(path)


def load_publication_state(*, initialize: bool = False) -> dict:
    state = load_json(publication_path(), default={})
    if not isinstance(state, dict):
        raise RuntimeError("Некоректний posted_doc_ids.json")
    posted = read_ids(state.get("posted_doc_ids", []), "posted_doc_ids")
    flight = state.get("in_flight", [])
    if len(read_ids(flight, "in_flight")) != len(flight):
        raise RuntimeError("Дублікати у in_flight")
    if posted.intersection(flight):
        raise RuntimeError("in_flight перетинається з posted_doc_ids")
    if state.get("initialized") is not True:
        if not initialize or flight:
            raise RuntimeError("Стан публікації не ініціалізовано")
        # Старий state був порожнім. Історичні аналізи не публікуємо повторно.
        if not posted:
            posted = processed_ids()
            logging.warning("Міграція: %s історичних аналізів вважаємо опублікованими; фактичну доставку не перевірено", len(posted))
        state = {"initialized": True, "posted_doc_ids": sorted(posted), "in_flight": []}
        save_publication_state(state)
    if "posted_doc_ids" not in state or "in_flight" not in state:
        raise RuntimeError("Неповний стан публікації")
    return state


def load_analysis(doc_id: str) -> dict:
    path = ROOT_DIR / "data" / "processed" / "analysis" / f"{doc_id}.json"
    item = load_json(path, default=None)
    if not isinstance(item, dict) or str(item.get("doc_id", "")) != doc_id:
        raise RuntimeError(f"Відсутній або некоректний аналіз doc_id={doc_id}")
    try:
        analysis_body(item)
    except RuntimeError as exc:
        raise RuntimeError(f"Некоректний аналіз doc_id={doc_id}: {exc}") from exc
    return item


def stream_of(item: dict) -> str:
    stream = item.get("source_stream")
    if stream in ("vp", "vs_fallback"):
        return stream
    if str(item.get("court_code", "")) == "9951":
        return "vp"
    if str(item.get("court_code", "")) in ("9911", "9921", "9931"):
        return "vs_fallback"
    raise RuntimeError(f"Невідомий source_stream для doc_id={item.get('doc_id')}")


def select_pending(state: dict, settings: dict) -> list[str]:
    pending = processed_ids() - read_ids(state["posted_doc_ids"], "posted_doc_ids")
    if not pending:
        return []
    latest = load_json(ROOT_DIR / "data" / "state" / "last_daily_analyzed_doc_ids.json", default={})
    order = {str(doc_id): i for i, doc_id in enumerate(latest.get("doc_ids", []))}
    items = [load_analysis(doc_id) for doc_id in pending]
    # Найстаріша непублікована добірка першою; порядок останнього run зберігаємо.
    items.sort(key=lambda item: (str(item.get("analyzed_at") or ""), order.get(str(item["doc_id"]), len(order)), str(item["doc_id"])))
    stream = stream_of(items[0])
    analyzed_at = str(items[0].get("analyzed_at") or "")
    key = "vs_fallback_max_docs_per_run" if stream == "vs_fallback" else "max_docs_per_run"
    limit = min(3, max(1, int(settings.get(key, 3))))
    return [str(item["doc_id"]) for item in items if stream_of(item) == stream and str(item.get("analyzed_at") or "") == analyzed_at][:limit]


def render_batch(doc_ids: list[str], settings: dict, *, html_mode: bool = False) -> str:
    items = [load_analysis(doc_id) for doc_id in doc_ids]
    if not items:
        return ""
    stream = stream_of(items[0])
    if any(stream_of(item) != stream for item in items):
        raise RuntimeError("У добірці змішані джерела")
    return build_post(items, str(items[0].get("analyzed_at") or ""), settings.get("timezone", "Europe/Kyiv"), stream, html_mode=html_mode)


def fit_publication_batch(doc_ids: list[str], settings: dict) -> tuple[list[str], int]:
    """Найбільший префікс черги в межах робочого ліміту, без обрізання тексту."""
    if not doc_ids:
        return [], 0

    for count in range(len(doc_ids), 0, -1):
        candidate_ids = doc_ids[:count]
        units = telegram_length(render_batch(candidate_ids, settings, html_mode=True).strip())
        logging.info(
            "Перевірка обсягу: %s постанов, %s/%s одиниць UTF-16",
            count, units, TELEGRAM_TARGET_LENGTH,
        )
        if units <= TELEGRAM_TARGET_LENGTH or count == 1:
            # Якщо навіть одна постанова завелика, send_to_telegram.py
            # збереже чинний fallback: одне повідомлення або повний TXT.
            return candidate_ids, units

    raise AssertionError("Недосяжний стан fit_publication_batch")


def set_pending_output(has_pending: bool) -> None:
    path = os.getenv("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"has_pending={str(has_pending).lower()}\n")


def should_skip_scheduled_run(settings: dict, *, now: datetime | None = None) -> bool:
    """Skip only scheduled runs after a confirmed publication on the local date."""
    if os.getenv("GITHUB_EVENT_NAME") != "schedule":
        return False

    state = load_json(publication_path(), default={})
    if not isinstance(state, dict):
        raise RuntimeError("Некоректний posted_doc_ids.json")
    # Не приховуємо неоднозначний результат навіть після іншої публікації сьогодні.
    if state.get("in_flight"):
        raise RuntimeError("Невизначений результат попередньої публікації. Перевірте in_flight у posted_doc_ids.json")
    if state.get("initialized") is not True:
        return False
    last_published_at = state.get("last_published_at")
    if not last_published_at:
        return False  # Сумісність зі старим state: дату не вигадуємо.
    try:
        published = datetime.fromisoformat(last_published_at)
        if published.tzinfo is None:
            raise ValueError("timezone required")
    except (TypeError, ValueError) as exc:
        raise RuntimeError("Некоректне поле last_published_at у posted_doc_ids.json") from exc
    tz = ZoneInfo(settings.get("timezone", "Europe/Kyiv"))
    local_now = datetime.now(tz) if now is None else now.astimezone(tz)
    if published > local_now:
        raise RuntimeError("last_published_at містить майбутню дату публікації")
    return published.astimezone(tz).date() == local_now.date()


def check_daily_guard() -> None:
    setup_logging()
    skip = should_skip_scheduled_run(load_settings())
    path = os.getenv("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"skip_daily={str(skip).lower()}\n")
    if skip:
        logging.info("Дайджест сьогодні вже опубліковано. Автоматичний запуск пропущено.")
    else:
        logging.info("Обмеження щоденної публікації не блокує цей запуск")


def main() -> None:
    setup_logging()
    settings = load_settings()
    state = load_publication_state(initialize=True)
    output_path = ROOT_DIR / "outputs" / "digest" / "daily_telegram_post.txt"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("", encoding="utf-8")

    if state.get("in_flight"):
        raise RuntimeError("Невизначений результат попередньої публікації. Перевірте Telegram та in_flight у posted_doc_ids.json: " + ", ".join(state["in_flight"]))
    if not settings.get("telegram_enabled", False):
        logging.info("Telegram вимкнено; нові аналізи залишатимуться у черзі")
        set_pending_output(False)
        return

    doc_ids = select_pending(state, settings)
    if not doc_ids:
        logging.info("Немає неопублікованих аналізів")
        set_pending_output(False)
        return

    selected_ids = doc_ids
    doc_ids, telegram_units = fit_publication_batch(selected_ids, settings)
    deferred_ids = selected_ids[len(doc_ids):]
    if deferred_ids:
        logging.info(
            "Відкладено до наступної публікації %s аналізів: %s",
            len(deferred_ids), ", ".join(deferred_ids),
        )
    post_text = render_batch(doc_ids, settings)
    logging.info(
        "Обсяг дайджесту: %s/%s одиниць UTF-16 (робочий ліміт %s)",
        telegram_units, TELEGRAM_MAX_LENGTH, TELEGRAM_TARGET_LENGTH,
    )
    if telegram_units > TELEGRAM_MAX_LENGTH:
        logging.warning("Навіть одна постанова перевищує ліміт Telegram; збережено повний текст для штатного TXT fallback")
    output_path.write_text(post_text, encoding="utf-8")
    # Workflow зобов'язаний закомітити цей стан ДО виклику Telegram.
    state["in_flight"] = doc_ids
    save_publication_state(state)
    set_pending_output(True)
    logging.info("Підготовлено %s аналізів до публікації: %s", len(doc_ids), ", ".join(doc_ids))


if __name__ == "__main__":
    if sys.argv[1:] == ["--check-daily-guard"]:
        check_daily_guard()
    elif not sys.argv[1:]:
        main()
    else:
        raise SystemExit("Usage: build_daily_telegram_post.py [--check-daily-guard]")
