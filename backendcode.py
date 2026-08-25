import json
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta
from hashlib import sha1
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

try:
    from playwright.sync_api import sync_playwright
except Exception:  # pragma: no cover
    sync_playwright = None


def load_dotenv_file() -> None:
    base_path = Path(__file__).resolve().parent
    env_path = base_path / ".env"
    if not env_path.exists():
        env_path = base_path / ".env.example"
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_dotenv_file()

BOOKMYSHOW_URL = os.getenv(
    "BOOKMYSHOW_URL",
    "https://in.bookmyshow.com/movies/hyderabad/toxic-a-fairy-tale-for-grown-ups/ET00378770",
)
CITY = os.getenv("CITY", "Hyderabad")
TARGET_CINEMA = os.getenv("TARGET_CINEMA", "")
TARGET_LANGUAGE = os.getenv("TARGET_LANGUAGE", "Kannada,Telugu")
SUPPORTED_LANGUAGES = {"kannada", "telugu"}
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "761821742")
CHECK_INTERVAL_SECONDS = int(os.getenv("CHECK_INTERVAL_SECONDS", "60"))
NOTIFY_INTERVAL_SECONDS = int(os.getenv("NOTIFY_INTERVAL_SECONDS", "3600"))

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "availability.db"
LOG_FORMAT = "%(asctime)s - %(levelname)s - %(message)s"

logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger("bookmyshow_monitor")


def load_config() -> Dict[str, Any]:
    return {
        "bookmyshow_url": os.getenv("BOOKMYSHOW_URL", BOOKMYSHOW_URL),
        "city": os.getenv("CITY", CITY),
        "target_cinema": os.getenv("TARGET_CINEMA", TARGET_CINEMA),
        "target_language": os.getenv("TARGET_LANGUAGE", TARGET_LANGUAGE),
        "telegram_chat_id": os.getenv("TELEGRAM_CHAT_ID", TELEGRAM_CHAT_ID),
        "check_interval_seconds": int(os.getenv("CHECK_INTERVAL_SECONDS", str(CHECK_INTERVAL_SECONDS))),
        "notify_interval_seconds": int(os.getenv("NOTIFY_INTERVAL_SECONDS", str(NOTIFY_INTERVAL_SECONDS))),
    }


def normalize_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (int, float)):
        return str(value)
    text = str(value).strip()
    return " ".join(text.split())


def parse_target_languages(value: str) -> List[str]:
    return [language.strip().lower() for language in value.split(",") if language.strip()]


def get_next_day_date(reference: Optional[datetime] = None) -> str:
    today = (reference or datetime.now()).astimezone()
    target_date = today + timedelta(days=1)
    return target_date.strftime("%d %b %Y")


class ShowRecord:
    def __init__(
        self,
        movie_name: str,
        cinema: str,
        date: str,
        show_time: str,
        format_name: str,
        booking_status: str,
        seat_availability: str,
        booking_url: str,
        raw: Optional[Dict[str, Any]] = None,
        city: str = "",
        language: str = "",
    ):
        self.movie_name = normalize_text(movie_name)
        self.cinema = normalize_text(cinema)
        self.date = normalize_text(date)
        self.show_time = normalize_text(show_time)
        self.format_name = normalize_text(format_name)
        self.booking_status = normalize_text(booking_status)
        self.seat_availability = normalize_text(seat_availability)
        self.booking_url = normalize_text(booking_url)
        self.raw = raw or {}
        self.city = normalize_text(city)
        self.language = normalize_text(language)

    @property
    def event_id(self) -> str:
        payload = {
            "movie": self.movie_name,
            "cinema": self.cinema,
            "date": self.date,
            "show_time": self.show_time,
            "format": self.format_name,
            "language": self.language,
            "booking_status": self.booking_status,
            "seat_availability": self.seat_availability,
        }
        return sha1(json.dumps(payload, sort_keys=True).encode("utf-8")).hexdigest()

    def matches_target(self, target_cinema: str, target_language: str = "") -> bool:
        cinema_matches = True
        if not target_cinema:
            cinema_matches = True
        else:
            target = target_cinema.lower()
            cinema_matches = target in self.cinema.lower() or self.cinema.lower().startswith(target)

        target_languages = parse_target_languages(target_language)
        language_matches = not target_languages or any(
            language in self.language.lower() for language in target_languages
        )
        return cinema_matches and language_matches

    def as_dict(self) -> Dict[str, str]:
        return {
            "movie_name": self.movie_name,
            "cinema": self.cinema,
            "date": self.date,
            "show_time": self.show_time,
            "format": self.format_name,
            "booking_status": self.booking_status,
            "seat_availability": self.seat_availability,
            "booking_url": self.booking_url,
            "city": self.city,
            "language": self.language,
        }


def init_database() -> None:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sent_events (
            event_id TEXT PRIMARY KEY,
            event_type TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS monitor_state (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
        """
    )
    conn.commit()
    conn.close()


def read_monitor_state(key: str) -> Optional[str]:
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute("SELECT value FROM monitor_state WHERE key = ?", (key,)).fetchone()
    conn.close()
    return row[0] if row else None


def write_monitor_state(key: str, value: str) -> None:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT OR REPLACE INTO monitor_state (key, value) VALUES (?, ?)",
        (key, value),
    )
    conn.commit()
    conn.close()


def event_already_sent(event_id: str) -> bool:
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute("SELECT 1 FROM sent_events WHERE event_id = ?", (event_id,)).fetchone()
    conn.close()
    return row is not None


def save_event(event_id: str, event_type: str, payload: Dict[str, Any]) -> None:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT OR REPLACE INTO sent_events (event_id, event_type, payload) VALUES (?, ?, ?)",
        (event_id, event_type, json.dumps(payload, sort_keys=True)),
    )
    conn.commit()
    conn.close()


def ensure_telegram_token() -> str:
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        logger.warning("TELEGRAM_BOT_TOKEN is not set. Telegram notifications will be skipped.")
    return token or ""


def send_telegram_message(message: str, chat_id: str = None) -> bool:
    token = ensure_telegram_token()
    if not token:
        return False
    chat_id = chat_id or TELEGRAM_CHAT_ID or os.getenv("TELEGRAM_CHAT_ID")
    if not chat_id:
        logger.warning("TELEGRAM_CHAT_ID is not set. Telegram notification skipped.")
        return False
    payload = {"chat_id": chat_id, "text": message, "parse_mode": "HTML"}
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        response = requests.post(url, data=payload, timeout=20)
        response.raise_for_status()
        result = response.json()
        if not result.get("ok"):
            logger.error("Telegram API rejected message: %s", result)
            return False
        logger.info("Telegram notification sent")
        return True
    except Exception:
        logger.exception("Failed to send Telegram message")
        return False


def build_telegram_url(raw_url: str) -> str:
    if not raw_url:
        return ""
    raw_url = raw_url.strip()
    if raw_url.startswith("http://") or raw_url.startswith("https://"):
        return raw_url
    if raw_url.startswith("/"):
        return urljoin("https://in.bookmyshow.com", raw_url)
    return raw_url


def build_event_booking_url(city: str, language: str, event_code: str) -> str:
    movie_slug = "toxic-a-fairy-tale-for-grown-ups"
    return (
        f"https://in.bookmyshow.com/movies/{city.lower()}/"
        f"{movie_slug}-{language.lower()}/{event_code}"
    )


def fetch_bookmyshow_page(url: str) -> str:
    logger.info("Checking BookMyShow: %s", url)
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
        "Accept-Language": "en-IN,en;q=0.9",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    }
    try:
        response = requests.get(url, headers=headers, timeout=25)
        html = response.text
        if response.status_code == 403 or "Attention Required" in html or "Cloudflare" in html:
            raise RuntimeError("BookMyShow blocked direct HTTP access; falling back to Playwright.")
        if html.strip():
            logger.info("HTTP fetch succeeded for BookMyShow page")
            return html
    except Exception as exc:
        logger.warning("HTTP fetch failed or blocked: %s", exc)

    if sync_playwright is None:
        logger.warning("Playwright not installed; continuing without browser fallback.")
        return ""

    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            context = browser.new_context(
                viewport={"width": 1440, "height": 1100},
                user_agent=headers["User-Agent"],
                locale="en-IN",
                java_script_enabled=True,
            )
            page = context.new_page()
            page.goto(url, wait_until="networkidle", timeout=90000)
            time.sleep(3)
            html = page.content()
            logger.info("Playwright page load completed for BookMyShow")
            context.close()
            browser.close()
            return html
    except Exception:
        logger.exception("Playwright fallback failed")
        return ""


def json_value_from_text(text: str) -> List[Dict[str, Any]]:
    candidates: List[Dict[str, Any]] = []
    if not text:
        return candidates

    def walk(obj: Any, path: str = "") -> None:
        if isinstance(obj, dict):
            keys = {normalize_text(k).lower(): k for k in obj.keys()}
            if any(key in keys for key in ["cinema", "theatre", "venue", "showtime", "show_time", "date", "bookingstatus", "bookstatus", "booked", "url", "bookingurl", "seatavailability", "seatinfo"]):
                candidates.append(obj)
            for key, value in obj.items():
                walk(value, f"{path}.{key}")
        elif isinstance(obj, list):
            for item in obj:
                walk(item, path)

    patterns = [
        r"window\.__INITIAL_STATE__\s*=\s*(\{.*?\});",
        r"__INITIAL_STATE__\s*=\s*(\{.*?\});",
        r"\b\{\s*\"movie\"\s*:\s*\{.*?\}\s*\}\b",
        r"\b\{\s*\"cinema\"\s*:\s*\{.*?\}\s*\}\b",
    ]
    for pattern in patterns:
        matches = re.findall(pattern, text, flags=re.DOTALL)
        for match in matches:
            try:
                value = json.loads(match)
                walk(value)
            except Exception:
                continue

    for script in re.findall(r"<script[^>]*type=['\"]application/ld\+json['\"][^>]*>(.*?)</script>", text, re.DOTALL | re.IGNORECASE):
        try:
            value = json.loads(script)
            walk(value)
        except Exception:
            try:
                value = json.loads(script.replace("\n", ""))
                walk(value)
            except Exception:
                continue

    return candidates


def parse_datetime_tokens(text: str) -> List[str]:
    matches = re.findall(r"\b\d{1,2}\s(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s\d{4}\b", text, flags=re.IGNORECASE)
    return matches


def parse_time_tokens(text: str) -> List[str]:
    return re.findall(r"\b\d{1,2}:\d{2}\s?(?:AM|PM)\b", text, flags=re.IGNORECASE)


def build_show_record_from_candidate(raw: Dict[str, Any], movie_name: str, city: str) -> Optional[ShowRecord]:
    candidate = raw if isinstance(raw, dict) else {}
    if not isinstance(candidate, dict):
        return None

    def pick(*keys: str) -> Any:
        lower_map = {normalize_text(k).lower(): k for k in candidate.keys()}
        for key in keys:
            key_norm = key.lower()
            if key_norm in lower_map:
                return candidate[lower_map[key_norm]]
        for key, value in candidate.items():
            key_norm = normalize_text(key).lower()
            if key_norm in {k.lower() for k in keys}:
                return value
        return None

    cinema = pick("cinema", "cinemaName", "theatreName", "theatre", "venueName", "venue", "name")
    show_time = pick("showTime", "show_time", "time", "startTime", "showtime")
    date = pick("date", "showDate", "day", "eventDate")
    format_name = pick("format", "screenFormat", "movieFormat", "type")
    booking_status = pick("bookingStatus", "availabilityStatus", "status", "bookable")
    seat_availability = pick("seatAvailability", "availableSeats", "seatStatus", "seats", "seatsAvailable")
    booking_url = pick("bookingUrl", "url", "bookUrl", "link")
    language = pick("language", "lang", "movieLanguage", "showLanguage", "audioLanguage")

    if not cinema and not show_time and not date:
        return None

    cinema = normalize_text(cinema or TARGET_CINEMA)
    if not show_time:
        show_time = "Unknown"
    if not date:
        date = get_next_day_date()
    if not format_name:
        format_name = "Unknown"
    if not booking_status:
        booking_status = "Unknown"
    if not seat_availability:
        seat_availability = "Unknown"
    if not booking_url:
        booking_url = ""
    if not language:
        language = "Unknown"

    booking_status_norm = normalize_text(booking_status).lower()
    if booking_status_norm in {"not available", "sold out", "unavailable", "booking closed", "closed", "notbookable", "blocked"}:
        booking_status = "Not Available"
    elif booking_status_norm in {"bookable", "book now", "booking open", "available", "open", "yes", "true"}:
        booking_status = "Booking Open"
    elif booking_status_norm in {"unknown", "na", "", "none"}:
        booking_status = "Unknown"

    seat_norm = normalize_text(seat_availability).lower()
    if seat_norm in {"available", "open", "bookable"}:
        seat_availability = "Available"
    elif seat_norm in {"not available", "sold out", "unavailable"}:
        seat_availability = "Unavailable"
    elif not seat_availability:
        seat_availability = "Unknown"

    return ShowRecord(
        movie_name=movie_name,
        cinema=cinema,
        date=date,
        show_time=show_time,
        format_name=format_name,
        booking_status=booking_status,
        seat_availability=seat_availability,
        booking_url=build_telegram_url(str(booking_url)),
        raw=candidate,
        city=city,
        language=language,
    )


def extract_shows(html_text: str, movie_name: str, city: str) -> List[ShowRecord]:
    if not html_text:
        return []

    records: List[ShowRecord] = []
    seen_ids = set()
    soup = BeautifulSoup(html_text, "html.parser")
    page_text = " ".join(
        el.get_text(" ", strip=True) for el in soup.find_all(["h1", "h2", "h3", "p", "span", "div", "li", "a", "button"]) if el.get_text(" ", strip=True)
    )
    page_text = (page_text + " " + html_text).replace("\n", " ")
    for candidate in json_value_from_text(page_text):
        record = build_show_record_from_candidate(candidate, movie_name, city)
        if record and record.cinema and record.show_time:
            if record.event_id not in seen_ids:
                seen_ids.add(record.event_id)
                records.append(record)

    language_events = re.findall(
        r'"eventCode"\s*:\s*"(ET\d+)".{0,300}?"language"\s*:\s*"(Kannada|Telugu)"',
        html_text,
        flags=re.IGNORECASE | re.DOTALL,
    )
    for event_code, language in language_events:
        record = ShowRecord(
            movie_name=movie_name,
            cinema="Any theatre",
            date=get_next_day_date(),
            show_time="See BookMyShow",
            format_name="Available",
            booking_status="Booking Open",
            seat_availability="Available",
            booking_url=build_event_booking_url(city, language, event_code),
            city=city,
            language=language,
        )
        if record.event_id not in seen_ids:
            seen_ids.add(record.event_id)
            records.append(record)

    for cinema_name in re.findall(r"([A-Za-z].*?(?:Cinemas|Cinema)[A-Za-z0-9\s:.-]*)", html_text, flags=re.IGNORECASE):
        cinema = normalize_text(cinema_name)
        if not cinema:
            continue
        for time_value in parse_time_tokens(html_text):
            record = ShowRecord(
                movie_name=movie_name,
                cinema=cinema,
                date=get_next_day_date(),
                show_time=time_value,
                format_name="Unknown",
                booking_status="Unknown",
                seat_availability="Unknown",
                booking_url="",
                city=city,
                language="Unknown",
            )
            if record.event_id not in seen_ids:
                seen_ids.add(record.event_id)
                records.append(record)

    for time_value in parse_time_tokens(html_text):
        if any(keyword in html_text.lower() for keyword in ["allu", "hyderabad", "bookmyshow"]):
            record = ShowRecord(
                movie_name=movie_name,
                cinema=TARGET_CINEMA or "Unknown Cinema",
                date=get_next_day_date(),
                show_time=time_value,
                format_name="Unknown",
                booking_status="Unknown",
                seat_availability="Unknown",
                booking_url="",
                city=city,
                language="Unknown",
            )
            if record.event_id not in seen_ids:
                seen_ids.add(record.event_id)
                records.append(record)

    return records


def filter_target_cinema(
    shows: Iterable[ShowRecord], target_cinema: str, target_language: str = ""
) -> List[ShowRecord]:
    filtered = []
    for show in shows:
        if show.matches_target(target_cinema, target_language):
            filtered.append(show)
    return filtered


def detect_new_events(current_shows: List[ShowRecord], previous_shows: List[ShowRecord]) -> List[Tuple[str, ShowRecord]]:
    previous_map = {show.event_id: show for show in previous_shows}
    events: List[Tuple[str, ShowRecord]] = []

    for show in current_shows:
        if show.event_id not in previous_map:
            events.append(("new_show", show))
            continue

        previous = previous_map[show.event_id]
        if show.booking_status != previous.booking_status:
            events.append(("booking_status_changed", show))
        elif show.seat_availability != previous.seat_availability:
            events.append(("seat_availability_changed", show))

    return events


def format_booking_message(show: ShowRecord) -> str:
    lines = [
        "🎟️ TOXIC BOOKING OPEN!",
        "",
        f"🎬 {show.movie_name}",
        f"📍 {show.city}",
        f"🏢 {show.cinema}",
        f"🗣️ {show.language}",
        f"📅 {show.date}",
        f"🕐 {show.show_time}",
        f"🎞️ {show.format_name}",
        "",
        "✅ Tickets are now available for booking!",
    ]
    if show.booking_url:
        lines.extend(["", f"🔗 Book Now: {show.booking_url}"])
    return "\n".join(lines)


def format_new_show_message(show: ShowRecord) -> str:
    lines = [
        "🆕 NEW SHOW ADDED!",
        "",
        f"🎬 {show.movie_name}",
        f"🏢 {show.cinema}",
        f"🗣️ {show.language}",
        f"📅 {show.date}",
        f"🕐 {show.show_time}",
        f"🎞️ {show.format_name}",
        "",
        f"🎟️ {show.booking_status}",
    ]
    if show.booking_url:
        lines.extend(["", f"🔗 Book Now: {show.booking_url}"])
    return "\n".join(lines)


def format_seat_message(show: ShowRecord) -> str:
    lines = [
        "💺 SEATS AVAILABLE!",
        "",
        f"🎬 {show.movie_name}",
        f"🏢 {show.cinema}",
        f"🗣️ {show.language}",
        f"📅 {show.date}",
        f"🕐 {show.show_time}",
        f"🎞️ {show.format_name}",
        "",
        f"🟢 {show.booking_status}",
    ]
    if show.booking_url:
        lines.extend(["", f"🔗 Book Now: {show.booking_url}"])
    return "\n".join(lines)


class BookMyShowMonitor:
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.last_snapshot: List[ShowRecord] = []
        self.check_interval_seconds = int(config.get("check_interval_seconds", CHECK_INTERVAL_SECONDS))
        self.notify_interval_seconds = int(config.get("notify_interval_seconds", NOTIFY_INTERVAL_SECONDS))
        self.last_availability_notification = 0.0
        self.movie_name = "Toxic: A Fairy Tale for Grown-Ups"
        self.url = config.get("bookmyshow_url", BOOKMYSHOW_URL)
        self.city = config.get("city", CITY)
        self.target_cinema = config.get("target_cinema", TARGET_CINEMA)
        self.target_language = normalize_text(config.get("target_language", TARGET_LANGUAGE))
        selected_languages = parse_target_languages(self.target_language)
        if any(language not in SUPPORTED_LANGUAGES for language in selected_languages):
            raise ValueError("TARGET_LANGUAGE must contain only Kannada and/or Telugu")
        init_database()

    def startup_notification(self) -> None:
        key = "startup_notification_sent"
        if read_monitor_state(key) == "1":
            return
        message = (
            "🤖 BookMyShow Monitor Started\n\n"
            f"🎬 Movie: {self.movie_name}\n"
            f"📍 {self.city}\n"
            f"🏢 Cinema: {self.target_cinema or 'Any theatre'}\n"
            f"🗣️ Language: {self.target_language}\n\n"
            "⏱️ Checking every 60 seconds.\n\n"
            "I will notify you when:\n"
            "• Booking opens\n"
            "• New shows appear\n"
            "• Seat availability changes"
        )
        if send_telegram_message(message):
            write_monitor_state(key, "1")

    def fetch_and_extract_shows(self) -> List[ShowRecord]:
        html_text = fetch_bookmyshow_page(self.url)
        if not html_text:
            return []
        shows = extract_shows(html_text, self.movie_name, self.city)
        if not shows:
            logger.info("No show candidates found in page payload")
            return []
        filtered = filter_target_cinema(shows, self.target_cinema, self.target_language)
        logger.info(
            "Found %d shows for %s in %s after filtering",
            len(filtered),
            self.target_cinema or "any theatre",
            self.target_language,
        )
        return filtered

    def emit_event(self, event_type: str, show: ShowRecord) -> None:
        event_id = show.event_id
        if event_already_sent(event_id):
            logger.info("Skipping duplicate event: %s", event_id)
            return

        if event_type == "new_show":
            message = format_new_show_message(show)
        elif event_type == "seat_availability_changed":
            message = format_seat_message(show)
        else:
            message = format_booking_message(show)

        if send_telegram_message(message):
            save_event(event_id, event_type, show.as_dict())
            logger.info("Saved event %s (%s)", event_id, event_type)

    def emit_availability_reminder(self, shows: List[ShowRecord]) -> None:
        message = [
            "🎟️ TOXIC BOOKING AVAILABLE",
            "",
            f"🎬 {self.movie_name}",
            f"📍 {self.city}",
            f"🏢 {self.target_cinema or 'Any theatre'}",
            f"🗣️ {self.target_language}",
            "",
            f"Found {len(shows)} bookable Kannada/Telugu option(s):",
            "",
        ]
        for show in shows:
            message.extend([f"• {show.language} - {show.booking_url}"])
        if send_telegram_message("\n".join(message)):
            self.last_availability_notification = time.time()

    def monitor_cycle(self) -> None:
        try:
            current_shows = self.fetch_and_extract_shows()
            if not current_shows:
                logger.info("No new availability")
                self.last_snapshot = current_shows
                return

            events = detect_new_events(current_shows, self.last_snapshot)
            if not events:
                logger.info("No new availability")
            else:
                logger.info("Detected %d change(s)", len(events))
                for event_type, show in events:
                    logger.info("Event detected: %s - %s %s %s", event_type, show.cinema, show.date, show.show_time)
                    self.emit_event(event_type, show)

            if time.time() - self.last_availability_notification >= self.notify_interval_seconds:
                self.emit_availability_reminder(current_shows)

            self.last_snapshot = current_shows
        except Exception:
            logger.exception("Unhandled exception in monitoring cycle")

    def run(self) -> None:
        logger.info("Starting BookMyShow monitor")
        self.startup_notification()
        while True:
            self.monitor_cycle()
            time.sleep(self.check_interval_seconds)


def main() -> None:
    config = load_config()
    monitor = BookMyShowMonitor(config)
    monitor.run()


if __name__ == "__main__":
    main()


if __name__ == "__main__":
    main()
