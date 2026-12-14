"""ROE light bot v3.2: address-scoped building sensor. Credentials come from environment."""
import asyncio
import contextlib
import functools
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import shutil
import sqlite3
import time
import unicodedata
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse, parse_qs, urljoin
from zoneinfo import ZoneInfo

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError, TelegramRetryAfter, TelegramServerError, TelegramMigrateToChat
from aiogram.types import Message, CallbackQuery, ChatMemberUpdated, InlineKeyboardButton, InlineKeyboardMarkup, BotCommand, BotCommandScopeAllGroupChats, MessageEntity
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from admin_users import RestrictedDelivery

load_dotenv()
TZ = ZoneInfo("Europe/Kyiv")
URL = "https://www.roe.vsei.ua/disconnections/"
SUBQUEUES = tuple(f"{i}.{j}" for i in range(1, 7) for j in (1, 2))
NOTICES = (5, 10, 30)
MAX_PLACES, CHECK_SECONDS, STALE_SECONDS, REPORT_TTL = 5, 300, 900, 600
DATA_DIR = Path(os.getenv("DATA_DIR", "/var/data" if Path("/var/data").is_dir() else "data"))
LEGACY_FILE = Path(os.getenv("STATE_FILE", str(DATA_DIR / "state.json")))
ADMIN_ID = int(os.getenv("ADMIN_ID", "0") or "0")
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
BOT_NAME = os.getenv("BOT_NAME", "Світло Рівненщини")
ABOUT = "Бот для сповіщень про відключення та відновлення електроенергії за вашою підчергою."
DONATION_URL = os.getenv("DONATION_URL", "https://send.monobank.ua/jar/3bqEWHMcDB").strip()
log = logging.getLogger("light-bot")
def now_ts(): return int(time.time())
def local_time(ts=None): return datetime.fromtimestamp(ts if ts is not None else time.time(), TZ)
def jdump(value): return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
def stamp(ts): return local_time(ts).strftime("%d.%m %H:%M") if ts else "ще не перевірено"

class Store:
    def __init__(self, directory=DATA_DIR, legacy=LEGACY_FILE):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.path = self.directory / "bot.sqlite3"
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout=5000")
        if self.one("SELECT name FROM sqlite_master WHERE type='table' AND name='users'") and not self.get_meta('address_night_v30'):
            self.backup()  # Preserve all existing data before adding community-report tables.
        if self.one("SELECT name FROM sqlite_master WHERE type='table' AND name='users'") and not self.one("SELECT name FROM sqlite_master WHERE type='table' AND name='group_addresses'"):
            self.backup()
        self.conn.executescript("""
        CREATE TABLE IF NOT EXISTS group_addresses(chat_id INTEGER PRIMARY KEY,
          settlement TEXT NOT NULL,street TEXT NOT NULL,house TEXT NOT NULL,
          source_url TEXT NOT NULL,source_note TEXT NOT NULL,confirmed INTEGER NOT NULL);

        CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS users(chat_id INTEGER PRIMARY KEY,created INTEGER NOT NULL,
          blocked INTEGER NOT NULL DEFAULT 0,subscribed INTEGER NOT NULL DEFAULT 1,selected INTEGER,name TEXT NOT NULL DEFAULT '');
        CREATE TABLE IF NOT EXISTS places(id INTEGER PRIMARY KEY AUTOINCREMENT,
          chat_id INTEGER NOT NULL REFERENCES users(chat_id),name TEXT NOT NULL,sq TEXT NOT NULL,
          notices TEXT NOT NULL DEFAULT '[10]',enabled INTEGER NOT NULL DEFAULT 1,
          updates INTEGER NOT NULL DEFAULT 1,off_alert INTEGER NOT NULL DEFAULT 1,on_alert INTEGER NOT NULL DEFAULT 1);
        CREATE INDEX IF NOT EXISTS places_chat ON places(chat_id);
        CREATE TABLE IF NOT EXISTS place_addresses(place_id INTEGER PRIMARY KEY REFERENCES places(id) ON DELETE CASCADE,
          settlement TEXT NOT NULL,street TEXT NOT NULL,house TEXT NOT NULL,source_url TEXT NOT NULL,
          source_note TEXT NOT NULL,confirmed INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS address_catalog(id TEXT PRIMARY KEY,scope TEXT NOT NULL,community TEXT NOT NULL,
          settlements TEXT NOT NULL,details TEXT NOT NULL,sq TEXT NOT NULL,source_url TEXT NOT NULL,page INTEGER NOT NULL,
          town_search TEXT NOT NULL,street_search TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS schedules(sq TEXT PRIMARY KEY,payload TEXT NOT NULL,fetched INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY AUTOINCREMENT,chat_id INTEGER NOT NULL,kind TEXT NOT NULL,
          payload TEXT NOT NULL,dedupe TEXT NOT NULL UNIQUE,place_id INTEGER,event_ts INTEGER,notice INTEGER,
          status TEXT NOT NULL DEFAULT 'pending',attempts INTEGER NOT NULL DEFAULT 0,due INTEGER NOT NULL,
          expires INTEGER NOT NULL,sent INTEGER,error TEXT,created INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS outbox_due ON outbox(status,due,id);
        CREATE TABLE IF NOT EXISTS reports(chat_id INTEGER NOT NULL,sq TEXT NOT NULL,is_on INTEGER NOT NULL,
          created INTEGER NOT NULL,PRIMARY KEY(chat_id,sq));
        CREATE TABLE IF NOT EXISTS light_periods(sq TEXT PRIMARY KEY,payload TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS light_votes(chat_id INTEGER NOT NULL,sq TEXT NOT NULL,period_key TEXT NOT NULL,
          is_on INTEGER NOT NULL,created INTEGER NOT NULL,PRIMARY KEY(chat_id,sq));
        CREATE INDEX IF NOT EXISTS light_votes_period ON light_votes(sq,period_key,created);
        CREATE TABLE IF NOT EXISTS sessions(chat_id INTEGER PRIMARY KEY,kind TEXT NOT NULL,payload TEXT NOT NULL,expires INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS drafts(token TEXT PRIMARY KEY,chat_id INTEGER NOT NULL,target TEXT NOT NULL,text TEXT NOT NULL,expires INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS ui_cards(chat_id INTEGER PRIMARY KEY,message_id INTEGER,revision TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS feedback(id INTEGER PRIMARY KEY AUTOINCREMENT,chat_id INTEGER NOT NULL,text TEXT NOT NULL,created INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS growth_days(day TEXT PRIMARY KEY,start_total INTEGER NOT NULL,start_active INTEGER NOT NULL,end_total INTEGER NOT NULL,end_active INTEGER NOT NULL,partial INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS growth_events(day TEXT NOT NULL,person TEXT NOT NULL,kind TEXT NOT NULL,PRIMARY KEY(day,person,kind));
        CREATE TABLE IF NOT EXISTS growth_activated(person TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS group_subscriptions(chat_id INTEGER PRIMARY KEY,sq TEXT NOT NULL,
          notices TEXT NOT NULL DEFAULT '[10]',enabled INTEGER NOT NULL DEFAULT 1,
          updates INTEGER NOT NULL DEFAULT 1,off_alert INTEGER NOT NULL DEFAULT 0,
          on_alert INTEGER NOT NULL DEFAULT 0,blocked INTEGER NOT NULL DEFAULT 0,
          revision INTEGER NOT NULL DEFAULT 1,thread_id INTEGER,created INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS group_registry(chat_id INTEGER PRIMARY KEY,title TEXT NOT NULL DEFAULT '',
          is_forum INTEGER NOT NULL DEFAULT 0,active INTEGER NOT NULL DEFAULT 1);
        CREATE TABLE IF NOT EXISTS group_topics(chat_id INTEGER NOT NULL,thread_id INTEGER NOT NULL,title TEXT NOT NULL,
          PRIMARY KEY(chat_id,thread_id));
        """)
        self.run("INSERT OR IGNORE INTO group_registry(chat_id,active,is_forum) SELECT chat_id,1-blocked,CASE WHEN thread_id IS NULL THEN 0 ELSE 1 END FROM group_subscriptions")
        from admin_users import prepare
        prepare(self)
        try:
            self.migrate(legacy)
            # Public Telegram names are not needed for notifications.
            self.run("UPDATE users SET name='' WHERE name<>''")
            self.init_growth()
            if not self.get_meta('text_release_v25'): self.set_meta('text_release_v25','1')
            if not self.get_meta('private_group_settings_v27'): self.set_meta('private_group_settings_v27','1')
            if not self.get_meta('community_light_v29'): self.set_meta('community_light_v29','1')
            if not self.get_meta('address_night_v30'): self.set_meta('address_night_v30','1')
            self.import_address_catalog()
        except Exception:
            self.conn.close()
            raise
    def all(self, sql, params=()): return [dict(r) for r in self.conn.execute(sql, params).fetchall()]
    def import_address_catalog(self):
        path=Path(__file__).with_name('address_catalog.json')
        try:
            if not path.is_file() or path.stat().st_size>8*1024*1024: return
            raw=path.read_bytes();digest=hashlib.sha256(raw).hexdigest()
            if self.get_meta('address_catalog_hash')==digest: return
            data=json.loads(raw)
            entries=data['entries']
            if data.get('version')!=1 or not 10<=len(entries)<=10000: raise ValueError('Invalid address catalog')
            rows=[]
            for r in entries:
                if r['sq'] not in SUBQUEUES or r['scope'] not in ('city','region') or not valid_address_source(r['source']):
                    raise ValueError('Invalid address entry')
                if not re.fullmatch('[0-9a-f]{16}',r['id']) or len(r['details'])>12000 or len(r['settlements'])>2000:
                    raise ValueError('Oversized address entry')
                rows.append((r['id'],r['scope'],r['community'],r['settlements'],r['details'],r['sq'],r['source'],int(r['page']),
                             address_normalize(r['settlements']),address_normalize(r['details'])))
            with self.conn:
                self.conn.execute('DELETE FROM address_catalog')
                self.conn.executemany('INSERT INTO address_catalog VALUES(?,?,?,?,?,?,?,?,?,?)',rows)
                for key,value in (('address_catalog_hash',digest),('address_catalog_date',data['updated']),('address_catalog_sources',jdump(data['sources']))):
                    self.conn.execute('INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',(key,value))
        except (OSError,ValueError,KeyError,TypeError,sqlite3.Error):
            log.exception('Address catalog import failed; previous directory preserved')
    def one(self, sql, params=()):
        r = self.conn.execute(sql, params).fetchone()
        return dict(r) if r else None
    def run(self, sql, params=()):
        with self.conn: return self.conn.execute(sql, params)
    def get_meta(self, key, default=None):
        r = self.one("SELECT value FROM meta WHERE key=?", (key,))
        return r["value"] if r else default
    def set_meta(self, key, value):
        self.run("INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))
    def growth_person(self,cid):
        return hmac.new(self.get_meta("growth_salt").encode(),str(cid).encode(),hashlib.sha256).hexdigest()
    def growth_state(self,cid):
        u=self.one("SELECT subscribed,blocked FROM users WHERE chat_id=?",(cid,))
        if not u: return None
        p=self.one("SELECT id FROM places WHERE chat_id=? AND enabled=1 AND (updates=1 OR ((off_alert=1 OR on_alert=1) AND notices<>'[]')) LIMIT 1",(cid,))
        return {**u,"active":bool(u["subscribed"] and not u["blocked"] and p)}
    def growth_counts(self):
        total=self.one("SELECT COUNT(*) n FROM users")["n"]
        active=self.one("SELECT COUNT(*) n FROM users u WHERE u.subscribed=1 AND u.blocked=0 AND EXISTS(SELECT 1 FROM places p WHERE p.chat_id=u.chat_id AND p.enabled=1 AND (p.updates=1 OR ((p.off_alert=1 OR p.on_alert=1) AND p.notices<>'[]')))")["n"]
        return total,active
    def init_growth(self):
        if not self.get_meta("growth_started"):
            with self.conn:
                self.conn.execute("INSERT INTO meta VALUES('growth_salt',?)",(secrets.token_hex(32),))
                self.conn.execute("INSERT INTO meta VALUES('growth_started',?)",(str(now_ts()),))
                for u in self.all("SELECT chat_id FROM users"):
                    if self.growth_state(u["chat_id"])["active"]:
                        self.conn.execute("INSERT OR IGNORE INTO growth_activated VALUES(?)",(self.growth_person(u["chat_id"]),))
        self.growth_day()
    def growth_day(self):
        day=local_time().strftime("%Y-%m-%d")
        if not self.one("SELECT day FROM growth_days WHERE day=?",(day,)):
            previous=self.one("SELECT * FROM growth_days ORDER BY day DESC LIMIT 1")
            total,active=self.growth_counts()
            start_total,start_active=(previous["end_total"],previous["end_active"]) if previous else (total,active)
            partial=int(day==local_time(int(self.get_meta("growth_started"))).strftime("%Y-%m-%d"))
            self.run("INSERT OR IGNORE INTO growth_days VALUES(?,?,?,?,?,?)",(day,start_total,start_active,total,active,partial))
        return day
    def growth_finish(self,cid,before):
        day=self.growth_day()
        after=self.growth_state(cid)
        person=self.growth_person(cid)
        kinds=[]
        if before is None and after is not None: kinds.append("new")
        if before is not None and after is None: kinds.append("deleted")
        if after:
            if before and ((before["subscribed"] and not after["subscribed"]) or
                           (before["active"] and not after["active"] and not after["blocked"])):
                kinds.append("muted")
            if after["blocked"] and (not before or not before["blocked"]): kinds.append("blocked")
            if after["active"] and (not before or not before["active"]):
                seen=self.one("SELECT person FROM growth_activated WHERE person=?",(person,))
                kinds.append("returned" if seen else "activated")
                self.run("INSERT OR IGNORE INTO growth_activated VALUES(?)",(person,))
        total,active=self.growth_counts()
        with self.conn:
            for kind in kinds: self.conn.execute("INSERT OR IGNORE INTO growth_events VALUES(?,?,?)",(day,person,kind))
            self.conn.execute("UPDATE growth_days SET end_total=?,end_active=? WHERE day=?",(total,active,day))
    def mark_blocked(self,cid):
        self.growth_day()
        before=self.growth_state(cid)
        self.run("UPDATE users SET blocked=1 WHERE chat_id=?",(cid,))
        self.growth_finish(cid,before)
    def migrate(self, legacy):
        if self.get_meta("legacy_imported"): return
        legacy = Path(legacy)
        data = {"users": {}}
        if legacy.exists():
            data = json.loads(legacy.read_text(encoding="utf-8-sig"))
            if not isinstance(data, dict) or not isinstance(data.get("users"), dict):
                raise ValueError("Invalid state.json; restore legacy backup before startup")
            shutil.copy2(legacy, self.directory / f"state-before-v2-{now_ts()}.json")
        with self.conn:
            for cid, u in data["users"].items():
                cid = int(cid)
                if not isinstance(u, dict) or (u.get("subqueue") is not None and u["subqueue"] not in SUBQUEUES):
                    raise ValueError("Invalid legacy user")
                sq, notice = u.get("subqueue"), u.get("notice", 10)
                notice = notice if notice in NOTICES else 10
                self.conn.execute("INSERT OR IGNORE INTO users(chat_id,created,subscribed) VALUES(?,?,?)", (cid, now_ts(), int(bool(sq))))
                if sq and not self.one("SELECT id FROM places WHERE chat_id=?", (cid,)):
                    cur = self.conn.execute("INSERT INTO places(chat_id,name,sq,notices) VALUES(?,?,?,?)", (cid, "Дім", sq, jdump([notice])))
                    self.conn.execute("UPDATE users SET selected=? WHERE chat_id=?", (cur.lastrowid, cid))
            self.conn.execute("INSERT INTO meta VALUES('legacy_imported','1')")
            self.conn.execute("INSERT INTO meta VALUES('legacy_imported_at',?)", (str(now_ts()),))
        log.info("Imported %s legacy users", len(data["users"]))
    def user(self, cid, name=""):
        self.run("INSERT INTO users(chat_id,created) VALUES(?,?) ON CONFLICT(chat_id) DO UPDATE SET blocked=0,name=''", (cid, now_ts()))
        return self.one("SELECT * FROM users WHERE chat_id=?", (cid,))
    def places(self, cid): return self.all("SELECT * FROM places WHERE chat_id=? ORDER BY id", (cid,))
    def place(self, cid, pid=None):
        if pid is None:
            u = self.one("SELECT selected FROM users WHERE chat_id=?", (cid,))
            pid = u["selected"] if u else None
            found = self.one("SELECT * FROM places WHERE chat_id=? AND id=?", (cid, pid))
            return found or next(iter(self.places(cid)), None)
        return self.one("SELECT * FROM places WHERE chat_id=? AND id=?", (cid, pid))
    def add_place(self, cid, name, sq):
        if sq not in SUBQUEUES or len(self.places(cid)) >= MAX_PLACES: raise ValueError("Invalid place")
        r = self.run("INSERT INTO places(chat_id,name,sq) VALUES(?,?,?)", (cid, name[:40], sq))
        self.run("UPDATE users SET selected=?,subscribed=1 WHERE chat_id=?", (r.lastrowid, cid))
        return self.place(cid, r.lastrowid)
    def schedule(self, sq):
        r = self.one("SELECT * FROM schedules WHERE sq=?", (sq,))
        return (json.loads(r["payload"]), r["fetched"]) if r else ({"days": {}, "pending": []}, 0)
    def enqueue(self, cid, text, kind="service", dedupe=None, pid=None, event=None, notice=None, expires=None, markup=None, context=None):
        payload = {"text": text}
        if context: payload.update(context)
        if markup: payload["markup"] = markup.model_dump(mode="json", exclude_none=True)
        execute = self.conn.execute if self.conn.in_transaction else self.run
        return execute("INSERT OR IGNORE INTO outbox(chat_id,kind,payload,dedupe,place_id,event_ts,notice,due,expires,created) VALUES(?,?,?,?,?,?,?,?,?,?)",
          (cid, kind, jdump(payload), dedupe or secrets.token_hex(16), pid, event, notice, now_ts(), expires or now_ts()+3600, now_ts())).rowcount
    def session(self, cid, kind=None, payload=None):
        if kind is not None:
            self.run("INSERT INTO sessions VALUES(?,?,?,?) ON CONFLICT(chat_id) DO UPDATE SET kind=excluded.kind,payload=excluded.payload,expires=excluded.expires", (cid, kind, jdump(payload or {}), now_ts()+1800))
            return
        r = self.one("SELECT * FROM sessions WHERE chat_id=? AND expires>?", (cid, now_ts()))
        if r: r["payload"] = json.loads(r["payload"])
        return r
    def clear_session(self, cid): self.run("DELETE FROM sessions WHERE chat_id=?", (cid,))
    def backup(self):
        folder = self.directory / "backups"
        folder.mkdir(exist_ok=True)
        p = folder / f"bot-{local_time().strftime('%Y%m%d-%H%M%S')}-{secrets.token_hex(2)}.sqlite3"
        with contextlib.closing(sqlite3.connect(p)) as destination:
            self.conn.backup(destination)
        return p

TIME_RANGE = re.compile(r"((?:[01]\d|2[0-4]):[0-5]\d)\s*[–—−-]\s*((?:[01]\d|2[0-4]):[0-5]\d)")
DATE_RE = re.compile(r"\b\d{2}\.\d{2}\.\d{4}\b")
def table_matrix(table):
    occupied, grid = {}, []
    for ri, tr in enumerate(table.find_all("tr")):
        ci = 0
        for cell in tr.find_all(["td", "th"], recursive=False):
            while (ri, ci) in occupied: ci += 1
            text = cell.get_text(" ", strip=True)
            rs, cs = int(cell.get("rowspan", 1)), int(cell.get("colspan", 1))
            if not 1 <= rs <= 100 or not 1 <= cs <= 100: raise ValueError("Unexpected table span")
            for r in range(ri, ri+rs):
                for c in range(ci, ci+cs): occupied[r, c] = text
            ci += cs
        width = max((c+1 for r, c in occupied if r == ri), default=0)
        grid.append([occupied.get((ri, c), "") for c in range(width)])
    return grid
def parse_schedules(html):
    soup = BeautifulSoup(html, "lxml")
    m = re.search(r"Оновлено:\s*\d{2}\.\d{2}\.\d{4}\s*\d{2}:\d{2}", soup.get_text(" ", strip=True))
    for table in soup.find_all("table"):
        matrix = table_matrix(table)
        for ri, row in enumerate(matrix):
            cols = {sq: row.index(sq) for sq in SUBQUEUES if sq in row}
            if len(cols) != 12: continue
            out = {sq: {"days": {}, "pending": []} for sq in SUBQUEUES}
            day = None
            for values in matrix[ri+1:]:
                dates = [d for v in values for d in DATE_RE.findall(v)]
                if dates:
                    day = dates[0]
                    datetime.strptime(day, "%d.%m.%Y")
                if not day: continue
                for sq, col in cols.items():
                    text = values[col] if col < len(values) else ""
                    pairs = TIME_RANGE.findall(text)
                    if any(v.startswith("24:") and v != "24:00" for pair in pairs for v in pair):
                        raise ValueError("Invalid midnight time")
                    if pairs: out[sq]["days"].setdefault(day, []).extend(pairs)
                    elif re.search(r'(?:графік|дані|інформація)\s+(?:поки\s+)?(?:відсутн|недоступн)|немає\s+(?:даних|графіка|інформації)|відсутні\s+дані|не\s+опублікован|не\s+оприлюднен',text,re.I):
                        out[sq]['pending'].append(day)
                    elif re.search(r"немає|відсутні|не\s+плану|без\s+відключ", text, re.I):
                        out[sq]["days"].setdefault(day, [])
                    elif not text.strip() or text.strip() in ("-", "—", "–") or re.search(r"очіку|уточню|буде\s+опублі|буде\s+оприлюд", text, re.I):
                        out[sq]["pending"].append(day)
                    else:
                        raise ValueError("Unrecognized schedule cell; keeping last valid snapshot")
            for sq in SUBQUEUES:
                for d, pairs in out[sq]["days"].items():
                    out[sq]["days"][d] = [list(p) for p in sorted(set(tuple(x) for x in pairs))]
                out[sq]["pending"] = sorted(set(out[sq]["pending"]) - set(out[sq]["days"]))
            if not any(v["days"] or v["pending"] for v in out.values()): raise ValueError("No schedule dates")
            return m.group(0) if m else "", out
    raise ValueError("Schedule table with all 12 subqueues not found")
def clock_dt(day, hhmm):
    dt = datetime.strptime(day, "%d.%m.%Y").replace(tzinfo=TZ)
    h, m = map(int, hhmm.split(":"))
    if not 0 <= h <= 24 or not 0 <= m < 60 or (h == 24 and m): raise ValueError("Invalid time")
    return dt + timedelta(hours=h, minutes=m)
def intervals_for(payload):
    pairs = []
    for day, values in payload["days"].items():
        for a, b in values:
            start, end = clock_dt(day, a), clock_dt(day, b)
            if b == "23:59": end += timedelta(minutes=1)
            if end < start: end += timedelta(days=1)
            if end > start: pairs.append((start, end))
    merged = []
    for a, b in sorted(pairs):
        if merged and a <= merged[-1][1]: merged[-1] = (merged[-1][0], max(b, merged[-1][1]))
        else: merged.append((a, b))
    return merged
def next_event(payload, now):
    for a, b in intervals_for(payload):
        if a <= now < b: return b, "on"
        if a > now: return a, "off"
    return None, None
def duration_text(seconds):
    mins = max(0, int(seconds//60))
    return (f"{mins//60} год"+(f" {mins%60} хв" if mins%60 else "")) if mins >= 60 else f"{mins} хв"

db = None
bot = None
dp = Dispatcher()
fetch_lock, delivery_lock = asyncio.Lock(), asyncio.Lock()
last_delivery, chat_delivery = 0.0, {}
ui_locks = {}
growth_locks = {}
def buttons(rows):
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=t, callback_data=c) for t,c in row] for row in rows])
def main_keyboard(cid=None):
    rows=[[("📅 Графік","graph")],[("💡 Чи є світло?","reports")],[("⚙️ Налаштування","settings")]]
    if cid is not None and len(db.places(cid))>1:
        p=db.place(cid)
        rows.insert(0,[(f"🏠 {p['name'][:30]} ▾","switchplace")])
    return buttons(rows)
def with_home(markup=None):
    if markup is None:
        return buttons([[("🏠 На головну","home")]])
    markup=markup.model_copy(deep=True)
    actions={b.callback_data for row in markup.inline_keyboard for b in row}
    if {"graph","reports","settings"}<=actions:
        return markup
    if "home" in actions:
        for row in markup.inline_keyboard:
            for button in row:
                if button.callback_data=="home": button.text="🏠 На головну"
    else:
        markup.inline_keyboard.append([InlineKeyboardButton(text="🏠 На головну",callback_data="home")])
    return markup
async def api_call(method, cid, **kwargs):
    global last_delivery
    if cid<0 and method in ('send_message','edit_message_text','edit_message_reply_markup'):
        # Only safe links to community reports may appear publicly; settings stay private.
        kwargs['reply_markup']=public_light_markup(kwargs.get('reply_markup'))
    if method in ('send_message','edit_message_text') and 'text' in kwargs and 'entities' not in kwargs:
        kwargs['entities']=time_entities(kwargs['text'])
    async with delivery_lock:
        spacing=3.1 if cid<0 else 1.05
        delay = max(0, .10-(time.monotonic()-last_delivery), spacing-(time.monotonic()-chat_delivery.get(cid,-100)))
        if delay: await asyncio.sleep(delay)
        from admin_users import delivery_allowed
        if db and not delivery_allowed(db,ADMIN_ID,cid,method,kwargs.get('text','')): raise RestrictedDelivery()
        if method in ('send_message','send_document') and quiet_hours(): kwargs['disable_notification']=True
        try: return await getattr(bot, method)(chat_id=cid, **kwargs)
        finally:
            last_delivery = time.monotonic()
            chat_delivery[cid] = last_delivery
            if len(chat_delivery)>10000:
                for old in [k for k,v in chat_delivery.items() if v<last_delivery-60]: chat_delivery.pop(old,None)
async def deliver_ui(cid,text,markup,revision):
    card=db.one("SELECT * FROM ui_cards WHERE chat_id=?",(cid,))
    if not card or card["revision"]!=revision:
        return None
    # Send at the bottom even when the user clicked an older menu card.
    # Keep revision checks so a delayed retry cannot revive an outdated menu.
    result=await api_call("send_message",cid,text=text,reply_markup=markup)
    message_id=getattr(result,"message_id",None)
    if isinstance(message_id,int):
        db.run("UPDATE ui_cards SET message_id=? WHERE chat_id=? AND revision=?",(message_id,cid,revision))
    return result

async def say(cid,text,markup=None):
    text=text[:4000]
    markup=with_home(markup)
    async with ui_locks.setdefault(cid,asyncio.Lock()):
        revision=secrets.token_hex(8)
        db.run("INSERT INTO ui_cards(chat_id,revision) VALUES(?,?) ON CONFLICT(chat_id) DO UPDATE SET revision=excluded.revision",(cid,revision))
        try:
            return await deliver_ui(cid,text,markup,revision)
        except RestrictedDelivery:
            return None
        except TelegramForbiddenError:
            db.mark_blocked(cid)
        except (TelegramRetryAfter,TelegramNetworkError,TelegramServerError) as exc:
            if isinstance(exc,TelegramRetryAfter):
                db.set_meta("telegram_pause",now_ts()+int(exc.retry_after)+1)
            dedupe=f"ui:{cid}:{revision}"
            db.enqueue(cid,text,kind="ui",dedupe=dedupe,markup=markup)
            row=db.one("SELECT payload FROM outbox WHERE dedupe=?",(dedupe,))
            payload=json.loads(row["payload"])
            payload["revision"]=revision
            db.run("UPDATE outbox SET payload=? WHERE dedupe=?",(jdump(payload),dedupe))
        except TelegramBadRequest:
            log.warning("Invalid reply for chat=%s",cid)
    return None
def report_summary(sq,period=None):
    period=period or light_period(sq)
    cutoff=now_ts()-3600 if period['kind']=='unknown' else period['start']
    stats={r['is_on']:r for r in db.all('SELECT is_on,COUNT(*) n,MAX(created) latest FROM light_votes WHERE sq=? AND period_key=? AND created>=? AND created<=? GROUP BY is_on',
                                      (sq,period['key'],cutoff,now_ts()))}
    if not stats: return 'Свіжих повідомлень поки немає. Можете повідомити першими.'
    lines=[]
    order=(1,0) if period['kind']=='off' else (0,1)
    for value in order:
        count=stats.get(value,{}).get('n',0)
        noun='людина' if count%10==1 and count%100!=11 else 'людини' if count%10 in (2,3,4) and count%100 not in (12,13,14) else 'людей'
        lines.append(f"{'🟢 Світло є' if value else '🔴 Світла немає'} — {count} {noun}")
    if period['kind']=='unknown': lines.append('\nВідповіді за останню годину.')
    else: lines.append(f"\nВідповіді за поточний період, із {light_clock(period['start'])}.")
    for value,label in ((1,'є'),(0,'немає')):
        if value in stats: lines.append(f"Остання відповідь «{label}»: {light_clock(stats[value]['latest'])}")
    return '\n'.join(lines)

def light_clock(ts):
    value=local_time(ts)
    return value.strftime('%H:%M') if value.date()==local_time().date() else value.strftime('%d.%m %H:%M')

def light_period(sq):
    """Persist an epoch for the actual current phase, independent of page timestamps."""
    ts=now_ts();now=local_time(ts);day=now.strftime('%d.%m.%Y')
    payload,fetched=db.schedule(sq)
    stored=db.one('SELECT payload FROM light_periods WHERE sq=?',(sq,))
    old=json.loads(stored['payload']) if stored else None
    intervals=intervals_for(payload)
    active=next(((a,b) for a,b in intervals if a<=now<b),None)
    fresh=bool(fetched and ts-fetched<=STALE_SECONDS)
    period={'kind':'unknown','start':ts,'end':None,'start_real':False,'end_real':False}
    if fresh and (day in payload['days'] or active):
        if active:
            a,b=active
            period.update(kind='off',start=int(a.timestamp()),end=int(b.timestamp()),start_real=True,end_real=True)
        else:
            # Find continuous published coverage, so midnight is not an outage boundary.
            first=now.replace(hour=0,minute=0,second=0,microsecond=0)
            while (first-timedelta(days=1)).strftime('%d.%m.%Y') in payload['days']:
                first-=timedelta(days=1)
            last=now.replace(hour=0,minute=0,second=0,microsecond=0)+timedelta(days=1)
            while last.strftime('%d.%m.%Y') in payload['days']: last+=timedelta(days=1)
            previous=[b for a,b in intervals if first<=b<=now]
            following=[a for a,b in intervals if now<a<last]
            period.update(kind='on',start=int(max(previous).timestamp()) if previous else int(first.timestamp()),
                          end=int(min(following).timestamp()) if following else int(last.timestamp()),
                          start_real=bool(previous),end_real=bool(following))
    same=bool(old and old['kind']==period['kind'])
    if same and period['kind']=='off':
        # Dropping yesterday's row must not reset an outage that spans midnight.
        carry=(period['start']==int(now.replace(hour=0,minute=0,second=0,microsecond=0).timestamp())
               and old['start']<period['start']<old['end'] and old['end']==period['end'])
        same=bool((old['start']==period['start'] or carry) and old['end']==period['end'])
        if carry: period['start']=old['start']
    elif same and period['kind']=='on':
        midnight=int(now.replace(hour=0,minute=0,second=0,microsecond=0).timestamp())
        tomorrow=int((now.replace(hour=0,minute=0,second=0,microsecond=0)+timedelta(days=1)).timestamp())
        # An actual boundary crossed, or a changed boundary today, starts a new epoch.
        crossed=old['end_real'] and old['end']<=ts
        moved_start=period['start_real'] and period['start']!=old['start']
        changed_end=(old['end_real'] or period['end_real']) and old['end']!=period['end'] and min(old['end'],period['end'])<tomorrow
        gap=old.get('checked',ts)<midnight and period['start']>=midnight and old['end']<midnight
        same=not (crossed or moved_start or changed_end or gap)
        if same:
            period['start']=old['start'];period['start_real']=old['start_real']
    if same and period['kind']=='unknown': period['start']=old['start']
    period['key']=old['key'] if same else secrets.token_hex(6)
    period['checked']=ts
    if period!=old:
        execute=db.conn.execute if db.conn.in_transaction else db.run
        execute('INSERT INTO light_periods VALUES(?,?) ON CONFLICT(sq) DO UPDATE SET payload=excluded.payload',(sq,jdump(period)))
    return period

def light_vote_rows(sq,period):
    cutoff=now_ts()-3600 if period['kind']=='unknown' else period['start']
    return db.all('SELECT is_on,created FROM light_votes WHERE sq=? AND period_key=? AND created>=? AND created<=?',
                  (sq,period['key'],cutoff,now_ts()))

def cleanup_light_votes():
    for row in db.all('SELECT sq FROM light_periods'): light_period(row['sq'])
    db.run("DELETE FROM light_votes WHERE NOT EXISTS (SELECT 1 FROM light_periods p WHERE p.sq=light_votes.sq AND json_extract(p.payload,'$.key')=light_votes.period_key)")
    db.run("DELETE FROM light_votes WHERE created<? AND sq IN (SELECT sq FROM light_periods WHERE json_extract(payload,'$.kind')='unknown')",(now_ts()-3600,))

def light_notification_buttons(sq,public=False):
    if public:
        username=db.get_meta('bot_username','roe_light_notify_bot')
        return [InlineKeyboardButton(text=label,url=f'https://t.me/{username}?start=light_{sq.replace(".","-")}_{mode}')
                for label,mode in (('💡 Повідомити','ask'),('👀 Чи є світло?','view'))]
    return [InlineKeyboardButton(text=label,callback_data=f'light:{sq}:{mode}')
            for label,mode in (('💡 Повідомити','ask'),('👀 Чи є світло?','view'))]

def public_light_markup(markup):
    if not isinstance(markup,InlineKeyboardMarkup): return None
    allowed={button.url for sq in SUBQUEUES for button in light_notification_buttons(sq,public=True)}
    rows=[[b for b in row if b.url in allowed and not b.callback_data] for row in markup.inline_keyboard]
    rows=[row for row in rows if row]
    return InlineKeyboardMarkup(inline_keyboard=rows) if rows else None

async def show_light(cid,sq,ask=False,note=''):
    if sq not in SUBQUEUES or cid<=0: return
    period=light_period(sq)
    payload,_=db.schedule(sq)
    blocks=[f'💡 Чи є світло? · підчерга {sq}']
    if note: blocks.append(note)
    if period['kind']=='off': blocks.append(f"🔴 За графіком відключення: {local_time(period['start']):%H:%M}–{local_time(period['end']):%H:%M}")
    elif period['kind']=='on':
        line='🟢 За графіком зараз має бути світло.'
        event,kind=next_event(payload,local_time())
        if event and kind=='off':
            end=next(b for a,b in intervals_for(payload) if a==event)
            prefix='Завтра' if event.date()>local_time().date() else 'Наступне відключення'
            line+=f'\n🔴 {prefix}: {event:%H:%M}–{end:%H:%M}'
        blocks.append(line)
    else: blocks.append('⚪ Графік поки очікується або дані недоступні.\nПоказуємо відповіді за останню годину.')
    if ask: blocks.append('Чи є світло у вас зараз? Оберіть відповідь нижче.')
    blocks.append(report_summary(sq,period))
    blocks.append('Це повідомлення користувачів із різних будинків підчерги. У вас ситуація може відрізнятися.')
    own=db.one('SELECT is_on,created FROM light_votes WHERE chat_id=? AND sq=? AND period_key=?',(cid,sq,period['key']))
    valid_own=own and (period['kind']!='unknown' or own['created']>=now_ts()-3600)
    labels=('🟢 У мене є','🔴 У мене немає')
    rows=[[(('✓ ' if valid_own and own['is_on']==value else '')+label,f"light:{sq}:vote:{period['key']}:{value}") for label,value in zip(labels,(1,0))],
          [('🔄 Оновити',f'light:{sq}:view')],[('🏠 На головну','home')]]
    return await say(cid,'\n\n'.join(blocks),buttons(rows))

async def light_callback(cid,parts):
    if len(parts)<3 or parts[1] not in SUBQUEUES: return
    sq=parts[1]
    if len(parts)==3 and parts[2] in ('view','ask'): return await show_light(cid,sq,parts[2]=='ask')
    if len(parts)!=5 or parts[2]!='vote' or parts[4] not in ('0','1'): return
    period=light_period(sq)
    if parts[3]!=period['key']:
        return await show_light(cid,sq,True,'Період графіка змінився. Підтвердіть, чи є світло у вас зараз.')
    value=int(parts[4])
    old=db.one('SELECT * FROM light_votes WHERE chat_id=? AND sq=?',(cid,sq))
    if not old or old['period_key']!=period['key'] or old['is_on']!=value or now_ts()-old['created']>=30:
        db.run('INSERT INTO light_votes VALUES(?,?,?,?,?) ON CONFLICT(chat_id,sq) DO UPDATE SET period_key=excluded.period_key,is_on=excluded.is_on,created=excluded.created',
               (cid,sq,period['key'],value,now_ts()))
    note='✅ Враховано: у вас '+('світло є.' if value else 'світла немає.')+'\nЯкщо ситуація зміниться, змініть відповідь.'
    return await show_light(cid,sq,note=note)
def source_update(marker=None):
    marker=marker if marker is not None else db.get_meta("marker","")
    return marker.strip() if marker else ""

def event_label(event,now=None):
    now=now or local_time()
    if event.date()==now.date(): return f"о {event:%H:%M}"
    if event.date()==(now+timedelta(days=1)).date(): return f"завтра о {event:%H:%M}"
    return f"{event:%d.%m} о {event:%H:%M}"

def status_text(cid):
    p=db.place(cid)
    if not p: return '👋 Додайте підчергу в «Налаштування → Мої адреси». Потрібні лише зручний підпис і підчерга.'
    payload,fetched=db.schedule(p['sq'])
    now=local_time()
    day=now.strftime('%d.%m.%Y')
    blocks=[place_heading(p)]
    if not fetched or now_ts()-fetched>STALE_SECONDS:
        blocks[0]+='\n⚪ Графік поки недоступний'
    else:
        off=any(a<=now<b for a,b in intervals_for(payload))
        if day not in payload['days'] and not off: blocks[0]+='\n⚪ Графік на сьогодні поки очікується'
        else: blocks[0]+='\n'+('🔴 Зараз за графіком відключення' if off else '🟢 Зараз за графіком має бути світло')
        event,kind=next_event(payload,now)
        if event:
            remaining=duration_text(event.timestamp()-now.timestamp())
            clock=f'{event:%H:%M}' if event.date()==now.date() else event_label(event,now)
            if kind=='on': blocks.append(f'Очікуване відновлення: {clock}\nЗалишилося {remaining}')
            else:
                end=next(b for a,b in intervals_for(payload) if a==event)
                finish=f'{end:%H:%M}' if end.date()==event.date() else event_label(end,now)
                start=f'{event:%H:%M}' if event.date()==now.date() else event_label(event,now)
                blocks.append(f'🔴 Наступне відключення: {start}–{finish}\nЧерез {remaining} · тривалість {duration_text(end.timestamp()-event.timestamp())}')
        elif day in payload['days']: blocks.append('Наступних відключень у доступному графіку немає')
    from xiaomi_sensor import current_building_status
    sensor=current_building_status(db,ADMIN_ID,DATA_DIR,p,now_ts())
    if sensor:
        heading=blocks[0].split('\n',1)[0]
        if sensor['state']=='online':
            blocks=[heading,sensor['text']]+[b for b in blocks[1:] if not b.startswith('Очікуване відновлення:')]
        else: blocks=[heading,sensor['text']]+blocks[1:]
        from xiaomi_sensor import schedule_note
        blocks=[b.replace('Очікуване відновлення:','Відновлення за графіком:',1) for b in blocks]
        blocks.insert(2,'📅 '+schedule_note(db,p['sq'],now_ts()))
    marker=source_update()
    if marker: blocks.append(marker)
    user=db.one('SELECT subscribed FROM users WHERE chat_id=?',(cid,))
    if not user['subscribed'] or not p['enabled']: blocks.append('🔕 Сповіщення вимкнені')
    return '\n\n'.join(blocks)

def graph_keyboard(offset=0,cid=None):
    rows=[[("✓ Сьогодні" if offset==0 else "Сьогодні","day:0"),("✓ Завтра" if offset==1 else "Завтра","day:1")]]
    if cid is not None and len(db.places(cid))>1:
        p=db.place(cid)
        rows.insert(0,[(f"📍 {p['name'][:24]} · {p['sq']} ▾",f"graphplaces:{offset}")])
    rows.append([("🏠 На головну","home")])
    return buttons(rows)

def graph_days(payload,previous=None):
    today=local_time().date()
    dates=set(payload["days"])|set(payload["pending"])|set((previous or {}).get("days",{}))
    dates.add(today.strftime("%d.%m.%Y"))
    return sorted((d for d in dates if today<=datetime.strptime(d,"%d.%m.%Y").date()<=today+timedelta(days=1)),key=lambda d:datetime.strptime(d,"%d.%m.%Y"))

def day_lines(payload,day):
    value=datetime.strptime(day,'%d.%m.%Y').date()
    months=('січня','лютого','березня','квітня','травня','червня','липня','серпня','вересня','жовтня','листопада','грудня')
    label=f'{value.day} {months[value.month-1]}'
    today=local_time().date()
    if value==today: label='Сьогодні, '+label
    elif value==today+timedelta(days=1): label='Завтра, '+label
    else: label+=f' {value.year}'
    lines=[label]
    if day not in payload['days']: return lines+['⚪ Графік поки очікується']
    values=payload['days'][day]
    lines.extend(f'🔴 {a}–{b}' for a,b in values)
    if not values: return lines+['Відключень за графіком не заплановано.']
    start,finish=clock_dt(day,'00:00'),clock_dt(day,'24:00')
    total=sum(max(0,min(b,finish).timestamp()-max(a,start).timestamp()) for a,b in intervals_for(payload))
    lines.append(f'Разом: {duration_text(total)} без світла за графіком')
    return lines


def day_text(p,offset=0):
    day=(local_time()+timedelta(days=offset)).strftime('%d.%m.%Y')
    payload,fetched=db.schedule(p['sq'])
    blocks=[place_heading(p)]
    if not fetched or now_ts()-fetched>STALE_SECONDS: blocks.append('⚪ Графік поки недоступний')
    else: blocks.append('\n'.join(day_lines(payload,day)))
    marker=source_update()
    if marker: blocks.append(marker)
    return '\n\n'.join(blocks)


def graph_comparison_lines(payload,previous,day):
    if previous is None or day not in previous['days'] or day not in payload['days']: return None
    before={'days':{day:previous['days'][day]}}
    after={'days':{day:payload['days'][day]}}
    if remaining_intervals(before)==remaining_intervals(after): return None
    def hours(data):
        return ', '.join(a+'–'+b for a,b in data['days'][day]) or 'відключень не заплановано'
    def total(data):
        return sum(b.timestamp()-a.timestamp() for a,b in intervals_for(data))
    delta=total(after)-total(before)
    def words(seconds):
        minutes=int(abs(seconds)//60)
        def plural(n,forms): return forms[0] if n%10==1 and n%100!=11 else forms[1] if n%10 in (2,3,4) and n%100 not in (12,13,14) else forms[2]
        h,m=divmod(minutes,60)
        return ' '.join(([f"{h} {plural(h,('годину','години','годин'))}"] if h else [])+([f"{m} {plural(m,('хвилину','хвилини','хвилин'))}"] if m else []))
    summary=('Відключення скоротили на ' if delta<0 else 'Відключення подовжили на ')+words(delta)+'.' if delta else 'Загальна тривалість відключень не змінилася.'
    return [day_lines(payload,day)[0],f'Було: {hours(before)}',f'Тепер: {hours(after)}','',summary]


def full_graph(p,payload,marker,new_day=False,previous=None):
    now=local_time()
    today=now.date()
    dates=set(payload['days'])|set(payload['pending'])|set((previous or {}).get('days',{}))
    dates.add(today.strftime('%d.%m.%Y'))
    days=sorted((d for d in dates if datetime.strptime(d,'%d.%m.%Y').date()>=today),key=lambda d:datetime.strptime(d,'%d.%m.%Y'))
    today_key=today.strftime('%d.%m.%Y')
    today_end=clock_dt(today_key,'24:00')
    has_later_plan=any(datetime.strptime(d,'%d.%m.%Y').date()>today and d in payload['days'] for d in days)
    today_finished=today_key in payload['days'] and not any(a<today_end and b>now for a,b in intervals_for(payload))
    fold_today=bool(today_finished and has_later_plan)
    if fold_today: days=[d for d in days if d!=today_key]
    has_hours=any(payload['days'].get(d) for d in days)
    known=any(d in payload['days'] for d in days)
    if new_day: heading='📅 Графік на завтра' if fold_today else '📅 Графік на сьогодні'
    elif not known: heading='⚪ Графік очікується'
    elif not has_hours: heading='🟢 Оновився графік'
    elif previous is not None and not any(datetime.strptime(d,'%d.%m.%Y').date()>=today for d in previous['days']): heading='📅 З’явився графік'
    else: heading='🔄 Оновився графік'
    if not new_day and previous is not None: heading=graph_update_heading(payload,previous,days)
    comparisons={d:graph_comparison_lines(payload,previous,d) for d in days} if not new_day else {}
    if any(comparisons.values()): heading='📅 Графік відключень змінився'
    blocks=[heading+'\n'+place_heading(p)]
    for day in days:
        if comparisons.get(day):
            blocks.append('\n'.join(comparisons[day]))
            continue
        lines=day_lines(payload,day)
        if payload['days'].get(day):
            start,end=clock_dt(day,'00:00'),clock_dt(day,'24:00')
            total=sum(max(0,min(b,end).timestamp()-max(a,start).timestamp()) for a,b in intervals_for(payload))
            lines=[f'{lines[0]} · {duration_text(total)}']+lines[1:-1]
        blocks.append('\n'.join(lines))
    if fold_today: blocks.append('Сьогодні відключень за графіком більше немає.')
    removed=bool(previous and any(d in previous['days'] and d not in payload['days'] for d in days))
    if removed: blocks.append('На сайті раніше опубліковані години замінено на очікування графіка.\nЦе не означає скасування відключень. Повідомлю, коли з’являться нові дані.')
    elif not known: blocks.append('Години відключень на сайті поки не вказані.\nПовідомлю, коли з’явиться графік.')
    if marker: blocks.append(source_update(marker))
    return '\n\n'.join(blocks)[:3900]

def update_keyboard(p):
    markup=buttons([[("📅 Сьогодні",f"open:{p['id']}:0"),("📅 Завтра",f"open:{p['id']}:1")]])
    markup.inline_keyboard.append(light_notification_buttons(p['sq']))
    return markup

def reminder_keyboard(p,event_ts,ts=None):
    if 'id' not in p: return group_graph_keyboard(p['sq'])
    now=local_time(now_ts() if ts is None else ts)
    offset=int(local_time(event_ts).date()==(now+timedelta(days=1)).date())
    action=f"open:{p['id']}:{offset}" if 'id' in p else f'g:view:{offset}'
    markup=buttons([[("📅 Мій графік" if 'id' in p else "📅 Графік",action)]])
    markup.inline_keyboard.append(light_notification_buttons(p['sq']))
    return markup


def schedule_changed(old,new):
    now=local_time()
    if remaining_intervals(old,now)!=remaining_intervals(new,now): return True
    # Explicitly published "no outages" and missing data have different meanings.
    for day in set(old['days'])|set(new['days']):
        if datetime.strptime(day,'%d.%m.%Y').date()<now.date(): continue
        before_empty=day in old['days'] and not old['days'][day]
        after_empty=day in new['days'] and not new['days'][day]
        if (before_empty and day not in new['days']) or (after_empty and day not in old['days']): return True
    return False








def fetch_site_snapshot_sync():
    request=urllib.request.Request(URL,headers={"User-Agent":"ROE-Light-Bot/2.0"})
    with urllib.request.urlopen(request,timeout=30) as response:
        raw=response.read(4_000_001)
        if len(raw)>4_000_000: raise ValueError("Unexpectedly large source page")
        html=raw.decode(response.headers.get_content_charset() or "utf-8",errors="replace")
    return parse_schedules(html)

async def fetch_site_snapshot():
    try:
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": "ROE-Light-Bot/2.0"}) as session:
            async with session.get(URL) as response:
                response.raise_for_status()
                if response.content_length and response.content_length > 4_000_000:
                    raise ValueError("Unexpectedly large source page")
                raw = await response.content.read(4_000_001)
                if len(raw)>4_000_000: raise ValueError("Unexpectedly large source page")
                html = raw.decode(response.charset or "utf-8", errors="replace")
        return await asyncio.to_thread(parse_schedules, html)
    except asyncio.CancelledError: raise
    except (aiohttp.ClientError,TimeoutError,ValueError,LookupError) as primary:
        log.warning("Primary site fetch failed: %s: %s; trying fallback",type(primary).__name__,str(primary))
        try:
            result=await asyncio.to_thread(fetch_site_snapshot_sync)
        except Exception as fallback:
            raise ValueError(f"Primary fetch: {type(primary).__name__}: {primary}; fallback: {type(fallback).__name__}: {fallback}") from fallback
        log.info("Site fallback succeeded")
        return result

async def refresh_site():
    async with fetch_lock:
        marker,schedules=await fetch_site_snapshot()
        fetched = now_ts()
        day=local_time(fetched).strftime("%Y-%m-%d")
        last_day=db.get_meta("schedule_day")
        if not last_day:
            last_good=int(db.get_meta("last_good","0"))
            if last_good: last_day=local_time(last_good).strftime("%Y-%m-%d")
        new_day=bool(last_day and last_day<day)
        # A single transaction updates both the snapshot and its outgoing change messages.
        with db.conn:
            for sq, payload in schedules.items():
                old, previous = db.schedule(sq)
                # A new date alone does not make an unchanged waiting cell news.
                # Send the daily card only when today's snapshot has outage hours.
                today_key=local_time(fetched).strftime("%d.%m.%Y")
                today_end=clock_dt(today_key,'24:00').timestamp()
                daily_graph = bool(new_day and payload["days"].get(today_key) and any(a<today_end for a,b in remaining_intervals(payload,local_time(fetched))))
                changed = bool(previous and (schedule_changed(old,payload) or daily_graph))
                db.conn.execute("INSERT INTO schedules VALUES(?,?,?) ON CONFLICT(sq) DO UPDATE SET payload=excluded.payload,fetched=excluded.fetched", (sq,jdump(payload),fetched))
                light_period(sq)
                cancel_invalid_reminders(sq,payload)
                if changed:
                    key=f"schedule_revision:{sq}"
                    revision=int(db.get_meta(key,"0"))+1
                    db.conn.execute("INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(key,str(revision)))
                    for p in db.all("SELECT p.* FROM places p JOIN users u ON u.chat_id=p.chat_id WHERE p.sq=? AND p.enabled=1 AND p.updates=1 AND u.subscribed=1 AND u.blocked=0",(sq,)):
                        db.conn.execute("UPDATE outbox SET status='cancelled' WHERE place_id=? AND kind='update' AND status='pending'",(p["id"],))
                        db.enqueue(p["chat_id"],full_graph(p,payload,marker,new_day,old),
                          kind="update",dedupe=f"change-v3:{p['id']}:{revision}",pid=p["id"],expires=fetched+3600,markup=update_keyboard(p),
                          context={"schedule":{"sq":sq,"snapshot":payload,"days":graph_days(payload,old),"marker":marker,"new_day":new_day}})
                    for group in db.all("SELECT * FROM group_subscriptions WHERE sq=? AND enabled=1 AND updates=1 AND blocked=0",(sq,)):
                        db.conn.execute("UPDATE outbox SET status='cancelled' WHERE chat_id=? AND kind='group_update' AND status='pending'",(group["chat_id"],))
                        enqueue_group(group,full_graph(group_place(group),payload,marker,new_day,old),
                          "group_update",f"group-change:{group['chat_id']}:{group['revision']}:{revision}",
                          markup=group_graph_keyboard(sq),expires=fetched+3600)
            db.conn.execute("INSERT INTO meta VALUES('schedule_day',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(day,))
            db.conn.execute("INSERT INTO meta VALUES('last_good',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(str(fetched),))
            db.conn.execute("INSERT INTO meta VALUES('marker',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(marker,))
            db.conn.execute("INSERT INTO meta VALUES('site_failures','0') ON CONFLICT(key) DO UPDATE SET value='0'")
        if db.get_meta("site_alerted")=="1":
            db.set_meta("site_alerted","0")
            if ADMIN_ID: db.enqueue(ADMIN_ID,"✅ Перевірка сайту знову працює.",kind="admin")
        return True

async def site_loop():
    while True:
        try:
            await refresh_site()
        except asyncio.CancelledError: raise
        except Exception as exc:
            log.warning("Site refresh failed: %s: %s", type(exc).__name__, str(exc))
            failures=int(db.get_meta("site_failures","0"))+1
            db.set_meta("site_failures",failures)
            db.set_meta("site_error",type(exc).__name__)
            if failures>=3 and db.get_meta("site_alerted")!="1":
                db.set_meta("site_alerted","1")
                if ADMIN_ID:
                    db.enqueue(ADMIN_ID,f"⚠️ Не вдалося отримати графік {failures} рази поспіль.\nОстання успішна перевірка: {stamp(int(db.get_meta('last_good','0')))}.\nБот показує збережені дані з позначкою часу.",kind="admin")
        await asyncio.sleep(CHECK_SECONDS)


def notification_heading(p):
    address=(db.one('SELECT * FROM place_addresses WHERE place_id=?',(p['id'],)) if p.get('id') else
             db.one('SELECT * FROM group_addresses WHERE chat_id=?',(p['group_id'],)) if p.get('group_id') else None)
    if address:
        from xiaomi_sensor import supported_address
        if supported_address({**address,'sq':p['sq']}): return f"🏠 Соборна, 285А · підчерга {p['sq']}"
        return f"🏠 {address['settlement']}, {address['street']}, {address['house']} · підчерга {p['sq']}"
    return place_heading(p)

def reminder_text(p,event_ts,kind,ts=None):
    ts=now_ts() if ts is None else ts
    now=local_time(ts);event=local_time(event_ts)
    remaining=duration_text(event_ts-ts);place=notification_heading(p)
    if kind=='on':
        clock=f'{event:%H:%M}' if event.date()==now.date() else event_label(event,now)
        return f'🟢 Відновлення за графіком через {remaining}\n\n{place}\n\n🕒 Запланований час: {clock}'
    payload,_=db.schedule(p['sq'])
    end=next((b for a,b in intervals_for(payload) if int(a.timestamp())==event_ts),None)
    start=f'{event:%H:%M}' if event.date()==now.date() else event_label(event,now)
    details=[f'📅 Початок за графіком: {start}']
    if end:
        finish=f'{end:%H:%M}' if end.date()==event.date() else event_label(end,now)
        details=[f'📅 За графіком: {start}–{finish}',f'⏳ Тривалість: {duration_text(end.timestamp()-event_ts)}']
    return f'🔴 Можливе відключення через {remaining}\n\n{place}\n\n'+'\n'.join(details)+'\n\nДжерело: Рівнеобленерго.'


def queue_reminders(ts=None):
    ts=now_ts() if ts is None else ts
    now=local_time(ts)
    for p in db.all("SELECT p.* FROM places p JOIN users u ON p.chat_id=u.chat_id WHERE p.enabled=1 AND u.subscribed=1 AND u.blocked=0"):
        payload,fetched=db.schedule(p["sq"])
        if not fetched or ts-fetched>STALE_SECONDS: continue
        for a,b in intervals_for(payload):
            for event,kind in ((a,"off"),(b,"on")):
                if not p["off_alert" if kind=="off" else "on_alert"]: continue
                event_ts=int(event.timestamp())
                for notice in json.loads(p["notices"]):
                    notify=event_ts-notice*60
                    # Catch up short restarts, but never send a reminder after its event.
                    grace=min(notice*60,600)
                    if not notify<=ts<event_ts or ts-notify>grace: continue
                    text=reminder_text(p,event_ts,kind,ts)
                    db.enqueue(p["chat_id"],text,kind=f"reminder_{kind}",pid=p["id"],event=event_ts,notice=notice,
                      expires=event_ts,dedupe=f"reminder:{p['id']}:{kind}:{event_ts}:{notice}",markup=reminder_keyboard(p,event_ts,ts))
    queue_group_reminders(ts)

async def reminder_loop():
    while True:
        try: queue_reminders()
        except asyncio.CancelledError: raise
        except Exception: log.exception("Reminder scheduling failed")
        await asyncio.sleep(20)

def sensor_already_online(row):
    try:
        from xiaomi_sensor import already_online
        return already_online(db,ADMIN_ID,DATA_DIR,row,now_ts())
    except (ImportError,OSError,ValueError,sqlite3.Error): return False

def eligible(row):
    if user_restricted(row['chat_id']) and row['kind']!='admin_warning':
        text=json.loads(row['payload']).get('text','')
        if row['kind']!='ui' or not text.startswith(('Ваш доступ до бота обмежено','Видалити всі ваші адреси','Ваші дані видалено')): return False
    if row['kind'] in ('sensor_test','building_sensor','group_sensor','sensor_review'):
        try:
            from xiaomi_sensor import delivery_allowed
            return delivery_allowed(db,ADMIN_ID,DATA_DIR,row)
        except ImportError:
            return False
    if row["kind"].startswith("group_"): return group_eligible(row)
    user=db.one("SELECT * FROM users WHERE chat_id=?",(row["chat_id"],))
    if user and user["blocked"]: return False
    if row["kind"]=="ui":
        payload=json.loads(row["payload"])
        card=db.one("SELECT revision FROM ui_cards WHERE chat_id=?",(row["chat_id"],))
        return bool(card and card["revision"]==payload.get("revision"))
    if row["kind"]=="broadcast":
        return bool(user and user["subscribed"])
    if not row["place_id"]: return True
    p=db.place(row["chat_id"],row["place_id"])
    if not p or not p["enabled"] or not user or not user["subscribed"]: return False
    if row["kind"]=="update":
        if not p["updates"]: return False
        context=json.loads(row["payload"])
        schedule=context.get("schedule") or context.get("chart")  # Queued messages from v2.4 remain readable.
        if schedule:
            if schedule["sq"]!=p["sq"]: return False
            if not any(datetime.strptime(d,"%d.%m.%Y").date()>=local_time().date() for d in schedule["days"]): return False
            _,fetched=db.schedule(p["sq"])
            if not fetched or now_ts()-fetched>STALE_SECONDS: return None
        return True
    if row["kind"].startswith("reminder_"):
        kind=row["kind"].split("_",1)[1]
        if kind=='on' and sensor_already_online(row): return False
        if not p["off_alert" if kind=="off" else "on_alert"] or row["notice"] not in json.loads(p["notices"]): return False
        payload,fetched=db.schedule(p["sq"])
        if not fetched or now_ts()-fetched>STALE_SECONDS: return None
        return any(int((a if kind=="off" else b).timestamp())==row["event_ts"] for a,b in intervals_for(payload))
    return True

async def deliver_once():
    ts=now_ts()
    db.run("UPDATE outbox SET status='expired' WHERE status='pending' AND expires<=?",(ts,))
    row=db.one("SELECT * FROM outbox WHERE status='pending' AND due<=? ORDER BY CASE WHEN kind LIKE 'reminder_%' OR kind LIKE 'group_reminder_%' THEN 0 ELSE 1 END,id LIMIT 1",(ts,))
    if not row: return False
    allowed=eligible(row)
    if allowed is None:
        db.run('UPDATE outbox SET due=? WHERE id=?',(ts+30,row['id']))
        return True
    if not allowed:
        db.run("UPDATE outbox SET status='cancelled' WHERE id=?",(row['id'],))
        return True
    payload=json.loads(row['payload'])
    markup=InlineKeyboardMarkup.model_validate(payload['markup']) if payload.get('markup') else None
    try:
        if row['kind']=='ui':
            async with ui_locks.setdefault(row['chat_id'],asyncio.Lock()):
                await deliver_ui(row['chat_id'],payload['text'],markup,payload['revision'])
        else:
            text=payload['text']
            if row['kind'].startswith('reminder_'):
                place=db.place(row['chat_id'],row['place_id'])
                text=reminder_text(place,row['event_ts'],row['kind'].split('_',1)[1])
                markup=reminder_keyboard(place,row['event_ts'])
            elif row['kind']=='update':
                markup=update_keyboard(db.place(row['chat_id'],row['place_id'])) if row['place_id'] else markup
            extra={}
            if row['kind'].startswith('group_'):
                group=group_subscription(row['chat_id'])
                markup=group_graph_keyboard(group['sq'])
                if row['kind'].startswith('group_reminder_'):
                    text=reminder_text(group_place(group),row['event_ts'],row['kind'].rsplit('_',1)[1])
                    markup=reminder_keyboard(group_place(group),row['event_ts'])
                if group['thread_id']: extra['message_thread_id']=group['thread_id']
            await api_call('send_message',row['chat_id'],text=text,reply_markup=markup,**extra)
    except RestrictedDelivery:
        db.run("UPDATE outbox SET status='cancelled' WHERE id=?",(row['id'],))
    except TelegramMigrateToChat as exc:
        migrate_group(row['chat_id'],exc.migrate_to_chat_id)
    except TelegramForbiddenError:
        if row['kind'].startswith('group_'): db.run('UPDATE group_subscriptions SET blocked=1 WHERE chat_id=?',(row['chat_id'],))
        else: db.mark_blocked(row['chat_id'])
        with db.conn:
            db.conn.execute("UPDATE outbox SET status='failed',error='forbidden' WHERE chat_id=? AND status='pending'",(row['chat_id'],))
    except TelegramRetryAfter as exc:
        db.set_meta('telegram_pause',now_ts()+int(exc.retry_after)+1)
        db.run("UPDATE outbox SET due=?,attempts=attempts+1,error='rate_limit' WHERE id=?",(now_ts()+int(exc.retry_after)+1,row['id']))
    except (TelegramNetworkError,TelegramServerError,TimeoutError,OSError):
        attempts=row['attempts']+1
        db.run("UPDATE outbox SET attempts=?,due=?,error='temporary' WHERE id=?",(attempts,now_ts()+min(300,2**min(attempts,8)),row['id']))
    except TelegramBadRequest:
        db.run("UPDATE outbox SET status='failed',error='bad_request' WHERE id=?",(row['id'],))
        log.warning('Invalid queued delivery: id=%s',row['id'])
    else:
        db.run("UPDATE outbox SET status='sent',sent=?,error=NULL WHERE id=? AND status='pending'",(now_ts(),row['id']))
    return True


async def outbox_loop():
    while True:
        try:
            if int(db.get_meta("telegram_pause","0"))>now_ts():
                await asyncio.sleep(1)
                continue
            worked=await deliver_once()
        except asyncio.CancelledError: raise
        except Exception:
            log.exception("Outbox worker failed")
            worked=False
        if not worked: await asyncio.sleep(.5)

async def maintenance_loop():
    while True:
        try:
            date=local_time().strftime("%Y-%m-%d")
            if db.get_meta("last_backup")!=date:
                db.backup()
                db.set_meta("last_backup",date)
            await check_address_sources()
            cutoff=now_ts()-14*86400
            db.run("DELETE FROM outbox WHERE status<>'pending' AND created<?",(cutoff,))
            db.run("DELETE FROM reports WHERE created<?",(now_ts()-REPORT_TTL,))
            cleanup_light_votes()
            db.run("DELETE FROM sessions WHERE expires<?",(now_ts(),))
            db.run("DELETE FROM drafts WHERE expires<?",(now_ts(),))
            db.run("DELETE FROM feedback WHERE created<?",(now_ts()-90*86400,))
            for path in (db.directory/"backups").glob("bot-*.sqlite3"):
                if path.stat().st_mtime<cutoff: path.unlink()
            for path in db.directory.glob("state-before-v2-*.json"):
                if path.stat().st_mtime<cutoff: path.unlink()
            imported=int(db.get_meta("legacy_imported_at",str(now_ts())))
            if imported<cutoff and LEGACY_FILE.exists():
                # The active database was successfully imported at least 14 days ago.
                LEGACY_FILE.unlink()
        except asyncio.CancelledError: raise
        except Exception:
            log.exception("Maintenance failed")
            if ADMIN_ID: db.enqueue(ADMIN_ID,"⚠️ Не вдалося виконати резервне копіювання або очищення. Перевірте Logs у Render.",kind="admin",dedupe=f"backup-error:{local_time().date()}")
        await asyncio.sleep(3600)

def group_subscription(cid):
    return db.one("SELECT * FROM group_subscriptions WHERE chat_id=?",(cid,))

def group_place(group):
    return {"name":"Будинок","sq":group["sq"],"group_id":group["chat_id"]}

def group_graph_keyboard(sq=None):
    return InlineKeyboardMarkup(inline_keyboard=[light_notification_buttons(sq,public=True)]) if sq in SUBQUEUES else None

def group_queue_keyboard(revision):
    rows=[[(sq,f"g:sq:{revision}:{sq}") for sq in SUBQUEUES[i:i+2]] for i in range(0,12,2)]
    return buttons(rows+[[("← Назад","g:panel")]])

def group_settings(group):
    return buttons([[("🏠 Обрати будинок / адресу","g:address")],[("📍 Змінити підчергу","g:choose"),("⏱ Час попередження","g:timing")],
      [("📍 Тема надсилання",f"g:topic:{group['revision']}")],
      [("🔕 Вимкнути сповіщення" if group["enabled"] else "🔔 Увімкнути сповіщення",f"g:toggle:{group['revision']}:enabled")],
      [("📅 Показати графік","g:view:0")],[("Додаткові налаштування","g:advanced")]])

def group_advanced_settings(group):
    revision=group["revision"]
    selected=set(json.loads(group["notices"]))
    rows=[[(f"📍 Підчерга {group['sq']}","g:choose")],
          [("📣 Тільки графік",f"g:mode:{revision}:updates"),("🔔 Усі сповіщення",f"g:mode:{revision}:all")],
          [(f"{'✅ ' if n in selected else ''}{n} хв",f"g:notice:{revision}:{n}") for n in NOTICES]]
    for field,label in (("updates","Оновлення графіка"),("off_alert","Попереджати про відключення"),
                        ("on_alert","Попереджати про відновлення"),("enabled","Сповіщення в групу")):
        rows.append([(f"{'✅' if group[field] else '🔕'} {label}",f"g:toggle:{revision}:{field}")])
    rows.extend([[("📍 Тема надсилання",f"g:topic:{revision}")],[("📅 Графік","g:view:0")]])
    return buttons(rows)


async def group_say(message,text,markup=None,edit=False):
    cid=message.chat.id
    if edit:
        try:
            return await api_call("edit_message_text",cid,message_id=message.message_id,text=text,reply_markup=markup)
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower(): return
            if not any(s in str(exc).lower() for s in ("message to edit not found","message can't be edited","message can not be edited")): raise
    extra={"message_thread_id":message.message_thread_id} if message.message_thread_id else {}
    return await api_call("send_message",cid,text=text,reply_markup=markup,**extra)


def group_timing_keyboard(group):
    r=group["revision"]
    return buttons([[(f"За {n} хв",f"g:finish:{r}:{n}") for n in NOTICES],
      [("Тільки оновлення графіка",f"g:finish:{r}:0")],[("← Підчерга","g:choose")]])


async def group_onboarding(cid,is_admin,actor=None):
    # Telegram bots cannot initiate a private chat until the user has started them.
    # Never compensate by publishing a configuration panel in the group.
    if not is_admin or not actor or actor.is_bot: return
    if await private_group_permission(cid,actor.id): return
    try:
        await api_call('send_message',actor.id,text=f'🏢 {private_group_name(cid)}\n\nБота підключено. Оберіть підчергу, час і тему надсилання в особистому чаті.',
                       reply_markup=buttons([[('⚙️ Налаштувати групу',f'gp:{cid}:settings')]]))
    except (TelegramBadRequest,TelegramForbiddenError,TelegramNetworkError,TelegramServerError,TelegramRetryAfter):
        log.info('Group administrator must open private bot chat before onboarding')


def change_group(cid,fields):
    allowed={"sq","notices","enabled","updates","off_alert","on_alert","thread_id"}
    if not fields or not set(fields)<=allowed: raise ValueError("Invalid group settings")
    with db.conn:
        if 'sq' in fields:
            old=group_subscription(cid)
            if old and old['sq']!=fields['sq']:
                db.conn.execute('DELETE FROM group_addresses WHERE chat_id=?',(cid,))
        db.conn.execute("UPDATE group_subscriptions SET "+",".join(f"{field}=?" for field in fields)+",revision=revision+1,blocked=0 WHERE chat_id=?",(*fields.values(),cid))
        db.conn.execute("UPDATE outbox SET status='cancelled' WHERE chat_id=? AND kind LIKE 'group_%' AND status='pending'",(cid,))

def enqueue_group(group,text,kind,dedupe,event=None,notice=None,expires=None,markup=None):
    context={"group_revision":group["revision"],"group_sq":group["sq"]}
    if kind.startswith("group_reminder_"):
        old=db.one("SELECT id,status FROM outbox WHERE dedupe=?",(dedupe,))
        if old and old["status"]=="cancelled":
            # A settings change can invalidate a queued reminder before delivery.
            # Restore it with current settings, while never repeating sent ones.
            execute=db.conn.execute if db.conn.in_transaction else db.run
            return execute("UPDATE outbox SET payload=?,status='pending',due=?,expires=?,attempts=0,error=NULL WHERE id=? AND status='cancelled'",
                           (jdump({"text":text,**context}),now_ts(),expires,old["id"])).rowcount
    return db.enqueue(group["chat_id"],text,kind=kind,dedupe=dedupe,event=event,notice=notice,expires=expires,markup=markup,
                      context=context)

def group_eligible(row):
    group=group_subscription(row["chat_id"])
    if not group or not group["enabled"] or group["blocked"]: return False
    context=json.loads(row["payload"])
    if context.get("group_revision")!=group["revision"] or context.get("group_sq")!=group["sq"]: return False
    if row["kind"]=="group_update": return bool(group["updates"])
    if row["kind"].startswith("group_reminder_"):
        kind=row["kind"].rsplit("_",1)[1]
        if kind=='on' and sensor_already_online(row): return False
        if kind not in ("on","off"): return False
        if not group["off_alert" if kind=="off" else "on_alert"] or row["notice"] not in json.loads(group["notices"]): return False
        payload,fetched=db.schedule(group["sq"])
        if not fetched or now_ts()-fetched>STALE_SECONDS: return None
        return any(int((a if kind=="off" else b).timestamp())==row["event_ts"] for a,b in intervals_for(payload))
    return False

def queue_group_reminders(ts):
    for group in db.all("SELECT * FROM group_subscriptions WHERE enabled=1 AND blocked=0"):
        payload,fetched=db.schedule(group["sq"])
        if not fetched or ts-fetched>STALE_SECONDS: continue
        for a,b in intervals_for(payload):
            for event,kind in ((a,"off"),(b,"on")):
                if not group["off_alert" if kind=="off" else "on_alert"]: continue
                event_ts=int(event.timestamp())
                for notice in json.loads(group["notices"]):
                    notify=event_ts-notice*60
                    if not notify<=ts<event_ts or ts-notify>min(notice*60,600): continue
                    # Setting changes must not repeat an already sent reminder.
                    enqueue_group(group,reminder_text(group_place(group),event_ts,kind,ts),f"group_reminder_{kind}",
                      f"group-reminder:{group['chat_id']}:{kind}:{event_ts}:{notice}",event=event_ts,notice=notice,expires=event_ts)

def migrate_group(old,new):
    group=group_subscription(old)
    registry=db.one('SELECT * FROM group_registry WHERE chat_id=?',(old,))
    if (not group and not registry) or old==new: return
    with db.conn:
        address=db.one('SELECT * FROM group_addresses WHERE chat_id=?',(old,))
        if address and not group_subscription(new):
            db.conn.execute('UPDATE OR IGNORE group_addresses SET chat_id=? WHERE chat_id=?',(new,old))
        db.conn.execute('DELETE FROM group_addresses WHERE chat_id=?',(old,))
        if group and group_subscription(new):
            db.conn.execute("DELETE FROM group_subscriptions WHERE chat_id=?",(old,))
            db.conn.execute("UPDATE outbox SET status='cancelled' WHERE chat_id=? AND kind LIKE 'group_%' AND status='pending'",(old,))
        elif group:
            db.conn.execute("UPDATE group_subscriptions SET chat_id=? WHERE chat_id=?",(new,old))
            db.conn.execute("UPDATE outbox SET chat_id=? WHERE chat_id=? AND kind LIKE 'group_%'",(new,old))
            for prefix in ("group-reminder:","group-change:"):
                db.conn.execute("UPDATE OR IGNORE outbox SET dedupe=replace(dedupe,?,?) WHERE chat_id=? AND dedupe LIKE ?",
                  (f"{prefix}{old}:",f"{prefix}{new}:",new,f"{prefix}{old}:%"))
            setup=db.get_meta(f"group_setup:{old}")
            if setup:
                db.conn.execute("INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(f"group_setup:{new}",setup))
        db.conn.execute("DELETE FROM meta WHERE key IN (?,?)",(f"group_setup:{old}",f"group_welcome:{old}"))
        if registry:
            db.conn.execute('INSERT OR IGNORE INTO group_registry VALUES(?,?,?,?)',(new,registry['title'],registry['is_forum'],registry['active']))
            db.conn.execute('DELETE FROM group_registry WHERE chat_id=?',(old,))
        db.conn.execute('INSERT OR IGNORE INTO group_topics SELECT ?,thread_id,title FROM group_topics WHERE chat_id=?',(new,old))
        db.conn.execute('DELETE FROM group_topics WHERE chat_id=?',(old,))

@dp.message(F.migrate_to_chat_id | F.migrate_from_chat_id)
async def group_migrated(message:Message):
    if message.migrate_to_chat_id: migrate_group(message.chat.id,message.migrate_to_chat_id)
    elif message.migrate_from_chat_id: migrate_group(message.migrate_from_chat_id,message.chat.id)

@dp.message(F.forum_topic_created | F.forum_topic_edited)
async def group_topic_event(message:Message):
    if message.chat.type in ('group','supergroup'): remember_group_topic(message)

async def group_message(message):
    remember_group_topic(message)
    text=(message.text or '').strip()
    if not text.startswith('/'): return
    command=text.split(maxsplit=1)[0]
    if '@' in command:
        command,target=command.split('@',1)
        me=await bot.get_me()
        if target.lower()!=(me.username or '').lower(): return
    command=command.lower()
    if command in ('/schedule','/status'):
        group=group_subscription(message.chat.id)
        if group: return await group_say(message,day_text(group_place(group)),None)
        return
    if command not in ('/start','/setup','/settings','/notice','/stop'): return
    user=message.from_user
    if not user or user.is_bot or message.sender_chat: return
    if await private_group_permission(message.chat.id,user.id): return
    if command=='/stop' and group_subscription(message.chat.id): change_group(message.chat.id,{'enabled':0})
    try: await show_private_group_settings(user.id,message.chat.id,checked=True)
    except (TelegramBadRequest,TelegramForbiddenError,TelegramNetworkError,TelegramServerError,TelegramRetryAfter):
        log.info('Cannot open private group settings for administrator')


async def group_callback(cb):
    message=cb.message
    if not isinstance(message,Message) or message.chat.type not in ('group','supergroup'): return
    await strip_legacy_group_buttons(message)
    error=await private_group_permission(message.chat.id,cb.from_user.id)
    if error:
        with contextlib.suppress(TelegramBadRequest): await cb.answer(error,show_alert=True)
        return
    try:
        await show_private_group_settings(cb.from_user.id,message.chat.id,checked=True)
        await cb.answer('Налаштування відкрито в особистому чаті з ботом.',show_alert=True)
    except TelegramForbiddenError:
        with contextlib.suppress(TelegramBadRequest): await cb.answer('Відкрийте бота в особистому чаті, натисніть «Почати», потім «Налаштування → Мої групи».',show_alert=True)
    except (TelegramBadRequest,TelegramNetworkError,TelegramServerError,TelegramRetryAfter):
        with contextlib.suppress(TelegramBadRequest): await cb.answer('Не вдалося відкрити налаштування. Спробуйте через особистий чат із ботом.',show_alert=True)


def settings_keyboard(p):
    notices=set(json.loads(p["notices"]))
    rows=[[(f"{'✅ ' if v in notices else ''}{v} хв",f"notice2:{p['id']}:{v}") for v in NOTICES]]
    for field,label in (("updates","Оновлення графіка"),("off_alert","Попередження про відключення"),("on_alert","Попередження про відновлення"),("enabled","Сповіщення адреси")):
        rows.append([(f"{'✅' if p[field] else '🔕'} {label}",f"toggle:{p['id']}:{field}")])
    u=db.one("SELECT subscribed FROM users WHERE chat_id=?",(p["chat_id"],))
    rows.extend([[(f"{'🔕 Вимкнути' if u['subscribed'] else '🔔 Увімкнути'} всі сповіщення","subscription")],[("← Назад","settings")]])
    return buttons(rows)

def settings_menu():
    rows=[[("📍 Мої адреси","places")],[("🔔 Сповіщення","alerts")],[("🏢 Мої групи","mygroups")],[("ℹ️ Про бота","about")],[("✍️ Написати відгук","feedback")]]
    if DONATION_URL.startswith(("https://","http://")):
        markup=buttons(rows+[[("← Назад","home")]])
        markup.inline_keyboard.insert(-1,[InlineKeyboardButton(text="💛 Підтримати ініціативу",url=DONATION_URL)])
        return markup
    return buttons(rows+[[("← Назад","home")]])

async def show_settings(cid):
    await say(cid,"⚙️ Налаштування",settings_menu())


async def show_alerts(cid):
    p=db.place(cid)
    if not p: return await show_places(cid)
    await say(cid,f"🔔 {p['name']} · {p['sq']}\nПопереджати за:\nМожна вибрати кілька часів.",settings_keyboard(p))

async def show_places(cid):
    places=db.places(cid)
    selected=db.place(cid)
    rows=[[(f"{'✅ ' if selected and p['id']==selected['id'] else ''}{p['name']} · {p['sq']}",f"select:{p['id']}")] for p in places]
    if len(places)<MAX_PLACES: rows.append([("➕ Додати адресу","add")])
    if selected:
        rows.extend([[("✏️ Назва",f"rename:{selected['id']}"),("🔁 Підчерга",f"change:{selected['id']}")],
                     [("📍 Додати / змінити будинок",f"addr:begin:{selected['id']}")],
                     [("🗑 Видалити адресу",f"removeask:{selected['id']}")]])
        if db.one('SELECT place_id FROM place_addresses WHERE place_id=?',(selected['id'],)):
            rows.append([('Прибрати прив’язку до будинку',f"addr:unlink:{selected['id']}")])
    rows.append([("← Назад","settings")])
    text=f"📍 Мої адреси · {len(places)}/{MAX_PLACES}"
    if selected: text+='\n\n'+place_heading(selected)
    await say(cid,text,buttons(rows))

def queue_keyboard(prefix):
    rows=[[(sq,f"{prefix}:{sq}") for sq in SUBQUEUES[i:i+2]] for i in range(0,12,2)]
    rows.append([("Скасувати","cancel")])
    return buttons(rows)

def admin_keyboard():
    return buttons([[ ("🏠 Події будинку","buildinglog:0") ],[("📊 Статистика","admin:stats"),("🩺 Стан бота","admin:health")],
      [("📈 Зростання","growth:1"),("👤 Користувач за ID","admin:users")],
      [("📣 Розсилка","admin:broadcast"),("💾 Резервна копія","admin:backup")],
      [("✍️ Відгуки","admin:feedback"),("🔄 Перевірити сайт","admin:force")],
      [("⬅️ Головне меню","home")]])

def stats_text():
    total=db.one("SELECT COUNT(*) n FROM users")["n"]
    _,active=db.growth_counts()
    blocked=db.one("SELECT COUNT(*) n FROM users WHERE blocked=1")["n"]
    week=db.one("SELECT COUNT(DISTINCT person) n FROM growth_events WHERE kind='new' AND day>=?",((local_time().date()-timedelta(days=6)).isoformat(),))["n"]
    lines=[f"📊 Користувачів: {total}",f"🔔 Активні підписники: {active}",f"📍 Підписів підчерг: {db.one('SELECT COUNT(*) n FROM places')['n']}",f"🚫 Заблокували бота: {blocked}",f"Нових за 7 днів: {week} (облік із {stamp(int(db.get_meta('growth_started')))})",""]
    for r in db.all("SELECT sq,COUNT(*) n FROM places GROUP BY sq ORDER BY sq"):
        lines.append(f"Підчерга {r['sq']}: {r['n']} адрес")
    groups=db.one("SELECT COUNT(*) total,SUM(CASE WHEN enabled=1 AND blocked=0 THEN 1 ELSE 0 END) active FROM group_subscriptions")
    lines.extend(["",f"🏢 Груп підключено: {groups['total']}",f"🔔 Груп із увімкненим надсиланням: {groups['active'] or 0}"])
    return "\n".join(lines)

def health_text():
    pending=db.one("SELECT COUNT(*) n FROM outbox WHERE status='pending'")["n"]
    failed=db.one("SELECT COUNT(*) n FROM outbox WHERE status='failed' AND created>?",(now_ts()-86400,))["n"]
    return (f"🩺 Бот v3.0 · будинки й тихі ночі\nТихий режим: 23:00–07:00 · Київ\nДовідник адрес: {db.get_meta('address_catalog_date','не завантажено')}\nОстання перевірка: {stamp(int(db.get_meta('last_good','0')))}\n"
      f"Послідовних помилок сайту: {db.get_meta('site_failures','0')}\n"
      f"Повідомлень у черзі: {pending}\nНевдалих доставок за добу: {failed}\n"
      f"Остання щоденна копія: {db.get_meta('last_backup','ще немає')}\n"
      f"Час сервера: {stamp(now_ts())} (Київ)")

async def show_about(cid):
    rows=[[InlineKeyboardButton(text="🌐 Джерело графіків",url=URL)]]
    if DONATION_URL.startswith(("https://","http://")):
        rows.append([InlineKeyboardButton(text="💛 Підтримати ініціативу",url=DONATION_URL)])
    rows.extend([[InlineKeyboardButton(text="✍️ Написати відгук",callback_data="feedback")],
                 [InlineKeyboardButton(text="⬅️ Головне меню",callback_data="home")]])
    await say(cid,f"💡 {BOT_NAME}\n\n{ABOUT}\n\n"
      "🏠 Можна обрати лише підчергу або добровільно додати населений пункт, вулицю й будинок. Номер квартири та телефон не потрібні. «Дім» чи «Робота» — ваші зручні підписи.\n\n"
      "🔔 Бот запам’ятовує підчерги, підписи, налаштування та будинок, якщо ви самі його додали. Адреса не публікується у зведенні голосів. Telegram ID — службовий номер для надсилання повідомлень, не номер телефону й не доступ до акаунта або приватного листування. Із 23:00 до 07:00 за Києвом повідомлення надходять без звуку.\n\n"
      "💡 Повідомлення «світло є / немає» показуємо у зведенні без імен. Графіки беремо з сайту Рівнеобленерго; фактичне світло може відрізнятися від графіка.\n\n"
      "💛 Соціальна ініціатива. Підтримка добровільна.\n\n"
      "Прибрати збережені налаштування та інші ваші дані з робочої бази можна командою /delete_me. Резервні копії оновлюються; старі зберігаються до 14 днів.",InlineKeyboardMarkup(inline_keyboard=rows))

async def view_schedule(cid,offset=0,edit_message=None):
    p=db.place(cid)
    if not p: return await show_places(cid)
    return await say(cid,day_text(p,offset),graph_keyboard(offset,cid))




def recipients(target):
    sql="SELECT u.chat_id FROM users u WHERE u.blocked=0 AND u.subscribed=1 AND EXISTS(SELECT 1 FROM places p WHERE p.chat_id=u.chat_id AND p.enabled=1"
    params=()
    if target!="all":
        sql+=" AND p.sq=?"
        params=(target,)
    return db.all(sql+")",params)

def track_growth(handler):
    @functools.wraps(handler)
    async def wrapped(event,*args,**kwargs):
        chat=event.message.chat if isinstance(event,CallbackQuery) and isinstance(event.message,Message) else getattr(event,"chat",None)
        if not chat or chat.type!="private": return await handler(event,*args,**kwargs)
        cid=event.from_user.id if isinstance(event,CallbackQuery) else event.chat.id
        async with growth_locks.setdefault(cid,asyncio.Lock()):
            db.growth_day()
            before=db.growth_state(cid)
            try:
                return await handler(event,*args,**kwargs)
            finally:
                try: db.growth_finish(cid,before)
                except Exception: log.exception("Growth tracking failed")
    return wrapped

def growth_text(days=1,end=None):
    end=end or local_time().date()
    start=end-timedelta(days=days-1)
    first,last=start.isoformat(),end.isoformat()
    rows=db.all("SELECT * FROM growth_days WHERE day BETWEEN ? AND ? ORDER BY day",(first,last))
    if not rows: return "📈 Зростання\nЗа цей період ще немає даних."
    counts={r["kind"]:r["n"] for r in db.all("SELECT kind,COUNT(DISTINCT person) n FROM growth_events WHERE day BETWEEN ? AND ? GROUP BY kind",(first,last))}
    configured=db.one("SELECT COUNT(DISTINCT n.person) n FROM growth_events n JOIN growth_events a ON n.person=a.person AND a.kind='activated' WHERE n.kind='new' AND n.day BETWEEN ? AND ? AND a.day BETWEEN ? AND ?",(first,last,first,last))["n"]
    delta=rows[-1]["end_active"]-rows[0]["start_active"]
    title=f"Звіт за {end:%d.%m.%Y}" if days==1 else f"Зростання · {start:%d.%m}–{end:%d.%m.%Y}"
    lines=[f"📊 {title}","",f"👥 Користувачів у базі: {rows[-1]['end_total']}",
           f"🔔 Отримують сповіщення: {rows[-1]['end_active']}",f"📈 Зміна активних: {delta:+d}","",
           f"🆕 Нових користувачів: {counts.get('new',0)}",f"✅ Із них налаштували сповіщення: {configured}",
           f"🔕 Вимкнули всі сповіщення: {counts.get('muted',0)}",f"🚫 Заблокували бота: {counts.get('blocked',0)}",
           f"↩️ Повернулися до сповіщень: {counts.get('returned',0)}",f"🗑 Видалили дані: {counts.get('deleted',0)}"]
    # Current-day totals are live; previous-day reports use their saved closing totals.
    if days==1 and end==local_time().date(): lines.append("\nСьогодні — стан на зараз.")
    observed=local_time(int(db.get_meta("growth_started")))
    if rows[0]["partial"] or rows[0]["day"]>first:
        lines.append(f"\nОблік із {observed:%d.%m.%Y %H:%M}; період неповний.")
    if days>1: lines.append("Лічильники дій — унікальні люди за період; одна людина може бути в кількох рядках.")
    return "\n".join(lines)

async def show_building_events(cid,page=0):
    if cid!=ADMIN_ID: return
    from sensor_incidents import history,statistics
    text,more=history(db,page)
    if not page:
        day=local_time().date()
        report=statistics(db,day,day)
        if report: text=report+'\n\n'+text
    nav=[]
    if page: nav.append(('← Новіші',f'buildinglog:{page-1}'))
    if more: nav.append(('Старіші →',f'buildinglog:{page+1}'))
    rows=([nav] if nav else [])+[[('Оновити','buildinglog:0')],[('← Адмінменю','admin:growthback')]]
    return await say(cid,text,buttons(rows))

async def show_growth(cid,days=1):
    if cid!=ADMIN_ID: return
    db.growth_day()
    total,active=db.growth_counts()
    db.run("UPDATE growth_days SET end_total=?,end_active=? WHERE day=?",(total,active,local_time().strftime("%Y-%m-%d")))
    from sensor_incidents import statistics
    end=local_time().date()
    building=statistics(db,end-timedelta(days=days-1),end)
    text=growth_text(days)+('\n\n'+building if building else '')
    await say(cid,text,buttons([[("Сьогодні","growth:1"),("7 днів","growth:7"),("30 днів","growth:30")],[("← Адмінменю","admin:growthback")]]))

def queue_daily_growth():
    today=db.growth_day()
    total,active=db.growth_counts()
    db.run("UPDATE growth_days SET end_total=?,end_active=? WHERE day=?",(total,active,today))
    now=local_time()
    if not ADMIN_ID or now.hour<9: return
    yesterday=now.date()-timedelta(days=1)
    day=yesterday.isoformat()
    if not db.one("SELECT day FROM growth_days WHERE day=?",(day,)): return
    if db.one("SELECT id FROM outbox WHERE dedupe=?",(f"admin-daily:{day}:{ADMIN_ID}",)): return
    start=(yesterday-timedelta(days=6)).isoformat()
    week=db.all("SELECT * FROM growth_days WHERE day BETWEEN ? AND ? ORDER BY day",(start,day))
    new_week=db.one("SELECT COUNT(DISTINCT person) n FROM growth_events WHERE kind='new' AND day BETWEEN ? AND ?",(start,day))["n"]
    change=week[-1]["end_active"]-week[0]["start_active"]
    text=growth_text(1,yesterday)+f"\n\nЗа останні 7 днів:\n🆕 Нових користувачів: {new_week}\n📈 Зміна активних: {change:+d}"
    if week[0]["partial"] or week[0]["day"]>start: text+="\nТиждень: дані від початку обліку."
    from sensor_incidents import statistics
    building=statistics(db,yesterday,yesterday)
    if building: text+='\n\n'+building
    db.enqueue(ADMIN_ID,text,kind="admin_daily",dedupe=f"admin-daily:{day}:{ADMIN_ID}",expires=int((now+timedelta(days=1)).timestamp()),
               markup=buttons([[("📈 Зростання","growth:7"),("🏠 Події будинку","buildinglog:0")]]))

async def growth_loop():
    while True:
        try: queue_daily_growth()
        except asyncio.CancelledError: raise
        except Exception: log.exception("Daily growth report failed")
        await asyncio.sleep(60)

@dp.my_chat_member()
@track_growth
async def membership_changed(event: ChatMemberUpdated):
    if event.chat.type in ('group','supergroup'):
        cid=event.chat.id;status=event.new_chat_member.status
        remember_group(event.chat)
        if status in ('left','kicked'):
            with db.conn:
                db.conn.execute('UPDATE group_registry SET active=0 WHERE chat_id=?',(cid,))
                db.conn.execute('UPDATE group_subscriptions SET blocked=1 WHERE chat_id=?',(cid,))
                db.conn.execute("UPDATE outbox SET status='cancelled' WHERE chat_id=? AND kind LIKE 'group_%' AND status='pending'",(cid,))
        elif status in ('member','administrator','creator'):
            db.run('UPDATE group_subscriptions SET blocked=0 WHERE chat_id=?',(cid,))
            if event.old_chat_member.status in ('left','kicked') or (status in ('administrator','creator') and event.old_chat_member.status not in ('administrator','creator')):
                await group_onboarding(cid,status in ('administrator','creator'),getattr(event,'from_user',None))
        return
    if event.chat.type!='private' or not db.growth_state(event.chat.id): return
    status=event.new_chat_member.status
    if status in ('kicked','member'): db.run('UPDATE users SET blocked=? WHERE chat_id=?',(int(status=='kicked'),event.chat.id))


async def broadcast_preview(cid,target,text):
    if cid!=ADMIN_ID: return
    if not text.strip() or len(text)>3000: return await say(cid,"Текст має містити від 1 до 3000 символів.")
    token=secrets.token_hex(8)
    db.run("INSERT INTO drafts VALUES(?,?,?,?,?)",(token,cid,target,text,now_ts()+1800))
    count=len(recipients(target))
    await say(cid,f"📣 Попередній перегляд\nАудиторія: {'усі активні підписники' if target=='all' else 'підчерга '+target}\nОдержувачів зараз: {count}\n\n{text}",
      buttons([[("✅ Надіслати",f"bcconfirm:{token}"),("❌ Скасувати",f"bccancel:{token}")]]))

def user_restricted(cid):
    from admin_users import restricted
    return restricted(db,cid,ADMIN_ID)


def admin_user_context():
    from types import SimpleNamespace
    return SimpleNamespace(db=db,ADMIN_ID=ADMIN_ID,say=say,buttons=buttons,admin_keyboard=admin_keyboard,now_ts=now_ts)


async def admin_action(cid,action):
    if cid!=ADMIN_ID: return
    if action=='users':
        db.session(cid,'admin_user_lookup')
        return await say(cid,'Введіть Telegram ID користувача. Наприклад: 1905945592.\nСкасувати: /cancel.',admin_keyboard())
    if action=="stats": await say(cid,stats_text(),admin_keyboard())
    elif action=="growthback": await say(cid,"Керування ботом",admin_keyboard())
    elif action=="health": await say(cid,health_text(),admin_keyboard())
    elif action=="broadcast":
        rows=[[("Усі активні підписники","bctarget:all")]]
        rows.extend([[(sq,f"bctarget:{sq}") for sq in SUBQUEUES[i:i+2]] for i in range(0,12,2)])
        rows.append([("Скасувати","cancel")])
        await say(cid,"📣 Оберіть аудиторію розсилки.",buttons(rows))
    elif action=="backup":
        try:
            path=db.backup()
            if path.stat().st_size>48*1024*1024:
                await say(cid,"Копію створено на диску, але вона завелика для надсилання через бота.")
            else:
                from aiogram.types import FSInputFile
                await api_call("send_document",cid,document=FSInputFile(path),
                  caption="Резервна копія SQLite. Збережіть приватно; вона містить дані користувачів.")
        except (OSError,sqlite3.Error,TelegramRetryAfter,TelegramNetworkError,TelegramServerError,TelegramBadRequest):
            log.warning("Backup export failed")
            await say(cid,"⚠️ Не вдалося надіслати копію. Перевірте стан бота та спробуйте пізніше.")
    elif action=="feedback":
        rows=db.all("SELECT * FROM feedback ORDER BY id DESC LIMIT 5")
        text="\n\n".join(f"#{r['id']} · {stamp(r['created'])}\n{r['text'][:500]}" for r in rows)
        await say(cid,"✍️ Останні відгуки\n\n"+(text or "Поки немає."),admin_keyboard())
    elif action=="force":
        if now_ts()-int(db.get_meta("last_good","0"))<30:
            return await say(cid,"Сайт щойно перевірено. Зачекайте 30 секунд.",admin_keyboard())
        await say(cid,"⏳ Перевіряю сайт…")
        try:
            await refresh_site()
            await say(cid,"✅ Графік перевірено.",admin_keyboard())
        except Exception:
            await say(cid,"⚠️ Сайт недоступний або таблицю не вдалося розібрати. Останні дані збережено.",admin_keyboard())

@dp.message(F.text)
@track_growth
async def messages(message: Message):
    actor=message.from_user.id if message.from_user else None
    if user_restricted(actor):
        private=message.chat.type=='private'
        command=(message.text or '').split(maxsplit=1)[0].split('@',1)[0].lower() if message.text else ''
        if not private or command!='/delete_me':
            if private and now_ts()-int(db.get_meta(f'access-denied:{actor}','0'))>=60:
                db.set_meta(f'access-denied:{actor}',now_ts())
                await say(actor,'Ваш доступ до бота обмежено адміністратором. Видалити особисті дані: /delete_me.')
            return
    if message.chat.type in ("group","supergroup"): return await group_message(message)
    if message.chat.type!="private": return
    cid=message.chat.id
    db.user(cid,message.from_user.full_name if message.from_user else "")
    text=message.text.strip()
    command=text.split(maxsplit=1)[0].split("@",1)[0].lower() if text.startswith("/") else ""
    if command=="/cancel":
        db.clear_session(cid)
        return await say(cid,"Дію скасовано.",main_keyboard(cid))
    if command:
        db.run("DELETE FROM ui_cards WHERE chat_id=?",(cid,))
        db.clear_session(cid)
        if command=="/start":
            argument=text.split(maxsplit=1)[1].strip() if len(text.split(maxsplit=1))==2 else ''
            match=re.fullmatch(r'light_([1-6]-[12])_(ask|view)',argument)
            if match:
                return await show_light(cid,match[1].replace('-','.'),match[2]=='ask')
            db.run("UPDATE users SET subscribed=1 WHERE chat_id=?",(cid,))
            if not db.places(cid):
                await place_method(cid,{'name':'Дім'})
            else: await say(cid,status_text(cid),main_keyboard(cid))
        elif command=='/groups': await show_my_groups(cid)
        elif command in ("/status","/next","/menu"): await say(cid,status_text(cid),main_keyboard(cid))
        elif command=="/schedule":
            p=db.place(cid)
            if p: await view_schedule(cid)
            else: await show_places(cid)
        elif command=="/notice": await show_alerts(cid)
        elif command=="/change":
            p=db.place(cid)
            if p: await say(cid,"Оберіть нову підчергу.",queue_keyboard(f"sqchange:{p['id']}"))
            else: await show_places(cid)
        elif command=="/stop":
            db.run("UPDATE users SET subscribed=0 WHERE chat_id=?",(cid,))
            await say(cid,"🔕 Усі сповіщення вимкнено. Адреси збережено. Увімкнути знову можна через налаштування або /start.",main_keyboard(cid))
        elif command=="/about": await show_about(cid)
        elif command=="/feedback":
            db.session(cid,"feedback")
            await say(cid,"Напишіть відгук одним текстовим повідомленням, до 2000 символів. Його побачить автор бота. Скасувати: /cancel.")
        elif command=="/delete_me":
            await say(cid,"Видалити всі ваші адреси, налаштування та повідомлення про світло?",
              buttons([[("Видалити мої дані","deleteconfirm"),("Скасувати","cancel")]]))
        elif command=='/user' and cid==ADMIN_ID:
            from admin_users import lookup
            value=text.split(maxsplit=1)
            if len(value)==2: await lookup(admin_user_context(),cid,value[1])
            else: await admin_action(cid,'users')
        elif command in ("/admin","/stats","/force","/time","/backup","/bc"):
            if cid!=ADMIN_ID: return
            if command=="/admin": await say(cid,"Керування ботом",admin_keyboard())
            elif command=="/stats": await admin_action(cid,"stats")
            elif command=="/force": await admin_action(cid,"force")
            elif command=="/time": await admin_action(cid,"health")
            elif command=="/backup": await admin_action(cid,"backup")
            elif command=="/bc":
                content=text.split(maxsplit=1)
                if len(content)==2: await broadcast_preview(cid,"all",content[1])
                else: await admin_action(cid,"broadcast")
        else: await say(cid,"Оберіть дію в меню або використайте /start.",main_keyboard(cid))
        return
    state=db.session(cid)
    if not state: return await say(cid,"Оберіть дію в меню.",main_keyboard(cid))
    kind,data=state["kind"],state["payload"]
    if kind=='admin_user_lookup':
        if cid!=ADMIN_ID: return
        from admin_users import lookup
        db.clear_session(cid)
        return await lookup(admin_user_context(),cid,text)
    if kind.startswith('address_'): return await address_input(message,state)
    if kind=='group_topic_link': return await save_private_topic_link(message,data)
    if kind in ("addname","rename"):
        if not 1<=len(text)<=40: return await say(cid,"Назва має містити 1–40 символів. Наприклад: Дім, Батьки або Робота.")
        if kind=="addname":
            await place_method(cid,{'name':text})
        else:
            if db.place(cid,data["pid"]):
                db.run("UPDATE places SET name=? WHERE id=? AND chat_id=?",(text,data["pid"],cid))
            db.clear_session(cid)
            await show_places(cid)
    elif kind=="feedback":
        if len(text)>2000: return await say(cid,"Скоротіть відгук до 2000 символів.")
        last=db.one("SELECT MAX(created) ts FROM feedback WHERE chat_id=?",(cid,))
        if last["ts"] and now_ts()-last["ts"]<60: return await say(cid,"Відгук уже отримано. Наступний можна надіслати через хвилину.")
        r=db.run("INSERT INTO feedback(chat_id,text,created) VALUES(?,?,?)",(cid,text,now_ts()))
        db.clear_session(cid)
        if ADMIN_ID: db.enqueue(ADMIN_ID,f"✍️ Новий відгук #{r.lastrowid}\nВід: {cid}\n\n{text}",kind="admin")
        await say(cid,"Дякую! Відгук збережено для автора бота.",main_keyboard(cid))
    elif kind=="broadcast":
        if cid==ADMIN_ID:
            await broadcast_preview(cid,data["target"],text)
            if len(text)<=3000: db.clear_session(cid)
    else: await say(cid,"Оберіть підчергу кнопкою або скасуйте дію командою /cancel.")

@dp.callback_query()
@track_growth
async def callbacks(cb: CallbackQuery):
    if user_restricted(cb.from_user.id) and not (isinstance(cb.message,Message) and cb.message.chat.type=='private' and cb.message.chat.id==cb.from_user.id and cb.data=='deleteconfirm'):
        with contextlib.suppress(TelegramBadRequest,TelegramNetworkError,TelegramRetryAfter):
            await cb.answer('Ваш доступ до бота обмежено адміністратором.',show_alert=True)
        return
    if isinstance(cb.message,Message) and cb.message.chat.type in ("group","supergroup"):
        return await group_callback(cb)
    if not isinstance(cb.message,Message) or cb.message.chat.type!="private" or cb.message.chat.id!=cb.from_user.id:
        with contextlib.suppress(TelegramBadRequest): await cb.answer("Відкрийте приватний чат із ботом.",show_alert=True)
        return
    cid=cb.from_user.id
    db.user(cid,cb.from_user.full_name)
    state=db.session(cid)
    if state and state['kind']=='group_topic_link': db.clear_session(cid)
    if (cb.data or '').startswith('sr:'):
        from xiaomi_sensor import confirm_review
        parts=cb.data.split(':')
        text=confirm_review(db,ADMIN_ID,DATA_DIR,cid,parts[1],parts[2],now_ts()) if len(parts)==3 else 'Недоступно.'
        return await cb.answer(text,show_alert=True)
    if (cb.data or '').startswith('gp:'): return await private_group_callback(cb)
    with contextlib.suppress(TelegramBadRequest,TelegramNetworkError,TelegramRetryAfter): await cb.answer()
    data=cb.data or ""
    parts=data.split(":")
    action=parts[0]
    if action=='au':
        from admin_users import callback
        return await callback(admin_user_context(),cid,parts)
    if action=='buildinglog' and len(parts)==2 and parts[1].isdigit():
        if cid==ADMIN_ID: return await show_building_events(cid,min(1000,int(parts[1])))
        return
    if action=="growth" and len(parts)==2 and parts[1] in ("1","7","30"):
        if cid==ADMIN_ID: return await show_growth(cid,int(parts[1]))
        return
    if action in ("open","graph") or cb.message.photo:
        # Opening a schedule from a notification never edits that notification.
        if action=="open" or cb.message.photo:
            db.run("DELETE FROM ui_cards WHERE chat_id=?",(cid,))
    else:
        revision=secrets.token_hex(8)
        db.run("INSERT INTO ui_cards VALUES(?,?,?) ON CONFLICT(chat_id) DO UPDATE SET message_id=excluded.message_id,revision=excluded.revision",(cid,cb.message.message_id,revision))
    if data=='mygroups': return await show_my_groups(cid)
    if action=='light': return await light_callback(cid,parts)
    if action=='addr': return await address_callback(cid,parts)
    if action=="open" and len(parts) in (2,3) and parts[1].isdigit() and (len(parts)==2 or parts[2] in ('0','1')):
        p=db.place(cid,int(parts[1]))
        if not p: return await say(cid,"Ця адреса вже недоступна.",main_keyboard(cid))
        db.run("UPDATE users SET selected=? WHERE chat_id=?",(p["id"],cid))
        return await view_schedule(cid,int(parts[2]) if len(parts)==3 else 0)
    if action=="graph":
        offset=int(parts[1]) if len(parts)==2 and parts[1] in ("0","1") else 0
        p=db.place(cid)
        if not p: return await show_places(cid)
        return await view_schedule(cid,offset)
    if action=="graphplaces" and len(parts)==2 and parts[1] in ("0","1"):
        offset=int(parts[1])
        rows=[[(f"{p['name']} · {p['sq']}",f"graphplace:{p['id']}:{offset}")] for p in db.places(cid)]
        return await say(cid,"📍 Оберіть збережену підчергу",buttons(rows+[[("← До графіка",f"graph:{offset}")]]))
    if action=="graphplace" and len(parts)==3 and parts[1].isdigit() and parts[2] in ("0","1"):
        p=db.place(cid,int(parts[1]))
        if not p: return await show_places(cid)
        db.run("UPDATE users SET selected=? WHERE chat_id=?",(p["id"],cid))
        return await view_schedule(cid,int(parts[2]))
    if action=="media" and (len(parts)==1 or (len(parts)==2 and parts[1] in ("photo","text"))):
        return await say(cid,'Графіки тепер надходять текстом: точні години, короткі повідомлення й без картинок.',settings_menu())
    if action=="welcome_notice" and len(parts)==3 and parts[1].isdigit() and parts[2].isdigit() and int(parts[2]) in NOTICES:
        state=db.session(cid)
        p=db.place(cid,int(parts[1]))
        if not p or not state or state["kind"]!="firstnotice" or state["payload"].get("pid")!=p["id"]:
            return await say(cid,status_text(cid),main_keyboard(cid))
        db.run("UPDATE places SET notices=? WHERE id=? AND chat_id=?",(jdump([int(parts[2])]),p["id"],cid))
        db.clear_session(cid)
        await say(cid,f"✅ Готово! Підчерга {p['sq']}. Попереджатиму за {parts[2]} хв.")
        return await view_schedule(cid)
    if data=="switchplace":
        rows=[[(f"{p['name']} · {p['sq']}",f"select:{p['id']}")] for p in db.places(cid)]
        return await say(cid,"🏠 Оберіть адресу",buttons(rows+[[("← Назад","home")]]))
    if data=="alerts": return await show_alerts(cid)
    if data=="home":
        db.clear_session(cid)
        return await say(cid,status_text(cid),main_keyboard(cid))
    if data=="cancel":
        db.clear_session(cid)
        return await say(cid,"Дію скасовано.",main_keyboard(cid))
    if data=="places": return await show_places(cid)
    if data=="settings": return await show_settings(cid)
    if data=="about": return await show_about(cid)
    if data=="feedback":
        db.session(cid,"feedback")
        return await say(cid,"Напишіть відгук одним текстовим повідомленням (до 2000 символів). Скасувати: /cancel.")
    if data=="subscription":
        db.run("UPDATE users SET subscribed=1-subscribed WHERE chat_id=?",(cid,))
        return await show_alerts(cid)
    if data=="add":
        if len(db.places(cid))>=MAX_PLACES: return await say(cid,"Можна зберегти до 5 адрес.",main_keyboard(cid))
        db.session(cid,"addname")
        return await say(cid,"Напишіть назву адреси: Дім, Батьки, Робота… До 40 символів. Точна адреса не потрібна. Скасувати: /cancel.")
    if action in ("day","image") and len(parts)==2 and parts[1] in ("0","1"):
        p=db.place(cid)
        if not p: return await show_places(cid)
        offset=int(parts[1])
        return await view_schedule(cid,offset)
    if action=="sqnew" and len(parts)==2 and parts[1] in SUBQUEUES:
        state=db.session(cid)
        if not state or state["kind"]!="addqueue": return await say(cid,"Цей вибір уже завершено. Відкрийте «Мої адреси».",main_keyboard(cid))
        if len(db.places(cid))>=MAX_PLACES: return await show_places(cid)
        first=not db.places(cid)
        added=db.add_place(cid,state["payload"]["name"],parts[1])
        db.clear_session(cid)
        if first:
            db.session(cid,"firstnotice",{"pid":added["id"]})
            return await say(cid,f"🏠 Підчерга {added['sq']}\nЗа скільки хвилин попереджати про можливе відключення та відновлення?",
              buttons([[(f"За {n} хв",f"welcome_notice:{added['id']}:{n}") for n in NOTICES]]))
        return await say(cid,status_text(cid),main_keyboard(cid))
    if action in ("select","rename","change","removeask","remove","sqchange","notice2","toggle") and len(parts)>=2 and parts[1].isdigit():
        pid=int(parts[1])
        p=db.place(cid,pid)
        if not p: return await say(cid,"Ця адреса вже недоступна.",main_keyboard(cid))
        if action=="select":
            db.run("UPDATE users SET selected=? WHERE chat_id=?",(pid,cid))
            return await say(cid,status_text(cid),main_keyboard(cid))
        if action=="rename":
            db.session(cid,"rename",{"pid":pid})
            return await say(cid,"Напишіть нову назву, до 40 символів. Скасувати: /cancel.")
        if action=="change": return await say(cid,f"Нова підчерга для «{p['name']}»:",queue_keyboard(f"sqchange:{pid}"))
        if action=="sqchange" and len(parts)==3 and parts[2] in SUBQUEUES:
            if p['sq']!=parts[2]: db.run('DELETE FROM place_addresses WHERE place_id=?',(pid,))
            db.run("UPDATE places SET sq=? WHERE id=? AND chat_id=?",(parts[2],pid,cid))
            db.run("UPDATE outbox SET status='cancelled' WHERE place_id=? AND status='pending'",(pid,))
            return await say(cid,status_text(cid),main_keyboard(cid))
        if action=="removeask":
            return await say(cid,f"Видалити «{p['name']}»?",buttons([[("Видалити",f"remove:{pid}"),("Скасувати","places")]]))
        if action=="remove":
            with db.conn:
                db.conn.execute("DELETE FROM places WHERE id=? AND chat_id=?",(pid,cid))
                db.conn.execute("UPDATE outbox SET status='cancelled' WHERE place_id=? AND status='pending'",(pid,))
                first=next(iter(db.places(cid)),None)
                db.conn.execute("UPDATE users SET selected=? WHERE chat_id=?",(first["id"] if first else None,cid))
            return await show_places(cid)
        if action=="notice2" and len(parts)==3 and parts[2].isdigit() and int(parts[2]) in NOTICES:
            notice=int(parts[2])
            values=set(json.loads(p["notices"]))
            values.remove(notice) if notice in values else values.add(notice)
            db.run("UPDATE places SET notices=? WHERE id=? AND chat_id=?",(jdump(sorted(values)),pid,cid))
            return await show_alerts(cid)
        if action=="toggle" and len(parts)==3 and parts[2] in ("updates","off_alert","on_alert","enabled"):
            field=parts[2] # Whitelisted SQL identifier; values remain bound parameters.
            db.run(f"UPDATE places SET {field}=1-{field} WHERE id=? AND chat_id=?",(pid,cid))
            return await show_alerts(cid)
    if data=="reports":
        p=db.place(cid)
        if not p: return await show_places(cid)
        return await show_light(cid,p['sq'])
    if action=="report" and len(parts)==3 and parts[1].isdigit() and parts[2] in ("0","1"):
        p=db.place(cid,int(parts[1]))
        if not p: return await show_places(cid)
        # Old buttons have no period token: ask again instead of recording a stale vote.
        return await show_light(cid,p['sq'],True)
    if action=="admin" and len(parts)==2:
        if cid==ADMIN_ID: return await admin_action(cid,parts[1])
        return
    if action=="bctarget" and len(parts)==2 and cid==ADMIN_ID and parts[1] in ("all",*SUBQUEUES):
        db.session(cid,"broadcast",{"target":parts[1]})
        return await say(cid,"Напишіть текст розсилки (до 3000 символів). Перед відправленням буде попередній перегляд. Скасувати: /cancel.")
    if action in ("bcconfirm","bccancel") and len(parts)==2 and cid==ADMIN_ID:
        draft=db.one("SELECT * FROM drafts WHERE token=? AND chat_id=? AND expires>?",(parts[1],cid,now_ts()))
        if not draft: return await say(cid,"Розсилку вже підтверджено, скасовано або час підтвердження минув.",admin_keyboard())
        if action=="bccancel":
            db.run("DELETE FROM drafts WHERE token=?",(draft["token"],))
            return await say(cid,"Розсилку скасовано.",admin_keyboard())
        targets=recipients(draft["target"])
        with db.conn:
            for target in targets:
                db.enqueue(target["chat_id"],draft["text"],kind="broadcast",
                  dedupe=f"broadcast:{draft['token']}:{target['chat_id']}",expires=now_ts()+86400)
            db.conn.execute("DELETE FROM drafts WHERE token=?",(draft["token"],))
        return await say(cid,f"✅ У чергу додано {len(targets)} повідомлень. Доставка відбувається поступово.",admin_keyboard())
    if data=="deleteconfirm":
        with db.conn:
            for table in ("places","outbox","reports","light_votes","sessions","drafts","feedback","ui_cards"):
                db.conn.execute(f"DELETE FROM {table} WHERE chat_id=?",(cid,))
            db.conn.execute("DELETE FROM users WHERE chat_id=?",(cid,))
        return await say(cid,"Ваші дані видалено з робочої бази. Резервні копії зберігаються до 14 днів. Почати заново: /start.")
    # Older keyboards continue to work after migration.
    if action=="sq" and len(parts)==2 and parts[1] in SUBQUEUES:
        p=db.place(cid)
        if p:
            if p['sq']!=parts[1]: db.run('DELETE FROM place_addresses WHERE place_id=?',(p['id'],))
            db.run("UPDATE places SET sq=? WHERE id=?",(parts[1],p["id"]))
            db.run("UPDATE outbox SET status='cancelled' WHERE place_id=? AND status='pending'",(p["id"],))
        else: db.add_place(cid,"Дім",parts[1])
        db.run("UPDATE users SET subscribed=1 WHERE chat_id=?",(cid,))
        return await say(cid,status_text(cid),main_keyboard(cid))
    if action=="notice" and len(parts)==2 and parts[1].isdigit() and int(parts[1]) in NOTICES:
        p=db.place(cid)
        if p: db.run("UPDATE places SET notices=? WHERE id=?",(jdump([int(parts[1])]),p["id"]))
        return await show_alerts(cid)
    if action=="main" and len(parts)==2:
        if parts[1]=="notice": return await show_alerts(cid)
        if parts[1]=="change": return await show_places(cid)
        if parts[1]=="stop": db.run("UPDATE users SET subscribed=0 WHERE chat_id=?",(cid,))
        return await say(cid,status_text(cid),main_keyboard(cid))
    await say(cid,"Кнопка застаріла. Відкрийте актуальне меню.",main_keyboard(cid))

@dp.errors()
async def handler_error(event):
    log.error("Handler failed: %s",type(event.exception).__name__,
              exc_info=(type(event.exception),event.exception,event.exception.__traceback__))
    if ADMIN_ID and db:
        db.enqueue(ADMIN_ID,"⚠️ Виникла помилка обробки дії. Перевірте Logs у Render.",
          kind="admin",dedupe=f"handler-error:{now_ts()//3600}")
    return True

def time_entities(text):
    """Bold event clocks and compact notification headings; UTF-16 offsets."""
    pattern=re.compile(r'\b(?:[01]\d|2[0-4]):[0-5]\d(?:\s*[–—−-]\s*(?:[01]\d|2[0-4]):[0-5]\d)?\b')
    entities=[]
    offset=0
    for line in text.splitlines(keepends=True):
        stripped=line.lstrip()
        allowed=stripped.startswith(('🔴','🟢','Початок:','Початок за графіком:','За графіком:','За графіком —','Очікуване відновлення:','Світло за графіком','Відновлення ','⏳','О ','Завтра о ','🕒 Час виявлення:','🕒 Розбіжність спостерігається з ','🕒 Стан перевірено о ','🕒 Перевірено о ','🕒 Датчик став недоступним о ','🕒 Запланований час:','📅 Відключення за графіком:','📅 Відновлення за графіком очікувалося о ','📅 За графіком:','📅 Початок за графіком:','📅 За графіком відключення мало тривати до ')) or bool(re.match(r'^\d{2}\.\d{2}\s+о\s',stripped))
        if any(word in stripped.lower() for word in ('оновився графік','з’явився графік','графік очікується')): allowed=False
        if allowed:
            for match in pattern.finditer(line):
                start=len(text[:offset+match.start()].encode('utf-16-le'))//2
                length=len(match.group().encode('utf-16-le'))//2
                entities.append(MessageEntity(type='bold',offset=start,length=length))
        offset+=len(line)
    for match in re.finditer(r'(?m)^(Було|Тепер): (.+)$',text):
        start=len(text[:match.start(2)].encode('utf-16-le'))//2
        length=len(match[2].encode('utf-16-le'))//2
        entities.append(MessageEntity(type='strikethrough' if match[1]=='Було' else 'bold',offset=start,length=length))
    for match in re.finditer(r'(?m)^Відключення (?:скоротили|подовжили) на (.+)\.$',text):
        entities.append(MessageEntity(type='bold',offset=len(text[:match.start(1)].encode('utf-16-le'))//2,
                                      length=len(match[1].encode('utf-16-le'))//2))
    first=text.split('\n',1)[0]
    titles=('📅 Графік відключень змінився','🟢 За даними датчика, наразі відключення не застосовано','🔴 За даними датчика, світло зникло','🟢 За даними датчика, світло відновилося','🟢 За даними датчика, світло є',
            '🔴 Виявлено відключення поза графіком','🔴 Відновлення світла затримується','⚠️ Перевірити наявність світла',
            '⚠️ Можлива затримка відновлення світла','⚠️ Можливе відключення поза графіком','⚠️ Можливе відключення світла')
    compact=first in titles or first.startswith(('🔴 Можливе відключення через ','🟢 Відновлення за графіком через '))
    if compact:
        length=len(first.encode('utf-16-le'))//2
        entities=[e for e in entities if e.offset>=length]
        entities.insert(0,MessageEntity(type='bold',offset=0,length=length))
        duration=re.search(r'(?m)^⏳ Тривалість: (.+)$',text)
        if duration:
            entities.append(MessageEntity(type='bold',offset=len(text[:duration.start(1)].encode('utf-16-le'))//2,
                                          length=len(duration[1].encode('utf-16-le'))//2))
    for match in re.finditer(r'(?m)^(?:🟢 За даними датчика, світло є|🔴 За даними датчика, світла немає)$',text):
        start=len(text[:match.start()].encode('utf-16-le'))//2
        length=len(match[0].encode('utf-16-le'))//2
        if not any(e.offset==start and e.length==length for e in entities):
            entities.append(MessageEntity(type='bold',offset=start,length=length))
    return sorted(entities,key=lambda e:e.offset)

def cancel_invalid_reminders(sq,payload):
    valid={'reminder_off':{int(a.timestamp()) for a,b in intervals_for(payload)},
           'reminder_on':{int(b.timestamp()) for a,b in intervals_for(payload)}}
    rows=db.all("SELECT o.id,o.kind,o.event_ts FROM outbox o JOIN places p ON p.id=o.place_id WHERE p.sq=? AND o.status='pending' AND o.kind IN ('reminder_off','reminder_on')",(sq,))
    for row in rows:
        if row['event_ts'] not in valid[row['kind']]:
            db.conn.execute("UPDATE outbox SET status='cancelled' WHERE id=? AND status='pending'",(row['id'],))



def remaining_intervals(payload,now=None):
    now=now or local_time()
    return [(int(max(a,now).timestamp()),int(b.timestamp())) for a,b in intervals_for(payload) if b>now]



def remember_group(chat):
    if chat.type not in ('group','supergroup'): return
    current=db.one('SELECT * FROM group_registry WHERE chat_id=?',(chat.id,))
    title=(getattr(chat,'title',None) or (current['title'] if current else '')).strip()[:160]
    forum=getattr(chat,'is_forum',None)
    forum=int(bool(forum)) if forum is not None else (current['is_forum'] if current else 0)
    if not current or current['title']!=title or current['is_forum']!=forum or not current['active']:
        db.run('INSERT INTO group_registry VALUES(?,?,?,1) ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title,is_forum=excluded.is_forum,active=1',(chat.id,title,forum))



def remember_group_topic(message):
    remember_group(message.chat)
    thread=message.message_thread_id
    if not thread: return
    created=message.forum_topic_created
    edited=message.forum_topic_edited
    name=created.name if created else edited.name if edited and edited.name else None
    old=db.one('SELECT title FROM group_topics WHERE chat_id=? AND thread_id=?',(message.chat.id,thread))
    if not old or (name and name!=old['title']):
        db.run('INSERT INTO group_topics VALUES(?,?,?) ON CONFLICT(chat_id,thread_id) DO UPDATE SET title=excluded.title',
               (message.chat.id,thread,name or f'Тема #{thread}'))



async def private_group_permission(gid,uid):
    if gid>=0 or uid<=0: return 'Налаштування доступні лише адміністратору групи.'
    known=db.one('SELECT active FROM group_registry WHERE chat_id=?',(gid,))
    if not known or not known['active']: return 'Група недоступна. Перевірте, чи додано до неї бота.'
    try:
        own=await bot.get_chat_member(gid,bot.id)
        if own.status not in ('administrator','creator'):
            return 'Надайте боту статус адміністратора групи й повторіть відкриття налаштувань.'
        member=await bot.get_chat_member(gid,uid)
        if member.status not in ('administrator','creator'):
            return 'Налаштування групи може змінювати лише її адміністратор.'
    except (TelegramBadRequest,TelegramForbiddenError,TelegramNetworkError,TelegramServerError,TelegramRetryAfter,TimeoutError):
        return 'Не вдалося перевірити права адміністратора. Спробуйте пізніше.'
    return None



async def sync_group_details(gid):
    try: remember_group(await bot.get_chat(gid))
    except (TelegramBadRequest,TelegramForbiddenError,TelegramNetworkError,TelegramServerError,TelegramRetryAfter,TimeoutError,AttributeError): pass



def private_group_markup(markup,gid):
    result=markup.model_copy(deep=True)
    for row in result.inline_keyboard:
        for button in row:
            if button.callback_data and button.callback_data.startswith('g:'):
                button.callback_data=f'gp:{gid}:'+button.callback_data[2:]
    return result



def private_group_name(gid):
    entry=db.one('SELECT title FROM group_registry WHERE chat_id=?',(gid,))
    return entry['title'] if entry and entry['title'] else f'Група {gid}'



def topic_name(gid,thread):
    if not thread or thread==1: return 'General'
    entry=db.one('SELECT title FROM group_topics WHERE chat_id=? AND thread_id=?',(gid,thread))
    return entry['title'] if entry else f'Тема #{thread}'



async def show_my_groups(cid):
    if cid<=0: return
    candidates=db.all('SELECT * FROM group_registry WHERE active=1 ORDER BY title,chat_id')
    allowed=[]
    # Bounded batches avoid both serial delays and a burst across every registered group.
    for start in range(0,len(candidates),4):
        batch=candidates[start:start+4]
        results=await asyncio.gather(*(private_group_permission(row['chat_id'],cid) for row in batch))
        for row,error in zip(batch,results):
            if error is None:
                await sync_group_details(row['chat_id'])
                allowed.append(row['chat_id'])
    rows=[[(private_group_name(gid)[:50],f'gp:{gid}:settings')] for gid in allowed]
    rows.append([('← Назад','settings')])
    text='🏢 Мої групи\n\nОберіть групу. Налаштування бачите лише ви в цьому особистому чаті.' if allowed else '🏢 Мої групи\n\nПоки немає доступних груп. Додайте бота до потрібної групи й надайте йому статус адміністратора. Потім відкрийте цей розділ знову.'
    return await say(cid,text,buttons(rows))



async def show_private_group_settings(cid,gid,checked=False):
    if cid<=0: return
    if not checked:
        error=await private_group_permission(gid,cid)
        if error: return await say(cid,error,buttons([[('🏢 Мої групи','mygroups')]]))
    await hide_known_group_panel(gid)
    group=group_subscription(gid)
    title=private_group_name(gid)
    if not group:
        return await say(cid,f'🏢 {title}\n\nКрок 1: оберіть підчергу будинку.',private_group_markup(group_queue_keyboard(0),gid))
    stage=db.get_meta(f'group_setup:{gid}')
    if stage=='time': return await show_private_group_timing(cid,gid,group)
    if stage=='topic': return await show_private_group_topics(cid,gid,group)
    state='увімкнено' if group['enabled'] else 'вимкнено'
    notices=json.loads(group['notices'])
    timing=' / '.join(str(n) for n in notices)+' хв' if notices and (group['off_alert'] or group['on_alert']) else 'вимкнені'
    text=f"🏢 {title}\nПідчерга {group['sq']}\n\n🔔 Сповіщення: {state}\n⏱ Попередження: {timing}\n📍 Тема: {topic_name(gid,group['thread_id'])}\n\nУ групу надходить лише текст, без кнопок налаштувань."
    address=db.one('SELECT * FROM group_addresses WHERE chat_id=?',(gid,))
    if address:
        text+=f"\n\n🏠 {address['settlement']}, {address['street']}, {address['house']}"
        from xiaomi_sensor import supported_address
        if supported_address({**address,'sq':group['sq']}): text+='\n💡 Додатково: сповіщення за даними датчика.'
    return await say(cid,text,private_group_markup(group_settings(group),gid))



async def show_private_group_timing(cid,gid,group):
    return await say(cid,f"🏢 {private_group_name(gid)}\nПідчерга {group['sq']}\n\nКоли попереджати про відключення та відновлення?",
                     private_group_markup(group_timing_keyboard(group),gid))



async def show_private_group_topics(cid,gid,group):
    revision=group['revision']
    current=group['thread_id'] or 0
    known={r['thread_id']:r['title'] for r in db.all('SELECT * FROM group_topics WHERE chat_id=? ORDER BY thread_id',(gid,))}
    if current: known.setdefault(current,topic_name(gid,current))
    rows=[[(('✓ ' if current in (0,1) else '')+'General',f'gp:{gid}:settopic:{revision}:0')]]
    rows.extend([(('✓ ' if thread==current else '')+name[:45],f'gp:{gid}:settopic:{revision}:{thread}')] for thread,name in known.items() if thread not in (0,1))
    rows.extend([[('🔗 Вказати посилання на тему',f'gp:{gid}:linktopic:{revision}')],[('← Назад',f'gp:{gid}:settings')]])
    return await say(cid,f'🏢 {private_group_name(gid)}\n\nКуди надсилати сповіщення?\n\nЯкщо потрібної теми немає у списку, можна надіслати посилання на неї.',buttons(rows))



async def strip_legacy_group_buttons(message):
    if not isinstance(message,Message) or message.chat.type not in ('group','supergroup'): return
    if not message.from_user or message.from_user.id!=bot.id: return
    with contextlib.suppress(TelegramBadRequest,TelegramForbiddenError,TelegramNetworkError,TelegramServerError,TelegramRetryAfter):
        await api_call('edit_message_reply_markup',message.chat.id,message_id=message.message_id,reply_markup=None)

async def hide_known_group_panel(gid):
    card=db.get_meta(f'group_welcome:{gid}')
    if not card or not card.isdigit() or db.get_meta(f'group_panel_hidden:{gid}')==card: return
    try:
        await api_call('edit_message_reply_markup',gid,message_id=int(card),reply_markup=None)
    except (TelegramBadRequest,TelegramForbiddenError):
        pass
    except (TelegramNetworkError,TelegramServerError,TelegramRetryAfter): return
    db.set_meta(f'group_panel_hidden:{gid}',card)

async def hide_legacy_group_panels():
    for row in db.all('SELECT chat_id FROM group_registry WHERE active=1'):
        await hide_known_group_panel(row['chat_id'])



async def private_group_callback(cb):
    if not isinstance(cb.message,Message) or cb.message.chat.type!='private' or cb.message.chat.id!=cb.from_user.id: return
    parts=(cb.data or '').split(':')
    if len(parts)<3 or parts[0]!='gp' or not parts[1].startswith('-') or not parts[1][1:].isdigit(): return
    gid=int(parts[1]);cid=cb.from_user.id;action=parts[2]
    error=await private_group_permission(gid,cid)
    if error: return await cb.answer(error,show_alert=True)
    await cb.answer()
    db.run('INSERT INTO ui_cards VALUES(?,?,?) ON CONFLICT(chat_id) DO UPDATE SET message_id=excluded.message_id,revision=excluded.revision',
           (cid,cb.message.message_id,secrets.token_hex(8)))
    group=group_subscription(gid)
    if action in ('settings','panel') and len(parts)==3:
        await sync_group_details(gid)
        return await show_private_group_settings(cid,gid,checked=True)
    if action=='address' and len(parts)==3:
        if not group:
            return await show_private_group_settings(cid,gid,checked=True)
        data={'gid':gid,'group_revision':group['revision'],'name':private_group_name(gid),'token':secrets.token_hex(4)}
        db.session(cid,'address_method',data)
        return await say(cid,'🏠 Оберіть будинок для групи. Графік залишиться за підчергою; для підтримуваного будинку додадуться дані датчика.',
            buttons([[('📍 Знайти за адресою',f"addr:search:{data['token']}")],[('🔢 Залишити лише підчергу',f"addr:manual:{data['token']}")],[('← Назад',f'gp:{gid}:settings')]]))
    if action=='choose' and len(parts)==3:
        return await say(cid,f'🏢 {private_group_name(gid)}\n\nОберіть підчергу.',private_group_markup(group_queue_keyboard(group['revision'] if group else 0),gid))
    if group and action=='timing' and len(parts)==3: return await show_private_group_timing(cid,gid,group)
    if group and action=='advanced' and len(parts)==3:
        if db.get_meta(f'group_setup:{gid}'): return await show_private_group_settings(cid,gid,checked=True)
        return await say(cid,f"🏢 {private_group_name(gid)}\nДетальні налаштування · {group['sq']}",private_group_markup(group_advanced_settings(group),gid))
    if group and action=='view' and len(parts)==4 and parts[3] in ('0','1'):
        rows=[[('📅 Сьогодні',f'gp:{gid}:view:0'),('📅 Завтра',f'gp:{gid}:view:1')],[('← Налаштування групи',f'gp:{gid}:settings')]]
        return await say(cid,day_text(group_place(group),int(parts[3])),buttons(rows))
    if len(parts)<4 or not parts[3].isdigit(): return
    revision=int(parts[3])
    if revision!=(group['revision'] if group else 0): return await show_private_group_settings(cid,gid,checked=True)
    if group and db.get_meta(f'group_setup:{gid}')=='time' and action in ('topic','settopic','linktopic'):
        return await show_private_group_timing(cid,gid,group)
    if action=='sq' and len(parts)==5 and parts[4] in SUBQUEUES:
        if group: change_group(gid,{'sq':parts[4]})
        else:
            with db.conn:
                db.conn.execute('INSERT INTO group_subscriptions(chat_id,sq,created,enabled) VALUES(?,?,?,0)',(gid,parts[4],now_ts()))
                db.conn.execute('INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',(f'group_setup:{gid}','time'))
    elif group and action=='finish' and len(parts)==5 and parts[4] in ('0','5','10','30'):
        n=int(parts[4]);stage=db.get_meta(f'group_setup:{gid}')
        registry=db.one('SELECT is_forum FROM group_registry WHERE chat_id=?',(gid,))
        needs_topic=bool(stage=='time' and registry and registry['is_forum'])
        fields={'notices':jdump([n] if n else []),'off_alert':int(bool(n)),'on_alert':int(bool(n)),'enabled':0 if needs_topic else 1}
        if not n: fields['updates']=1
        change_group(gid,fields)
        if needs_topic: db.set_meta(f'group_setup:{gid}','topic')
        else: db.run('DELETE FROM meta WHERE key=?',(f'group_setup:{gid}',))
    elif group and action=='notice' and len(parts)==5 and parts[4].isdigit() and int(parts[4]) in NOTICES:
        values=set(json.loads(group['notices']));n=int(parts[4])
        values.remove(n) if n in values else values.add(n)
        change_group(gid,{'notices':jdump(sorted(values))})
    elif group and action=='toggle' and len(parts)==5 and parts[4] in ('enabled','updates','off_alert','on_alert'):
        if db.get_meta(f'group_setup:{gid}'): return await show_private_group_settings(cid,gid,checked=True)
        change_group(gid,{parts[4]:1-group[parts[4]]})
    elif group and action=='mode' and len(parts)==5 and parts[4] in ('updates','all'):
        if db.get_meta(f'group_setup:{gid}'): return await show_private_group_settings(cid,gid,checked=True)
        enabled=int(parts[4]=='all')
        change_group(gid,{'updates':1,'off_alert':enabled,'on_alert':enabled,'enabled':1,'notices':group['notices'] if json.loads(group['notices']) else '[10]'})
    elif group and action=='topic' and len(parts)==4: return await show_private_group_topics(cid,gid,group)
    elif group and action=='settopic' and len(parts)==5 and parts[4].isdigit():
        thread=int(parts[4])
        known=not thread or thread==group['thread_id'] or db.one('SELECT thread_id FROM group_topics WHERE chat_id=? AND thread_id=?',(gid,thread))
        if not known: return await show_private_group_topics(cid,gid,group)
        fields={'thread_id':thread or None}
        if db.get_meta(f'group_setup:{gid}')=='topic': fields['enabled']=1
        change_group(gid,fields)
        db.run('DELETE FROM meta WHERE key=?',(f'group_setup:{gid}',))
    elif group and action=='linktopic' and len(parts)==4:
        db.session(cid,'group_topic_link',{'gid':gid,'revision':group['revision']})
        return await say(cid,'Скопіюйте посилання на потрібну тему в Telegram і надішліть сюди одним повідомленням.\n\nПосилання має вести до цієї самої групи. Скасувати: /cancel.',buttons([[('← Назад',f'gp:{gid}:settings')]]))
    else: return
    return await show_private_group_settings(cid,gid,checked=True)



async def save_private_topic_link(message,data):
    cid=message.chat.id;gid=data.get('gid')
    if not isinstance(gid,int): return
    error=await private_group_permission(gid,cid)
    if error: return await say(cid,error)
    group=group_subscription(gid)
    if not group or group['revision']!=data.get('revision'):
        db.clear_session(cid)
        return await show_private_group_settings(cid,gid,checked=True)
    parsed=urlparse(message.text.strip())
    segments=parsed.path.strip('/').split('/')
    if parsed.scheme!='https' or parsed.netloc.lower() not in ('t.me','www.t.me'):
        return await say(cid,'Надішліть посилання на тему Telegram, що починається з https://t.me/.')
    thread=None
    if len(segments) in (3,4) and segments[0]=='c' and segments[1].isdigit() and all(v.isdigit() for v in segments[2:]):
        if int('-100'+segments[1])!=gid: return await say(cid,'Це посилання на іншу групу. Надішліть посилання на тему обраної групи.')
        thread=int(segments[2])
    elif len(segments) in (2,3) and all(v.isdigit() for v in segments[1:]):
        try: chat=await bot.get_chat(gid)
        except (TelegramBadRequest,TelegramForbiddenError,TelegramNetworkError,TelegramServerError,TelegramRetryAfter):
            return await say(cid,'Не вдалося перевірити групу. Спробуйте пізніше.')
        if segments[0].lower()!=(getattr(chat,'username',None) or '').lower(): return await say(cid,'Це посилання на іншу групу.')
        thread=int(segments[1])
    explicit=parse_qs(parsed.query).get('thread')
    if explicit and explicit[0].isdigit() and thread is not None: thread=int(explicit[0])
    if thread is None or not 0<thread<2**31: return await say(cid,'Не вдалося визначити тему. Скопіюйте саме посилання на тему Telegram.')
    db.run('INSERT OR IGNORE INTO group_topics VALUES(?,?,?)',(gid,thread,topic_name(gid,thread)))
    fields={'thread_id':None if thread==1 else thread}
    if db.get_meta(f'group_setup:{gid}')=='topic': fields['enabled']=1
    change_group(gid,fields)
    db.run('DELETE FROM meta WHERE key=?',(f'group_setup:{gid}',))
    db.clear_session(cid)
    return await show_private_group_settings(cid,gid,checked=True)



def quiet_hours(ts=None):
    hour=local_time(now_ts() if ts is None else ts).hour
    return hour>=23 or hour<7

def place_heading(p):
    address=db.one('SELECT * FROM place_addresses WHERE place_id=?',(p['id'],)) if p.get('id') else None
    label=p['name']
    if address: label+=f" · {address['settlement']}, {address['street']}, {address['house']}"
    return f"🏠 {label} · {p['sq']}"

def graph_update_heading(payload,previous,days):
    now=local_time();today=now.strftime('%d.%m.%Y')
    def state(data,day):
        if day not in data['days']: return None
        return tuple((a,b) for a,b in intervals_for({'days':{day:data['days'][day]}}) if b>now),not bool(data['days'][day])
    changed=[d for d in days if state(payload,d)!=state(previous,d)]
    if not changed: changed=days
    def scope():
        if len(changed)>1: return 'на сьогодні й завтра'
        return 'на сьогодні' if changed and changed[0]==today else 'на завтра'
    known=[d for d in changed if d in payload['days']]
    lost=[d for d in changed if d in previous['days'] and d not in payload['days']]
    if lost and not known: return '⚪ Раніше опублікований графік більше недоступний'
    if not known: return '⚪ Графік очікується'
    if known and len(known)==len(changed) and all(not payload['days'][d] for d in known):
        return '🟢 '+scope().capitalize()+' відключень не заплановано'
    appeared=known and all(d not in previous['days'] for d in known) and not lost
    return ('📅 З’явився графік ' if appeared else '🔄 Оновився графік ')+scope()

def valid_address_source(url):
    parsed=urlparse(url)
    return parsed.scheme=='https' and parsed.netloc in ('www.roe.vsei.ua','roe.vsei.ua') and parsed.path.startswith('/wp-content/uploads/') and parsed.path.lower().endswith('.pdf')

def address_normalize(value):
    value=unicodedata.normalize('NFKC',value).casefold().replace('’',"'").replace('ʼ',"'")
    return re.sub(r'\s+',' ',re.sub(r"[\W_]+",' ',value,flags=re.UNICODE)).strip()

def address_house(value):
    value=re.sub(r'\s+','',value).casefold().removeprefix('№')
    value=value.translate(str.maketrans('abceiox','авсеіох'))
    return value if re.fullmatch(r'\d{1,4}[а-яіїєґ]?(?:[/\-]\d{1,4}[а-яіїєґ]?)?',value) else None

def street_matches(details,street,house):
    query=re.sub(r'^(вулиця|вул|провулок|пров|проспект|просп)\s+','',address_normalize(street))
    fragments=re.split(r'\b(?:вул\.?|вулиця|пров\.?|провулок|проспект)\s*|,\s*(?=[А-ЯІЇЄҐа-яіїєґA-Za-z])',details,flags=re.I)
    answer=[]
    for fragment in fragments:
        normalized=address_normalize(fragment)
        match=re.search(r'(?<!\w)'+re.escape(query)+r'(?!\w)',normalized)
        if not match: continue
        tail=normalized[match.end():]
        numbers=[address_house(v) for v in re.findall(r'\b\d{1,4}(?:\s*[а-яіїєґ](?!\w))?(?!\w)',tail)]
        exact=house in numbers
        ranged=any(int(a)<=int(re.match(r'\d+',house)[0])<=int(b) for a,b in re.findall(r'(\d+)\s*[-–—]\s*(\d+)',fragment))
        if exact or ranged or not re.search(r'\d',tail) or 'частков' in normalized:
            answer.append(fragment.strip())
    return answer

def address_candidates(data):
    scope=data['scope']
    rows=db.all('SELECT * FROM address_catalog WHERE scope=? AND (?=\'city\' OR town_search LIKE ?) ORDER BY community,sq,id',
                (scope,scope,'%'+address_normalize(data['settlement'])+'%'))
    found=[]
    for row in rows:
        # A whole settlement is only a possible match when it is explicitly marked as such.
        town=address_normalize(data['settlement'])
        complete=row['details'].strip().casefold()=='повністю' or bool(re.search(r'(?<!\w)'+re.escape(town)+r'\s+повністю\b',row['town_search']))
        snippets=street_matches(row['details'],data['street'],data['house'])
        if snippets or complete:
            row['match_note']='; '.join(snippets) if snippets else row['settlements']+' — повністю'
            found.append(row)
    return found

async def place_method(cid,data):
    data={**data,'token':secrets.token_hex(4)}
    db.session(cid,'address_method',data)
    token=data['token']
    return await say(cid,'🏠 Як додати місце?\n\nМожна знайти підчергу за будинком або обрати її самостійно. Будинок додавати не обов’язково; квартира й телефон не потрібні.',
                     buttons([[('📍 Знайти за адресою',f'addr:search:{token}')],[('🔢 Обрати лише підчергу',f'addr:manual:{token}')],[('Скасувати','cancel')]]))

def address_flow(cid):
    state=db.session(cid)
    if not state or not state['kind'].startswith('address_'): return None
    data=state['payload']
    if data.get('gid'):
        group=group_subscription(data['gid'])
        if not group or group['revision']!=data.get('group_revision'): return None
    if data.get('pid'):
        p=db.place(cid,data['pid'])
        if not p or p['sq']!=data['original_sq']: return None
    return state

async def address_input(message,state):
    cid=message.chat.id;state=address_flow(cid)
    if not state: return await say(cid,'Пошук застарів. Відкрийте «Мої адреси» й почніть знову.',main_keyboard(cid))
    data=state['payload'];kind=state['kind'];text=' '.join(message.text.split())
    if data.get('gid'):
        error=await private_group_permission(data['gid'],cid)
        if error:
            db.clear_session(cid)
            return await say(cid,error)
    token=data['token']
    back=buttons([[('← До вибору способу',f'addr:restart:{token}')],[('Скасувати','cancel')]])
    if kind=='address_town':
        if not 2<=len(text)<=80: return await say(cid,'Напишіть назву населеного пункту, до 80 символів.',back)
        data['settlement']=re.sub(r'^(?:м\.|с\.|смт\s+)\s*','',text,flags=re.I).strip()
        db.session(cid,'address_street',data)
        return await say(cid,'Напишіть назву вулиці, без номера будинку. Наприклад: Соборна.',back)
    if kind=='address_street':
        if not 2<=len(text)<=80: return await say(cid,'Напишіть назву вулиці, від 2 до 80 символів.',back)
        data['street']=re.sub(r'^(?:вул\.|вулиця)\s*','',text,flags=re.I).strip()
        db.session(cid,'address_house',data)
        return await say(cid,'Напишіть номер будинку, наприклад 285А або 12/1. Номер квартири не потрібний.',back)
    if kind=='address_house':
        house=address_house(text)
        if not house: return await say(cid,'Потрібен лише номер будинку: 12, 12А або 12/1. Квартиру не вказуйте.',back)
        data['house']=house
        db.session(cid,'address_results',data)
        return await show_address_results(cid,data)
    return await say(cid,'Оберіть дію кнопкою або скасуйте пошук: /cancel.',back)

async def show_address_results(cid,data,page=0):
    found=address_candidates(data);page=max(0,min(page,max(0,(len(found)-1)//6)))
    rows=[];token=data['token']
    for row in found[page*6:page*6+6]:
        rows.append([(f"Підчерга {row['sq']} · {row['community'][:24]}",f"addr:pick:{token}:{row['id']}")])
    nav=[]
    if page: nav.append(('←',f'addr:page:{token}:{page-1}'))
    if len(found)>(page+1)*6: nav.append(('Далі →',f'addr:page:{token}:{page+1}'))
    if nav: rows.append(nav)
    rows.extend([[('🔎 Інший пошук',f'addr:search:{token}')],[('🔢 Обрати лише підчергу',f'addr:manual:{token}')],[('Скасувати','cancel')]])
    heading=f"📍 {data['settlement']}, {data['street']}, {data['house']}"
    info=(f'Знайдено можливих відповідностей: {len(found)}. Відкрийте запис і перевірте будинки та примітки перед підтвердженням.' if found else
          'Однозначної відповідності не знайдено. Спробуйте коротшу назву вулиці або оберіть підчергу самостійно. Бот не вгадує підчергу.')
    return await say(cid,heading+'\n\n'+info+f"\n\nДовідник: {db.get_meta('address_catalog_date','не завантажено')}",buttons(rows))

async def address_callback(cid,parts):
    if len(parts)<3: return
    action=parts[1]
    if action in ('begin','unlink') and len(parts)==3 and parts[2].isdigit():
        p=db.place(cid,int(parts[2]))
        if not p: return await show_places(cid)
        if action=='unlink':
            db.run('DELETE FROM place_addresses WHERE place_id=?',(p['id'],))
            return await show_places(cid)
        return await place_method(cid,{'pid':p['id'],'original_sq':p['sq'],'name':p['name']})
    state=address_flow(cid)
    if not state or parts[2]!=state['payload']['token']:
        return await say(cid,'Цей пошук уже завершено або застарів. Відкрийте «Мої адреси».',main_keyboard(cid))
    data=state['payload'];token=data['token']
    if data.get('gid'):
        error=await private_group_permission(data['gid'],cid)
        if error:
            db.clear_session(cid)
            return await say(cid,error)
    if action=='restart' and len(parts)==3: return await place_method(cid,{k:v for k,v in data.items() if k in ('pid','original_sq','name','gid','group_revision')})
    if action=='manual' and len(parts)==3:
        if data.get('gid'):
            gid=data['gid']
            db.run('DELETE FROM group_addresses WHERE chat_id=?',(gid,))
            change_group(gid,{'sq':group_subscription(gid)['sq']})
            db.clear_session(cid)
            return await say(cid,'Оберіть підчергу для групи.',private_group_markup(group_queue_keyboard(group_subscription(gid)['revision']),gid))
        if data.get('pid'):
            db.clear_session(cid)
            return await say(cid,'Оберіть підчергу самостійно. При зміні підчерги попередня прив’язка до будинку буде прибрана.',queue_keyboard(f"sqchange:{data['pid']}"))
        db.session(cid,'addqueue',{'name':data['name']})
        return await say(cid,'Оберіть свою підчергу. Адресу вказувати не потрібно.',queue_keyboard('sqnew'))
    if action=='search' and len(parts)==3:
        if not db.one('SELECT id FROM address_catalog LIMIT 1'):
            return await say(cid,'Довідник адрес зараз недоступний. Можна обрати підчергу вручну.',buttons([[('🔢 Обрати підчергу',f'addr:manual:{token}')],[('Скасувати','cancel')]]))
        db.session(cid,'address_scope',data)
        return await say(cid,'Де розташований будинок?',buttons([[('м. Рівне',f'addr:scope:{token}:city')],[('Рівненська область',f'addr:scope:{token}:region')],[('Скасувати','cancel')]]))
    if action=='scope' and len(parts)==4 and parts[3] in ('city','region'):
        data['scope']=parts[3]
        if parts[3]=='city':
            data['settlement']='Рівне';db.session(cid,'address_street',data)
            return await say(cid,'Напишіть назву вулиці, без номера будинку. Наприклад: Соборна.',buttons([[('Скасувати','cancel')]]))
        db.session(cid,'address_town',data)
        return await say(cid,'Напишіть назву населеного пункту. Наприклад: Березне. Квартиру чи телефон вводити не потрібно.',buttons([[('Скасувати','cancel')]]))
    if action=='page' and len(parts)==4 and parts[3].isdigit() and state['kind']=='address_results':
        return await show_address_results(cid,data,int(parts[3]))
    if action=='pick' and len(parts)==4 and state['kind']=='address_results':
        row=next((r for r in address_candidates(data) if r['id']==parts[3]),None)
        if not row: return await show_address_results(cid,data)
        data['entry_id']=row['id'];data['entry_sq']=row['sq']
        db.session(cid,'address_confirm',data)
        note=row['match_note'][:1500]
        text=(f"📍 {data['settlement']}, {data['street']}, {data['house']}\n\nПідчерга в обраному записі: {row['sq']}\n"
              f"Громада: {row['community']}\n\nЗапис джерела:\n{row['settlements'][:450]}\n{note}\n\n"
              'Перевірте номер будинку, діапазони та позначку «частково». Підчерга застосовується лише після вашого підтвердження. Графік і надалі береться за підчергою, а не з вимірювання світла у будинку.')
        markup=buttons([[('✅ Підтвердити будинок і підчергу',f'addr:confirm:{token}')],[('← До результатів',f'addr:results:{token}')],[('Скасувати','cancel')]])
        markup.inline_keyboard.insert(1,[InlineKeyboardButton(text=f"📄 Офіційний документ · стор. {row['page']}",url=row['source_url']+f"#page={row['page']}")])
        return await say(cid,text+f"\n\nДовідник: {db.get_meta('address_catalog_date','')}",markup)
    if action=='results' and len(parts)==3 and state['kind']=='address_confirm':
        db.session(cid,'address_results',data);return await show_address_results(cid,data)
    if action=='confirm' and len(parts)==3 and state['kind']=='address_confirm':
        row=db.one('SELECT * FROM address_catalog WHERE id=?',(data.get('entry_id'),))
        if not row or row['sq']!=data.get('entry_sq'): return await place_method(cid,data)
        if data.get('gid'):
            gid=data['gid']
            with db.conn:
                db.conn.execute('UPDATE group_subscriptions SET sq=?,revision=revision+1,blocked=0 WHERE chat_id=?',(row['sq'],gid))
                db.conn.execute("UPDATE outbox SET status='cancelled' WHERE chat_id=? AND kind LIKE 'group_%' AND status='pending'",(gid,))
                db.conn.execute('INSERT INTO group_addresses VALUES(?,?,?,?,?,?,?) ON CONFLICT(chat_id) DO UPDATE SET settlement=excluded.settlement,street=excluded.street,house=excluded.house,source_url=excluded.source_url,source_note=excluded.source_note,confirmed=excluded.confirmed',
                    (gid,data['settlement'],data['street'],data['house'],row['source_url'],row['details'][:2000],now_ts()))
            db.clear_session(cid)
            return await show_private_group_settings(cid,gid,checked=True)
        first=not db.places(cid)
        if data.get('pid'): p=db.place(cid,data['pid'])
        else:
            if len(db.places(cid))>=MAX_PLACES: return await show_places(cid)
            p=db.add_place(cid,data['name'],row['sq'])
        with db.conn:
            if p['sq']!=row['sq']:
                db.conn.execute('UPDATE places SET sq=? WHERE id=? AND chat_id=?',(row['sq'],p['id'],cid))
                db.conn.execute("UPDATE outbox SET status='cancelled' WHERE place_id=? AND status='pending'",(p['id'],))
            db.conn.execute('INSERT INTO place_addresses VALUES(?,?,?,?,?,?,?) ON CONFLICT(place_id) DO UPDATE SET settlement=excluded.settlement,street=excluded.street,house=excluded.house,source_url=excluded.source_url,source_note=excluded.source_note,confirmed=excluded.confirmed',
                            (p['id'],data['settlement'],data['street'],data['house'],row['source_url'],row['details'][:2000],now_ts()))
        db.clear_session(cid)
        if first:
            db.session(cid,'firstnotice',{'pid':p['id']})
            return await say(cid,'✅ Будинок збережено.\nЗа скільки хвилин попереджати про відключення та відновлення?',
                             buttons([[(f'За {n} хв',f"welcome_notice:{p['id']}:{n}") for n in NOTICES]]))
        return await say(cid,'✅ Будинок збережено.\n\n'+status_text(cid),main_keyboard(cid))

async def check_address_sources():
    day=local_time().strftime('%Y-%m-%d')
    if db.get_meta('address_source_check')==day or not db.get_meta('address_catalog_sources'): return
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=25)) as session:
            async with session.get(URL,headers={'User-Agent':'ROE-Light-Bot/3.0'}) as response:
                response.raise_for_status();raw=await response.content.read(2*1024*1024+1)
                if len(raw)>2*1024*1024: raise ValueError('Oversized directory source page')
        soup=BeautifulSoup(raw,'lxml');links=set()
        for a in soup.find_all('a',href=True):
            label=a.get_text(' ',strip=True).casefold()
            if 'дізнатися чергу' in label:
                link=urljoin(URL,a['href'])
                if valid_address_source(link): links.add(link)
        if len(links)>=2:
            db.set_meta('address_source_check',day)
            if links!=set(json.loads(db.get_meta('address_catalog_sources'))):
                if ADMIN_ID: db.enqueue(ADMIN_ID,'📍 На сайті змінилися посилання на довідники підчерг. Потрібно перевірити й оновити address_catalog.json. Збережені підчерги користувачів автоматично не змінено.',kind='admin',dedupe='address-sources:'+hashlib.sha256(jdump(sorted(links)).encode()).hexdigest()[:16])
    except (aiohttp.ClientError,TimeoutError,ValueError): log.warning('Address source check unavailable; cached catalog kept')

async def main():
    global db,bot
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if not BOT_TOKEN: raise RuntimeError("Add BOT_TOKEN in Render Environment")
    db=Store()
    bot=Bot(BOT_TOKEN)
    tasks=[]
    try:
        # Discard no queued Telegram updates. Never start a second polling instance.
        await bot.delete_webhook(drop_pending_updates=False)
        me=await bot.get_me()
        if me.username: db.set_meta('bot_username',me.username)
        with contextlib.suppress(TelegramBadRequest,TelegramNetworkError,TelegramRetryAfter,TelegramServerError):
            await bot.set_my_commands([BotCommand(command=c,description=d) for c,d in [
              ("start","Почати / увімкнути сповіщення"),("status","Поточний стан"),
              ("schedule","Графік на сьогодні"),("notice","Налаштування сповіщень"),
              ("stop","Вимкнути сповіщення"),("about","Про бота та підтримка"),("feedback","Написати відгук")]])
            await bot.set_my_commands([BotCommand(command=c,description=d) for c,d in [
              ("schedule","Графік будинку"),("setup","Підключити групу — для адміністратора"),
              ("settings","Налаштування групи — для адміністратора"),("stop","Вимкнути сповіщення групи")]],scope=BotCommandScopeAllGroupChats())
        tasks=[asyncio.create_task(fn(),name=fn.__name__) for fn in (site_loop,reminder_loop,outbox_loop,maintenance_loop,growth_loop,hide_legacy_group_panels)]
        try:
            from xiaomi_sensor import monitor
            tasks.append(asyncio.create_task(monitor(db,ADMIN_ID,DATA_DIR),name='xiaomi_sensor'))
        except ImportError:
            log.warning('Optional Xiaomi module unavailable; regular bot remains active')
        log.info("Light bot v3.2 started; users=%s; groups=%s",db.one("SELECT COUNT(*) n FROM users")["n"],db.one("SELECT COUNT(*) n FROM group_subscriptions")["n"])
        await dp.start_polling(bot)
    finally:
        for task in tasks: task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        await bot.session.close()
        db.conn.close()

if __name__=="__main__":
    asyncio.run(main())













