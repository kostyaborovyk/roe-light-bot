"""Public read-only calendar pilot. No Telegram, Xiaomi or user database access."""
import hashlib
from html import escape as html_escape
import re
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone

from flask import Flask, Response, request
from schedule_source import TZ, intervals_for, parse_schedules

SOURCE = 'https://www.roe.vsei.ua/disconnections/'
app = Flask(__name__)
lock = threading.Lock()
cache = {'checked': 0, 'retry': 0, 'body': None, 'etag': None}


def escape(value):
    return value.replace('\\', '\\\\').replace('\n', '\\n').replace(';', '\\;').replace(',', '\\,')


def fold(line):
    """RFC 5545: fold at 75 UTF-8 octets without splitting characters."""
    out, chunk, length = [], '', 0
    for char in line:
        size = len(char.encode('utf-8'))
        if length + size > 75:
            out.append(chunk)
            chunk, length = ' ', 1
        chunk += char
        length += size
    return '\r\n'.join(out + [chunk])


def utc(dt):
    return dt.astimezone(timezone.utc).strftime('%Y%m%dT%H%M%SZ')


def calendar(payload, marker, now=None):
    now = now or datetime.now(TZ)
    today = now.strftime('%d.%m.%Y')
    # Never turn a missing current graph into an empty/cancelled calendar.
    if today not in payload['days'] or today in payload.get('pending', []):
        raise ValueError('Current schedule is not published')
    match = re.search(r'(\d{2}\.\d{2}\.\d{4})\s*(\d{2}:\d{2})', marker)
    updated = (datetime.strptime(' '.join(match.groups()), '%d.%m.%Y %H:%M').replace(tzinfo=TZ)
               if match else now.replace(hour=0, minute=0, second=0, microsecond=0))
    if updated.date() < now.date() - timedelta(days=1) or updated > now + timedelta(minutes=15):
        raise ValueError('Source snapshot is too old')
    lines = ['BEGIN:VCALENDAR', 'VERSION:2.0', 'PRODID:-//ROE Light Bot//Calendar Pilot//UK',
             'CALSCALE:GREGORIAN', 'METHOD:PUBLISH', 'X-WR-CALNAME:Рівне · світло · 5.1',
             'X-WR-TIMEZONE:Europe/Kyiv', 'REFRESH-INTERVAL;VALUE=DURATION:PT15M',
             'X-PUBLISHED-TTL:PT15M']
    for start, end in intervals_for(payload):
        if end < now - timedelta(days=7) or start > now + timedelta(days=7):
            continue
        # End-time changes update the same event rather than adding a duplicate.
        uid = 'roe-5.1-' + utc(start) + '@roe-light-bot'
        description = (f'Планове відключення · підчерга 5.1.\n{marker}\n'
                       'Графік може змінюватися. Це план, а не фактичний стан світла.\n'
                       'Календар оновлюється із затримкою, яку визначає ваш застосунок.\n'
                       f'Джерело: {SOURCE}')
        lines += ['BEGIN:VEVENT', 'UID:' + uid, 'DTSTAMP:' + utc(updated),
                  'LAST-MODIFIED:' + utc(updated), 'SEQUENCE:' + str(int(updated.timestamp())),
                  'DTSTART:' + utc(start), 'DTEND:' + utc(end),
                  'SUMMARY:Можливе відключення · 5.1', 'DESCRIPTION:' + escape(description),
                  'URL:' + SOURCE, 'TRANSP:TRANSPARENT', 'STATUS:TENTATIVE', 'END:VEVENT']
    lines.append('END:VCALENDAR')
    return ('\r\n'.join(fold(line) for line in lines) + '\r\n').encode('utf-8')


def load():
    with lock:
        ts = time.monotonic()
        if cache['body'] is not None and ts - cache['checked'] < 300:
            return cache['body'], cache['etag']
        if ts < cache['retry']:
            raise ValueError('Source retry pending')
        try:
            req = urllib.request.Request(SOURCE, headers={'User-Agent': 'ROE-Light-Bot/2.0'})
            with urllib.request.urlopen(req, timeout=20) as response:
                raw = response.read(4_000_001)
                if len(raw) > 4_000_000:
                    raise ValueError('Source size limit exceeded')
                html = raw.decode(response.headers.get_content_charset() or 'utf-8', errors='replace')
            marker, schedules = parse_schedules(html)
            body = calendar(schedules['5.1'], marker)
        except Exception:
            cache['retry'] = ts + 60
            raise
        etag = '"' + hashlib.sha256(body).hexdigest() + '"'
        cache.update(checked=time.monotonic(), body=body, etag=etag, retry=0)
        return body, etag


@app.get('/healthz')
def health():
    return 'ok\n'


@app.get('/5.1.ics')
def feed():
    try:
        body, etag = load()
    except Exception as exc:
        app.logger.warning('Calendar source unavailable: %s', type(exc).__name__)
        # Calendar apps keep their last copy instead of deleting existing events.
        return Response('Графік тимчасово недоступний. Спробуйте пізніше.\n', status=503,
                        headers={'Retry-After': '60', 'Cache-Control': 'no-store'})
    headers = {'ETag': etag, 'Cache-Control': 'public, max-age=300',
               'Content-Disposition': 'inline; filename="roe-5.1.ics"',
               'X-Content-Type-Options': 'nosniff'}
    if request.if_none_match.contains(etag.strip('"')):
        return Response(status=304, headers=headers)
    return Response(body, content_type='text/calendar; charset=utf-8', headers=headers)


@app.get('/')
def home():
    return '''<!doctype html><html lang="uk"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Календар світла · 5.1</title>
<style>body{font:18px system-ui;max-width:640px;margin:48px auto;padding:0 24px;line-height:1.6}a{color:#1764c0}</style>
<h1>⚡ Календар світла · 5.1</h1>
<p>Пробна підписка на графік Рівнеобленерго. Події позначені як «вільний» і не блокують зайнятість.</p>
<p><a href="''' + html_escape(request.url_root.replace('https://', 'webcal://').replace('http://', 'webcal://'), quote=True) + '''5.1.ics">Підписатися на iPhone</a></p>
<p>Для Google Calendar та Outlook: додати календар <b>за URL</b>, використавши посилання нижче. Одноразове імпортування файлу не оновлює графік.</p>
<p><a href="/5.1.ics">Посилання на календар 5.1</a></p>
<p>Оновлення залежать від застосунку й можуть затримуватися на години. Для оперативних повідомлень залишається Telegram-бот.</p>
<p>Це графік можливих відключень, а не показники датчика. Пілот на безкоштовному сервері: перше відкриття може бути повільним.</p></html>'''
