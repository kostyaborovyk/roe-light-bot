"""Address-scoped building sensor. One poller; no subqueue-wide sensor broadcasts."""
import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import stat
import time
import re
import secrets
import unicodedata
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from xiaomi_cloud import read_state, validate_session

TZ = ZoneInfo('Europe/Kyiv')
LOG = logging.getLogger('xiaomi-sensor')
VALID = ('online', 'offline')


def small_json(path, private=False):
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 16384:
        raise ValueError('Invalid local configuration')
    if private and os.name != 'nt' and stat.S_IMODE(path.stat().st_mode) & 0o077:
        raise ValueError('Session must be private')
    return json.loads(path.read_text(encoding='utf-8'))


def address_hash(row):
    return hashlib.sha256(json.dumps([row[k] for k in ('settlement', 'street', 'house')],
                         ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def binding(db, admin, config):
    if admin <= 0 or not isinstance(config, dict) or config.get('enabled') is not True:
        return None
    pid = config.get('place_id')
    if type(pid) is not int or pid <= 0:
        return None
    # A physical sensor belongs to its configured building, independently of the
    # owner's personal subscription. This snapshot is installed only at rollout.
    building=config.get('building_address')
    if isinstance(building,dict) and supported_address({**building,'sq':config.get('sq')}):
        return {**building,'sq':config['sq'],'id':pid,'chat_id':admin,
                'name':'ЖК «Шоколад»','enabled':1,'subscribed':1,'blocked':0}
    row = db.one('SELECT p.*,u.subscribed,u.blocked,a.settlement,a.street,a.house '
                 'FROM places p JOIN users u ON u.chat_id=p.chat_id '
                 'JOIN place_addresses a ON a.place_id=p.id WHERE p.id=? AND p.chat_id=?', (pid, admin))
    if not row or row['sq'] != config.get('sq') or address_hash(row) != config.get('address_hash'):
        return None
    return row


def fresh_state():
    return {'stable': None, 'candidate': None, 'candidate_since': 0, 'samples': 0,
            'last_checked': 0, 'error_since': 0, 'errors': 0, 'error_notified': False,
            'uncertain': False, 'offline_since': 0, 'sequence': 0}


def binding_key(admin, place, session):
    return hashlib.sha256(f'{admin}:{place["id"]}:{place["sq"]}:{session["user_id"]}:{session["target_mac"]}'.encode()).hexdigest()[:24]


def delivery_allowed(db, admin, directory, row):
    """Recheck opt-in/address at delivery, including retries of already queued events."""
    if row['kind']=='sensor_review':
        return review_delivery_allowed(db,admin,directory,row)
    if row['kind'] in ('building_sensor','group_sensor'):
        return public_delivery_allowed(db,admin,directory,row)
    try:
        if row['chat_id'] != admin or admin <= 0:
            return False
        folder = Path(directory) / 'xiaomi'
        config = small_json(folder / 'config.json')
        place = binding(db, admin, config)
        user=db.one('SELECT subscribed,blocked FROM users WHERE chat_id=?',(admin,))
        if (not place or row['place_id'] != place['id'] or not place['enabled']
                or not user or not user['subscribed'] or user['blocked']):
            return False
        session = validate_session(small_json(folder / 'session.json', private=True))
        payload = json.loads(row['payload'])
        return payload.get('sensor_binding') == binding_key(admin, place, session)
    except Exception:
        return False


def observe(previous, raw, ts, poll=60):
    """Two consistent samples; unknown observations can never imply power off."""
    state = dict(previous or fresh_state())
    if state.get('last_checked') and ts - state['last_checked'] > poll * 3:
        state.update(candidate=None, candidate_since=0, samples=0, uncertain=True)
    state['last_checked'] = ts
    event = None
    if raw not in VALID:
        state.update(candidate=None, candidate_since=0, samples=0, uncertain=True)
        state['errors'] += 1
        if not state['error_since']:
            state['error_since'] = ts
        if state['errors'] >= 3 and ts - state['error_since'] >= poll * 2 and not state['error_notified']:
            state['error_notified'] = True
            event = {'kind': 'unavailable', 'at': ts}
    else:
        state['errors'] = 0
        state['error_since'] = 0
        if raw == state['stable'] and not state['error_notified'] and not state['uncertain']:
            state.update(candidate=None, candidate_since=0, samples=0)
        else:
            if state['candidate'] != raw:
                state.update(candidate=raw, candidate_since=ts, samples=1)
            else:
                state['samples'] += 1
            if state['samples'] >= 2 and ts - state['candidate_since'] >= max(30, poll * .75):
                before = state['stable']
                event = {'kind': 'initial' if before is None else 'recovered' if before == raw else raw,
                         'status': raw, 'at': state['candidate_since'], 'uncertain': state['uncertain']}
                if raw == 'online' and before == 'offline' and not state['uncertain']:
                    event['offline_seconds'] = max(0, state['candidate_since'] - state['offline_since'])
                if raw == 'offline' and before != 'offline':
                    state['offline_since'] = state['candidate_since']
                state.update(stable=raw, candidate=None, candidate_since=0, samples=0,
                             error_notified=False, uncertain=False)
    if event:
        state['sequence'] += 1
        event['sequence'] = state['sequence']
    return state, event


def schedule_intervals(payload):
    """Use the same continuous periods as the bot's reminder scheduler."""
    intervals = []
    for day, ranges in payload.get('days', {}).items():
        midnight = datetime.strptime(day, '%d.%m.%Y').replace(tzinfo=TZ)
        for start, end in ranges:
            def clock(value):
                h, minute = map(int, value.split(':'))
                if not 0 <= h <= 24 or not 0 <= minute < 60 or (h == 24 and minute):
                    raise ValueError('Invalid time')
                return midnight + timedelta(hours=h, minutes=minute)
            a, b = clock(start), clock(end)
            if end == '23:59': b += timedelta(minutes=1)
            if b < a: b += timedelta(days=1)
            if b > a: intervals.append((a, b))
    merged = []
    for a, b in sorted(intervals):
        if merged and a <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(b, merged[-1][1]))
        else:
            merged.append((a, b))
    return merged


def interval_hours(start, end):
    last = '24:00' if end.date() > start.date() and end.hour == end.minute == 0 else end.strftime('%H:%M')
    return start.strftime('%H:%M') + '–' + last


def schedule_note(db, sq, ts, checked_ts=None):
    payload, fetched = db.schedule(sq)
    if not fetched or not 0 <= (ts if checked_ts is None else checked_ts) - fetched <= 900:
        return 'За графіком: актуальні дані поки недоступні.'
    now = datetime.fromtimestamp(ts, TZ)
    days = payload.get('days', {})
    day = now.strftime('%d.%m.%Y')
    try:
        for a, b in schedule_intervals(payload):
            if a <= now < b:
                return f'За графіком: відключення {interval_hours(a, b)}.'
        if day in days:
            return 'За графіком: зараз має бути світло.'
        return 'За графіком: дані на сьогодні ще очікуються.'
    except (TypeError, ValueError, AttributeError):
        return 'За графіком: стан поки не визначено.'


def message(db, place, event, ts):
    location=f"🏠 Соборна, 285А · підчерга {place['sq']}"
    clock=datetime.fromtimestamp(event['at'],TZ).strftime('%H:%M')
    if event['kind']=='scheduled_online':
        return (f'🟢 За даними датчика, наразі відключення не застосовано\n🕒 Перевірено о {clock}\n\n{location}\n\n'
                f"📅 Відключення за графіком: {event['hours']}\n\nЯкщо світло вимкнуть — повідомимо.")
    status=event.get('status')
    title=('🟢 За даними датчика, світло відновилося' if status=='online' else
           '🔴 За даними датчика, світло зникло')
    if event['kind']=='initial': title='💡 Датчик підключено'
    if event['kind']=='connection': title='🟢 За даними датчика, світло є'
    if event['kind']=='unavailable':
        return '⚪ Дані датчика тимчасово недоступні. Графіки й звичайні попередження продовжують працювати.'
    note=event.get('schedule_note') or schedule_note(db,place['sq'],ts)
    if event.get('outside'):
        title='🔴 Виявлено відключення поза графіком'
        note='📅 За опублікованим графіком зараз має бути світло.\n\nПричина та час відновлення поки невідомі.'
    elif note.startswith('За графіком: відключення '):
        hours=note.removeprefix('За графіком: відключення ').rstrip('.')
        note=(f'📅 За графіком відключення мало тривати до {hours.split("–")[-1]}.' if status=='online'
              else f'📅 Відключення за графіком: {hours}')
    elif note=='За графіком: зараз має бути світло.':
        note='📅 За графіком зараз має бути світло.'
    elif status=='offline':
        note=('📅 Графік на сьогодні ще очікується.' if 'очікуються' in note else '📅 Актуальний графік недоступний.')+'\nЧас відновлення поки невідомий.'
    else: note='📅 '+note.removeprefix('За графіком: ')
    if event.get('possible'):
        from sensor_incidents import ADVICE
        delayed=event.get('mismatch_kind')=='delayed'
        title='⚠️ Можлива затримка відновлення світла' if delayed else '⚠️ Можливе відключення поза графіком' if event.get('phase')=='on' else '⚠️ Можливе відключення світла'
        if delayed:
            if event.get('expected_end'):
                end=datetime.fromtimestamp(event['expected_end'],TZ).strftime('%H:%M')
                note=f'📅 Відновлення за графіком очікувалося о {end}.'
            else:
                note='📅 Відключення за графіком мало завершитися.'
            return (f'{title}\n🕒 За даними датчика, світла ще немає\n\n{location}\n\n{note}\n\n'
                    'Причина затримки та час відновлення поки невідомі. Перевірте наявність електроенергії у своїй квартирі.')
        since=datetime.fromtimestamp(event['mismatch_since'],TZ).strftime('%H:%M')
        clock_line=f'🕒 Розбіжність спостерігається з {since}'
        note=('📅 За графіком зараз має бути світло.' if event.get('phase')=='on' else '📅 Актуальний графік недоступний.')+'\nДатчик залишається недоступним понад 10 хвилин.'
        return f'{title}\n{clock_line}\n\n{location}\n\n{note}\n\n{ADVICE}'
    if event.get('delayed'):
        title='🔴 Відновлення світла затримується'
        note='📅 Відключення за графіком мало завершитися. Час відновлення поки невідомий.'
    clock_line=f'🕒 Стан перевірено о {clock}'  if event['kind']=='connection' else f'🕒 Час виявлення: {clock}'
    return f'{title}\n{clock_line}\n\n{location}\n\n{note}'


def supported_address(row):
    """Exact building only; never share one sensor with the entire subqueue."""
    def normalize(value):
        return re.sub(r'[^\w]+',' ',unicodedata.normalize('NFKC',str(value)).casefold()).strip()
    town=re.sub(r'^(?:м|місто) +','',normalize(row.get('settlement','')))
    street=re.sub(r'^(?:вул|вулиця) +','',normalize(row.get('street','')))
    house=re.sub(r'\s+','',str(row.get('house','')).casefold()).removeprefix('№').replace('a','а')
    return town=='рівне' and street=='соборна' and house=='285а' and row.get('sq')=='5.1'


def recipients(db):
    people=db.all('SELECT p.*,a.settlement,a.street,a.house FROM places p JOIN users u ON u.chat_id=p.chat_id JOIN place_addresses a ON a.place_id=p.id WHERE p.enabled=1 AND u.subscribed=1 AND u.blocked=0')
    groups=db.all('SELECT g.*,a.settlement,a.street,a.house FROM group_subscriptions g JOIN group_addresses a ON a.chat_id=g.chat_id JOIN group_registry r ON r.chat_id=g.chat_id WHERE g.enabled=1 AND g.blocked=0 AND r.active=1')
    return [dict(p,sensor_group=False) for p in people if supported_address(p)]+[dict(g,name='ЖК «Шоколад»',sensor_group=True) for g in groups if supported_address(g)]


def recipient(db,row):
    if row['chat_id']<0:
        return db.one('SELECT g.*,a.settlement,a.street,a.house,r.active FROM group_subscriptions g JOIN group_addresses a ON a.chat_id=g.chat_id JOIN group_registry r ON r.chat_id=g.chat_id WHERE g.chat_id=?',(row['chat_id'],))
    return db.one('SELECT p.*,a.settlement,a.street,a.house,u.subscribed,u.blocked FROM places p JOIN users u ON u.chat_id=p.chat_id JOIN place_addresses a ON a.place_id=p.id WHERE p.id=? AND p.chat_id=?',(row['place_id'],row['chat_id']))


def sensor_source(db,admin,directory):
    folder=Path(directory)/'xiaomi'
    config=small_json(folder/'config.json')
    place=binding(db,admin,config)
    if not place or not supported_address(place): return None
    session=validate_session(small_json(folder/'session.json',private=True))
    return place,binding_key(admin,place,session)


def already_online(db,admin,directory,row,ts):
    try:
        p=recipient(db,row)
        if not p or not supported_address(p): return False
        source=sensor_source(db,admin,directory)
        if not source: return False
        saved=db.one('SELECT payload FROM sensor_tests WHERE key=?',(source[1],))
        state=json.loads(saved['payload']) if saved else {}
        return (state.get('stable')=='online' and state.get('candidate') is None
                and not state.get('errors') and not state.get('uncertain')
                and 0<=ts-state.get('last_checked',0)<=150)
    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error): return False


def current_building_status(db,admin,directory,place,ts):
    """Read the shared observation for the home screen; never poll the cloud here."""
    row=recipient(db,{'chat_id':place['chat_id'],'place_id':place['id']})
    if not row or not supported_address(row): return None
    unknown={'state':'unknown','text':'⚪ Наявність світла уточнюється'}
    try:
        source=sensor_source(db,admin,directory)
        if not source: return unknown
        saved=db.one('SELECT payload FROM sensor_tests WHERE key=?',(source[1],))
        state=json.loads(saved['payload']) if saved else {}
        if (state.get('errors') or state.get('uncertain') or state.get('candidate') is not None
                or not 0<=ts-state.get('last_checked',0)<=150): return unknown
        status=state.get('stable')
        if status=='offline' and (state.get('incident') or {}).get('decision') in ('on','skip'): return unknown
        if status=='online': title='🟢 За даними датчика, світло є'
        elif status=='offline' and state.get('public_off'):
            title='⚠️ Можливе відключення: датчик недоступний' if state.get('public_uncertain') else '🔴 За даними датчика, світла немає'
        else: return unknown
        clock=datetime.fromtimestamp(state['last_checked'],TZ).strftime('%H:%M')
        return {'state':status,'text':f'{title}\n🕒 Перевірено о {clock}'}
    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error): return unknown


def public_delivery_allowed(db,admin,directory,row):
    try:
        source=sensor_source(db,admin,directory)
        if not source: return False
        p=recipient(db,row)
        payload=json.loads(row['payload'])
        if not p or not supported_address(p) or not p['enabled'] or p['blocked']: return False
        if row['chat_id']>0 and not p['subscribed']: return False
        if row['chat_id']<0 and (not p['active'] or payload.get('group_revision')!=p['revision']): return False
        field='on_alert' if payload.get('sensor_status')=='online' else 'off_alert'
        automatic_group_notice=row['chat_id']<0 and payload.get('sensor_schedule_online') is True
        if not automatic_group_notice and not p[field]: return False
        if payload.get('sensor_schedule_online'):
            from sensor_incidents import graph_state
            period=payload.get('sensor_schedule_period') or {}
            graph=graph_state(db,p['sq'],int(time.time()))
            if graph['phase']!='off' or graph.get('start')!=period.get('start') or graph['end']!=period.get('end'): return False
        if payload.get('sensor_status')=='offline' and not payload.get('sensor_authorized'): return False
        saved=db.one('SELECT payload FROM sensor_tests WHERE key=?',(source[1],))
        state=json.loads(saved['payload']) if saved else {}
        return (payload.get('sensor_binding')==source[1] and payload.get('sensor_sequence')==state.get('sequence')
                and state.get('stable')==payload.get('sensor_status') and not state.get('errors')
                and not state.get('uncertain') and state.get('candidate') is None
                and 0<=int(time.time())-state.get('last_checked',0)<=150)
    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error): return False


def prepare_store(db):
    if not db.one("SELECT name FROM sqlite_master WHERE type='table' AND name='sensor_tests'"):
        db.backup()
        db.run('CREATE TABLE IF NOT EXISTS sensor_tests(key TEXT PRIMARY KEY,payload TEXT NOT NULL)')
    from sensor_incidents import prepare
    prepare(db)


def fanout(db,place,key,event,ts):
    seen=set()
    for target in recipients(db):
        cid=target['chat_id']
        if cid in seen: continue
        automatic_group_notice=target['sensor_group'] and event['kind']=='scheduled_online'
        if not automatic_group_notice and not target['on_alert' if event['status']=='online' else 'off_alert']: continue
        seen.add(cid)
        group=target['sensor_group']
        kind='group_sensor' if group else 'building_sensor'
        markup=None if group else {'inline_keyboard':[
            [{'text':'📅 Відкрити графік','callback_data':f"open:{target['id']}:0"}],
            [{'text':'💡 Повідомити','callback_data':f"light:{target['sq']}:ask"},
             {'text':'👀 Чи є світло?','callback_data':f"light:{target['sq']}:view"}]]}
        payload={'text':message(db,target,event,ts),'markup':markup,'sensor_binding':key,
                 'sensor_sequence':event['sequence'],'sensor_status':event['status'],'sensor_authorized':True,'sensor_incident':event.get('incident_id'),'sensor_possible':bool(event.get('possible'))}
        if event['kind']=='scheduled_online': payload.update(sensor_schedule_online=True,sensor_schedule_period=event['schedule_period'])
        if group: payload.update(group_revision=target['revision'],group_sq=target['sq'])
        db.conn.execute('INSERT OR IGNORE INTO outbox(chat_id,kind,payload,dedupe,place_id,due,expires,created) VALUES(?,?,?,?,?,?,?,?)',
            (cid,kind,json.dumps(payload,ensure_ascii=False),f"building:{key}:{event.get('delivery_key',event['sequence'])}:{cid}",None if group else target['id'],ts,ts+180,ts))

def review_delivery_allowed(db,admin,directory,row):
    try:
        if row['chat_id']!=admin: return False
        source=sensor_source(db,admin,directory)
        if not source: return False
        saved=db.one('SELECT payload FROM sensor_tests WHERE key=?',(source[1],))
        state=json.loads(saved['payload']) if saved else {}
        request=state.get('review') or {}
        payload=json.loads(row['payload'])
        if (payload.get('sensor_binding')!=source[1] or payload.get('review_token')!=request.get('token')
                or request.get('expires',0)<=int(time.time()) or state.get('stable')!='offline'): return False
        if (state.get('candidate') is not None or state.get('errors') or state.get('uncertain')
                or not 0<=int(time.time())-state.get('last_checked',0)<=150): return None
        return True
    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error): return False


def queue_group_connection(db,place,key,ts):
    """One current-online notice per configured group, using the normal outbox."""
    saved=db.one('SELECT payload FROM sensor_tests WHERE key=?',(key,))
    state=json.loads(saved['payload']) if saved else {}
    if (state.get('stable')!='online' or state.get('candidate') is not None or state.get('errors')
            or state.get('uncertain') or not 0<=ts-state.get('last_checked',0)<=150): return
    with db.conn:
        for group in recipients(db):
            if not group['sensor_group'] or not group['on_alert']: continue
            dedupe=f"building-connect:{key}:{group['chat_id']}"
            old=db.one('SELECT id,status FROM outbox WHERE dedupe=?',(dedupe,))
            if old and old['status'] in ('sent','pending','failed'): continue
            # A real restoration at connection time already conveys the current
            # state; avoid sending two green messages for that same observation.
            if db.one("SELECT id FROM outbox WHERE chat_id=? AND kind='group_sensor' AND status IN ('pending','sent') AND json_extract(payload,'$.sensor_binding')=? AND json_extract(payload,'$.sensor_sequence')=? AND json_extract(payload,'$.sensor_status')='online' AND dedupe!=?",
                      (group['chat_id'],key,state['sequence'],dedupe)): continue
            event={'kind':'connection','status':'online','at':state['last_checked']}
            payload=json.dumps({'text':message(db,group,event,ts),'sensor_binding':key,
                'sensor_sequence':state['sequence'],'sensor_status':'online','connection':True,
                'group_revision':group['revision'],'group_sq':group['sq']},ensure_ascii=False)
            if old:
                db.conn.execute("UPDATE outbox SET payload=?,status='pending',due=?,expires=?,attempts=0,error=NULL WHERE id=?",(payload,ts,ts+180,old['id']))
            else:
                db.conn.execute('INSERT INTO outbox(chat_id,kind,payload,dedupe,due,expires,created) VALUES(?,?,?,?,?,?,?)',
                    (group['chat_id'],'group_sensor',payload,dedupe,ts,ts+180,ts))


def confirm_review(db,admin,directory,cid,token,choice,ts):
    if cid!=admin or choice not in ('off','on','skip'): return 'Недоступно.'
    try:
        source=sensor_source(db,admin,directory)
        if not source: return 'Датчик недоступний.'
        place,key=source
        with db.conn:
            saved=db.one('SELECT payload FROM sensor_tests WHERE key=?',(key,))
            state=json.loads(saved['payload']) if saved else {}
            request=state.get('review') or {}
            if request.get('token')!=token or request.get('expires',0)<=ts:
                return 'Цей запит уже завершено або застарів.'
            if (state.get('stable')!='offline' or state.get('candidate') is not None
                    or state.get('errors') or state.get('uncertain')
                    or not 0<=ts-state.get('last_checked',0)<=150):
                return 'Стан датчика змінився або перевірка недоступна. Необхідна свіжа перевірка.'
            from sensor_incidents import confirm
            accepted=confirm(db,place,key,state,request,choice,ts)
            state['review']=None
            db.conn.execute('UPDATE sensor_tests SET payload=? WHERE key=?',(json.dumps(state,separators=(',',':')),key))
            db.conn.execute("UPDATE outbox SET status='cancelled' WHERE kind='sensor_review' AND status='pending'")
        if not accepted: return 'Про це відключення вже повідомлено. Повторного сповіщення не буде.'
        return 'Підтверджено. Сповіщення поставлено в чергу.' if choice=='off' else 'Збережено. Мешканцям нічого не надсилатиметься.'
    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error): return 'Не вдалося перевірити запит. Спробувати пізніше.'


def record(db, place, key, raw, ts, poll=60):
    from sensor_incidents import process
    with db.conn:
        old=db.one('SELECT payload FROM sensor_tests WHERE key=?',(key,))
        previous=json.loads(old['payload']) if old else {}
        state,event=observe(previous or None,raw,ts,poll)
        if event:
            db.conn.execute("UPDATE outbox SET status='cancelled' WHERE kind IN ('sensor_test','building_sensor','group_sensor') AND status='pending'")
            if event['kind'] in ('online','offline'):
                db.conn.execute("UPDATE outbox SET status='cancelled' WHERE kind='sensor_review' AND status='pending'")
            elif event['kind']=='unavailable':
                payload=json.dumps({'text':message(db,place,event,ts),'sensor_binding':key},ensure_ascii=False)
                db.conn.execute('INSERT OR IGNORE INTO outbox(chat_id,kind,payload,dedupe,place_id,due,expires,created) VALUES(?,?,?,?,?,?,?,?)',
                    (place['chat_id'],'sensor_test',payload,f"xiaomi:{key}:{state['sequence']}",place['id'],ts,ts+180,ts))
        process(db,place,key,previous,state,event,raw,ts,poll)
        db.conn.execute('INSERT INTO sensor_tests VALUES(?,?) ON CONFLICT(key) DO UPDATE SET payload=excluded.payload',(key,json.dumps(state,separators=(',',':'))))
    return event


async def monitor(db, admin, directory):
    folder = Path(directory) / 'xiaomi'
    if admin <= 0 or not (folder / 'config.json').is_file():
        LOG.info('Building Xiaomi test disabled')
        return
    failures = 0
    while True:
        delay = 60
        try:
            config = small_json(folder / 'config.json')
            place = binding(db, admin, config)
            if not place:
                LOG.warning('Building Xiaomi test paused: binding unavailable or changed')
                await asyncio.sleep(300)
                continue
            session = validate_session(small_json(folder / 'session.json', private=True))
            key = binding_key(admin, place, session)
            prepare_store(db)
            raw = await asyncio.to_thread(read_state, session)
            ts = int(time.time())
            event = record(db, place, key, raw, ts)
            queue_group_connection(db,place,key,ts)
            day=datetime.fromtimestamp(ts,TZ).date().isoformat()
            if db.get_meta('building_history_cleanup')!=day:
                with db.conn:
                    db.conn.execute('DELETE FROM building_journal WHERE at<?',(ts-90*86400,))
                    db.conn.execute('DELETE FROM building_incidents WHERE ended<?',(ts-90*86400,))
                    db.conn.execute('DELETE FROM building_sensor_days WHERE day<?',((datetime.fromtimestamp(ts,TZ).date()-timedelta(days=90)).isoformat(),))
                    db.conn.execute('INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',('building_history_cleanup',day))
            if event:
                LOG.info('Building Xiaomi event queued: %s', event['kind'])
            failures = 0 if raw in VALID else failures + 1
            # A failed cloud request changes neither subscription settings nor outage state.
            if failures > 3:
                delay = min(300, 60 * 2 ** min(failures - 3, 3))
        except asyncio.CancelledError:
            raise
        except Exception as error:
            LOG.warning('Building Xiaomi test unavailable: %s', type(error).__name__)
            delay = 300
        await asyncio.sleep(delay)
