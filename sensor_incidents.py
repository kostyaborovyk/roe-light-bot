"""Building incident policy and bounded audit history; no network or Telegram calls."""
import json
import secrets
from datetime import datetime, timedelta

import xiaomi_sensor as sensor

TZ = sensor.TZ
ADVICE = 'Можливе відключення або збій зв’язку. Перевірте наявність електроенергії у своїй квартирі.'


def prepare(db):
    if db.one("SELECT name FROM sqlite_master WHERE name='building_incidents'"):
        return
    db.backup()
    with db.conn:
        db.conn.execute('BEGIN IMMEDIATE')
        db.conn.execute('CREATE TABLE IF NOT EXISTS building_incidents(id TEXT PRIMARY KEY,sensor_key TEXT NOT NULL,started INTEGER NOT NULL,ended INTEGER,classification TEXT NOT NULL,decision TEXT NOT NULL,announced INTEGER NOT NULL,graph TEXT NOT NULL,details TEXT NOT NULL)')
        db.conn.execute('CREATE TABLE IF NOT EXISTS building_journal(id INTEGER PRIMARY KEY,sensor_key TEXT NOT NULL,incident_id TEXT,kind TEXT NOT NULL,at INTEGER NOT NULL,details TEXT NOT NULL)')
        db.conn.execute('CREATE INDEX IF NOT EXISTS building_journal_time ON building_journal(at)')
        db.conn.execute('CREATE TABLE IF NOT EXISTS building_sensor_days(day TEXT NOT NULL,sensor_key TEXT NOT NULL,changes INTEGER NOT NULL DEFAULT 0,cloud_errors INTEGER NOT NULL DEFAULT 0,last_good INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(day,sensor_key))')
        db.conn.execute('INSERT OR IGNORE INTO meta VALUES(?,?)',('building_incidents_started',str(int(sensor.time.time()))))


def log(db,key,inc,kind,ts,details=None):
    db.conn.execute('INSERT INTO building_journal(sensor_key,incident_id,kind,at,details) VALUES(?,?,?,?,?)',
                    (key,inc.get('id') if inc else None,kind,ts,json.dumps(details or {},ensure_ascii=False)))


def save_incident(db,key,inc):
    db.conn.execute('INSERT INTO building_incidents VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET ended=excluded.ended,decision=excluded.decision,announced=excluded.announced,details=excluded.details',
        (inc['id'],key,inc['started'],inc.get('ended'),inc['kind'],inc['decision'],int(inc['announced']),
         json.dumps(inc['graph'],ensure_ascii=False),json.dumps(inc,ensure_ascii=False)))


def graph_state(db,sq,ts,checked_ts=None):
    """Compare each healthy sample with fresh schedule coverage, including midnight."""
    payload,fetched=db.schedule(sq)
    snapshot={'fetched':fetched,'days':payload.get('days',{}),'pending':payload.get('pending',[])}
    answer={'phase':'unknown','snapshot':snapshot,'end':None,'last_end':None}
    if not fetched or not 0<=(ts if checked_ts is None else checked_ts)-fetched<=900: return answer
    now=datetime.fromtimestamp(ts,TZ)
    try:
        intervals=[]
        for day,ranges in snapshot['days'].items():
            start=datetime.strptime(day,'%d.%m.%Y').replace(tzinfo=TZ)
            for a,b in ranges:
                def clock(value):
                    h,m=map(int,value.split(':'))
                    if not 0<=h<=24 or not 0<=m<60 or h==24 and m: raise ValueError('clock')
                    return start+timedelta(hours=h,minutes=m)
                left,right=clock(a),clock(b)
                if b=='23:59': right+=timedelta(minutes=1)
                if right<left: right+=timedelta(days=1)
                intervals.append((int(left.timestamp()),int(right.timestamp())))
        active=next(((a,b) for a,b in intervals if a<=ts<b),None)
        if active: answer.update(phase='off',start=active[0],end=active[1])
        elif now.strftime('%d.%m.%Y') in snapshot['days']:
            answer.update(phase='on',last_end=max((b for a,b in intervals if b<=ts),default=None))
    except (ValueError,TypeError,AttributeError): pass
    return answer


def admin_notice(db,place,key,inc,text,ts,tag,markup=None):
    payload=json.dumps({'text':text,'markup':markup,'sensor_binding':key},ensure_ascii=False)
    db.conn.execute('INSERT OR IGNORE INTO outbox(chat_id,kind,payload,dedupe,place_id,due,expires,created) VALUES(?,?,?,?,?,?,?,?)',
        (place['chat_id'],'sensor_test',payload,f"incident-admin:{inc['id']}:{tag}",place['id'],ts,ts+1800,ts))


def ask(db,place,key,state,inc,event,ts,phase):
    old=state.get('review')
    if old:
        inc['asked']=True
        return
    token=secrets.token_hex(8)
    event={**event,'sequence':state['sequence'],'incident_id':inc['id']}
    state['review']={'token':token,'event':event,'expires':ts+1800,'incident_id':inc['id']}
    clock=datetime.fromtimestamp(event['at'],TZ).strftime('%H:%M')
    note='За графіком зараз має бути світло.' if phase=='on' else 'Актуальний графік недоступний.'
    if inc.get('mismatch_kind')=='delayed':
        note='Відключення за графіком мало завершитися, але датчик залишається недоступним.'
    text=(f'⚠️ Перевірити наявність світла\n🕒 Датчик став недоступним о {clock}\n\n🏠 Соборна, 285А\n\n📅 {note}\n\n'
          'Надіслати мешканцям повідомлення про відключення?\nБез відповіді після 10 хвилин і 10 успішних перевірок надійде одне попередження.')
    markup={'inline_keyboard':[[{'text':'🔴 Світла немає','callback_data':f'sr:{token}:off'},
                              {'text':'🟢 Світло є','callback_data':f'sr:{token}:on'}],
                             [{'text':'Пропустити','callback_data':f'sr:{token}:skip'}]]}
    payload=json.dumps({'text':text,'markup':markup,'sensor_binding':key,'review_token':token},ensure_ascii=False)
    db.conn.execute('INSERT OR IGNORE INTO outbox(chat_id,kind,payload,dedupe,due,expires,created) VALUES(?,?,?,?,?,?,?)',
        (place['chat_id'],'sensor_review',payload,f'review:{key}:{token}',ts,ts+1800,ts))
    inc['asked']=True
    log(db,key,inc,'review_requested',ts,{'phase':phase})


def new_incident(db,key,state,event,ts,graph,adopt=False):
    kind={'off':'planned','on':'outside','unknown':'unknown'}[graph['phase']]
    inc={'id':secrets.token_hex(12),'started':event.get('at',ts),'kind':kind,'decision':'pending',
         'announced':bool(state.get('public_off')) if adopt else False,'asked':False,
         'graph':graph['snapshot'],'phase':graph['phase'],'phase_end':graph['end'],'planned_end':graph['end'],
         'samples':0,'since':None,'last_sample':None,'mismatch_kind':None,'notice_sent':False,'delayed_notice_end':None}
    if adopt and inc['announced']: inc['decision']='planned'
    if adopt and 'review' in state and state['review'] is None and state.get('public_off') is False:
        # Older releases did not retain which dismissal button was pressed.
        # Preserve a possible explicit dismissal instead of overriding it.
        inc['decision']='skip'
    if adopt and state.get('review'): inc['asked']=True
    log(db,key,inc,'adopted' if adopt else 'incident_started',ts,{'classification':kind})
    return inc


def publish(db,place,key,state,inc,event,ts,mode):
    delayed=inc.get('mismatch_kind')=='delayed' and inc.get('expected_end')
    delivery_key=f"{inc['id']}:{mode}"+(f':delayed:{delayed}' if delayed else '')
    event={**event,'kind':'offline','status':'offline','sequence':state['sequence'],'incident_id':inc['id'],
           'delivery_key':delivery_key}
    if mode=='auto':
        event.update(possible=True,mismatch_kind=inc['mismatch_kind'],mismatch_since=inc['mismatch_at'],
                     expected_end=inc.get('expected_end'),phase=inc.get('mismatch_phase'))
    elif inc.get('mismatch_kind')=='delayed':
        event.update(delayed=True,expected_end=inc.get('expected_end'))
    sensor.fanout(db,place,key,event,ts)
    inc.update(announced=True,notice_sent=mode!='planned',decision=mode)
    if delayed: inc['delayed_notice_end']=delayed
    state.update(public_off=True,public_uncertain=mode=='auto',review=None)
    db.conn.execute("UPDATE outbox SET status='cancelled' WHERE kind='sensor_review' AND status='pending'")
    log(db,key,inc,{'auto':'auto_notice','manual':'manual_off','planned':'planned_notice'}[mode],ts,
        {'phase':inc.get('mismatch_phase',inc['phase']),'since':inc.get('mismatch_at'),'expected_end':inc.get('expected_end')})


def scheduled_online(db,place,key,previous,state,raw,ts,graph,poll):
    """One durable notice per scheduled interval, after ten healthy online minutes."""
    healthy=(raw=='online' and state.get('stable')=='online' and state.get('candidate') is None
             and not state.get('errors') and not state.get('uncertain'))
    if graph['phase']!='off' or not healthy:
        state.pop('schedule_online_watch',None)
        return
    start,end=graph['start'],graph['end']
    watch=state.get('schedule_online_watch') or {}
    last=previous.get('last_checked',0)
    if watch.get('start')!=start or not 0<=ts-last<=poll*3:
        watch={'start':start,'since':ts}
    state['schedule_online_watch']=watch
    if ts-start<600 or ts-watch['since']<600: return
    marker=f'schedule-online:{key}:{start}'
    if db.one('SELECT value FROM meta WHERE key=?',(marker,)): return
    # A restoration already announced in this interval supplies the same information.
    restored=db.one("SELECT id FROM building_journal WHERE sensor_key=? AND kind='restored_notice' AND at>=? AND at<? LIMIT 1",(key,start,end))
    db.conn.execute('INSERT OR IGNORE INTO meta VALUES(?,?)',(marker,str(end)))
    db.conn.execute("DELETE FROM meta WHERE key LIKE 'schedule-online:%' AND CAST(value AS INTEGER)<?",(ts-90*86400,))
    if restored: return
    hours=datetime.fromtimestamp(start,TZ).strftime('%H:%M')+'–'+('24:00' if datetime.fromtimestamp(end,TZ).date()>datetime.fromtimestamp(start,TZ).date() else datetime.fromtimestamp(end,TZ).strftime('%H:%M'))
    sensor.fanout(db,place,key,{'kind':'scheduled_online','status':'online','at':ts,'sequence':state['sequence'],
        'delivery_key':f'schedule-online:{start}','schedule_period':{'start':start,'end':end},'hours':hours},ts)
    log(db,key,None,'schedule_online_notice',ts,{'phase':'off','graph':graph['snapshot'],'period_start':start})


def known_outage_end(inc):
    """Keep the last known deadline even if the website temporarily loses its plan."""
    if inc.get('planned_end'): return inc['planned_end']
    if inc.get('phase')=='off' and inc.get('phase_end'): return inc['phase_end']
    # Upgrade an incident opened before planned_end was stored, using its snapshot.
    try:
        for day,ranges in inc.get('graph',{}).get('days',{}).items():
            date=datetime.strptime(day,'%d.%m.%Y').replace(tzinfo=TZ)
            for left,right in ranges:
                def clock(value):
                    h,m=map(int,value.split(':'))
                    return date+timedelta(hours=h,minutes=m)
                a,b=clock(left),clock(right)
                if right=='23:59': b+=timedelta(minutes=1)
                if b<a: b+=timedelta(days=1)
                if a.timestamp()<=inc['started']<b.timestamp(): return int(b.timestamp())
    except (ValueError,TypeError,KeyError,AttributeError): pass
    return None


def delay_announced(inc,end):
    if 'delayed_notice_end' in inc: return inc['delayed_notice_end']==end
    # Preserve already delivered delay warnings from releases before stage separation.
    return bool(inc.get('notice_sent') and inc.get('mismatch_kind')=='delayed' and inc.get('expected_end')==end)


def review_needed(inc,graph,ts):
    if not inc.get('announced'): return True
    end=known_outage_end(inc)
    return bool(graph['phase']=='on' and end and ts>=end and not delay_announced(inc,end))


def discard_review(db,state,inc):
    request=state.get('review')
    if request:
        db.conn.execute("UPDATE outbox SET status='cancelled' WHERE kind='sensor_review' AND status='pending' AND json_extract(payload,'$.review_token')=?",(request['token'],))
    state['review']=None
    inc.update(samples=0,since=None,last_sample=None,mismatch_active=False,reset_wait=True,asked=False)


def process(db,place,key,previous,state,event,raw,ts,poll=60):
    """Called on every poll, not just on edges: restoration deadlines also matter."""
    day=datetime.fromtimestamp(ts,TZ).date().isoformat()
    changed=bool(event and event['kind'] in ('online','offline'))
    event_day=datetime.fromtimestamp(event['at'],TZ).date().isoformat() if changed else day
    db.conn.execute('INSERT INTO building_sensor_days VALUES(?,?,?,?,?) ON CONFLICT(day,sensor_key) DO UPDATE SET changes=changes+excluded.changes,cloud_errors=cloud_errors+excluded.cloud_errors,last_good=MAX(last_good,excluded.last_good)',
        (day,key,int(changed and event_day==day),int(raw not in sensor.VALID),ts if raw in sensor.VALID else 0))
    if changed and event_day!=day:
        db.conn.execute('INSERT INTO building_sensor_days VALUES(?,?,1,0,0) ON CONFLICT(day,sensor_key) DO UPDATE SET changes=changes+1',(event_day,key))
    if changed: log(db,key,state.get('incident'),'observation_'+raw,event['at'])
    if event and event['kind']=='unavailable': log(db,key,state.get('incident'),'cloud_unavailable',ts)
    if event and event['kind']=='recovered': log(db,key,state.get('incident'),'cloud_recovered',ts)
    inc=state.get('incident')
    graph=graph_state(db,place['sq'],ts)
    scheduled_online(db,place,key,previous,state,raw,ts,graph,poll)
    if changed and raw=='offline':
        if inc and not inc.get('ended'):
            inc['ended']=ts
            save_incident(db,key,inc)
        origin=graph_state(db,place['sq'],event['at'],checked_ts=ts)
        # A schedule fetched between the two samples is still current evidence.
        if origin['phase']=='unknown' and graph['phase']=='off': origin=graph
        state.update(public_off=False,public_uncertain=False,review=None)
        inc=new_incident(db,key,state,event,ts,origin)
        state['incident']=inc
        if origin['phase']=='off':
            planned={**event,'schedule_note':sensor.schedule_note(db,place['sq'],event['at'],checked_ts=ts)}
            publish(db,place,key,state,inc,planned,ts,'planned')
    if state.get('stable')=='offline' and not inc:
        inc=new_incident(db,key,state,{'at':ts},ts,graph,adopt=True)
        state['incident']=inc
    if changed and raw=='online':
        published=inc['announced'] if inc else state.get('public_off',previous.get('stable')=='offline')
        if published:
            sensor.fanout(db,place,key,{**event,'incident_id':inc['id'] if inc else None,'delivery_key':f"{inc['id']}:restored" if inc else state['sequence']},ts)
            log(db,key,inc,'restored_notice',ts)
        elif inc and inc.get('mismatch_at'):
            admin_notice(db,place,key,inc,'🟢 Датчик знову доступний. Розсилка мешканцям не виконувалася.',ts,'closed')
            log(db,key,inc,'closed_unpublished',ts)
        if inc:
            inc['ended']=event['at']
            save_incident(db,key,inc)
        state.update(incident=None,public_off=False,public_uncertain=False,review=None)
        return
    if not inc or state.get('stable')!='offline': return
    if 'delayed_notice_end' not in inc:
        inc['delayed_notice_end']=inc.get('expected_end') if inc.get('notice_sent') and inc.get('mismatch_kind')=='delayed' else None
    inc['planned_end']=graph['end'] if graph['phase']=='off' else known_outage_end(inc)
    if inc.get('announced') and not review_needed(inc,graph,ts):
        # Loss of the schedule is not a second power outage. Invalidate even an
        # already displayed review from older versions, but keep restoration logic.
        discard_review(db,state,inc)
        inc.update(phase=graph['phase'],phase_end=graph['end'])
        save_incident(db,key,inc)
        return
    # Explicit admin decisions last for the whole offline episode.
    if inc['decision'] in ('on','skip'):
        save_incident(db,key,inc)
        return
    boundary=known_outage_end(inc)
    delay_now=bool(graph['phase']=='on' and boundary and boundary<=ts)
    if delay_now and (inc.get('mismatch_kind')!='delayed' or inc.get('expected_end')!=boundary):
        # The restoration deadline is a separate stage, even when the initial
        # outage was already confirmed manually or announced automatically.
        discard_review(db,state,inc)
    mismatch=graph['phase']!='off'
    if mismatch and not inc.get('mismatch_active'):
        boundary=known_outage_end(inc) or (graph.get('last_end') if inc['kind']=='planned' else None)
        delayed=bool(graph['phase']=='on' and boundary and boundary<=ts)
        since=boundary if boundary and boundary<=ts and ts-boundary<=poll*3 else (inc['started'] if changed else ts)
        inc.update(mismatch_at=since,mismatch_active=True,mismatch_kind='delayed' if delayed else inc['kind'],
                   mismatch_phase=graph['phase'],expected_end=boundary if delayed else None)
        log(db,key,inc,'mismatch_started',ts,{'since':since,'phase':graph['phase'],'kind':inc['mismatch_kind'],'graph':graph['snapshot']})
    healthy=(raw=='offline' and state.get('candidate') is None and not state.get('errors') and not state.get('uncertain'))
    if mismatch and (not inc.get('notice_sent') or delay_now and not delay_announced(inc,boundary)):
        event_for_review={'kind':'offline','status':'offline','at':inc['started'],
            'outside':graph['phase']=='on','schedule_note':sensor.schedule_note(db,place['sq'],inc['started'],checked_ts=ts)}
        if healthy and not inc['asked']: ask(db,place,key,state,inc,event_for_review,ts,graph['phase'])
        last=inc.get('last_sample')
        if not healthy or (last is not None and ts-last>poll*3):
            inc.update(samples=0,since=None,last_sample=None,reset_wait=True)
        if healthy:
            if inc.get('since') is None:
                inc['since']=ts if inc.get('reset_wait') else inc['mismatch_at']
                inc['reset_wait']=False
            if inc.get('last_sample') is None or ts-inc['last_sample']>=max(30,poll*.75):
                inc['samples']+=1
                inc['last_sample']=ts
            if inc['samples']>=10 and ts-inc['since']>=600:
                publish(db,place,key,state,inc,event_for_review,ts,'auto')
    elif not mismatch:
        inc.update(samples=0,since=None,last_sample=None,mismatch_active=False,reset_wait=True)
    inc.update(phase=graph['phase'],phase_end=graph['end'])
    save_incident(db,key,inc)


def confirm(db,place,key,state,request,choice,ts):
    inc=state.get('incident')
    if not inc:
        inc=new_incident(db,key,state,request['event'],ts,graph_state(db,place['sq'],ts),adopt=True)
        state['incident']=inc
    graph=graph_state(db,place['sq'],ts)
    if not review_needed(inc,graph,ts) or (inc.get('announced') and
            (inc.get('mismatch_kind')!='delayed' or inc.get('expected_end')!=known_outage_end(inc))):
        discard_review(db,state,inc)
        save_incident(db,key,inc)
        return False
    if choice=='off':
        publish(db,place,key,state,inc,request['event'],ts,'manual')
    else:
        inc['decision']=choice
        state.update(public_off=inc['announced'],review=None)
        log(db,key,inc,'manual_'+choice,ts)
    save_incident(db,key,inc)
    return True


def available(db):
    return bool(db.one("SELECT name FROM sqlite_master WHERE name='building_incidents'"))


def statistics(db,start,end):
    if not available(db): return ''
    a=int(datetime.combine(start,datetime.min.time(),TZ).timestamp())
    b=int(datetime.combine(end+timedelta(days=1),datetime.min.time(),TZ).timestamp())
    counts={r['kind']:r['n'] for r in db.all('SELECT kind,COUNT(*) n FROM building_journal WHERE at>=? AND at<? GROUP BY kind',(a,b))}
    days=db.one('SELECT COALESCE(SUM(changes),0) changes,COALESCE(SUM(cloud_errors),0) errors,MAX(last_good) last_good FROM building_sensor_days WHERE day BETWEEN ? AND ?',(start.isoformat(),end.isoformat()))
    deliveries=db.all("SELECT status,COUNT(*) n FROM outbox WHERE kind IN ('building_sensor','group_sensor') AND created>=? AND created<? GROUP BY status",(a,b))
    delivery={r['status']:r['n'] for r in deliveries}
    lines=['🏠 Соборна, 285А · дані датчика',f"Зміни стану: {days['changes']}",f"Відключення в межах графіка: {counts.get('planned_notice',0)}",
        f"Розбіжності з графіком: {counts.get('mismatch_started',0)}",f"Підтверджено вручну: {counts.get('manual_off',0)}",
        f"Автоматичні попередження після очікування: {counts.get('auto_notice',0)}",f"Розбіжності без розсилки: {counts.get('closed_unpublished',0)}",
        f"Помилки перевірки Xiaomi: {days['errors']}"]
    lines.append(f"Рішень «світло є» / «пропустити»: {counts.get('manual_on',0)} / {counts.get('manual_skip',0)}")
    if days['last_good']: lines.append('Остання успішна перевірка за період: '+datetime.fromtimestamp(days['last_good'],TZ).strftime('%d.%m %H:%M'))
    lines.append(f"Доставка: надіслано {delivery.get('sent',0)}, невдалих {delivery.get('failed',0)}, у черзі {delivery.get('pending',0)}")
    began=int(db.get_meta('building_incidents_started','0'))
    if began>=a: lines.append('Облік із '+datetime.fromtimestamp(began,TZ).strftime('%d.%m %H:%M')+'; період неповний.')
    if not days['last_good'] and not counts: lines.append('Спостережень за цей період ще немає.')
    return '\n'.join(lines)


LABELS={'incident_started':'Початок недоступності','adopted':'Початок обліку поточного стану','observation_online':'Датчик у мережі',
 'observation_offline':'Датчик поза мережею','planned_notice':'Сповіщення в межах графіка','mismatch_started':'Розбіжність із графіком',
 'review_requested':'Запит адміністратору','auto_notice':'Автоматичне попередження після очікування','manual_off':'Адміністратор: світла немає',
 'manual_on':'Адміністратор: світло є','manual_skip':'Адміністратор: пропущено','restored_notice':'Сповіщення про відновлення',
 'closed_unpublished':'Завершено без розсилки','cloud_unavailable':'Перевірка Xiaomi недоступна','cloud_recovered':'Перевірка Xiaomi відновилася',
 'schedule_online_notice':'Світло є під час планового відключення'}


def history(db,page=0):
    if not available(db): return '🏠 Події будинку\n\nОблік ще не розпочато.',False
    rows=db.all('SELECT * FROM building_journal ORDER BY at DESC,id DESC LIMIT 9 OFFSET ?',(page*8,))
    lines=['🏠 Події будинку · Соборна, 285А']
    for row in rows[:8]:
        detail=json.loads(row['details']);line=datetime.fromtimestamp(row['at'],TZ).strftime('%d.%m %H:%M')+' · '+LABELS.get(row['kind'],row['kind'])
        phase=detail.get('phase')
        if phase: line+='\nЗа графіком: '+{'on':'має бути світло','off':'відключення','unknown':'дані недоступні'}[phase]
        incident=db.one('SELECT graph FROM building_incidents WHERE id=?',(row['incident_id'],)) if row['incident_id'] else None
        graph=detail.get('graph') or (json.loads(incident['graph']) if incident else None)
        if graph:
            day=datetime.fromtimestamp(row['at'],TZ).strftime('%d.%m.%Y')
            ranges=graph.get('days',{}).get(day)
            if ranges is not None:
                line+='\nОпубліковані години: '+(', '.join(a+'–'+b for a,b in ranges) if ranges else 'відключень не заплановано')
        mode={'planned_notice':'planned','manual_off':'manual','auto_notice':'auto','restored_notice':'restored'}.get(row['kind'])
        if mode and row['incident_id']:
            deliveries=db.all('SELECT status,COUNT(*) n FROM outbox WHERE dedupe LIKE ? GROUP BY status',(f"building:%:{row['incident_id']}:{mode}:%",))
            counts={r['status']:r['n'] for r in deliveries}
            line+=f"\nДоставка: {counts.get('sent',0)} надіслано, {counts.get('pending',0)} у черзі, {counts.get('failed',0)} невдалих"
        lines.append(line)
    if not rows: lines.append('Подій ще немає.')
    return '\n\n'.join(lines),len(rows)>8
