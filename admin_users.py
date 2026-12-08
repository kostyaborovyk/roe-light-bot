"""Private administrator controls; restrictions are independent of Telegram blocks."""
import json
import re
import secrets

WARNING='Ваш доступ до бота буде обмежено.'
DENIED='Ваш доступ до бота обмежено адміністратором.'


class RestrictedDelivery(Exception):
    pass


def delivery_allowed(db,admin,cid,method,text=''):
    if method not in ('send_message','send_document','edit_message_text','edit_message_reply_markup') or not restricted(db,cid,admin): return True
    return method=='send_message' and (text==WARNING or text.startswith((DENIED,'Видалити всі ваші адреси','Ваші дані видалено')))


def prepare(db):
    if db.one("SELECT name FROM sqlite_master WHERE name='admin_restrictions'"): return
    db.backup()
    db.run('CREATE TABLE IF NOT EXISTS admin_restrictions(chat_id INTEGER PRIMARY KEY,restricted INTEGER NOT NULL DEFAULT 0,revision INTEGER NOT NULL DEFAULT 0,updated INTEGER NOT NULL,warned_at INTEGER NOT NULL DEFAULT 0,previous_subscription INTEGER NOT NULL DEFAULT 0)')


def restricted(db,cid,admin):
    if not cid or cid<=0 or cid==admin: return False
    row=db.one('SELECT restricted FROM admin_restrictions WHERE chat_id=?',(cid,))
    return bool(row and row['restricted'])


def parse_id(value):
    return int(value) if re.fullmatch(r'[1-9][0-9]{0,15}',str(value)) else None


def revision(db,uid):
    row=db.one('SELECT revision FROM admin_restrictions WHERE chat_id=?',(uid,))
    return row['revision'] if row else 0


async def lookup(m,cid,value):
    if cid!=m.ADMIN_ID or cid<=0: return
    m.db.clear_session(cid)
    uid=parse_id(value)
    if not uid: return await m.say(cid,'Введіть коректний числовий Telegram ID.',m.admin_keyboard())
    user=m.db.one('SELECT * FROM users WHERE chat_id=?',(uid,))
    ban=m.db.one('SELECT * FROM admin_restrictions WHERE chat_id=?',(uid,))
    if not user and not ban: return await m.say(cid,f'ID {uid} у базі бота не знайдено.',m.admin_keyboard())
    locked=restricted(m.db,uid,m.ADMIN_ID)
    count=m.db.one('SELECT COUNT(*) n FROM places WHERE chat_id=? AND enabled=1',(uid,))['n']
    text=(f'👤 Користувач {uid}\n\nДоступ: '+('обмежено' if locked else 'дозволено')+
          '\nПідписка: '+('увімкнена' if user and user['subscribed'] else 'вимкнена')+
          f'\nАктивних адрес / підчерг: {count}')
    if user and user['blocked']: text+='\nTelegram: бот недоступний для надсилання.'
    if ban and ban['warned_at']:
        delivery=m.db.one("SELECT status FROM outbox WHERE chat_id=? AND kind='admin_warning' ORDER BY id DESC LIMIT 1",(uid,))
        label={'pending':'у черзі','sent':'надіслано','failed':'не доставлено','expired':'термін доставки минув','cancelled':'скасовано'}
        text+='\nПопередження: '+label.get(delivery['status'],'немає даних') if delivery else '\nПопередження раніше створювалося.'
    rows=[]
    if uid!=m.ADMIN_ID:
        if user and not locked and not user['blocked']: rows.append([('✉️ Попередити',f'au:warn:{uid}')])
        rows.append([('✅ Розблокувати' if locked else '🚫 Заблокувати',f"au:{'unban' if locked else 'ban'}:{uid}")])
    rows.extend([[('🔄 Оновити',f'au:view:{uid}')],[('🔎 Інший ID','admin:users')],[('⬅️ Адмінка','admin:growthback')]])
    await m.say(cid,text,m.buttons(rows))


async def callback(m,cid,parts):
    if cid!=m.ADMIN_ID or cid<=0: return
    if len(parts)!=3: return
    action,value=parts[1:]
    if action=='view': return await lookup(m,cid,value)
    if action=='confirm':
        session=m.db.session(cid)
        if not session or session['kind']!='admin_user_confirm' or session['payload'].get('token')!=value:
            return await m.say(cid,'Підтвердження вже використане або застаріло.',m.admin_keyboard())
        data=session['payload'];uid=data['uid'];action=data['action']
        m.db.clear_session(cid)
        if uid==m.ADMIN_ID or revision(m.db,uid)!=data['revision']:
            return await m.say(cid,'Стан користувача змінився. Відкрийте його картку ще раз.',m.admin_keyboard())
        user=m.db.one('SELECT * FROM users WHERE chat_id=?',(uid,))
        if not user and not m.db.one('SELECT chat_id FROM admin_restrictions WHERE chat_id=?',(uid,)):
            return await m.say(cid,'Користувача вже немає в базі.',m.admin_keyboard())
        ts=m.now_ts()
        locked=restricted(m.db,uid,m.ADMIN_ID)
        if action=='warn':
            if not user or user['blocked'] or locked: return await lookup(m,cid,uid)
            old=m.db.one('SELECT warned_at FROM admin_restrictions WHERE chat_id=?',(uid,))
            if old and ts-old['warned_at']<60:
                return await m.say(cid,'Попередження вже створено. Повторити можна через хвилину.',m.admin_keyboard())
            with m.db.conn:
                m.db.conn.execute('INSERT INTO admin_restrictions(chat_id,updated,warned_at,revision) VALUES(?,?,?,1) ON CONFLICT(chat_id) DO UPDATE SET warned_at=excluded.warned_at,updated=excluded.updated,revision=revision+1',(uid,ts,ts))
                m.db.enqueue(uid,WARNING,kind='admin_warning',dedupe=f'admin-warning:{uid}:{value}',expires=ts+3600)
            await m.say(cid,'✅ Попередження поставлено в чергу. Доступ поки не обмежено.')
        elif action in ('ban','unban'):
            want=action=='ban'
            if want==locked: return await lookup(m,cid,uid)
            with m.db.conn:
                if want:
                    m.db.conn.execute('INSERT INTO admin_restrictions(chat_id,restricted,revision,updated,previous_subscription) VALUES(?,1,1,?,?) ON CONFLICT(chat_id) DO UPDATE SET restricted=1,revision=revision+1,updated=excluded.updated,previous_subscription=excluded.previous_subscription',(uid,ts,int(bool(user and user['subscribed']))))
                    m.db.conn.execute('UPDATE users SET subscribed=0 WHERE chat_id=?',(uid,))
                    m.db.conn.execute("UPDATE outbox SET status='cancelled' WHERE chat_id=? AND status='pending' AND kind<>'admin_warning'",(uid,))
                    m.db.conn.execute('DELETE FROM sessions WHERE chat_id=?',(uid,))
                else:
                    old=m.db.one('SELECT previous_subscription FROM admin_restrictions WHERE chat_id=?',(uid,))
                    m.db.conn.execute('UPDATE admin_restrictions SET restricted=0,revision=revision+1,updated=? WHERE chat_id=?',(ts,uid))
                    m.db.conn.execute('UPDATE users SET subscribed=? WHERE chat_id=?',(old['previous_subscription'],uid))
                    m.db.conn.execute("UPDATE outbox SET status='cancelled' WHERE chat_id=? AND kind='admin_warning' AND status='pending'",(uid,))
            await m.say(cid,'✅ Доступ обмежено. Автоматичного розблокування через /start не буде.' if want else '✅ Доступ відновлено. Налаштування користувача збережено.')
        return await lookup(m,cid,uid)
    uid=parse_id(value)
    if action not in ('warn','ban','unban') or not uid or uid==m.ADMIN_ID: return
    user=m.db.one('SELECT * FROM users WHERE chat_id=?',(uid,))
    if not user and not m.db.one('SELECT chat_id FROM admin_restrictions WHERE chat_id=?',(uid,)): return await lookup(m,cid,uid)
    token=secrets.token_hex(8)
    m.db.session(cid,'admin_user_confirm',{'token':token,'uid':uid,'action':action,'revision':revision(m.db,uid)})
    text={'warn':f'Надіслати користувачу {uid} повідомлення?\n\n{WARNING}\n\nЦе лише попередження, без автоматичного блокування.',
          'ban':f'Обмежити доступ користувачу {uid}?\n\nСповіщення й керування ботом стануть недоступні. Налаштування буде збережено.',
          'unban':f'Відновити доступ користувачу {uid}?'}[action]
    await m.say(cid,text,m.buttons([[('Підтвердити',f'au:confirm:{token}')],[('Скасувати',f'au:view:{uid}')]]))
