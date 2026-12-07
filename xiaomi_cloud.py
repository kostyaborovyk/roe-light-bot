"""Small stdlib-only Xiaomi cloud probe. Never prints session or account details."""
import argparse
import base64
import getpass
import hashlib
import json
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

API = 'https://de.api.io.mi.com/app/home/device_list'
MAX_RESPONSE = 2 * 1024 * 1024
FIELDS = {'schema', 'issued_at', 'user_id', 'service_token', 'ssecurity', 'target_mac'}


def rc4(key, value, drop=1024):
    state = list(range(256))
    j = 0
    for i in range(256):
        j = (j + state[i] + key[i % len(key)]) % 256
        state[i], state[j] = state[j], state[i]
    i = j = 0
    result = bytearray()
    for position in range(drop + len(value)):
        i = (i + 1) % 256
        j = (j + state[i]) % 256
        state[i], state[j] = state[j], state[i]
        byte = state[(state[i] + state[j]) % 256]
        if position >= drop:
            result.append(value[position - drop] ^ byte)
    return bytes(result)


def validate_session(data, fresh=False):
    if not isinstance(data, dict) or set(data) != FIELDS or data['schema'] != 1:
        raise ValueError('Invalid session')
    if type(data['issued_at']) is not int:
        raise ValueError('Invalid timestamp')
    if fresh and abs(time.time() - data['issued_at']) > 3600:
        raise ValueError('Expired transfer')
    if not isinstance(data['user_id'], str) or not re.fullmatch(r'[0-9]{1,24}', data['user_id']):
        raise ValueError('Invalid user id')
    for key in ('service_token', 'ssecurity'):
        value = data[key]
        if (not isinstance(value, str) or not 4 <= len(value) <= 2048
                or not value.isascii() or any(c.isspace() or c in ';\r\n' for c in value)):
            raise ValueError('Invalid session field')
    if not 8 <= len(base64.b64decode(data['ssecurity'], validate=True)) <= 128:
        raise ValueError('Invalid security key')
    if not isinstance(data['target_mac'], str) or not re.fullmatch(r'[0-9A-Fa-f]{2}(?::[0-9A-Fa-f]{2}){5}', data['target_mac']):
        raise ValueError('Invalid target')
    return data


def decode_transfer(value):
    if not isinstance(value, str) or len(value) > 16384:
        raise ValueError('Invalid transfer size')
    raw = base64.b64decode(value.strip(), validate=True)
    return validate_session(json.loads(raw), fresh=True)


def encrypt_request(session):
    nonce = os.urandom(8) + (int(time.time() / 60)).to_bytes(4, 'big')
    signed_key = hashlib.sha256(base64.b64decode(session['ssecurity'], validate=True) + nonce).digest()
    signed = base64.b64encode(signed_key).decode()
    payload = json.dumps({'getVirtualModel': True, 'getHuamiDevices': 1,
                          'get_split_device': False, 'support_smart_home': True}, separators=(',', ':'))
    def signature(params):
        text = '&'.join(['POST', '/home/device_list'] +
                        [f'{key}={params[key]}' for key in sorted(params)] + [signed])
        return base64.b64encode(hashlib.sha1(text.encode()).digest()).decode()
    plain = {'data': payload}
    plain['rc4_hash__'] = signature(plain)
    encrypted = {key: base64.b64encode(rc4(signed_key, value.encode())).decode()
                 for key, value in plain.items()}
    encrypted['signature'] = signature(encrypted)
    encrypted['ssecurity'] = session['ssecurity']
    encrypted['_nonce'] = base64.b64encode(nonce).decode()
    return urllib.parse.urlencode(encrypted).encode(), signed_key


def parse_state(data, mac):
    if not isinstance(data, dict) or data.get('code') != 0:
        return 'cloud_error'
    result = data.get('result')
    rows = result.get('list') if isinstance(result, dict) else None
    if not isinstance(rows, list):
        return 'unknown'
    found = [row for row in rows if isinstance(row, dict)
             and str(row.get('mac', '')).replace('-', ':').upper() == mac.upper()]
    if len(found) != 1:
        return 'not_found'
    value = found[0].get('isOnline')
    if value is True or (type(value) is int and value == 1):
        return 'online'
    if value is False or (type(value) is int and value == 0):
        return 'offline'
    return 'unknown'


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def read_state(session):
    validate_session(session)
    body, key = encrypt_request(session)
    request = urllib.request.Request(API, data=body, headers={
        'Content-Type': 'application/x-www-form-urlencoded',
        'User-Agent': 'XiaomiCloudReadOnlyProbe/1.0',
        'Accept-Encoding': 'identity',
        'MIOT-ENCRYPT-ALGORITHM': 'ENCRYPT-RC4',
        'x-xiaomi-protocal-flag-cli': 'PROTOCAL-HTTP2',
        'Cookie': ('userId=' + session['user_id'] + '; serviceToken=' + session['service_token']
                   + '; yetAnotherServiceToken=' + session['service_token']
                   + '; locale=en_GB; timezone=GMT+02:00; channel=MI_APP_STORE'),
    }, method='POST')
    try:
        opener = urllib.request.build_opener(NoRedirect(), urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=20) as response:
            raw = response.read(MAX_RESPONSE + 1)
        if len(raw) > MAX_RESPONSE:
            return 'response_too_large'
        data = json.loads(rc4(key, base64.b64decode(raw, validate=True)))
        return parse_state(data, session['target_mac'])
    except urllib.error.HTTPError as error:
        return 'auth_error' if error.code in (401, 403) else 'http_error'
    except (urllib.error.URLError, TimeoutError, OSError):
        return 'network_error'
    except Exception:
        return 'invalid_response'


def save_session(path, session):
    """Save only after an actual successful cloud read and explicit --save."""
    validate_session(session)
    path = Path(path)
    if path.is_symlink() or path.parent.is_symlink():
        raise ValueError('Unsafe path')
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, temporary = tempfile.mkstemp(prefix='.session-', dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            json.dump(session, stream, separators=(',', ':'))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--save', type=Path)
    parser.add_argument('--reuse', type=Path)
    args = parser.parse_args()
    try:
        if args.reuse:
            if args.reuse.stat().st_size > 16384:
                raise ValueError('Too large')
            session = validate_session(json.loads(args.reuse.read_text(encoding='utf-8')))
        else:
            if not sys.stdin.isatty():
                print('XIAOMI_PROBE status=stopped reason=interactive_terminal_required', flush=True)
                return 2
            value = getpass.getpass('XIAOMI_SESSION: paste from local app here; input is hidden, then press Enter: ')
            session = decode_transfer(value)
            value = None
        state = read_state(session)
        saved = False
        if state in ('online', 'offline') and args.save:
            save_session(args.save, session)
            saved = True
        print('XIAOMI_PROBE ' + json.dumps({'status': state, 'session_saved': saved,
              'checked_at_utc': datetime.now(timezone.utc).isoformat(timespec='seconds')}, separators=(',', ':')), flush=True)
        return 0 if state in ('online', 'offline') else 1
    except Exception:
        print('XIAOMI_PROBE status=stopped reason=invalid_session_or_storage_error', flush=True)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
