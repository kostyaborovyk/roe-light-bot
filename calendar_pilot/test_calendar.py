import unittest
from datetime import datetime, timedelta
from unittest.mock import patch
from icalendar import Calendar
import app as a


class CalendarPilot(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 15, 12, tzinfo=a.TZ)
        self.payload = {'days': {'15.12.2026': [['14:00', '18:00']]}, 'pending': []}
        self.marker = 'Оновлено: 15.12.2026 09:00'
        self.client = a.app.test_client()

    def build(self, payload=None, now=None):
        return a.calendar(payload or self.payload, self.marker, now or self.now)

    def events(self, data):
        return Calendar.from_ical(data).walk('VEVENT')

    def test_valid_utf8_folded_free_no_alarm(self):
        body = self.build()
        event, = self.events(body)
        self.assertEqual(event['TRANSP'], 'TRANSPARENT')
        self.assertEqual(event['STATUS'], 'TENTATIVE')
        self.assertEqual(event.decoded('DTSTART').hour, 12)  # Kyiv 14:00 winter
        self.assertFalse(Calendar.from_ical(body).walk('VALARM'))
        self.assertTrue(all(len(line) <= 75 for line in body.split(b'\r\n')))
        self.assertIn('Планове відключення', str(event['DESCRIPTION']))

    def test_end_update_same_uid(self):
        first = self.events(self.build())[0]
        self.payload['days']['15.12.2026'][0][1] = '19:00'
        second = self.events(self.build())[0]
        self.assertEqual(first['UID'], second['UID'])
        self.assertNotEqual(first['DTEND'], second['DTEND'])

    def test_removal_and_changed_start(self):
        first = self.events(self.build())[0]
        self.payload['days']['15.12.2026'][0][0] = '15:00'
        self.assertNotEqual(first['UID'], self.events(self.build())[0]['UID'])
        self.payload['days']['15.12.2026'] = []
        self.assertEqual(self.events(self.build()), [])

    def test_missing_pending_stale_rejected(self):
        for payload in [{'days': {}, 'pending': ['15.12.2026']},
                        {'days': {'14.12.2026': []}, 'pending': []}]:
            with self.assertRaises(ValueError): self.build(payload)
        with self.assertRaises(ValueError):
            a.calendar(self.payload, 'Оновлено: 10.12.2026 12:00', self.now)

    def test_midnight_merge(self):
        self.payload['days']['15.12.2026'] = [['20:00', '23:59']]
        self.payload['days']['16.12.2026'] = [['00:00', '01:00']]
        event, = self.events(self.build())
        self.assertEqual(event.decoded('DTEND') - event.decoded('DTSTART'), timedelta(hours=5))

    def test_summer_time(self):
        p = {'days': {'15.07.2026': [['14:00', '18:00']]}, 'pending': []}
        e, = self.events(a.calendar(p, 'Оновлено: 15.07.2026 09:00', datetime(2026,7,15,12,tzinfo=a.TZ)))
        self.assertEqual(e.decoded('DTSTART').hour, 11)

    def test_http_feed_and_conditional_get(self):
        with patch.object(a, 'load', return_value=(self.build(), '"test"')):
            r = self.client.get('/5.1.ics')
            self.assertEqual(r.status_code, 200)
            self.assertIn('text/calendar', r.content_type)
            self.assertEqual(self.client.get('/5.1.ics', headers={'If-None-Match':'"test"'}).status_code, 304)
            self.assertEqual(self.client.head('/5.1.ics').status_code, 200)
        self.assertEqual(self.client.get('/6.1.ics').status_code, 404)

    def test_upstream_error_not_empty_calendar(self):
        with patch.object(a, 'load', side_effect=ValueError('missing')):
            r = self.client.get('/5.1.ics')
            self.assertEqual(r.status_code, 503)
            self.assertNotIn(b'VCALENDAR', r.data)
        self.assertEqual(self.client.get('/healthz').status_code, 200)

    def test_shared_cache(self):
        a.cache.update(checked=a.time.monotonic(), retry=0, body=self.build(), etag='"cached"')
        with patch.object(a.urllib.request, 'urlopen', side_effect=AssertionError('must cache')):
            self.assertEqual(a.load()[1], '"cached"')
        a.cache.update(checked=0, retry=0, body=None, etag=None)


if __name__ == '__main__': unittest.main()
