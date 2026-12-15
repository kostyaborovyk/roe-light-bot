"""Run from repository root: python -m unittest discover -s tests -p test_sensor_periods.py."""
import sqlite3
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch

import sensor_incidents as policy
import xiaomi_sensor as sensor


class MemoryStore:
    def __init__(self, days, ts):
        self.payload = {'days': days, 'pending': []}
        self.fetched = ts
        self.conn = sqlite3.connect(':memory:')
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript('''CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT);
            CREATE TABLE building_journal(id INTEGER PRIMARY KEY,sensor_key TEXT,
            incident_id TEXT,kind TEXT,at INTEGER,details TEXT);''')

    def schedule(self, sq):
        return self.payload, self.fetched

    def one(self, sql, args=()):
        row = self.conn.execute(sql, args).fetchone()
        return dict(row) if row else None


class SensorPeriods(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 15, 15, tzinfo=sensor.TZ)
        self.ts = int(self.now.timestamp())
        self.day = self.now.strftime('%d.%m.%Y')
        self.db = MemoryStore({self.day: [['14:00', '16:00'], ['16:00', '18:00']]}, self.ts)
        self.addCleanup(self.db.conn.close)

    def test_adjacent_ranges_share_deadline(self):
        graph = policy.graph_state(self.db, '5.1', self.ts)
        self.assertEqual(graph['end'], int(self.now.replace(hour=18).timestamp()))

    def test_overlapping_ranges_share_deadline(self):
        self.db.payload['days'][self.day] = [['15:00', '18:00'], ['14:00', '16:00']]
        graph = policy.graph_state(self.db, '5.1', self.ts)
        self.assertEqual(graph['start'], int(self.now.replace(hour=14).timestamp()))
        self.assertEqual(graph['end'], int(self.now.replace(hour=18).timestamp()))

    def test_separate_ranges_keep_their_gap(self):
        self.db.payload['days'][self.day] = [['14:00', '16:00'], ['17:00', '18:00']]
        gap = int(self.now.replace(hour=16, minute=30).timestamp())
        self.db.fetched = gap
        self.assertEqual(policy.graph_state(self.db, '5.1', gap)['phase'], 'on')

    def test_midnight_continuation_has_no_extra_boundary(self):
        midnight = self.now.replace(hour=0)
        previous = (midnight-timedelta(days=1)).strftime('%d.%m.%Y')
        self.db.payload['days'] = {previous: [['23:00', '23:59']], self.day: [['00:00', '01:00']]}
        ts = int((midnight+timedelta(minutes=10)).timestamp())
        self.db.fetched = ts
        graph = policy.graph_state(self.db, '5.1', ts)
        self.assertEqual(graph['start'], int((midnight-timedelta(hours=1)).timestamp()))
        self.assertEqual(graph['end'], int((midnight+timedelta(hours=1)).timestamp()))

    def test_text_and_legacy_snapshot_use_full_period(self):
        self.assertEqual(sensor.schedule_note(self.db, '5.1', self.ts), 'За графіком: відключення 14:00–18:00.')
        self.assertEqual(policy.known_outage_end({'started': self.ts, 'graph': self.db.payload}),
                         int(self.now.replace(hour=18).timestamp()))

    def test_cross_midnight_end_is_not_truncated(self):
        start = self.now.replace(hour=23)
        end = (start+timedelta(days=1)).replace(hour=1)
        self.assertEqual(sensor.interval_hours(start, end), '23:00–01:00')
        self.assertEqual(sensor.interval_hours(start, end.replace(hour=0)), '23:00–24:00')

    def test_online_notice_once_across_adjacent_ranges_and_restart(self):
        self.db.payload['days'][self.day] = [['15:00', '15:15'], ['15:15', '16:00']]
        state = {'stable': 'online', 'sequence': 1}
        with patch.object(sensor, 'fanout') as fanout:
            for minute in range(31):
                ts = self.ts+minute*60
                previous = {'last_checked': ts-60}
                self.db.fetched = ts
                policy.scheduled_online(self.db, {'sq': '5.1'}, 'synthetic', previous, state,
                                        'online', ts, policy.graph_state(self.db, '5.1', ts), 60)
                if minute == 15:
                    state = {'stable': 'online', 'sequence': 1}  # durable dedupe survives watch loss
            self.assertEqual(fanout.call_count, 1)
            self.assertEqual(fanout.call_args.args[3]['hours'], '15:00–16:00')

    def test_legacy_already_announced_segment_suppresses_duplicate(self):
        policy.log(self.db, 'synthetic', None, 'schedule_online_notice', self.ts-1800,
                   {'period_start': self.ts-3600})
        state = {'stable': 'online', 'sequence': 1,
                 'schedule_online_watch': {'start': self.ts-3600, 'since': self.ts-600}}
        with patch.object(sensor, 'fanout') as fanout:
            policy.scheduled_online(self.db, {'sq': '5.1'}, 'synthetic', {'last_checked': self.ts-60},
                                    state, 'online', self.ts, policy.graph_state(self.db, '5.1', self.ts), 60)
            fanout.assert_not_called()


if __name__ == '__main__':
    unittest.main()
