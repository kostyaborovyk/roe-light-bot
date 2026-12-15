# Calendar subscription pilot: subqueue 5.1

Independent public read-only ICS service. No bot startup, Telegram credentials,
Xiaomi session, personal calendars or subscriber data. Production worker unchanged.

Deploy this directory as a separate Render **Free web service** on branch
`calendar-pilot`. Build `pip install -r requirements.txt`; start
`gunicorn app:app --bind 0.0.0.0:$PORT --workers 1 --threads 4 --timeout 60`.
Health check `/healthz`, subscription `/5.1.ics`.

Source: public ROE website; parser copied without changes from production
186a91699392a125dcb43d8354017e8fe6524503. Requests share a five-minute cache
and a one-minute failure backoff. Unknown current schedules and fetch/parse
failures return HTTP 503, never an empty successful calendar. Complete successful
snapshots replace the feed, so changed/deleted future intervals synchronize.
Event UID uses subqueue and UTC start. End changes retain UID; start changes
replace the event. Events use UTC, transparent availability, tentative status,
no alarms. Calendar layout and refresh frequency belong to the client.

Pilot limitations: free hosting sleeps and loses cache; no history retained
across restarts; calendar apps can take hours to refresh. Verify subscription,
time zone, free availability and actual changed/deleted events on a phone before
adding any button to the bot or promoting to all users. No keep-alive polling
or paid resources are required. Only 5.1 is exposed in this pilot.
