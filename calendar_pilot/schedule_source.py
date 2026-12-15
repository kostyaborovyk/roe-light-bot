import re
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from bs4 import BeautifulSoup
TZ = ZoneInfo("Europe/Kyiv")
SUBQUEUES = [f"{q}.{s}" for q in range(1,7) for s in (1,2)]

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
