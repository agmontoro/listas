import datetime as dt
import hashlib, json, os, re, sqlite3, threading, time, urllib.error, urllib.request, uuid
from zoneinfo import ZoneInfo

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from pydantic import BaseModel

DB_PATH = os.environ.get("DB_PATH", "/opt/listas/data/listas.db")
# USERS="antonio:TOKEN,laura:TOKEN"  ->  {token: usuario}
USERS = {t: u for u, t in (p.split(":", 1) for p in os.environ["USERS"].split(","))}
NTFY_URL = os.environ.get("NTFY_URL", "").rstrip("/")
NTFY_TOKEN = os.environ.get("NTFY_TOKEN", "")
TOKENS = {u: t for t, u in USERS.items()}
TZ = ZoneInfo("Europe/Madrid")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "https://listas.antoniogarciamontoro.es").rstrip("/")
# Calendarios de Google (dirección secreta iCal) de los que entran compras y tareas, separados por espacios
GCAL_URLS = os.environ.get("GCAL_ICS_URLS", "").split()
# Roster de Laura (LXC 130) para las tareas "cuando vuelva Laura"
LAURA_API = os.environ.get("LAURA_API", "https://laura.antoniogarciamontoro.es").rstrip("/")
LAURA_TOKEN = os.environ.get("LAURA_TOKEN", "")
# Token aparte para Home Assistant (Assist): apunta como "casa"
ASSIST_TOKEN = os.environ.get("ASSIST_TOKEN", "")
NTFY_PUBLIC = os.environ.get("NTFY_PUBLIC", "https://ntfy.antoniogarciamontoro.es").rstrip("/")

TABLES = {
    "lists": ["name", "kind", "position"],
    "items": ["list_id", "text", "checked", "section", "position", "qty", "source"],
    "tasks": ["text", "assigned_to", "due", "done", "remind", "when_kind", "source"],
    "notes": ["title", "body", "pinned", "private_to", "folder"],  # private_to: solo la ve ese usuario; folder: id de carpeta
    "folders": ["name", "position"],
    # Recurrentes: kind = item | task; rule = daily|weekly|monthly; days = "1,4" (lun=1) o día del mes
    "recurring": ["kind", "text", "list_id", "assigned_to", "rule", "days", "hour", "active", "last_run"],
}

lock = threading.Lock()
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.row_factory = sqlite3.Row
db.execute("PRAGMA journal_mode=WAL")
with db:
    for t, cols in TABLES.items():
        db.execute(
            f"CREATE TABLE IF NOT EXISTS {t} (id TEXT PRIMARY KEY, {', '.join(cols)}, "
            "created_by TEXT, updated_by TEXT, client_ts INTEGER, rev INTEGER, deleted INTEGER DEFAULT 0)"
        )
        have = {r[1] for r in db.execute(f"PRAGMA table_info({t})")}
        for c in cols:
            if c not in have:
                db.execute(f"ALTER TABLE {t} ADD COLUMN {c}")  # columnas nuevas en tablas ya creadas
        db.execute(f"CREATE INDEX IF NOT EXISTS {t}_rev ON {t}(rev)")
    db.execute("CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v INTEGER)")
    db.execute("INSERT OR IGNORE INTO meta VALUES ('rev', 0)")
    db.execute("CREATE TABLE IF NOT EXISTS push (endpoint TEXT PRIMARY KEY, user TEXT, updated INTEGER)")
    db.execute("CREATE TABLE IF NOT EXISTS cal_seen (key TEXT PRIMARY KEY, at INTEGER)")
    db.execute("CREATE TABLE IF NOT EXISTS history (text TEXT PRIMARY KEY COLLATE NOCASE, n INTEGER, last INTEGER)")
    if not db.execute("SELECT 1 FROM lists LIMIT 1").fetchone():
        db.execute("UPDATE meta SET v = v + 1 WHERE k = 'rev'")
        db.execute(
            "INSERT INTO lists VALUES ('compra', 'Compra', 'compra', 0, 'sistema', 'sistema', 0, "
            "(SELECT v FROM meta WHERE k = 'rev'), 0)"
        )

app = FastAPI(title="Listas", docs_url=None, redoc_url=None, openapi_url=None)


def auth(authorization: str = Header("")):
    user = USERS.get(authorization.removeprefix("Bearer ").strip())
    if not user:
        raise HTTPException(401, "Token no válido")
    return user


def next_rev():
    db.execute("UPDATE meta SET v = v + 1 WHERE k = 'rev'")
    return db.execute("SELECT v FROM meta WHERE k = 'rev'").fetchone()[0]


def notify(to, title, message, tags):
    topic = os.environ.get(f"NTFY_TOPIC_{to.upper()}")
    if not NTFY_URL or not topic:
        return
    body = json.dumps({"topic": topic, "title": title, "message": message, "tags": tags}).encode()
    req = urllib.request.Request(NTFY_URL, data=body, headers={"Content-Type": "application/json"})
    if NTFY_TOKEN:
        req.add_header("Authorization", f"Bearer {NTFY_TOKEN}")
    try:
        urllib.request.urlopen(req, timeout=10)
    except Exception as e:
        print("ntfy error:", e)


def ping(endpoint):
    """Toque UnifiedPush al móvil: la app sincroniza y repinta los widgets."""
    url, headers = endpoint, {}
    if NTFY_URL and endpoint.startswith(NTFY_PUBLIC + "/"):
        url = NTFY_URL + endpoint[len(NTFY_PUBLIC):]  # por la red de casa, sin pasar por el túnel
        if NTFY_TOKEN:
            headers["Authorization"] = f"Bearer {NTFY_TOKEN}"
    try:
        urllib.request.urlopen(urllib.request.Request(url, data=b"sync", headers=headers), timeout=10)
    except urllib.error.HTTPError as e:
        print("push error:", e.code, endpoint)
        if e.code in (404, 410):
            with lock, db:
                db.execute("DELETE FROM push WHERE endpoint = ?", (endpoint,))
    except Exception as e:
        print("push error:", e)


_ping_timer = {}


def ping_others(user):
    """Avisa a los móviles de los demás (agrupando los cambios de 1,5 s)."""
    def run():
        _ping_timer.pop(user, None)
        with lock:
            eps = db.execute("SELECT endpoint FROM push WHERE user != ?", (user,)).fetchall()
        for (ep,) in eps:
            ping(ep)
    if user not in _ping_timer:
        t = threading.Timer(1.5, run)
        _ping_timer[user] = t
        t.start()


class PushIn(BaseModel):
    endpoint: str


@app.post("/push")
def push_register(body: PushIn, user=Depends(auth)):
    with lock, db:
        db.execute(
            "INSERT INTO push VALUES (?, ?, ?) ON CONFLICT(endpoint) DO UPDATE SET user = excluded.user, updated = excluded.updated",
            (body.endpoint, user, int(time.time())),
        )
    return {"ok": True}


@app.delete("/push")
def push_unregister(body: PushIn, user=Depends(auth)):
    with lock, db:
        db.execute("DELETE FROM push WHERE endpoint = ? AND user = ?", (body.endpoint, user))
    return {"ok": True}


class SyncIn(BaseModel):
    since: int = 0
    changes: dict[str, list[dict]] = {}


@app.get("/health")
def health():
    return {"ok": True}


def feed_key(user):
    return hashlib.sha256((TOKENS[user] + "|feed").encode()).hexdigest()[:24]


@app.get("/me")
def me(user=Depends(auth)):
    return {
        "user": user, "users": sorted(set(USERS.values())),
        "feed": f"{PUBLIC_URL}/calendar/{user}.ics?key={feed_key(user)}",
        "gcal": len(GCAL_URLS),
        "roster": bool(LAURA_TOKEN),
    }


# ---------------- Filas creadas por el servidor (recurrentes y calendario) ----------------

def insert_row(t, fields, by):
    """Crea una fila como si viniera de un móvil. Hay que llamarla con el candado puesto."""
    cols = TABLES[t]
    rid = str(uuid.uuid4())
    vals = [fields.get(c) for c in cols]
    db.execute(
        f"INSERT INTO {t} (id, {', '.join(cols)}, created_by, updated_by, client_ts, rev, deleted) "
        f"VALUES ({', '.join('?' * (len(cols) + 6))})",
        [rid, *vals, by, by, int(time.time() * 1000), next_rev(), 0],
    )
    return rid


NUM_WORDS = {"un": 1, "una": 1, "uno": 1, "dos": 2, "tres": 3, "cuatro": 4, "cinco": 5, "seis": 6,
             "siete": 7, "ocho": 8, "nueve": 9, "diez": 10, "doce": 12, "una docena de": 12, "media docena de": 6}


def parse_qty(raw):
    """«Leche x2», «2 leches», «dos de pan», «una docena de huevos» → (texto, cantidad)."""
    t = raw.strip()
    m = re.match(r"^(.+?)\s*[x×*]\s*(\d{1,3})$", t, re.I)
    if m:
        return m.group(1).strip(), int(m.group(2))
    m = re.match(r"^(\d{1,3})\s*(?:de\s+)?(.+)$", t, re.I)
    if m:
        return m.group(2).strip(), int(m.group(1))
    low = t.lower()
    for w, n in sorted(NUM_WORDS.items(), key=lambda kv: -len(kv[0])):
        if low.startswith(w + " "):
            rest = t[len(w):].strip()
            rest = re.sub(r"^de\s+", "", rest, flags=re.I)
            # "un pan", "una lechuga" → cantidad 1
            return rest, n
    return t, 1


def split_spoken(text):
    """«leche, dos de pan y huevos» → ["leche", "dos de pan", "huevos"]"""
    parts = re.split(r"\s*,\s*|\s+y\s+|\s+e\s+", text.strip().rstrip("."), flags=re.I)
    return [p.strip() for p in parts if p.strip()]


def add_item(list_id, raw, by, source):
    """Añade a una lista si no está ya pendiente; si estaba hecho, vuelve. Con el candado puesto."""
    text, qty = parse_qty(raw)
    text = text[:1].upper() + text[1:]
    if not text:
        return False
    old = db.execute(
        "SELECT * FROM items WHERE list_id = ? AND deleted = 0 AND text = ? COLLATE NOCASE ORDER BY rev DESC LIMIT 1",
        (list_id, text),
    ).fetchone()
    now_ms = int(time.time() * 1000)
    if old and not old["checked"]:
        return False
    if old:
        db.execute("UPDATE items SET checked = 0, qty = ?, position = ?, client_ts = ?, rev = ?, updated_by = ? WHERE id = ?",
                   (qty, now_ms, now_ms, next_rev(), by, old["id"]))
    else:
        insert_row("items", {"list_id": list_id, "text": text, "qty": qty, "checked": 0, "position": now_ms, "source": source}, by)
    return True


def main_list():
    r = db.execute("SELECT id FROM lists WHERE id = 'compra' AND deleted = 0").fetchone() or \
        db.execute("SELECT id FROM lists WHERE deleted = 0 ORDER BY position LIMIT 1").fetchone()
    return r[0] if r else "compra"


def due_today(r, now):
    if not r["active"] or r["deleted"] or (r["last_run"] or "") == now.date().isoformat():
        return False
    if now.hour < int(r["hour"] if r["hour"] not in (None, "") else 9):
        return False
    days = [d for d in str(r["days"] or "").split(",") if d.strip()]
    if r["rule"] == "daily":
        return True
    if r["rule"] == "weekly":
        return str(now.isoweekday()) in days
    if r["rule"] == "monthly":
        nxt = (now.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
        last = (nxt - dt.timedelta(days=1)).day
        return now.day == min(int(days[0]) if days else 1, last)
    return False


def run_recurring(now=None):
    now = now or dt.datetime.now(TZ)
    notes, changed = [], False
    with lock, db:
        for r in db.execute("SELECT * FROM recurring").fetchall():
            if not due_today(r, now):
                continue
            by = r["created_by"] or "sistema"
            if r["kind"] == "task":
                to = r["assigned_to"] or by
                insert_row("tasks", {"text": r["text"], "assigned_to": to, "done": 0, "source": "recurrente"}, by)
                notes.append((to, "Recordatorio", r["text"], ["repeat"]))
            else:
                add_item(r["list_id"] or main_list(), r["text"], by, "recurrente")
            db.execute("UPDATE recurring SET last_run = ?, rev = ? WHERE id = ?", (now.date().isoformat(), next_rev(), r["id"]))
            changed = True
    for n in notes:
        threading.Thread(target=notify, args=n, daemon=True).start()
    if changed:
        ping_others("")


TASK_RE = re.compile(r"^tarea(?:\s+para\s+(\w+))?\s*:\s*(.+)$", re.I)


def run_gcal(now=None):
    """Lo que toca hoy en los calendarios de Google (y ya ha empezado) entra en la compra, o como tarea si empieza por «Tarea»."""
    if not GCAL_URLS:
        return
    import icalendar, recurring_ical_events
    now = now or dt.datetime.now(TZ)
    notes, changed = [], False
    for url in GCAL_URLS:
        try:
            cal = icalendar.Calendar.from_ical(urllib.request.urlopen(url, timeout=20).read())
            events = recurring_ical_events.of(cal).at(now.date())
        except Exception as e:
            print("gcal error:", e)
            continue
        with lock, db:
            for ev in events:
                start = ev.get("DTSTART").dt
                if isinstance(start, dt.datetime):
                    if start.tzinfo is None:
                        start = start.replace(tzinfo=TZ)
                    if start > now:
                        continue  # aún no ha llegado la hora
                key = f"{ev.get('UID')}|{now.date().isoformat()}"
                if db.execute("SELECT 1 FROM cal_seen WHERE key = ?", (key,)).fetchone():
                    continue
                db.execute("INSERT INTO cal_seen VALUES (?, ?)", (key, int(time.time())))
                summary = str(ev.get("SUMMARY") or "").strip()
                desc = [l.strip(" -•*\t") for l in str(ev.get("DESCRIPTION") or "").splitlines() if l.strip(" -•*\t")]
                m = TASK_RE.match(summary)
                if m:
                    who = (m.group(1) or "").lower()
                    targets = [who] if who in TOKENS else sorted(TOKENS)
                    for to in targets:
                        insert_row("tasks", {"text": m.group(2).strip(), "assigned_to": to, "done": 0, "source": "calendario"}, "calendario")
                        notes.append((to, "Calendario", m.group(2).strip(), ["date"]))
                else:
                    for line in (desc or [summary]):
                        add_item(main_list(), line, "calendario", "calendario")
                changed = True
    for n in notes:
        threading.Thread(target=notify, args=n, daemon=True).start()
    if changed:
        ping_others("")


# ---------------- Recordatorios y "cuando vuelva Laura" ----------------

def parse_local(s):
    try:
        d = dt.datetime.fromisoformat(str(s))
        return d if d.tzinfo else d.replace(tzinfo=TZ)
    except (TypeError, ValueError):
        return None


def once(key):
    """True la primera vez que se ve esta clave (con el candado puesto)."""
    if db.execute("SELECT 1 FROM cal_seen WHERE key = ?", (key,)).fetchone():
        return False
    db.execute("INSERT INTO cal_seen VALUES (?, ?)", (key, int(time.time())))
    return True


def run_reminders(now=None):
    now = now or dt.datetime.now(TZ)
    notes = []
    with lock, db:
        rows = db.execute("SELECT * FROM tasks WHERE deleted = 0 AND (done IS NULL OR done = 0)").fetchall()
        for t in rows:
            to = t["assigned_to"] or t["created_by"]
            r = parse_local(t["remind"])
            if r and r <= now and once(f"remind|{t['id']}|{t['remind']}"):
                if t["when_kind"] == "return":
                    notes.append((to, "Laura ya está de vuelta", t["text"], ["airplane"]))
                else:
                    notes.append((to, "Recordatorio", t["text"], ["alarm_clock"]))
            elif not r and t["due"] and str(t["due"])[:10] == now.date().isoformat() and now.hour >= 9 \
                    and once(f"due|{t['id']}|{t['due']}"):
                notes.append((to, "Para hoy", t["text"], ["date"]))
    for n in notes:
        threading.Thread(target=notify, args=n, daemon=True).start()


def laura_return():
    """Hora a la que Laura está de vuelta en casa: fin de la rotación en curso, o de la próxima si está en casa."""
    req = urllib.request.Request(LAURA_API + "/api/status", headers={"X-Token": LAURA_TOKEN, "User-Agent": "Listas/1.0"})
    st = json.loads(urllib.request.urlopen(req, timeout=20).read())
    trip = st.get("trip") if st.get("state") in ("flying", "away", "duty") and st.get("trip") else st.get("next_trip")
    if not trip:
        return None
    legs = trip.get("legs") or []
    last = max(legs, key=lambda l: l.get("onblock") or "") if legs else None
    end = (last or {}).get("onblock") or trip.get("end")
    d = parse_local(str(end).replace("Z", "+00:00")) if end else None
    return d.astimezone(TZ) if d else None


def run_return(now=None):
    if not LAURA_TOKEN:
        return
    now = now or dt.datetime.now(TZ)
    with lock:
        rows = db.execute(
            "SELECT * FROM tasks WHERE deleted = 0 AND (done IS NULL OR done = 0) AND when_kind = 'return'"
        ).fetchall()
    # Solo las que aún no han llegado: la hora puede cambiar con retrasos o cambios de roster.
    rows = [t for t in rows if not parse_local(t["remind"]) or parse_local(t["remind"]) > now]
    if not rows:
        return
    try:
        back = laura_return()
    except Exception as e:
        print("roster error:", e)
        return
    if not back:
        return
    value = back.strftime("%Y-%m-%dT%H:%M")
    changed = False
    with lock, db:
        for t in rows:
            if t["remind"] != value:
                db.execute("UPDATE tasks SET remind = ?, due = ?, client_ts = ?, rev = ? WHERE id = ?",
                           (value, value[:10], int(time.time() * 1000), next_rev(), t["id"]))
                changed = True
    if changed:
        ping_others("")


def scheduler():
    n = 0
    while True:
        try:
            run_recurring()
            run_reminders()
            if n % 15 == 0:
                run_gcal()
                run_return()
        except Exception as e:
            print("scheduler error:", e)
        n += 1
        time.sleep(60)


if os.environ.get("LISTAS_SCHEDULER", "1") == "1":
    threading.Thread(target=scheduler, daemon=True).start()


# ---------------- Calendario para suscribirse (Google Calendar → Desde URL) ----------------

WD = ["MO", "TU", "WE", "TH", "FR", "SA", "SU"]


def ics_text(s):
    return str(s).replace("\\", "\\\\").replace(";", "\\;").replace(",", "\\,").replace("\n", "\\n")


@app.get("/calendar/{user}.ics")
def calendar_feed(user: str, key: str = ""):
    if user not in TOKENS or key != feed_key(user):
        raise HTTPException(404)
    today = dt.datetime.now(TZ).date()
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = ["BEGIN:VCALENDAR", "VERSION:2.0", "PRODID:-//nono//listas//ES", "CALSCALE:GREGORIAN",
           "X-WR-CALNAME:Listas", "X-WR-TIMEZONE:Europe/Madrid", "REFRESH-INTERVAL;VALUE=DURATION:PT1H"]
    with lock:
        recs = db.execute("SELECT * FROM recurring WHERE deleted = 0 AND active = 1").fetchall()
        tasks = db.execute("SELECT * FROM tasks WHERE deleted = 0 AND (done IS NULL OR done = 0) AND due IS NOT NULL AND due != ''").fetchall()
    for r in recs:
        days = [d for d in str(r["days"] or "").split(",") if d.strip()]
        hour = int(r["hour"] if r["hour"] not in (None, "") else 9)
        start = today
        if r["rule"] == "weekly" and days:
            rrule = "FREQ=WEEKLY;BYDAY=" + ",".join(WD[int(d) - 1] for d in days)
            while str(start.isoweekday()) not in days:
                start += dt.timedelta(days=1)
        elif r["rule"] == "monthly":
            d = int(days[0]) if days else 1
            # 29-31 = último día del mes (igual que el servidor al añadirlo)
            rrule = "FREQ=MONTHLY;BYMONTHDAY=" + ("-1" if d > 28 else str(d))

            def in_month(y, m):
                nxt = dt.date(y + m // 12, m % 12 + 1, 1)
                return dt.date(y, m, min(d, (nxt - dt.timedelta(days=1)).day))
            start = in_month(today.year, today.month)
            if start < today:
                start = in_month(today.year + today.month // 12, today.month % 12 + 1)
        else:
            rrule = "FREQ=DAILY"
        if r["kind"] == "task":
            to = r["assigned_to"] or r["created_by"]
            title = f"✅ {r['text']}" + ("" if to == user else f" ({to.capitalize()})")
        else:
            title = f"🛒 {r['text']}"
        out += ["BEGIN:VEVENT", f"UID:rec-{r['id']}@listas", f"DTSTAMP:{stamp}",
                f"DTSTART;TZID=Europe/Madrid:{start.strftime('%Y%m%d')}T{hour:02d}0000", "DURATION:PT15M",
                f"RRULE:{rrule}", f"SUMMARY:{ics_text(title)}", "END:VEVENT"]
    for t in tasks:
        try:
            d = dt.date.fromisoformat(str(t["due"])[:10])
        except ValueError:
            continue
        to = t["assigned_to"] or ""
        title = f"✅ {t['text']}" + ("" if to == user else f" ({to.capitalize()})")
        out += ["BEGIN:VEVENT", f"UID:task-{t['id']}@listas", f"DTSTAMP:{stamp}",
                f"DTSTART;VALUE=DATE:{d.strftime('%Y%m%d')}", f"DTEND;VALUE=DATE:{(d + dt.timedelta(days=1)).strftime('%Y%m%d')}",
                f"SUMMARY:{ics_text(title)}", "END:VEVENT"]
    out.append("END:VCALENDAR")
    return Response("\r\n".join(out) + "\r\n", media_type="text/calendar; charset=utf-8")


def visible(t, row, user):
    """Las notas privadas de otro llegan como borradas: así desaparecen también si antes eran compartidas."""
    if t == "notes" and row.get("private_to") and row["private_to"] != user:
        return {"id": row["id"], "deleted": 1, "rev": row["rev"], "client_ts": row["client_ts"]}
    return row


@app.post("/sync")
def sync(body: SyncIn, user=Depends(auth)):
    pending = []
    applied = 0
    with lock, db:
        for t, rows in body.changes.items():
            if t not in TABLES:
                continue
            cols = TABLES[t]
            for r in rows:
                rid, ts = r.get("id"), int(r.get("client_ts") or 0)
                if not rid:
                    continue
                old = db.execute(f"SELECT * FROM {t} WHERE id = ?", (rid,)).fetchone()
                if old and (old["client_ts"] or 0) > ts:
                    continue
                if t == "notes" and old and old["private_to"] and old["private_to"] != user:
                    continue  # nota privada de otro: no se puede tocar  # el servidor tiene una versión más nueva
                vals = {k: r.get(k, old[k] if old else None) for k in cols}
                deleted = int(r.get("deleted", old["deleted"] if old else 0) or 0)
                rev = next_rev()
                applied += 1
                if old:
                    sets = ", ".join(f"{k} = ?" for k in cols)
                    db.execute(
                        f"UPDATE {t} SET {sets}, updated_by = ?, client_ts = ?, rev = ?, deleted = ? WHERE id = ?",
                        [*vals.values(), user, ts, rev, deleted, rid],
                    )
                else:
                    db.execute(
                        f"INSERT INTO {t} (id, {', '.join(cols)}, created_by, updated_by, client_ts, rev, deleted) "
                        f"VALUES ({', '.join('?' * (len(cols) + 6))})",
                        [rid, *vals.values(), user, user, ts, rev, deleted],
                    )
                if t == "items" and not old and vals["text"]:
                    db.execute(
                        "INSERT INTO history VALUES (?, 1, ?) ON CONFLICT(text) DO UPDATE SET n = n + 1, last = excluded.last",
                        (vals["text"].strip(), int(time.time())),
                    )
                if t == "tasks" and not deleted:
                    who = user.capitalize()
                    if not old and vals["assigned_to"] and vals["assigned_to"] != user:
                        pending.append((vals["assigned_to"], f"{who} te pide", vals["text"], ["memo"]))
                    if old and not old["done"] and vals["done"] and old["created_by"] != user:
                        pending.append((old["created_by"], f"{who} lo ha hecho", vals["text"], ["white_check_mark"]))
        out = {
            t: [visible(t, dict(r), user) for r in db.execute(f"SELECT * FROM {t} WHERE rev > ? ORDER BY rev", (body.since,))]
            for t in TABLES
        }
        cursor = db.execute("SELECT v FROM meta WHERE k = 'rev'").fetchone()[0]
    for n in pending:
        threading.Thread(target=notify, args=n, daemon=True).start()
    if applied:
        ping_others(user)
    return {"cursor": cursor, "user": user, "changes": out}


# ---------------- Añadir rápido (Home Assistant Assist, atajos) ----------------

class AddIn(BaseModel):
    text: str
    kind: str = "item"   # item | task
    to: str = ""         # para tareas: laura / antonio (o "nono")


ALIASES = {"nono": "antonio"}


@app.post("/add")
def quick_add(body: AddIn, authorization: str = Header("")):
    tok = authorization.removeprefix("Bearer ").strip()
    user = USERS.get(tok) or ("casa" if ASSIST_TOKEN and tok == ASSIST_TOKEN else None)
    if not user:
        raise HTTPException(401, "Token no válido")
    added, notes = [], []
    with lock, db:
        if body.kind == "task":
            to = ALIASES.get(body.to.lower().strip(), body.to.lower().strip())
            if to not in TOKENS:
                to = user if user in TOKENS else sorted(TOKENS)[0]
            text = body.text.strip().rstrip(".")
            text = text[:1].upper() + text[1:]
            insert_row("tasks", {"text": text, "assigned_to": to, "done": 0, "position": int(time.time() * 1000), "source": "voz"}, user)
            if to != user:
                notes.append((to, f"{user.capitalize()} te pide", text, ["memo"]))
            added.append(text)
        else:
            for part in split_spoken(body.text):
                if add_item(main_list(), part, user, "voz"):
                    t, q = parse_qty(part)
                    added.append(f"{q} {t}" if q > 1 else t)
    for n in notes:
        threading.Thread(target=notify, args=n, daemon=True).start()
    if added:
        ping_others(user)
    return {"added": added, "speech": ", ".join(added) if added else "nada nuevo"}


@app.get("/suggestions")
def suggestions(q: str = "", user=Depends(auth)):
    rows = db.execute(
        "SELECT text FROM history WHERE text LIKE ? ORDER BY n DESC, last DESC LIMIT 10", (q.strip() + "%",)
    )
    return [r[0] for r in rows]
