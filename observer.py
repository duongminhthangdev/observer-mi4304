"""Observer cho Distributed Agent Network. Chỉ dùng thư viện chuẩn, Python 3.9+."""
import base64, hashlib, hmac, json, os, re, sqlite3, threading, time, urllib.error, urllib.request, uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
ENV = os.environ.get
def pairs(name):
    return dict(x.strip().split("=", 1) for x in ENV(name, "").split(",") if "=" in x)
HOST, PORT = ENV("OBSERVER_HOST", "127.0.0.1"), int(ENV("OBSERVER_PORT", "9000"))
DB = ENV("OBSERVER_DB", os.path.join(HERE, "observer.db"))
KEYS = pairs("OBSERVER_KEYS")            # service=khóa,service=khóa
def link(name, default):
    return ENV(name, default).rstrip("/")
# Hạ tầng thật của lớp: mỗi dịch vụ được kiểm tra lần lượt qua các đường dẫn chỉ đọc. Đặt biến rỗng để bỏ một dịch vụ.
INFRA = {k: v for k, v in {
    "registry": (link("REGISTRY_URL", "https://103-180-134-53.sslip.io"), ["/v1/health", "/v1/agents?active_only=false"]),
    "identity": (link("IDENTITY_URL", "https://identity.truongson.dev"), ["/healthz", "/.well-known/jwks.json"]),
    "broker": (link("BROKER_URL", "http://103.81.84.102:8080"), ["/healthz"]),
}.items() if v[0]}
ME = ENV("OBSERVER_AGENT_ID", "team_11_observer")
EVERY, SLOW = max(5, int(ENV("OBSERVER_INTERVAL", "10"))), int(ENV("OBSERVER_SLOW_MS", "1000"))
VIEW = ENV("OBSERVER_VIEW_LOGIN", "")    # người_dùng:mật_khẩu để mở dashboard
PUBLIC = ENV("OBSERVER_PUBLIC", "") == "1"   # 1: ai cũng xem được dashboard; ghi vẫn cần khóa
LEVELS, STATUSES = {"INFO", "WARN", "ERROR"}, {"ok", "error", "timeout", "rejected"}

SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS logs(event_id TEXT PRIMARY KEY, ts INTEGER, level TEXT, service TEXT, event TEXT,
  trace_id TEXT, span_id TEXT, message_id TEXT, conversation_id TEXT, attributes TEXT);
CREATE TABLE IF NOT EXISTS spans(event_id TEXT PRIMARY KEY, ts INTEGER, duration_ms REAL, service TEXT, operation TEXT,
  status TEXT, attempt INTEGER, trace_id TEXT, span_id TEXT, parent_span_id TEXT, message_id TEXT, conversation_id TEXT, attributes TEXT);
CREATE TABLE IF NOT EXISTS metric_points(ts INTEGER, service TEXT, name TEXT, value REAL);
CREATE TABLE IF NOT EXISTS health_checks(ts INTEGER, service TEXT, ok INTEGER, ms REAL, detail TEXT);
CREATE TABLE IF NOT EXISTS chat(message_id TEXT PRIMARY KEY, ts INTEGER, mine INTEGER, peer TEXT, trace_id TEXT, type TEXT, reply_to TEXT, payload TEXT);
CREATE TABLE IF NOT EXISTS msg(message_id TEXT PRIMARY KEY, dest TEXT, trace_id TEXT, first_ts INTEGER, last_ts INTEGER, tries INTEGER, why TEXT, done INTEGER);
CREATE INDEX IF NOT EXISTS l1 ON logs(trace_id); CREATE INDEX IF NOT EXISTS l2 ON logs(message_id); CREATE INDEX IF NOT EXISTS l3 ON logs(ts);
CREATE INDEX IF NOT EXISTS l4 ON logs(message_id, ts); CREATE INDEX IF NOT EXISTS s1 ON spans(trace_id); CREATE INDEX IF NOT EXISTS s2 ON spans(message_id); CREATE INDEX IF NOT EXISTS s3 ON spans(ts);
CREATE INDEX IF NOT EXISTS m1 ON metric_points(name, ts); CREATE INDEX IF NOT EXISTS h1 ON health_checks(ts);
"""
lock = threading.Lock()
db = sqlite3.connect(DB, check_same_thread=False)
db.row_factory = sqlite3.Row
db.executescript(SCHEMA)
def rows(sql, args=()):
    with lock:
        return [dict(r) for r in db.execute(sql, args)]
def write(sql, many):
    with lock, db:
        before = db.total_changes
        db.executemany(sql, many)
        return db.total_changes - before
now = lambda: int(time.time() * 1000)

SECRET_KEY = re.compile(r"token|secret|password|authorization|credential|api_?key|cookie", re.I)
SECRET_TEXT = re.compile(r"eyJ[\w-]+\.[\w-]+\.[\w-]*|Bearer\s+\S+", re.I)
def redact(v):
    if isinstance(v, dict):
        return {str(k): "[REDACTED]" if SECRET_KEY.search(str(k)) else redact(x) for k, x in v.items()}
    if isinstance(v, list):
        return [redact(x) for x in v]
    return SECRET_TEXT.sub("[REDACTED]", v) if isinstance(v, str) else v

alias = {}
def hide(m):
    """Bản công khai chỉ hiện một phần message_id: biết đủ mã là có thể ACK hộ tin của Agent khác ở Broker."""
    return m if not m else m[:4] + "…" + hashlib.sha256(m.encode()).hexdigest()[:6] if len(m) > 12 else "#" + hashlib.sha256(m.encode()).hexdigest()[:8]
def shown(v):
    if not PUBLIC:
        return v
    if isinstance(v, list):
        return [shown(x) for x in v]
    if isinstance(v, dict):
        return {k: hide(x) if k == "message_id" else shown(x) for k, x in v.items()}
    return v

try:
    with open(os.path.join(HERE, "VERSION"), encoding="utf-8") as _f:
        VERSION = _f.read().strip()[:20]
except OSError:
    VERSION = "thủ công"
CHAT_KEY = ENV("OBSERVER_CHAT_KEY", "")   # có khóa này mới được nhắn tin cho Agent; để trống là tắt
class Bad(Exception):
    pass
def millis(v):
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return int(v)
    try:
        d = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except ValueError:
        raise Bad("timestamp phải là ISO 8601 hoặc epoch ms")
    return int((d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp() * 1000)
def text(e, k, need=False, size=200):
    v = e.get(k)
    if v is None or v == "":
        if need:
            raise Bad("thiếu trường " + k)
        return None
    return SECRET_TEXT.sub("[REDACTED]", str(v))[:size]

STUCK = 10        # gửi từ 10 lần trở lên mà chưa xong thì coi là kẹt
REPEAT = "('message.retried','message.failed','message.pulled','message.pushed')"
def track(items):
    """Ghi tổng kết từng tin: gửi mấy lần, từ khi nào, vì sao. Nhận lại sự kiện cũ hay đến sai thứ tự đều không làm sai số."""
    out = []
    for ts, event, trace, mid, attrs in items:
        try:
            tries = int(attrs.get("attempt") or 0)
        except (TypeError, ValueError):
            tries = 0
        why = attrs.get("reason") or ("Agent báo xử lý thất bại" if attrs.get("ack") == "failed" else None)
        out.append((mid, attrs.get("to"), trace, ts, ts, tries, why, int(event == "message.rejected" or attrs.get("state") == "Delivered")))
    write("""INSERT INTO msg VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(message_id) DO UPDATE SET dest=coalesce(excluded.dest, msg.dest),
      first_ts=min(msg.first_ts, excluded.first_ts), why=CASE WHEN excluded.why IS NOT NULL AND excluded.last_ts>=msg.last_ts THEN excluded.why ELSE msg.why END,
      last_ts=max(msg.last_ts, excluded.last_ts), tries=max(msg.tries, excluded.tries), done=max(msg.done, excluded.done)""", out)
def backfill():
    """Chạy một lần sau khi nâng cấp: tổng kết từ log đã có."""
    if rows("PRAGMA user_version")[0]["user_version"] >= 1:
        return
    at = 0
    while True:
        part = rows("SELECT rowid AS n,ts,event,trace_id,message_id,attributes FROM logs WHERE rowid>? AND service='broker' AND event LIKE 'message.%' AND message_id IS NOT NULL ORDER BY rowid LIMIT 5000", (at,))
        if not part:
            break
        track([(x["ts"], x["event"], x["trace_id"], x["message_id"], json.loads(x["attributes"])) for x in part]); at = part[-1]["n"]
    with lock, db:
        db.execute("PRAGMA user_version=1")
def stuck():
    t = now()
    return rows("SELECT message_id,dest,first_ts,last_ts,tries,why FROM msg WHERE done=0 AND tries>=? AND last_ts>=? ORDER BY tries DESC LIMIT 50", (STUCK, t - 600000))

def past():
    """Tin từng bị kẹt: đã giao được, hoặc quá 10 phút không thấy Broker gửi lại nữa."""
    return rows("SELECT message_id,dest,first_ts,last_ts,tries,why,done FROM msg WHERE tries>=? AND (done=1 OR last_ts<?) ORDER BY last_ts DESC LIMIT 20", (STUCK, now() - 600000))

def prune(t):
    """Dọn dữ liệu cũ. Tin từng kẹt được giữ 30 ngày: sau 7 ngày chỉ bỏ các lần gửi lại ở giữa, giữ đoạn đầu và đoạn cuối để vẫn dựng được trace."""
    day = 86400000; week = t - 7 * day
    write("DELETE FROM msg WHERE last_ts<?", [(t - 30 * day,)])
    write("DELETE FROM spans WHERE ts<? AND trace_id IN (SELECT trace_id FROM spans WHERE operation='probe' AND ts<?)", [(t - day, t - day)])
    write("DELETE FROM logs WHERE ts<? AND event LIKE 'message.%' AND (message_id IS NULL OR message_id NOT IN (SELECT message_id FROM msg WHERE tries>=?))", [(week, STUCK)])
    for m in rows("SELECT message_id AS i FROM msg WHERE tries>=? AND first_ts<?", (STUCK, week)):
        part = "SELECT rowid FROM logs WHERE message_id=:i AND event LIKE 'message.%' ORDER BY ts"
        write(f"""DELETE FROM logs WHERE message_id=:i AND ts<:w AND event LIKE 'message.%' AND rowid NOT IN (SELECT * FROM ({part}, rowid LIMIT 60))
          AND rowid NOT IN (SELECT * FROM ({part} DESC, rowid DESC LIMIT 60))""", [{"i": m["i"], "w": week}])
    write("DELETE FROM logs WHERE ts<? AND event NOT LIKE 'message.%'", [(t - 90 * day,)])
    for k, days in (("spans", 7), ("chat", 30), ("metric_points", 30), ("health_checks", 7)):
        write(f"DELETE FROM {k} WHERE ts<?", [(t - days * day,)])

def ingest(events, owner):
    if not isinstance(events, list) or len(events) > 500:
        raise Bad("events phải là danh sách tối đa 500 phần tử")
    ls, ss = [], []
    for e in events:
        if not isinstance(e, dict):
            raise Bad("mỗi sự kiện phải là một object")
        service = owner or text(e, "service", True)
        common = [text(e, k) for k in ("message_id", "conversation_id")] + [json.dumps(redact(e.get("attributes") or {}), ensure_ascii=False)[:4000]]
        eid = text(e, "event_id") or uuid.uuid4().hex
        if e.get("kind") == "span":
            if e.get("status") not in STATUSES:
                raise Bad("status phải là ok, error, timeout hoặc rejected")
            try:
                dur, attempt = max(0.0, float(e["duration_ms"])), int(e.get("attempt") or 0)
            except (KeyError, TypeError, ValueError):
                raise Bad("duration_ms hoặc attempt không hợp lệ")
            ss.append([eid, millis(e.get("start_time")), dur, service, text(e, "operation", True), e["status"], attempt,
                       text(e, "trace_id", True), text(e, "span_id", True), text(e, "parent_span_id")] + common)
        elif e.get("kind") == "log":
            if e.get("level", "INFO") not in LEVELS:
                raise Bad("level phải là INFO, WARN hoặc ERROR")
            ls.append([eid, millis(e.get("timestamp")), e.get("level", "INFO"), service, text(e, "event", True, 500),
                       text(e, "trace_id"), text(e, "span_id")] + common)
        else:
            raise Bad("kind phải là log hoặc span")
    n = write("INSERT OR IGNORE INTO logs VALUES(" + ",".join("?" * 10) + ")", ls) if ls else 0
    seen_msgs = [(x[1], x[4], x[5], x[7], json.loads(x[9])) for x in ls if x[3] == "broker" and x[4].startswith("message.") and x[7]]
    if seen_msgs:
        track(seen_msgs)
    n += write("INSERT OR IGNORE INTO spans VALUES(" + ",".join("?" * 13) + ")", ss) if ss else 0
    return {"accepted": n, "duplicates": len(events) - n}

def p95(a):
    return sorted(a)[-(-len(a) * 95 // 100) - 1] if a else 0
def judge(checks):
    if not checks:
        return "none"
    if len(checks) >= 3 and not any(c["ok"] for c in checks[-3:]):
        return "offline"
    return "online" if checks[-1]["ok"] and p95([c["ms"] for c in checks if c["ok"]]) <= SLOW else "degraded"

def messages(start=0, mid=None):
    """Dựng lại hành trình từng tin nhắn từ log của Broker. Chỉ tính tin mà Observer thấy lúc được nhận hoặc bị từ chối."""
    where, args = ("message_id=?", (mid,)) if mid else ("ts>=?", (start,))
    ev = {}
    base = "SELECT ts,event,trace_id,message_id,attributes,rowid AS n FROM logs WHERE service='broker' AND event LIKE 'message.%' AND message_id IS NOT NULL AND " + where
    if mid:      # tin gửi lại hàng nghìn lần: chỉ cần đoạn đầu và đoạn cuối
        found = {x["n"]: x for x in rows(base + " ORDER BY ts, rowid LIMIT 60", args) + rows(base + " ORDER BY ts DESC, rowid DESC LIMIT 60", args)}
        found = sorted(found.values(), key=lambda x: (x["ts"], x["n"]))
    else:
        found = rows(base + " ORDER BY ts, rowid LIMIT 50000", args)
    for x in found:
        ev.setdefault(x["message_id"], []).append((x["ts"], x["event"][8:], json.loads(x["attributes"]), x["trace_id"]))
    t, out = now(), {}
    own = {x["message_id"]: ME if x["mine"] else x["peer"] for x in rows("SELECT message_id,mine,peer FROM chat WHERE " + ("message_id=?" if mid else "ts>=?"), (mid,) if mid else (start - 60000,))}
    for m, e in ev.items():
        first = next((x for x in e if x[1] in ("accepted", "rejected") and not x[2].get("duplicate")), None)
        if not first:
            continue
        r = {"id": "msg:" + m, "name": m, "ts": first[0], "trace": first[3], "src": first[2].get("sender") or "", "to": first[2].get("to", ""), "state": "pending", "nack": 0, "tries": []}
        end = None
        if first[1] == "rejected":
            r["state"] = "rejected"; end = first[0]
        no = 0
        for ts, kind, a, _ in e:
            if kind == "retried":
                no = max(no, int(a.get("attempt") or 1) - 1)
            last = r["tries"][-1] if r["tries"] else None
            if kind in ("pulled", "pushed", "failed"):
                if last and last["end"] is None:
                    last["end"], last["status"] = ts, "timeout"
                no = max(no, r["tries"][-1]["no"] + 1 if r["tries"] and no <= r["tries"][-1]["no"] else no)
                r["tries"].append({"ts": ts, "no": no, "end": ts if kind == "failed" else None, "status": "error" if kind == "failed" else "wait", "why": a.get("reason", "")})
            elif kind == "acked":
                good = a.get("state") == "Delivered"
                if last and last["status"] in ("wait", "timeout"):
                    last["end"], last["status"] = ts, "ok" if good else "error"
                    if not good:
                        last["why"] = "báo thất bại"
                if not good:
                    r["nack"] += 1
                if good and r["state"] == "pending":
                    r["state"] = "delivered"; end = ts
            if kind == "acked" and good:
                break
        if not r["src"] and m in own:      # tin của chính Observer thì biết chắc ai gửi
            r["src"] = own[m]
        r["stop"] = None      # Broker đã thôi gửi lại: tính thời gian tới lần cuối, không tính tới bây giờ
        if r["state"] == "pending" and no + 1 >= STUCK and e[-1][0] < t - 600000:
            r["stop"] = end = e[-1][0]
            if r["tries"] and r["tries"][-1]["end"] is None:
                r["tries"][-1]["end"], r["tries"][-1]["status"] = end, "timeout"
        r["ms"] = (end if end is not None else t) - r["ts"]
        r["re"] = max(0, r["tries"][-1]["no"]) if r["tries"] else 0; r["ok"] = r["state"] == "delivered"
        r["late"] = r["state"] == "pending" and r["ms"] > 30000
        out[m] = r
    return out

def message_trace(mid):
    r = messages(mid=mid).get(mid)
    if not r:
        return None
    span = lambda ts, ms, svc, op, st, n, why="": {"ts": ts, "duration_ms": ms, "service": svc, "operation": op, "status": st, "attempt": n, "why": why}
    tries, t = r["tries"], now()
    show = tries if len(tries) <= 4 else tries[:1] + tries[-3:]
    first = tries[0]["ts"] if tries else r["ts"] + r["ms"]
    out = [span(r["ts"], first - r["ts"], "broker", "queue", "rejected" if r["state"] == "rejected" else "ok" if tries else "wait", 0)]
    out += [span(x["ts"], (x["end"] if x["end"] is not None else t) - x["ts"], r["to"], "handle", x["status"], x["no"], x["why"]) for x in show]
    same = [m["message_id"] for m in rows("SELECT DISTINCT message_id FROM logs WHERE trace_id=? AND service='broker' AND message_id IS NOT NULL LIMIT 50", (r["trace"],))] if r["trace"] != "default-trace-xyz" else [mid]
    return {"trace_id": r["id"], "trace": r["trace"], "same": len(same), "spans": out, "logs": logs({"message_id": mid})}

def dashboard(minutes=30):
    end = now() // 60000 + 1; start = (end - minutes) * 60000; slot = lambda t: (t - start) // 60000
    ck = rows("SELECT * FROM health_checks WHERE ts>=? ORDER BY ts", (start,))
    infra = []
    for v, (url, steps) in INFRA.items():
        c = [x for x in ck if x["service"] == v]; m = [[] for _ in range(minutes)]
        for x in c:
            m[slot(x["ts"])].append(x)
        infra.append({"id": v, "url": url, "h": judge(c[-6:]), "last": c[-1] if c else None, "n": len(c), "good": sum(x["ok"] for x in c),
                      "p95": p95([x["ms"] for x in c if x["ok"]]), "me": [{"h": judge(x), "ms": p95([y["ms"] for y in x if y["ok"]]), "n": len(x)} for x in m]})
    online = [None] * minutes
    for x in rows("SELECT ts,value FROM metric_points WHERE name='agents_online' AND ts>=? ORDER BY ts", (start,)):
        online[slot(x["ts"])] = x["value"]
    # request do các nhóm gửi tới: span gốc có operation="request"
    old = []
    roots = rows("SELECT * FROM spans WHERE operation='request' AND parent_span_id IS NULL AND ts>=? ORDER BY ts DESC LIMIT 5000", (start,))
    kids = {}
    for x in rows("SELECT trace_id,operation,status,attempt FROM spans WHERE ts>=? AND operation IN ('deliver','process')", (start,)):
        kids.setdefault(x["trace_id"], []).append(x)
    def item(r, probe=False):
        k = kids.get(r["trace_id"], []); sent = [x for x in k if x["operation"] == "deliver"]
        return {"id": r["trace_id"], "ts": r["ts"], "src": r["service"], "ok": r["status"] == "ok", "ms": r["duration_ms"], "probe": probe,
                "name": r["message_id"] if probe else r["conversation_id"] or shown({"message_id": r["message_id"]})["message_id"] or r["trace_id"][:12], "re": sum(x["attempt"] > 0 for x in sent),
                "lost": any(x["status"] == "ok" for x in sent) and not any(x["operation"] == "process" for x in k)}
    brief = lambda r: {k: r[k] for k in ("id", "name", "ts", "src", "to", "state", "ok", "ms", "re", "late", "nack", "stop")} | {"msg": True, "probe": False, "lost": False}
    msgs = [brief(r) for r in messages(start).values()]
    jam, gone = stuck(), past(); have = {r["name"] for r in msgs}
    for j in jam + gone:
        if j["message_id"] not in have:
            r = messages(mid=j["message_id"]).get(j["message_id"])
            if r:
                old.append(brief(r))
    if PUBLIC:
        for r in msgs + old:
            full = r["name"]; r["name"] = hide(full); r["id"] = "msg:" + hashlib.sha256(full.encode()).hexdigest()[:24]; alias[r["id"][4:]] = full
        while len(alias) > 60000:
            alias.pop(next(iter(alias)))
    for j in jam + gone:
        full = j.pop("message_id"); j["name"] = hide(full) if PUBLIC else full
        j["id"] = "msg:" + (hashlib.sha256(full.encode()).hexdigest()[:24] if PUBLIC else full)
    own = [item(r) for r in roots]
    req = msgs or own
    failed = lambda r: r["state"] == "rejected" or r["late"] if r.get("msg") else not r["ok"]
    per = [{"n": 0, "bad": 0, "re": 0, "ms": []} for _ in range(minutes)]
    for r in req:
        q = per[slot(r["ts"])]; q["n"] += 1; q["re"] += r["re"]; q["bad"] += failed(r)
        if r["ok"]:
            q["ms"].append(r["ms"])
    probes = [item(r, True) for r in rows("SELECT * FROM spans WHERE operation='probe' AND ts>=? ORDER BY ts DESC LIMIT 90", (start,))]
    return {"start": start, "minutes": minutes, "version": VERSION, "now": now(), "slow": SLOW, "every": EVERY, "infra": infra, "registry": reg, "chat": bool(CHAT_KEY and "broker" in INFRA), "online": online,
            "traffic": {"n": len(req), "bad": sum(failed(r) for r in req), "re": sum(r["re"] for r in req), "p95": p95([r["ms"] for r in req if r["ok"]]),
                        "me": [{"n": q["n"], "bad": q["bad"], "re": q["re"], "p95": p95(q["ms"])} for q in per]}, "stuck": jam, "past": gone, "traces": sorted(msgs, key=lambda r: -r["ts"])[:200] + old + own[:200] + probes, "feed": bool(rows("SELECT 1 FROM metric_points WHERE name='broker_feed' AND ts>=? LIMIT 1", (now() - 35000,)))}

cache, cache_lock = {}, threading.Lock()
def cached(minutes):
    """Nhiều người cùng xem thì dùng chung kết quả trong 2 giây."""
    with cache_lock:
        at, d = cache.get(minutes, (0, None))
        if time.monotonic() - at > 2 or d is None:
            d = dashboard(minutes); cache.clear(); cache[minutes] = (time.monotonic(), d)
        return d

def current_health():
    t = now(); ck = rows("SELECT * FROM health_checks WHERE ts>=? ORDER BY ts", (t - 6 * EVERY * 1000 - 5000,))
    return {v: judge([c for c in ck if c["service"] == v]) for v in INFRA}
def metric(name, q):
    lo, hi = int(q.get("from", now() - 1800000)), int(q.get("to", now()))
    if name == "probe_duration_ms":
        return rows("SELECT ts,service,ms AS value FROM health_checks WHERE ok=1 AND ts BETWEEN ? AND ? AND (?='' OR service=?) ORDER BY ts LIMIT 5000", (lo, hi, q.get("service", ""), q.get("service", "")))
    if name in ("request_total", "request_error_rate", "request_duration_ms"):
        d = dashboard(30)
        f = {"request_total": lambda m: m["n"], "request_error_rate": lambda m: 100 * m["bad"] / m["n"] if m["n"] else 0, "request_duration_ms": lambda m: m["p95"]}[name]
        return [{"ts": d["start"] + i * 60000, "value": f(m)} for i, m in enumerate(d["traffic"]["me"])]
    return rows("SELECT ts,service,value FROM metric_points WHERE name=? AND ts BETWEEN ? AND ? AND (?='' OR service=?) ORDER BY ts LIMIT 5000",
                (name, lo, hi, q.get("service", ""), q.get("service", "")))
def logs(q):
    sql, a = "SELECT * FROM logs WHERE ts BETWEEN ? AND ?", [int(q.get("from", 0)), int(q.get("to", now() + 60000))]
    for k in ("trace_id", "message_id", "conversation_id", "service", "level"):
        if q.get(k):
            sql += f" AND {k}=?"; a.append(q[k])
    if q.get("q"):
        text_of = "service||' '||event||' '||ifnull(trace_id,'')||' '||ifnull(conversation_id,'')" + ("" if PUBLIC else "||' '||ifnull(message_id,'')")
        sql += f" AND (instr(lower({text_of}), lower(?)) OR message_id=?)"; a += [q["q"], q["q"]]
    lim = [max(1, min(1000, int(q.get("limit", 200))))]
    if q.get("group") == "1":      # mỗi tin kẹt còn một dòng, kèm tổng số lần
        rep = f"(service='broker' AND (event IN {REPEAT} OR (event='message.acked' AND level='WARN')))"
        big = rows("SELECT * FROM msg WHERE tries>=? AND last_ts>=? ORDER BY last_ts DESC LIMIT 200", (STUCK, int(q.get("from", 0))))
        ids = [m["message_id"] for m in big]; marks = ",".join("?" * len(ids))
        out = rows(sql + f" AND NOT ({rep} AND message_id IN ({marks})) ORDER BY ts DESC, rowid DESC LIMIT ?", a + ids + lim)
        for m in big:
            x = rows(sql + f" AND {rep} AND message_id=? ORDER BY ts DESC, rowid DESC LIMIT 1", a + [m["message_id"]])
            if x:
                out.append({**x[0], "repeat": {"tries": m["tries"], "since": m["first_ts"], "to": m["dest"], "why": m["why"]}})
        return sorted(out, key=lambda x: -x["ts"])[:lim[0]]
    return rows(sql + " ORDER BY ts DESC, rowid DESC LIMIT ?", a + lim)

# ---- việc chạy nền ----
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a):
        return None
opener = urllib.request.build_opener(NoRedirect)
reg = {"state": "waiting", "me": ME, "agents": []}
state, known, seen = {}, {}, set()
def note(ts, level, service, event, key=None, trace=None, **attrs):
    write("INSERT OR IGNORE INTO logs VALUES(?,?,?,?,?,?,?,?,?,?)", [(key or uuid.uuid4().hex, ts, level, service, event, trace, None, None, None, json.dumps(attrs, ensure_ascii=False))])

def record(service, steps):
    """Lưu một lượt kiểm tra. steps: [(ts, ms, status_http, đường_dẫn)]; status 0 là không kết nối được."""
    tid, root = uuid.uuid4().hex, uuid.uuid4().hex[:16]; good = lambda st: 200 <= st < 300
    ok, ts = all(good(x[2]) for x in steps), steps[0][0]
    total = steps[-1][0] + steps[-1][1] - ts; fail = next((x for x in steps if not good(x[2])), None)
    span = lambda t, ms, svc, op, st, sid, parent: (uuid.uuid4().hex, t, ms, svc, op, st, 0, tid, sid, parent, service if op == "probe" else None, None, "{}")
    write("INSERT INTO spans VALUES(" + ",".join("?" * 13) + ")", [span(ts, total, ME, "probe", "ok" if ok else "error", root, None)] +
          [span(t, ms, service, "GET " + path.split("?")[0], "ok" if good(st) else "timeout" if st == -1 else "error", uuid.uuid4().hex[:16], root) for t, ms, st, path in steps])
    detail = "" if ok else ("quá thời gian chờ" if fail[2] == -1 else "không kết nối được" if not fail[2] else f"HTTP {fail[2]}") + " tại " + fail[3].split("?")[0]
    write("INSERT INTO health_checks VALUES(?,?,?,?,?)", [(ts, service, int(ok), total, detail)])
    if state.get(service) is not ok:
        if not ok:
            note(ts, "ERROR", service, "service.down: " + detail, trace=tid)
        elif service in state:
            note(ts, "INFO", service, "service.up: đã hoạt động trở lại", trace=tid)
        else:
            note(ts, "INFO", service, "service.up: bắt đầu theo dõi, đang hoạt động", trace=tid)
    state[service] = ok

def learn(info, agents, ts):
    """Biến danh bạ thật của Registry thành trạng thái, metric và log sự kiện."""
    out = []
    for x in agents:
        if not isinstance(x, dict) or not x.get("agent_id"):
            continue
        a = {"id": str(x["agent_id"]), "name": str(x.get("name")), "domain": str(x.get("domain")), "cap": [str(c)[:60] for c in (x.get("capabilities") or [])[:30]], "last": x.get("last_heartbeat"), "status": str(x.get("status"))}
        out.append(a); i, st, old = a["id"], a["status"], known.get(a["id"])
        def once(key, *args):
            if key not in seen:
                seen.add(key); note(*args, key=key, source="registry")
        try:
            once(f"reg:{i}:{x['registered_at']}", millis(x["registered_at"]), "INFO", i, f"agent.registered: {a['name']}")
            if st == "UNREACHABLE":
                once(f"lost:{i}:{x['lease_expires_at']}", millis(x["lease_expires_at"]), "WARN", i, "agent.lost: hết lease, không còn heartbeat")
            elif st == "UNREGISTERED":
                once(f"off:{i}:{x['updated_at']}", millis(x["updated_at"]), "INFO", i, "agent.unregistered: đã hủy đăng ký")
            elif old and old != st:
                note(ts, "INFO" if st == "ONLINE" else "WARN", i, "agent.online: đã gửi heartbeat trở lại" if st == "ONLINE" else "agent.suspect: heartbeat đến trễ", source="registry")
            elif not old and st == "ONLINE":
                note(ts, "INFO", i, "agent.online: đang gửi heartbeat", source="registry")
        except (KeyError, Bad):
            pass
        known[i] = st
    for gone in set(known) - {a["id"] for a in out}:
        del known[gone]; note(ts, "WARN", gone, "agent.removed: không còn trong danh bạ", source="registry")
    write("INSERT INTO metric_points VALUES(?,?,?,?)", [(ts, "registry", "agents_online", sum(a["status"] == "ONLINE" for a in out)), (ts, "registry", "agents_total", len(out))])
    reg.update(state="ok", at=ts, interval=info.get("heartbeat_interval_seconds"), ttl=info.get("ttl_seconds"), agents=out)

def watch(service, base, paths):
    while True:
        begin = time.monotonic(); steps, body = [], {}
        for p in paths:
            ts, t, st = now(), time.monotonic(), 0
            try:
                with opener.open(urllib.request.Request(base + p, headers={"User-Agent": "observer/2.0", "X-Trace-Id": uuid.uuid4().hex}), timeout=5) as r:
                    body[p] = r.read(2_000_000); st = r.status
            except urllib.error.HTTPError as e:
                st = e.code
            except Exception as e:
                st = -1 if isinstance(e, TimeoutError) or isinstance(getattr(e, "reason", None), TimeoutError) else 0
            steps.append((ts, round((time.monotonic() - t) * 1000, 1), st, p))
            if not 200 <= st < 300:
                break
        try:
            record(service, steps)
            if service == "registry":
                if len(body) == 2:
                    d = json.loads(body[paths[1]])
                    learn(json.loads(body[paths[0]]), d if isinstance(d, list) else d.get("agents", []), steps[-1][0])
                elif reg["state"] == "ok" or not reg["agents"]:
                    reg["state"] = "error"
        except Exception as e:
            print("Lỗi khi lưu kết quả", service, type(e).__name__, flush=True)
        time.sleep(max(1, EVERY - (time.monotonic() - begin)))
def broker(method, path, body=None, trace=None, timeout=10):
    h = {"Content-Type": "application/json", "User-Agent": "observer/2.1"}
    if trace:
        h["X-Trace-Id"] = trace
    r = urllib.request.Request(INFRA["broker"][0] + path, None if body is None else json.dumps(body).encode(), h, method=method)
    with opener.open(r, timeout=timeout) as f:
        return json.loads(f.read(2_000_000) or b"null")
def chat_save(mid, mine, peer, trace, kind, reply, payload):
    write("INSERT OR IGNORE INTO chat VALUES(?,?,?,?,?,?,?,?)", [(mid, now(), mine, peer, trace, kind, reply, json.dumps(payload, ensure_ascii=False)[:20000])])
last_sent, send_lock = [0.0], threading.Lock()
def chat_send(d):
    to, payload = d.get("to"), d.get("payload")
    known_agent = next((a for a in reg["agents"] if a["id"] == to), None)
    if not known_agent or known_agent["status"] == "UNREGISTERED":
        raise Bad("Agent này không có trong danh bạ hoặc đã hủy đăng ký")
    if payload is None:
        text_in = str(d.get("text") or "").strip()
        if not text_in:
            raise Bad("chưa nhập nội dung")
        payload = {"text": text_in[:4000], "query": text_in[:4000]}
    if not isinstance(payload, dict):
        raise Bad("payload phải là một JSON object {...}")
    with send_lock:
        if time.monotonic() - last_sent[0] < 2:
            raise Bad("gửi hơi nhanh, chờ vài giây rồi thử lại")
        last_sent[0] = time.monotonic()
    mid, trace = str(uuid.uuid4()), uuid.uuid4().hex
    try:
        broker("POST", "/send", {"message_id": mid, "timestamp": datetime.now(timezone.utc).isoformat(), "from": ME, "to": to, "type": "request",
                                 "conversation_id": trace, "payload": payload}, trace)
    except urllib.error.HTTPError as e:
        raise Bad({401: "Broker đòi JWT, chưa hỗ trợ", 403: "Broker không cho phép gửi", 404: "Broker không tìm thấy Agent nhận"}.get(e.code, f"Broker trả lỗi {e.code}"))
    except Exception:
        raise Bad("không kết nối được tới Broker")
    chat_save(mid, 1, to, trace, "request", None, payload)
    return {"message_id": mid}
def chat_list():
    out = rows("SELECT * FROM (SELECT * FROM chat ORDER BY ts DESC LIMIT 60) ORDER BY ts")
    answered = {r["reply_to"] for r in out if not r["mine"]} | {r["trace_id"] for r in out if not r["mine"]}
    for r in out:
        r["payload"] = json.loads(r["payload"]) if len(r["payload"]) < 20000 else {"text": r["payload"][:2000]}
        if r["mine"]:
            seen_at = messages(mid=r["message_id"]).get(r["message_id"])
            r["state"] = "answered" if r["message_id"] in answered or r["trace_id"] in answered else "failed" if seen_at and seen_at["state"] == "pending" and seen_at["nack"] else seen_at["state"] if seen_at else "sent"
            r["trace"] = "msg:" + (hashlib.sha256(r["message_id"].encode()).hexdigest()[:24] if PUBLIC else r["message_id"])
    return out
def chat_inbox():
    """Nhận tin gửi cho Observer: lưu trước rồi mới ACK, nên không mất tin khi khởi động lại."""
    wait = 5
    while True:
        try:
            for m in broker("GET", f"/receive?agent_id={ME}&wait=20", timeout=35) or []:
                chat_save(str(m["message_id"]), 0, str(m.get("from")), m.get("trace_id"), str(m.get("type")), m.get("reply_to"), m.get("payload"))
                broker("POST", "/messages/" + quote(str(m["message_id"]), safe="") + "/ack", {"agent_id": ME, "status": "success"})
            wait = 5
        except Exception:
            time.sleep(wait); wait = min(120, wait * 2)

def cleanup():
    backfill()
    while True:
        prune(now())
        time.sleep(3600)

class H(BaseHTTPRequestHandler):
    server_version = "Observer/2.2"; timeout = 15
    def log_message(self, *a): pass
    def send(self, code, body, kind="application/json; charset=utf-8", extra=()):
        b = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
        self.send_response(code)
        for k, v in (("Content-Type", kind), ("Content-Length", str(len(b))), ("Cache-Control", "no-store"), ("X-Content-Type-Options", "nosniff"), *extra):
            self.send_header(k, v)
        self.end_headers(); self.wfile.write(b)
    def owner(self):
        """Khóa của service nào thì ghi dưới tên service đó. Không có khóa: chỉ cho phép khi chạy nội bộ."""
        if not KEYS:
            return "" if HOST in ("127.0.0.1", "localhost") and not self.headers.get("X-Forwarded-For") else None
        got = self.headers.get("Authorization", "").removeprefix("Bearer ").encode()
        return next((s for s, k in KEYS.items() if hmac.compare_digest(k.encode(), got)), None)
    def viewer(self):
        if PUBLIC:
            return True
        if not VIEW:
            return HOST in ("127.0.0.1", "localhost") and not self.headers.get("X-Forwarded-For")
        return hmac.compare_digest(self.headers.get("Authorization", "").encode(), b"Basic " + base64.b64encode(VIEW.encode()))
    def chatter(self):
        ok = bool(CHAT_KEY) and hmac.compare_digest(self.headers.get("X-Chat-Key", "").encode(), CHAT_KEY.encode())
        if not ok:
            time.sleep(1)      # làm chậm việc dò khóa
        return ok
    def do_GET(self):
        u = urlparse(self.path); q = {k: v[0] for k, v in parse_qs(u.query).items()}; p = u.path
        if p == "/health":
            return self.send(200, {"status": "ok", "version": VERSION})
        if not self.viewer():
            return self.send(401, {"error": "cần đăng nhập; đặt OBSERVER_VIEW_LOGIN"}, extra=(("WWW-Authenticate", 'Basic realm="Observer"'),))
        try:
            if p == "/":
                with open(os.path.join(HERE, "index.html"), "rb") as f:
                    return self.send(200, f.read(), "text/html; charset=utf-8")
            if p == "/v1/chat":
                return self.send(200, chat_list()) if self.chatter() else self.send(403, {"error": "sai khóa nhắn tin"})
            if p == "/v1/dashboard":
                return self.send(200, cached(max(5, min(180, int(q.get("minutes", 30))))))
            if p == "/v1/health":
                return self.send(200, {"services": current_health(), "agents": {a["id"]: a["status"] for a in reg["agents"]}})
            if p == "/v1/logs":
                return self.send(200, shown(logs(q)))
            if p.startswith("/v1/metrics/"):
                return self.send(200, metric(unquote(p[12:]), q))
            if p.startswith("/v1/traces/"):
                t = unquote(p[11:])
                if t.startswith("msg:"):
                    d = message_trace(alias.get(t[4:], "") if PUBLIC else t[4:])
                    if d and PUBLIC:
                        d = shown({**d, "trace_id": t})
                    return self.send(200 if d else 404, d or {"error": "không có tin này"})
                s = rows("SELECT * FROM spans WHERE trace_id=? ORDER BY ts, rowid LIMIT 500", (t,))
                return self.send(200 if s else 404, shown({"trace_id": t, "spans": s, "logs": logs({"trace_id": t})}))
            self.send(404, {"error": "không có đường dẫn này"})
        except ValueError:
            self.send(400, {"error": "tham số không hợp lệ"})
    def do_POST(self):
        if self.path == "/v1/chat":
            if not self.viewer() or not self.chatter():
                return self.send(403, {"error": "sai khóa nhắn tin"})
            who = ""
        else:
            who = self.owner()
        if who is None:
            return self.send(401, {"error": "khóa ghi không hợp lệ"})
        try:
            n = int(self.headers.get("Content-Length") or 0)
            if not 0 < n <= 1_000_000:
                return self.send(413, {"error": "body phải từ 1 byte đến 1 MB"})
            d = json.loads(self.rfile.read(n))
            if not isinstance(d, dict):
                raise Bad("body phải là một object")
            if self.path == "/v1/chat":
                return self.send(202, chat_send(d))
            if self.path == "/v1/events":
                return self.send(202, ingest(d.get("events"), who))
            if self.path == "/v1/metrics":
                pts = [(millis(x.get("timestamp") or now()), who or text(x, "service", True), text(x, "name", True), float(x["value"])) for x in d["points"][:500]]
                return self.send(202, {"accepted": write("INSERT INTO metric_points VALUES(?,?,?,?)", pts)})
            self.send(404, {"error": "không có đường dẫn này"})
        except Bad as e:
            self.send(422, {"error": str(e)})
        except (ValueError, KeyError, TypeError, AttributeError):
            self.send(400, {"error": "JSON không hợp lệ"})

if __name__ == "__main__":
    jobs = [(cleanup, ())] + [(watch, (k, *v)) for k, v in INFRA.items()] + ([(chat_inbox, ())] if CHAT_KEY and "broker" in INFRA else [])
    for f, a in jobs:
        threading.Thread(target=f, args=a, daemon=True).start()
    print(f"Observer chạy tại http://{HOST}:{PORT}", flush=True)
    ThreadingHTTPServer((HOST, PORT), H).serve_forever()
