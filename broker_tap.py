"""Đọc log có sẵn của Broker và chuyển sự kiện tin nhắn sang Observer. Không sửa Broker, không đọc nội dung tin.

cd /opt/message-broker
docker compose logs -f --no-log-prefix --timestamps --since 1h broker | OBSERVER_URL=https://... OBSERVER_KEY=... python3 broker_tap.py
"""
import collections, hashlib, json, os, re, sys, threading, time, urllib.request
from datetime import datetime, timezone

URL, KEY = os.environ.get("OBSERVER_URL", "http://127.0.0.1:9000").rstrip("/"), os.environ.get("OBSERVER_KEY", "")
STAMP = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?(Z|[+-]\d\d:\d\d)\s+")
T = r"\[Broker\]\[(?P<trace>.*?)\] "
RULES = [(re.compile(T + p), event, level) for p, event, level in (
    (r"Accepted message (?P<mid>\S+)(?: from (?P<sender>\S+))? for (?P<to>\S+) \(duplicate=(?P<dup>\w+)\)", "message.accepted", "INFO"),
    (r"Rejected message (?P<mid>\S+): recipient (?P<to>\S+) is not registered", "message.rejected", "WARN"),
    (r"No ACK yet for message (?P<mid>\S+): (?:handing it|resending) to (?P<to>\S+).*\(attempt (?P<attempt>\d+)\)", "message.retried", "WARN"),
    (r"Agent (?P<to>\S+) pulled message (?P<mid>\S+) via GET", "message.pulled", "INFO"),
    (r"Agent (?P<to>\S+) accepted message (?P<mid>\S+) at .* via HTTP", "message.pushed", "INFO"),
    (r"Delivery attempt failed for message (?P<mid>\S+): (?P<why>.*)", "message.failed", "ERROR"),
    (r"ACK (?P<ack>\w+) from (?P<to>\S+) for message (?P<mid>\S+); status now (?P<state>\w+) after (?P<attempt>\d+) attempt", "message.acked", "INFO"))]

def reason(text):          # chỉ giữ loại lỗi, bỏ địa chỉ của Agent
    http = re.search(r"HTTP (\d{3})", text)
    if http:
        return "HTTP " + http.group(1)
    if re.search(r"deadline|timeout|timed out", text, re.I):
        return "timeout"
    return "không có địa chỉ" if "resolve recipient" in text else "mất kết nối"

def parse(line):
    line = line.rstrip("\n"); s = STAMP.match(line)
    ts = int(datetime.fromisoformat(s[1] + (s[3] if s[3] != "Z" else "+00:00")).timestamp() * 1000 + float(s[2] or 0) * 1000) if s else int(time.time() * 1000)
    for rule, event, level in RULES:
        m = rule.search(line)
        if m:
            g = {k: v for k, v in m.groupdict().items() if v}
            a = {k: g[k] for k in ("to", "sender", "attempt", "ack", "state") if k in g}
            if g.get("dup") == "true":
                a["duplicate"] = True
            if "why" in g:
                a["reason"] = reason(g["why"])
            return {"kind": "log", "event_id": hashlib.sha256((line if s else f"{ts}{line}").encode()).hexdigest()[:32], "timestamp": ts, "service": "broker",
                    "level": "WARN" if a.get("ack") == "failed" else level, "event": event, "trace_id": g["trace"], "message_id": g["mid"], "attributes": a}

queue, lock, done = collections.deque(maxlen=20000), threading.Lock(), threading.Event()
def post(path, body):
    urllib.request.urlopen(urllib.request.Request(URL + path, json.dumps(body).encode(), {"Content-Type": "application/json", "Authorization": "Bearer " + KEY}), timeout=5).close()
def push():
    while True:
        with lock:
            batch = [queue[i] for i in range(min(300, len(queue)))]
        if not batch:
            return
        post("/v1/events", {"events": batch})
        sent = {e["event_id"] for e in batch}
        with lock:
            while queue and queue[0]["event_id"] in sent:
                queue.popleft()
def sender():
    beat, failing = 0, False
    while not done.wait(1):
        try:
            push()
            if time.time() - beat >= 10:
                beat = time.time(); post("/v1/metrics", {"points": [{"name": "broker_feed", "service": "broker", "value": 1}]})
            failing = False
        except Exception as e:
            if not failing:
                print("Chưa gửi được tới Observer, sẽ thử lại:", type(e).__name__, getattr(e, "code", ""), file=sys.stderr, flush=True)
            failing = True

if __name__ == "__main__":
    worker = threading.Thread(target=sender, daemon=True); worker.start()
    try:
        for line in sys.stdin:
            e = parse(line)
            if e:
                with lock:
                    queue.append(e)
    except KeyboardInterrupt:
        pass
    done.set(); worker.join(10)
    try:
        push()
    except Exception:
        sys.exit("Còn sự kiện chưa gửi được khi dừng")
