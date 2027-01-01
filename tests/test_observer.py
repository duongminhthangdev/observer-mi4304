"""Chạy: python3 -m unittest discover -s tests -v  (không cần cài thêm gì, không gọi ra Internet)"""
import base64, json, os, socket, subprocess, sys, tempfile, threading, time, unittest, urllib.error, urllib.request as U
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import broker_tap

def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); return s.getsockname()[1]

class Fake(BaseHTTPRequestHandler):
    """Đóng vai Registry, Identity và Broker."""
    queue, acked, down = [], [], False
    def reply(self, code, body):
        self.send_response(code); self.end_headers(); self.wfile.write(json.dumps(body).encode())
    def do_GET(self):
        if Fake.down and self.path == "/healthz":
            return self.reply(503, {})
        if self.path.startswith("/receive"):
            for _ in range(10):
                if Fake.queue: break
                time.sleep(.1)
            out, Fake.queue = Fake.queue, []
            return self.reply(200, out)
        if "agents" in self.path:
            t = "2026-12-30T10:00:00Z"
            return self.reply(200, [dict(agent_id=i, name=i, domain="d", capabilities=["c"], status=s, last_heartbeat=t, registered_at=t, updated_at=t, lease_expires_at=t)
                                    for i, s in (("agent_on", "ONLINE"), ("agent_off", "UNREGISTERED"))])
        self.reply(200, {"status": "ok"})
    def do_POST(self):
        d = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/send":
            Fake.queue.append({"message_id": "r1", "from": d["to"], "type": "response", "reply_to": d["message_id"], "payload": {"answer": "42"}, "trace_id": self.headers["X-Trace-Id"]})
            return self.reply(202, {})
        Fake.acked.append(self.path); self.reply(200, {})
    def log_message(self, *a): pass

def line(sec, text):
    t = datetime.fromtimestamp(time.time() - 60 + sec, timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%M:%S.%f") + "000Z 2026/12/30 10:00:00 [Broker]" + text

class ObserverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fp, cls.port = port(), port()
        cls.fake = ThreadingHTTPServer(("127.0.0.1", fp), Fake)
        threading.Thread(target=cls.fake.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{fp}"
        cls.tmp = tempfile.TemporaryDirectory()
        env = {**os.environ, "OBSERVER_HOST": "127.0.0.1", "OBSERVER_PORT": str(cls.port), "OBSERVER_DB": os.path.join(cls.tmp.name, "t.db"), "OBSERVER_KEYS": "broker=khoa",
               "OBSERVER_VIEW_LOGIN": "observer:mk", "OBSERVER_CHAT_KEY": "nhan", "OBSERVER_INTERVAL": "5", "OBSERVER_PUBLIC": "", "REGISTRY_URL": base, "IDENTITY_URL": base, "BROKER_URL": base}
        cls.proc = subprocess.Popen([sys.executable, os.path.join(ROOT, "observer.py")], env=env, stdout=subprocess.DEVNULL)
        for _ in range(50):
            try:
                U.urlopen(f"http://127.0.0.1:{cls.port}/health", timeout=1).close(); break
            except OSError:
                time.sleep(.1)
        time.sleep(1.5)
    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate(); cls.proc.wait(); cls.fake.shutdown(); cls.fake.server_close(); cls.tmp.cleanup()
    def call(self, path, body=None, login=True, **headers):
        h = {"X-Forwarded-For": "1.2.3.4", "Content-Type": "application/json", **{k.replace("_", "-"): v for k, v in headers.items()}}
        if login:
            h["Authorization"] = "Basic " + base64.b64encode(b"observer:mk").decode()
        try:
            with U.urlopen(U.Request(f"http://127.0.0.1:{self.port}{path}", None if body is None else json.dumps(body).encode(), h), timeout=10) as r:
                raw = r.read(); return r.status, raw if path == "/" else json.loads(raw)
        except urllib.error.HTTPError as e:
            with e: return e.code, None
    def push(self, events, key="khoa"):
        return self.call("/v1/events", {"events": events}, login=False, Authorization="Bearer " + key)

    def test_dang_nhap_va_khoa(self):
        self.assertEqual(self.call("/health", login=False)[0], 200)
        self.assertEqual(self.call("/", login=False)[0], 401)
        self.assertEqual(self.call("/")[0], 200)
        self.assertEqual(self.push([], key="sai")[0], 401)
        self.assertEqual(self.call("/v1/chat")[0], 403)
    def test_doc_trang_thai_that(self):
        d = self.call("/v1/dashboard")[1]
        self.assertEqual({x["id"] for x in d["infra"]}, {"registry", "identity", "broker"})
        self.assertEqual({a["id"]: a["status"] for a in d["registry"]["agents"]}["agent_on"], "ONLINE")
    def test_dung_lai_hanh_trinh_tin_nhan(self):
        lines = [line(0, "[t1] Accepted message m-re for agent_on (duplicate=false)"), line(.1, "[t1] Agent agent_on pulled message m-re via GET /receive; waiting for ACK"),
                 line(5.1, "[t1] No ACK yet for message m-re: handing it to agent_on again via GET /receive (attempt 2)"), line(5.1, "[t1] Agent agent_on pulled message m-re via GET /receive; waiting for ACK"),
                 line(5.4, "[t1] ACK success from agent_on for message m-re; status now Delivered after 2 attempt(s)")]
        ev = [broker_tap.parse(x) for x in lines]
        self.assertEqual(self.push(ev)[1]["accepted"], 5)
        self.assertEqual(self.push(ev)[1], {"accepted": 0, "duplicates": 5})
        t = self.call("/v1/traces/msg:m-re")[1]
        self.assertEqual([(s["service"], s["status"]) for s in t["spans"]], [("broker", "ok"), ("agent_on", "timeout"), ("agent_on", "ok")])
    def test_agent_bao_that_bai(self):
        self.push([broker_tap.parse(x) for x in (
            line(0, "[t9] Accepted message m-bad for agent_on (duplicate=false)"), line(.1, "[t9] Agent agent_on pulled message m-bad via GET /receive; waiting for ACK"),
            line(.2, "[t9] ACK failed from agent_on for message m-bad; status now Pending after 1 attempt(s)"))])
        s = self.call("/v1/traces/msg:m-bad")[1]["spans"][-1]
        self.assertEqual((s["service"], s["status"], s["why"]), ("agent_on", "error", "báo thất bại"))
        d = next(x for x in self.call("/v1/dashboard")[1]["traces"] if x["name"] == "m-bad")
        self.assertEqual((d["state"], d["nack"]), ("pending", 1))
    def test_gop_tin_ket(self):
        ev = [line(0, "[t8] Accepted message m-ket for agent_on (duplicate=false)"), line(0, '[t8] Delivery attempt failed for message m-ket: resolve recipient "agent_on": not found')]
        for i in range(2, 31):
            ev += [line(i, f"[t8] No ACK yet for message m-ket: resending to agent_on (attempt {i})"), line(i, '[t8] Delivery attempt failed for message m-ket: resolve recipient "agent_on": not found')]
        ev = [broker_tap.parse(x) for x in ev]
        self.push(ev); self.push(ev)          # gửi trùng không làm tăng số lần
        time.sleep(2.2)                       # dashboard dùng lại kết quả trong 2 giây
        j = [x for x in self.call("/v1/dashboard")[1]["stuck"] if x["name"] == "m-ket"]
        self.assertEqual([(x["dest"], x["tries"], x["why"]) for x in j], [("agent_on", 30, "không có địa chỉ")])
        rows = [x for x in self.call("/v1/logs?group=1&limit=500")[1] if x["message_id"] == "m-ket"]
        self.assertEqual(len(rows), 2)        # một dòng nhận tin, một dòng gộp
        self.assertEqual([x["repeat"]["tries"] for x in rows if x.get("repeat")], [30])
        t = self.call("/v1/traces/msg:m-ket")[1]
        self.assertEqual([s["attempt"] for s in t["spans"][1:]], [0, 27, 28, 29])
        self.push([broker_tap.parse(line(40, "[t8] ACK success from agent_on for message m-ket; status now Delivered after 31 attempt(s)"))])
        time.sleep(2.2)
        self.assertFalse([x for x in self.call("/v1/dashboard")[1]["stuck"] if x["name"] == "m-ket"])
        g = [x for x in self.call("/v1/dashboard")[1]["past"] if x["name"] == "m-ket"]
        self.assertEqual([(x["done"], x["tries"]) for x in g], [(1, 31)])      # hết kẹt thì sang mục "từng bị kẹt"
    def test_giu_trace_tin_tung_ket(self):
        code = """
import json, observer as o
n, D = o.now(), 86400000
def add(mid, start, end, turns):
    ev = [(start, "message.accepted", {"to": "x", "sender": "y"})] + [(start + (end - start) * k // turns, "message.retried", {"to": "x", "attempt": k}) for k in range(1, turns + 1)]
    o.write("INSERT INTO logs(event_id,ts,level,service,event,trace_id,message_id,attributes) VALUES(?,?,'WARN','broker',?,?,?,?)", [(f"{mid}{i}", t, e, "t", mid, json.dumps(a)) for i, (t, e, a) in enumerate(ev)])
    o.track([(t, e, "t", mid, a) for t, e, a in ev])
add("dang", n - 8 * D, n, 1000); add("tung", n - 9 * D, n - 8 * D, 1000); add("cu", n - 40 * D, n - 31 * D, 50); add("thuong", n - 8 * D, n - 8 * D, 1)
o.prune(n); o.prune(n)
count = lambda m: o.rows("SELECT count(*) AS n FROM logs WHERE message_id=?", (m,))[0]["n"]
d = o.dashboard(); t = {r["name"]: r for r in d["traces"]}
print(json.dumps({"stuck": [x["name"] for x in d["stuck"]], "past": [(x["name"], x["tries"], x["done"]) for x in d["past"]], "giu": count("tung"), "xoa": [count("cu"), count("thuong")],
  "trace": [bool(o.message_trace(m)) for m in ("dang", "tung")], "ms": t["tung"]["ms"] == D, "stop": [bool(t[m]["stop"]) for m in ("dang", "tung")], "src": t["tung"]["src"]}))
"""
        with tempfile.TemporaryDirectory() as tmp:
            env = {**os.environ, "OBSERVER_DB": os.path.join(tmp, "x.db"), "PYTHONPATH": ROOT}
            r = json.loads(subprocess.check_output([sys.executable, "-c", code], env=env, cwd=ROOT))
        self.assertEqual(r, {"stuck": ["dang"], "past": [["tung", 1000, 0]], "giu": 120, "xoa": [0, 0], "trace": [True, True], "ms": True, "stop": [False, True], "src": "y"})
    def test_khong_lo_dia_chi_va_token(self):
        e = broker_tap.parse(line(1, '[t2] Delivery attempt failed for message m-f: Post "http://10.9.9.9:99/x": connection refused'))
        self.assertNotIn("10.9.9.9", json.dumps(e))
        self.push([{"kind": "log", "timestamp": int(time.time() * 1000), "event": "Bearer BIMAT1", "trace_id": "t3", "attributes": {"api_token": "BIMAT2"}}])
        time.sleep(.2)
        self.assertNotIn("BIMAT", json.dumps(self.call("/v1/logs?trace_id=t3")[1]))
    def test_hoi_agent(self):
        k = {"X_Chat_Key": "nhan"}
        self.assertEqual(self.call("/v1/chat", {"to": "agent_off", "text": "x"}, **k)[0], 422)
        self.assertEqual(self.call("/v1/chat", {"to": "agent_on", "text": "Xin chào"}, **k)[0], 202)
        for _ in range(60):
            m = self.call("/v1/chat", **k)[1]
            if len(m) == 2 and Fake.acked: break
            time.sleep(.2)
        self.assertEqual(m[0]["state"], "answered")
        self.assertEqual(m[1]["payload"], {"answer": "42"})
        self.assertIn("/messages/r1/ack", Fake.acked)
    def test_z_bao_dich_vu_sap(self):
        Fake.down = True
        try:
            for _ in range(60):
                if self.call("/v1/health")[1]["services"]["broker"] == "offline": return
                time.sleep(.5)
            self.fail("không báo offline")
        finally:
            Fake.down = False

if __name__ == "__main__":
    unittest.main()
