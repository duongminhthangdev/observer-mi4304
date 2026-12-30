"""SDK cho các nhóm khác. Gửi nền: Observer sập thì service của bạn vẫn chạy bình thường."""
import atexit, collections, contextlib, json, threading, time, urllib.request, uuid

class Observer:
    def __init__(self, url, service, key="", size=1000):
        self.url, self.service, self.key = url.rstrip("/"), service, key
        self.q, self.size, self.dropped = collections.deque(), size, 0
        self.lock, self.sending = threading.Lock(), threading.Lock()
        threading.Thread(target=self._loop, daemon=True).start()
        atexit.register(self.flush)
    def _put(self, e):
        e.update(event_id=uuid.uuid4().hex, service=self.service)
        with self.lock:
            if len(self.q) >= self.size:       # đầy: bỏ INFO cũ nhất trước
                i = next((i for i, x in enumerate(self.q) if x.get("level") == "INFO"), 0)
                del self.q[i]; self.dropped += 1
            self.q.append(e)
    def log(self, event, level="INFO", ctx=None, message_id=None, conversation_id=None, **attributes):
        c = ctx or {}
        self._put(dict(kind="log", timestamp=int(time.time() * 1000), level=level, event=event, trace_id=c.get("trace_id"),
                       span_id=c.get("parent_span_id"), message_id=message_id, conversation_id=conversation_id, attributes=attributes))
    @contextlib.contextmanager
    def span(self, operation, ctx=None, attempt=0, message_id=None, conversation_id=None, **attributes):
        """ctx lấy từ envelope nhận được. Đặt s["ctx"] vào envelope gửi đi. Đổi s["status"] khi timeout/rejected."""
        c = ctx or {}; tid, sid = c.get("trace_id") or uuid.uuid4().hex, uuid.uuid4().hex[:16]
        s = {"status": "ok", "ctx": {"trace_id": tid, "parent_span_id": sid}}
        start, t = int(time.time() * 1000), time.monotonic()
        try:
            yield s
        except TimeoutError:
            s["status"] = "timeout"; raise
        except Exception:
            s["status"] = "error"; raise
        finally:
            self._put(dict(kind="span", trace_id=tid, span_id=sid, parent_span_id=c.get("parent_span_id"), operation=operation, start_time=start,
                           duration_ms=round((time.monotonic() - t) * 1000, 2), status=s["status"], attempt=attempt,
                           message_id=message_id, conversation_id=conversation_id, attributes=attributes))
    def flush(self):
        with self.sending:
            while True:
                with self.lock:
                    batch = [self.q[i] for i in range(min(200, len(self.q)))]
                if not batch:
                    return True
                try:
                    r = urllib.request.Request(self.url + "/v1/events", json.dumps({"events": batch}).encode(),
                                               {"Content-Type": "application/json", "Authorization": "Bearer " + self.key})
                    urllib.request.urlopen(r, timeout=3).close()
                except Exception:
                    return False               # giữ lại, lần sau gửi tiếp
                ids = {e["event_id"] for e in batch}
                with self.lock:
                    self.q = collections.deque(e for e in self.q if e["event_id"] not in ids)
    def _loop(self):
        while True:
            time.sleep(1); self.flush()
