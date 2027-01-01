# Observer (Team 11), dùng dữ liệu thật

Chỉ cần Python 3.9 trở lên, không cài thêm thư viện.

```bash
python3 observer.py        # mở http://127.0.0.1:9000
```

Xem từ máy bạn: `ssh -L 9000:127.0.0.1:9000 user@server`, rồi mở http://127.0.0.1:9000.

Ngay khi chạy, cứ 10 giây Observer kiểm tra ba dịch vụ của lớp bằng các đường dẫn chỉ đọc:

| Dịch vụ | Địa chỉ mặc định | Đường dẫn | Biến để đổi |
|---|---|---|---|
| Registry | https://103-180-134-53.sslip.io | `/v1/health`, `/v1/agents?active_only=false` | `REGISTRY_URL` |
| Identity | https://identity.truongson.dev | `/healthz`, `/.well-known/jwks.json` | `IDENTITY_URL` |
| Broker | http://103.81.84.102:8080 | `/healthz` | `BROKER_URL` |

Đặt biến thành chuỗi rỗng để bỏ một dịch vụ. Dữ liệu nằm trong `observer.db`.

## Cài một lệnh trên Ubuntu/Debian

```bash
bash install.sh                 # dùng 103-12-76-85.sslip.io
bash install.sh ten-mien.com    # dùng tên miền riêng
```

Script tạo khóa, chạy Observer như dịch vụ systemd và mở HTTPS bằng Caddy. Chạy lại để cập nhật: khóa và dữ liệu được giữ nguyên. Phần dưới đây là cách làm thủ công.

## Mở cho cả lớp

Tạo khóa cho Broker bằng `openssl rand -hex 24`. Lưu vào `observer.env` (chmod 600, không đưa lên Git):

```bash
OBSERVER_KEYS=broker=KHOA_BROKER
OBSERVER_VIEW_LOGIN=observer:MAT_KHAU
```

Giữ Observer ở 127.0.0.1 và đặt Caddy hoặc Nginx có HTTPS phía trước:

```
observer.example.com {
    reverse_proxy 127.0.0.1:9000
}
```

Phải đặt cả hai biến trên trước khi mở ra Internet.

Tự khởi động, `/etc/systemd/system/observer.service` (sửa `User` và đường dẫn cho đúng):

```
[Unit]
Description=Observer
After=network-online.target

[Service]
User=observer
WorkingDirectory=/opt/observer
EnvironmentFile=/opt/observer/observer.env
ExecStart=/usr/bin/python3 observer.py
Restart=always

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload && sudo systemctl enable --now observer
```

## Đưa team_11_observer online

Dùng Lifecycle Companion của Team 1 (Python 3.11 trở lên) với tệp JSON và Ownership Credential đã có. Observer có sẵn `/health`:

```bash
python3 registry-companion.pyz check --config team_11_observer.json --health-url http://127.0.0.1:9000/health
python3 registry-companion.pyz start --config team_11_observer.json --health-url http://127.0.0.1:9000/health
```

## Mở dashboard công khai, không cần mật khẩu

Thêm `OBSERVER_PUBLIC=1` vào `/etc/observer.env` rồi `systemctl restart observer`. Ghi dữ liệu vẫn cần khóa, và `message_id` được che bớt. Bỏ dòng đó để đòi mật khẩu trở lại.

## Quan sát tin nhắn giữa các Agent

Tin nhắn giữa các Agent đi qua Broker, và Broker đã ghi log từng bước: nhận tin, giao, gửi lại, lỗi, ACK. `broker_tap.py` đọc log đó rồi chuyển sang Observer. **Các nhóm Agent không phải làm gì, Broker không phải sửa mã.**

Nhờ nhóm Broker chép `broker_tap.py` vào `/opt/message-broker` rồi chạy:

```bash
cd /opt/message-broker
docker compose logs -f --no-log-prefix --timestamps --since 1h broker \
  | OBSERVER_URL=https://observer.example.com OBSERVER_KEY=KHOA_BROKER python3 broker_tap.py
```

`KHOA_BROKER` là khóa của `broker` trong `OBSERVER_KEYS`. Đọc lại log cũ không tạo bản ghi trùng.

- Chỉ chuyển: `trace_id`, `message_id`, Agent nhận, trạng thái, thời gian, loại lỗi. Các dòng log này không có nội dung tin, và địa chỉ Agent bị bỏ đi trước khi gửi.
- Log Broker hiện **không ghi Agent gửi**, nên sơ đồ hiện "Agent gửi". Muốn có tên, nhóm Broker sửa một dòng trong `api.go`:

```go
log.Printf("[Broker][%s] Accepted message %s from %s for %s (duplicate=%t)", snapshot.TraceID, snapshot.MessageID, envelope.From, envelope.To, duplicate)
```

- Tin không có header `X-Trace-Id` bị Broker gán chung mã `default-trace-xyz`, nên Observer theo dõi theo `message_id`.
- Tin mà các Agent gọi thẳng cho nhau, không qua Broker, thì Observer không thấy.

### Tùy chọn: xem bên trong một Agent

Nhóm nào muốn thấy các bước bên trong Agent của mình thì dùng `observer_sdk.py` (`span` và `log`). Không bắt buộc.

## Cập nhật tự động (CI/CD)

Đẩy mã lên nhánh `main` → GitHub Actions chạy kiểm thử → đạt thì đánh dấu ở nhánh `deploy` → server kiểm tra nhánh đó mỗi 2 phút và tự cài. Bản không cài được thì giữ bản đang chạy.

Bật một lần trên server:

```bash
curl -fsSL https://raw.githubusercontent.com/duongminhthangdev/observer-mi4304/main/tu-dong.sh -o /root/tu-dong.sh
bash /root/tu-dong.sh https://github.com/duongminhthangdev/observer-mi4304.git
```

Xem lịch sử: `journalctl -u observer-capnhat -n 30 --no-pager`. Tạm dừng: `systemctl disable --now observer-capnhat.timer`.

Khóa và mật khẩu chỉ nằm ở `/etc/observer.env` trên server, không đưa vào kho mã. Ai đẩy được mã lên kho này là điều khiển được server, nên chỉ thêm cộng tác viên tin cậy.

Chạy kiểm thử trên máy: `python3 -m unittest discover -s tests -v`

## Hỏi một Agent

Phần "Hỏi một Agent" gửi tin qua Broker dưới tên `OBSERVER_AGENT_ID` và cần `OBSERVER_CHAT_KEY` trong `/etc/observer.env`. Để trống khóa là tắt. Việc này tách khỏi phần quan sát: Observer lưu nội dung những tin gửi và nhận bằng chính tên của nó, không lưu nội dung tin của Agent khác.

## API

`POST /v1/events`, `POST /v1/metrics`, `GET /v1/dashboard`, `GET /v1/health`, `GET /v1/logs`, `GET /v1/traces/{trace_id}`, `GET /v1/metrics/{name}`, `GET /health`.

## Tin nhắn bị kẹt

- **Đang kẹt**: đã gửi từ 10 lần, Broker còn gửi lại trong 10 phút qua.
- **Từng bị kẹt**: đã giao được, hoặc quá 10 phút không thấy Broker gửi lại. Hiện 20 tin gần nhất trong 30 ngày, vẫn mở được trace.
- Sau 7 ngày, mỗi tin kẹt chỉ giữ 60 sự kiện đầu và 60 sự kiện cuối; log của tin bình thường bị xóa.
