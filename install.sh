#!/usr/bin/env bash
# Cài Observer lên Ubuntu/Debian. Chạy lại được nhiều lần: giữ nguyên khóa và dữ liệu cũ.
# Dùng: bash install.sh [tên_miền]
set -euo pipefail
SRC="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HOST="${1:-103-12-76-85.sslip.io}"
APP=/opt/observer DATA=/var/lib/observer CONF=/etc/observer.env CADDY=/etc/caddy/Caddyfile
stop() { echo "DỪNG: $*" >&2; exit 1; }

[ "$(id -u)" = 0 ] || stop "hãy chạy bằng root"
command -v apt-get >/dev/null || stop "script này chỉ hỗ trợ Ubuntu/Debian"
command -v systemctl >/dev/null || stop "máy không dùng systemd"
[[ "$HOST" =~ ^[A-Za-z0-9.-]+$ ]] || stop "tên miền không hợp lệ"
python3 -c 'import sys; sys.exit(sys.version_info < (3, 9))' || stop "cần Python 3.9 trở lên, máy đang có $(python3 --version 2>&1)"
if ! systemctl is-active --quiet observer && ss -ltnH "( sport = :9000 )" | grep -q .; then
  stop "cổng 9000 đang có chương trình khác dùng"
fi

python3 -m py_compile "$SRC/observer.py" || stop "tệp observer.py bị hỏng, chưa thay đổi gì"
echo "[1/4] Chép chương trình vào $APP"
if [ -f "$APP/observer.py" ]; then install -d -m 755 "$APP.truoc"; cp -p "$APP"/*.py "$APP"/index.html "$APP.truoc"/; fi
id observer >/dev/null 2>&1 || useradd --system --home-dir "$DATA" --shell /usr/sbin/nologin observer
install -d -m 755 "$APP"
install -d -m 700 -o observer -g observer "$DATA"
install -m 644 "$SRC"/observer.py "$SRC"/observer_sdk.py "$SRC"/broker_tap.py "$SRC"/index.html "$SRC"/README.md "$APP"/

if [ -f "$SRC/VERSION" ]; then install -m 644 "$SRC/VERSION" "$APP/VERSION"; else printf 'thủ công\n' > "$APP/VERSION"; fi

echo "[2/4] Tạo khóa và mật khẩu"
if [ -f "$CONF" ]; then
  echo "      Đã có $CONF, giữ nguyên khóa và mật khẩu"
else
  key() { python3 -c 'import secrets; print(secrets.token_hex(24))'; }
  ( umask 077; printf 'OBSERVER_HOST=127.0.0.1\nOBSERVER_PORT=9000\nOBSERVER_DB=%s/observer.db\nOBSERVER_KEYS=broker=%s\nOBSERVER_VIEW_LOGIN=observer:%s\n' "$DATA" "$(key)" "$(key)" > "$CONF" )
fi

them() { grep -q "^$1=" "$CONF" || printf '%s=%s\n' "$1" "$2" >> "$CONF"; }
[ -z "$(tail -c1 "$CONF")" ] || echo >> "$CONF"
them OBSERVER_AGENT_ID team_11_observer_v2
them OBSERVER_SLOW_MS 2000
them OBSERVER_CHAT_KEY "$(python3 -c 'import secrets; print(secrets.token_hex(12))')"

echo "[3/4] Chạy Observer như một dịch vụ"
cat > /etc/systemd/system/observer.service <<UNIT
[Unit]
Description=Observer mang Agent
After=network-online.target
Wants=network-online.target

[Service]
User=observer
Group=observer
EnvironmentFile=$CONF
ExecStart=/usr/bin/env python3 $APP/observer.py
Restart=always
RestartSec=3
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=$DATA

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --quiet observer
systemctl restart observer
up=0
for _ in $(seq 15); do
  if python3 -c 'import urllib.request as u; u.urlopen("http://127.0.0.1:9000/health", timeout=2)' 2>/dev/null; then up=1; break; fi
  sleep 1
done
if [ "$up" != 1 ]; then
  journalctl -u observer -n 20 --no-pager
  if [ -f "$APP.truoc/observer.py" ]; then
    cp -p "$APP.truoc"/* "$APP"/; systemctl restart observer
    stop "bản mới không chạy được, đã quay lại bản cũ. Xem lỗi ở trên"
  fi
  stop "Observer chưa chạy được, xem lỗi ở trên"
fi
echo "      Observer đang chạy"

echo "[4/4] Mở HTTPS tại $HOST"
other="$(ss -ltnpH '( sport = :80 or sport = :443 )' | grep -v '"caddy"' || true)"
if [ -n "$other" ]; then
  echo "$other"
  stop "cổng 80/443 đang do chương trình khác dùng, tôi không đụng vào. Observer vẫn chạy nội bộ ở 127.0.0.1:9000"
fi
if ! command -v caddy >/dev/null; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq
  if ! apt-get install -y -qq caddy >/dev/null 2>&1; then
    apt-get install -y -qq curl gnupg ca-certificates >/dev/null
    curl -fsSL https://dl.cloudsmith.io/public/caddy/stable/gpg.key | gpg --dearmor --yes -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
    curl -fsSL https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt -o /etc/apt/sources.list.d/caddy-stable.list
    chmod o+r /usr/share/keyrings/caddy-stable-archive-keyring.gpg /etc/apt/sources.list.d/caddy-stable.list
    apt-get update -qq
    apt-get install -y -qq caddy >/dev/null
  fi
fi
if ! grep -qF "$HOST {" "$CADDY"; then
  cp -p "$CADDY" "$CADDY.truoc-observer"
  printf '\n%s {\n\treverse_proxy 127.0.0.1:9000\n}\n' "$HOST" >> "$CADDY"
  if ! caddy validate --config "$CADDY" --adapter caddyfile >/dev/null 2>&1; then
    cp -p "$CADDY.truoc-observer" "$CADDY"
    stop "cấu hình Caddy không hợp lệ, đã trả lại như cũ"
  fi
fi
systemctl enable --quiet --now caddy
systemctl reload caddy
if command -v ufw >/dev/null && ufw status | grep -q '^Status: active'; then
  ufw allow 80/tcp >/dev/null; ufw allow 443/tcp >/dev/null
  echo "      Đã mở cổng 80 và 443 trong ufw"
fi
ok=0
for _ in $(seq 20); do
  if python3 -c 'import sys, urllib.request as u; u.urlopen("https://" + sys.argv[1] + "/health", timeout=4)' "$HOST" 2>/dev/null; then ok=1; break; fi
  sleep 3
done
echo
if [ "$ok" = 1 ]; then echo "XONG. Mở https://$HOST"; else echo "Observer đã chạy nhưng HTTPS chưa sẵn sàng. Kiểm tra cổng 80/443 ở trang quản lý VPS, rồi xem: journalctl -u caddy -n 30"; fi
echo "Tên đăng nhập: observer. Xem mật khẩu và các khóa: cat $CONF"
echo "Xem khóa nhắn tin: grep CHAT_KEY $CONF"
