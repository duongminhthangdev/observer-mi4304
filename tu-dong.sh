#!/usr/bin/env bash
# Chạy MỘT LẦN trên server để bật tự động cập nhật:
#   bash tu-dong.sh https://github.com/TEN_BAN/observer.git
set -euo pipefail
URL="${1:-}"
[ "$(id -u)" = 0 ] || { echo "Hãy chạy bằng root" >&2; exit 1; }
[[ "$URL" =~ ^https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || { echo "Cách dùng: bash tu-dong.sh https://github.com/TEN_BAN/observer.git" >&2; exit 1; }
export GIT_TERMINAL_PROMPT=0
command -v git >/dev/null || { apt-get update -qq; DEBIAN_FRONTEND=noninteractive apt-get install -y -qq git >/dev/null; }
git ls-remote --exit-code "$URL" refs/heads/deploy >/dev/null || { echo "Chưa thấy nhánh deploy. Kiểm tra tab Actions trên GitHub đã có dấu xanh chưa, và kho mã để Public." >&2; exit 1; }
REPO=/opt/observer-repo
if [ -d "$REPO/.git" ]; then git -C "$REPO" remote set-url origin "$URL"; else git clone -q --branch deploy "$URL" "$REPO"; fi

cat > /usr/local/sbin/observer-capnhat <<'S'
#!/usr/bin/env bash
# Kéo bản đã qua kiểm thử (nhánh deploy) và cài nếu có thay đổi.
set -euo pipefail
REPO="${REPO:-/opt/observer-repo}" STATE="${STATE:-/var/lib/observer-deploy}"
export GIT_TERMINAL_PROMPT=0
mkdir -p "$STATE"
exec 9>"$STATE/khoa"; flock -n 9 || exit 0
cd "$REPO"
git fetch -q origin deploy
new="$(git rev-parse FETCH_HEAD)"
[ "$new" != "$(cat "$STATE/dang-chay" 2>/dev/null || true)" ] || exit 0
[ "$new" != "$(cat "$STATE/bi-loi" 2>/dev/null || true)" ] || exit 0
echo "Có bản mới ${new:0:7}, đang cài"
git checkout -q --force --detach "$new"
echo "${new:0:7}" > VERSION
if bash install.sh; then echo "$new" > "$STATE/dang-chay"; echo "Đã cập nhật lên ${new:0:7}"
else echo "$new" > "$STATE/bi-loi"; echo "Bản ${new:0:7} không cài được, giữ bản cũ"; exit 1; fi
S
chmod 755 /usr/local/sbin/observer-capnhat
cat > /etc/systemd/system/observer-capnhat.service <<'S'
[Unit]
Description=Tu dong cap nhat Observer
After=network-online.target
[Service]
Type=oneshot
ExecStart=/usr/local/sbin/observer-capnhat
S
cat > /etc/systemd/system/observer-capnhat.timer <<'S'
[Unit]
Description=Kiem tra ban moi cua Observer moi 2 phut
[Timer]
OnBootSec=1min
OnUnitInactiveSec=2min
[Install]
WantedBy=timers.target
S
systemctl daemon-reload
/usr/local/sbin/observer-capnhat
systemctl enable --quiet --now observer-capnhat.timer
echo
echo "XONG. Từ giờ server tự kiểm tra bản mới mỗi 2 phút."
echo "Xem lịch sử cập nhật: journalctl -u observer-capnhat -n 30 --no-pager"
