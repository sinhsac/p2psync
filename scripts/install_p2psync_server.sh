#!/usr/bin/env bash
# ==============================================================================
# P2PSync Server Installer & Hardening Script for sync.hotrogiaiphapso.info
# OS mục tiêu : Ubuntu 22.04 / 24.04 LTS (x86_64 / arm64)
# Cách chạy   :
#   Cài đặt / Cập nhật bản mới nhất : sudo bash install_p2psync_server.sh
#   Xem trạng thái & tài nguyên     : sudo bash install_p2psync_server.sh --status
#   Gỡ cài đặt hoàn toàn            : sudo bash install_p2psync_server.sh --uninstall
# ==============================================================================
set -euo pipefail

PUBLIC_HOST="${P2PSYNC_PUBLIC_HOST:-sync.hotrogiaiphapso.info}"
PORT="${P2PSYNC_PORT:-4001}"
MAX_PEERS="${P2PSYNC_MAX_PEERS:-256}"
MAX_CIRCUIT_MB="${P2PSYNC_MAX_CIRCUIT_MB:-512}"
REPO="sinhsac/p2psync"
SERVICE_NAME="p2psync-server"
SERVICE_USER="p2psync"
STATE_DIR="/var/lib/p2psync-server"
BIN_SERVER="/usr/local/bin/p2psync-server"
BIN_CLIENT="/usr/local/bin/p2psync"
UNIT_FILE="/etc/systemd/system/${SERVICE_NAME}.service"

ACTION="${1:-install}"

if [[ "${EUID}" -ne 0 ]]; then
  echo "[!] Script này cần quyền root để tạo user cô lập, cấu hình systemd và mở UFW."
  echo "    Hãy chạy: sudo bash $0 ${1:-}"
  exit 1
fi

show_status() {
  echo "============================================================"
  echo " Trạng thái ${SERVICE_NAME} (${PUBLIC_HOST}:${PORT})"
  echo "============================================================"
  systemctl status "${SERVICE_NAME}" --no-pager || true
  echo ""
  echo "--- Cổng mạng đang lắng nghe (:${PORT}) ---"
  ss -tulnp | grep ":${PORT} " || echo "(Chưa thấy cổng :${PORT})"
  echo ""
  echo "--- Nhật ký gần nhất ---"
  journalctl -u "${SERVICE_NAME}" -n 15 --no-pager || true
}

uninstall_server() {
  echo "[*] Đang dừng và gỡ bỏ ${SERVICE_NAME}..."
  systemctl disable --now "${SERVICE_NAME}" 2>/dev/null || true
  rm -f "${UNIT_FILE}" "${BIN_SERVER}"
  systemctl daemon-reload

  if command -v ufw >/dev/null 2>&1 && ufw status | grep -q "Status: active"; then
    ufw delete allow "${PORT}/tcp" >/dev/null 2>&1 || true
    ufw delete allow "${PORT}/udp" >/dev/null 2>&1 || true
  fi

  if [[ -f "/etc/apache2/sites-available/${PUBLIC_HOST}.conf" ]]; then
    a2dissite "${PUBLIC_HOST}-le-ssl.conf" >/dev/null 2>&1 || true
    a2dissite "${PUBLIC_HOST}.conf" >/dev/null 2>&1 || true
    rm -f "/etc/apache2/sites-available/${PUBLIC_HOST}.conf" "/etc/apache2/sites-available/${PUBLIC_HOST}-le-ssl.conf"
    rm -rf "/var/www/p2psync-landing"
    apache2ctl configtest >/dev/null 2>&1 && systemctl reload apache2 || true
  fi

  echo "[✓] Đã gỡ cài đặt ${SERVICE_NAME}."
  echo "    (Giữ lại khóa định danh tại ${STATE_DIR}; xóa thủ công bằng 'sudo rm -rf ${STATE_DIR}' nếu muốn đổi PeerId mới)."
}

case "${ACTION}" in
  --status|status)
    show_status
    exit 0
    ;;
  --uninstall|uninstall)
    uninstall_server
    exit 0
    ;;
  install|--install|--upgrade|upgrade)
    ;;
  *)
    echo "Cách dùng: sudo bash $0 [install | --status | --uninstall]"
    exit 1
    ;;
esac

# 1. Xác định kiến trúc CPU
ARCH="$(uname -m)"
case "${ARCH}" in
  x86_64|amd64)
    PLATFORM_SUFFIX="linux-x64.tar.gz"
    ;;
  aarch64|arm64)
    PLATFORM_SUFFIX="linux-arm64.tar.gz"
    ;;
  *)
    echo "[!] Kiến trúc CPU không hỗ trợ: ${ARCH}"
    exit 1
    ;;
esac

echo "============================================================"
echo " Cài đặt & Bảo mật P2PSync Server cho ${PUBLIC_HOST}:${PORT}"
echo "============================================================"

# 2. Kiểm tra xung đột cổng 4001 (bỏ qua nếu chính p2psync-server đang chạy khi upgrade)
if ss -tulnp | grep -q ":${PORT} "; then
  if ! ss -tulnp | grep ":${PORT} " | grep -q "p2psync-server"; then
    echo "[!] Cổng ${PORT} đang bị chiếm bởi tiến trình khác:"
    ss -tulnp | grep ":${PORT} "
    echo "    Hãy đổi P2PSYNC_PORT khác hoặc giải phóng cổng ${PORT} trước."
    exit 1
  fi
fi

# 3. Tải bản Release mới nhất từ GitHub & xác minh chữ ký băm SHA-256
TMP_DIR="$(mktemp -d)"
cleanup() {
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

echo "[1/6] Đang tra cứu bản phát hành mới nhất từ GitHub Releases (${REPO})..."
RELEASE_JSON="$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest")"
ARCHIVE_URL="$(printf '%s\n' "${RELEASE_JSON}" | grep -oE "https://github\.com/${REPO}/releases/download/[^\"]+${PLATFORM_SUFFIX}" | head -n1 || true)"
if [[ -z "${ARCHIVE_URL}" ]]; then
  echo "[!] Không tìm thấy gói ${PLATFORM_SUFFIX} trong bản Release mới nhất."
  exit 1
fi
ARCHIVE_FILE="$(basename "${ARCHIVE_URL}")"
SUMS_URL="$(dirname "${ARCHIVE_URL}")/SHA256SUMS.txt"

echo "      Đang tải ${ARCHIVE_FILE} và SHA256SUMS.txt..."
curl -fsSL "${ARCHIVE_URL}" -o "${TMP_DIR}/${ARCHIVE_FILE}"
curl -fsSL "${SUMS_URL}" -o "${TMP_DIR}/SHA256SUMS.txt"

echo "[2/6] Đang kiểm chứng mã băm SHA-256 chống giả mạo gói tải..."
(
  cd "${TMP_DIR}"
  grep " ${ARCHIVE_FILE}\$" SHA256SUMS.txt | sha256sum -c -
  tar -xzf "${ARCHIVE_FILE}"
)

# 4. Tạo user hệ thống không quyền đăng nhập để cô lập hoàn toàn khỏi /var/www
echo "[3/6] Thiết lập user hệ thống cô lập '${SERVICE_USER}' và cài đặt binary..."
if ! id -u "${SERVICE_USER}" >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /usr/sbin/nologin "${SERVICE_USER}"
fi

install -m 0755 -o root -g root "${TMP_DIR}/p2psync-server" "${BIN_SERVER}"
install -m 0755 -o root -g root "${TMP_DIR}/p2psync" "${BIN_CLIENT}"

mkdir -p "${STATE_DIR}"
chown -R "${SERVICE_USER}:${SERVICE_USER}" "${STATE_DIR}"
chmod 0700 "${STATE_DIR}"

# 5. Tạo systemd service với Sandboxing nghiêm ngặt & giới hạn RAM/CPU bảo vệ VPS 2GB
echo "[4/6] Ghi cấu hình systemd bảo mật cao tại ${UNIT_FILE}..."
cat > "${UNIT_FILE}" <<EOF
[Unit]
Description=P2PSync Zero-Knowledge WAN Coordinator & Circuit Relay v2 (${PUBLIC_HOST})
Documentation=https://sinhsac.github.io/p2psync/
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${SERVICE_USER}
Group=${SERVICE_USER}
ExecStart=${BIN_SERVER} \\
  --bind 0.0.0.0 \\
  --port ${PORT} \\
  --public-host ${PUBLIC_HOST} \\
  --data-dir ${STATE_DIR} \\
  --max-peers ${MAX_PEERS} \\
  --max-circuit-mb ${MAX_CIRCUIT_MB}
Restart=always
RestartSec=3

# --- Giới hạn tài nguyên cgroup (Bảo vệ Apache2/PM2/Web trên VPS 2GB RAM) ---
MemoryHigh=192M
MemoryMax=256M
CPUQuota=40%
TasksMax=512
LimitNOFILE=8192

# --- Cô lập bảo mật hệ điều hành (Systemd Hardening) ---
NoNewPrivileges=true
UMask=0077
StateDirectory=p2psync-server
StateDirectoryMode=0700
ProtectSystem=strict
ProtectHome=true
InaccessiblePaths=/var/www /home /root
PrivateTmp=true
PrivateDevices=true
ProtectHostname=true
ProtectClock=true
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectKernelLogs=true
ProtectControlGroups=true
RestrictSUIDSGID=true
RestrictRealtime=true
LockPersonality=true
CapabilityBoundingSet=
AmbientCapabilities=
SystemCallArchitectures=native

[Install]
WantedBy=multi-user.target
EOF

# 6. Mở cổng 4001/tcp và 4001/udp trên UFW (chỉ thêm rule nếu UFW đang active)
echo "[5/6] Kiểm tra tường lửa UFW cho cổng ${PORT}/tcp và ${PORT}/udp..."
if command -v ufw >/dev/null 2>&1 && ufw status | grep -q "Status: active"; then
  ufw allow "${PORT}/tcp" comment "P2PSync Coordinator TCP" >/dev/null
  ufw allow "${PORT}/udp" comment "P2PSync QUIC UDP" >/dev/null
  echo "      Đã mở ${PORT}/tcp và ${PORT}/udp trên UFW."
else
  echo "      UFW không bật hoặc không có sẵn — bỏ qua bước UFW (hãy kiểm tra Security Group của nhà cung cấp VPS nếu cần)."
fi

# 7. Cấu hình Apache VirtualHost + Let's Encrypt SSL cho truy cập trình duyệt Web (cổng 80/443)
#    Lưu ý: Luồng P2P thực tế của phần mềm đi thẳng vào cổng 4001 (TCP + UDP QUIC), KHÔNG qua Apache.
#    VirtualHost này giúp khi ai đó mở https://sync.hotrogiaiphapso.info trên trình duyệt sẽ có SSL hợp lệ
#    và tự động chuyển hướng sang trang tài liệu https://sinhsac.github.io/p2psync/ (thay vì rơi vào web khác).
if command -v apache2ctl >/dev/null 2>&1 && [[ -d /etc/apache2/sites-available ]]; then
  echo "[6/7] Cấu hình Apache VirtualHost cho ${PUBLIC_HOST} (Web 80/443 -> Docs & /health)..."
  mkdir -p /var/www/p2psync-landing
  cat > /var/www/p2psync-landing/health.json <<JSONEOF
{"status":"ok","service":"p2psync-server","endpoint":"${PUBLIC_HOST}:${PORT}","docs":"https://sinhsac.github.io/p2psync/"}
JSONEOF

  a2enmod rewrite headers >/dev/null 2>&1 || true

  cat > "/etc/apache2/sites-available/${PUBLIC_HOST}.conf" <<APACHEEOF
<VirtualHost *:80>
    ServerName ${PUBLIC_HOST}
    DocumentRoot /var/www/p2psync-landing

    <Directory /var/www/p2psync-landing>
        Options -Indexes -FollowSymLinks
        AllowOverride None
        Require all granted
    </Directory>

    Alias /health /var/www/p2psync-landing/health.json
    <Location /health>
        ForceType application/json
        Header set Cache-Control "no-store"
    </Location>

    RewriteEngine On
    RewriteCond %{REQUEST_URI} !^/\.well-known/acme-challenge/
    RewriteCond %{REQUEST_URI} !^/health$
    RewriteRule ^ https://sinhsac.github.io/p2psync/ [R=302,L]

    ErrorLog \${APACHE_LOG_DIR}/${PUBLIC_HOST}-error.log
    CustomLog \${APACHE_LOG_DIR}/${PUBLIC_HOST}-access.log combined
</VirtualHost>
APACHEEOF

  a2ensite "${PUBLIC_HOST}.conf" >/dev/null
  if apache2ctl configtest >/dev/null 2>&1; then
    systemctl reload apache2
    echo "      Đã kích hoạt Apache VirtualHost cho ${PUBLIC_HOST}."
    if command -v certbot >/dev/null 2>&1; then
      echo "      Đang cấp chứng chỉ SSL Let's Encrypt cho https://${PUBLIC_HOST} ..."
      certbot --apache --non-interactive --agree-tos --redirect -d "${PUBLIC_HOST}" >/dev/null 2>&1 \
        && echo "      [✓] Đã bật HTTPS Let's Encrypt cho https://${PUBLIC_HOST}" \
        || echo "      [i] Bỏ qua bước Certbot tự động (bạn có thể chạy 'sudo certbot --apache -d ${PUBLIC_HOST}' sau nếu cần)."
    fi
  else
    echo "      [!] apache2ctl configtest báo lỗi — tạm tắt site ${PUBLIC_HOST}.conf để không ảnh hưởng Apache."
    a2dissite "${PUBLIC_HOST}.conf" >/dev/null 2>&1 || true
  fi
fi

# 8. Khởi động dịch vụ & tự kiểm thử giao thức (Self-Test)
echo "[7/7] Khởi động ${SERVICE_NAME} và chạy kiểm thử giao thức..."
systemctl daemon-reload
systemctl enable "${SERVICE_NAME}" >/dev/null
systemctl restart "${SERVICE_NAME}"

sleep 2

if ! systemctl is-active --quiet "${SERVICE_NAME}"; then
  echo "[!] ${SERVICE_NAME} khởi động thất bại. Xem log bên dưới:"
  journalctl -u "${SERVICE_NAME}" -n 30 --no-pager
  exit 1
fi

TEST_DATA_DIR="${TMP_DIR}/selftest"
echo ""
echo "--- Kết quả Self-Test nội bộ (127.0.0.1:${PORT}) ---"
"${BIN_CLIENT}" --data-dir "${TEST_DATA_DIR}" config test-server "127.0.0.1:${PORT}"

echo ""
echo "============================================================"
echo " [✓] CÀI ĐẶT THÀNH CÔNG P2PSYNC SERVER!"
echo "   Domain công khai : ${PUBLIC_HOST}:${PORT}"
echo "   Phiên bản        : $("${BIN_SERVER}" --version)"
echo "   Giới hạn bảo vệ  : RAM tối đa 256MB, CPU tối đa 40%, cô lập /var/www"
echo "   Xem log trực tiếp: sudo journalctl -u ${SERVICE_NAME} -f"
echo "   Kiểm tra từ xa   : p2psync config test-server ${PUBLIC_HOST}:${PORT}"
echo "============================================================"
