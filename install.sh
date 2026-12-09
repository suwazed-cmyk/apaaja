#!/usr/bin/env bash
# ============================================================
#  CMS Lite - Setup Wizard
#  Server CMS mandiri untuk OLT C-Data GPON (FD1601S-B1):
#  bind HTTP + broker MQTT-TLS + panel web, satu file Python.
#
#  Cara pakai:
#    git clone https://github.com/suwazed-cmyk/apaaja.git
#    cd apaaja && sudo bash install.sh
#  atau:
#    curl -fsSL https://raw.githubusercontent.com/suwazed-cmyk/apaaja/main/install.sh | sudo bash
# ============================================================
set -euo pipefail

REPO_RAW="https://raw.githubusercontent.com/suwazed-cmyk/apaaja/main"
INSTALL_DIR="/opt/cms-lite"
SERVICE="cms-lite"
PORT_BIND=8090
PORT_MQTT=8883
PORT_PANEL=8091

# Semua prompt lewat /dev/tty agar tetap interaktif walau skrip di-pipe (curl | bash)
tanya() { # tanya "Pertanyaan" "default" -> hasil di $JAWAB
  local q="$1" def="${2:-}" inp=""
  if [ -n "$def" ]; then
    printf '%s [%s]: ' "$q" "$def" > /dev/tty
  else
    printf '%s: ' "$q" > /dev/tty
  fi
  read -r inp < /dev/tty || inp=""
  JAWAB="${inp:-$def}"
}
acak() { tr -dc 'A-Za-z0-9' < /dev/urandom | head -c "${1:-16}"; }
garis() { printf '%s\n' "------------------------------------------------------------"; }

echo
garis
echo "  CMS Lite - Setup Wizard"
echo "  Server CMS mandiri untuk OLT C-Data GPON"
garis

# --- Pemeriksaan awal -------------------------------------------------------
if [ "$(id -u)" != "0" ]; then
  echo "ERROR: jalankan sebagai root (sudo bash install.sh)" >&2
  exit 1
fi
for bin in python3 openssl curl systemctl; do
  command -v "$bin" > /dev/null 2>&1 || { echo "ERROR: '$bin' tidak ditemukan." >&2; exit 1; }
done
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' \
  || { echo "ERROR: butuh Python 3.8+." >&2; exit 1; }

# --- Pertanyaan -------------------------------------------------------------
IP_DET="$(curl -fsS --max-time 5 https://api.ipify.org 2>/dev/null || hostname -I 2>/dev/null | awk '{print $1}')"
tanya "IP publik VPS ini" "$IP_DET";            IP_VPS="$JAWAB"
tanya "Password panel web (user: admin)" "$(acak 16)"; PASS_PANEL="$JAWAB"
tanya "Password MQTT untuk OLT" "$(acak 20)";   PASS_MQTT="$JAWAB"
tanya "Kode bind (kata di belakang URL bind)" "cdata"; KODE_BIND="$JAWAB"

echo
echo "Ringkasan:"
echo "  IP publik   : $IP_VPS"
echo "  Panel       : http://$IP_VPS:$PORT_PANEL  (user: admin)"
echo "  Kode bind   : $KODE_BIND"
echo "  Folder      : $INSTALL_DIR"
tanya "Pasang dengan setelan di atas? (y/n)" "y"
case "$JAWAB" in y|Y|ya|YA) ;; *) echo "Dibatalkan."; exit 0;; esac

# --- Ambil file server ------------------------------------------------------
mkdir -p "$INSTALL_DIR"
cd "$INSTALL_DIR"
if [ -f cms_lite.db ]; then
  echo "Database lama ditemukan - dipertahankan (tidak ditimpa)."
fi
if [ -f cms_lite_server.py ]; then
  cp cms_lite_server.py "cms_lite_server.py.bak-$(date +%Y%m%d%H%M%S)"
  echo "File server lama dicadangkan."
fi
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]:-/dev/null}")" 2>/dev/null && pwd || echo '')"
if [ -n "$SCRIPT_DIR" ] && [ -f "$SCRIPT_DIR/cms_lite_server.py" ]; then
  cp "$SCRIPT_DIR/cms_lite_server.py" cms_lite_server.py
  echo "Memakai cms_lite_server.py dari folder ini."
else
  curl -fsSL "$REPO_RAW/cms_lite_server.py" -o cms_lite_server.py
  echo "cms_lite_server.py diunduh dari GitHub."
fi

# --- Isi nilai konfigurasi --------------------------------------------------
sed -i "s/inetolt-ganti-ini/$PASS_MQTT/; s/admin-ganti-ini/$PASS_PANEL/; s/BIND_CODE = \"cdata\"/BIND_CODE = \"$KODE_BIND\"/; s|code=cdata|code=$KODE_BIND|g" cms_lite_server.py
python3 -W error::SyntaxWarning -m py_compile cms_lite_server.py
echo "Konfigurasi diterapkan, file lolos cek syntax."

# --- Sertifikat TLS untuk broker --------------------------------------------
if [ -f ca.crt ] && [ -f server.crt ] && [ -f server.key ]; then
  echo "Sertifikat lama ditemukan - dipertahankan."
else
  openssl req -x509 -newkey rsa:2048 -keyout ca.key -out ca.crt -days 3650 -nodes \
    -subj "/CN=CMS Lite Root CA" 2>/dev/null
  openssl req -newkey rsa:2048 -keyout server.key -out server.csr -nodes \
    -subj "/CN=$IP_VPS" 2>/dev/null
  printf 'subjectAltName=IP:%s\n' "$IP_VPS" > server.ext
  openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out server.crt -days 3650 -extfile server.ext 2>/dev/null
  rm -f server.csr server.ext ca.srl
  chmod 600 ca.key server.key
  echo "Sertifikat CA + server dibuat (SAN IP: $IP_VPS)."
fi

# --- Service systemd ----------------------------------------------------------
cat > "/etc/systemd/system/$SERVICE.service" <<EOF
[Unit]
Description=CMS Lite Server (MQTT milik user, broker sendiri)
After=network.target

[Service]
Type=simple
WorkingDirectory=$INSTALL_DIR
ExecStart=/usr/bin/python3 $INSTALL_DIR/cms_lite_server.py $IP_VPS $PORT_BIND $PORT_MQTT $PORT_PANEL
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now "$SERVICE"
sleep 3

# Pasang via terminal sudah menentukan semua setelan, jadi wizard web dilewati:
# tandai setup selesai di database panel.
python3 - <<'PYEOF' || true
import os, sqlite3
p = "/opt/cms-lite/cms_lite.db"
if os.path.exists(p):
    c = sqlite3.connect(p)
    c.execute("CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT)")
    c.execute("INSERT INTO settings(k,v) VALUES('setup_done','1') "
              "ON CONFLICT(k) DO UPDATE SET v='1'")
    c.commit()
    c.close()
PYEOF

# --- Hasil --------------------------------------------------------------------
garis
if systemctl is-active --quiet "$SERVICE"; then
  echo "  CMS Lite BERHASIL dipasang dan sedang berjalan."
else
  echo "  PERINGATAN: service belum aktif. Cek: journalctl -u $SERVICE -n 50"
fi
garis
echo "  Panel web   : http://$IP_VPS:$PORT_PANEL"
echo "  Username    : admin"
echo "  Password    : $PASS_PANEL"
echo
echo "  Tempel alamat ini di OLT (Maintenance > Access Manager > CMS):"
echo "  http://$IP_VPS:$PORT_BIND/v1/bind#v=1&code=$KODE_BIND"
echo
echo "  SIMPAN password + alamat di atas - tidak ditampilkan lagi."
garis
