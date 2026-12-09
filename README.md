# CMS Lite

Server CMS mandiri untuk OLT C-Data GPON (FD1601S-B1) — pengganti cloud vendor:
bind HTTP + broker MQTT-TLS sendiri, polling data ONU/optik/alarm tiap 30 detik,
panel web monitoring multi-OLT. Satu file Python 3 (stdlib murni, tanpa dependensi).

## Pasang (setup wizard)

```
git clone https://github.com/suwazed-cmyk/apaaja.git
cd apaaja && sudo bash install.sh
```

atau tanpa clone:

```
curl -fsSL https://raw.githubusercontent.com/suwazed-cmyk/apaaja/main/install.sh | sudo bash
```

Wizard menanyakan IP publik, password panel, password MQTT, dan kode bind
(password dibuatkan acak bila dikosongkan), lalu membuat sertifikat TLS,
memasang service systemd `cms-lite` (auto-start), dan menampilkan alamat bind
untuk ditempel di OLT. Database lama tidak ditimpa bila memasang ulang.

Bila dipasang manual tanpa `install.sh`, panel menampilkan **wizard setup web
bertahap** saat pertama kali dibuka — 4 langkah: (1) password panel,
(2) kode bind, (3) username & password MQTT, (4) ringkasan. Semua field selain
password panel boleh dikosongkan: kode bind menjadi `cdata`, username dan
password MQTT menjadi `acs`. Notifikasi Telegram diatur belakangan di menu
Pengaturan. Setelah wizard selesai, panel masuk ke halaman login seperti biasa
dan wizard tidak muncul lagi.

## Menjalankan manual

```
python3 cms_lite_server.py <IP_PUBLIK> 8090 8883 8091
```

Port: 8090 = bind OLT, 8883 = MQTT-TLS (broker), 8091 = panel web.

Sebelum jalan, ganti nilai placeholder di dalam file:
`MQTT_PASS`, `DASH_PASS`, dan `BIND_CODE` (kode pada URL bind OLT; bawaan: `cdata`).
Sertifikat CA + server untuk broker dibuat terpisah (openssl, SAN = IP publik).

© 2026 suwazed
