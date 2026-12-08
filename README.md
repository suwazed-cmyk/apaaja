# CMS Lite

Server CMS mandiri untuk OLT C-Data GPON (FD1601S-B1) — pengganti cloud vendor:
bind HTTP + broker MQTT-TLS sendiri, polling data ONU/optik/alarm tiap 30 detik,
panel web monitoring multi-OLT. Satu file Python 3 (stdlib murni, tanpa dependensi).

## Menjalankan

```
python3 cms_lite_server.py <IP_PUBLIK> 8090 8883 8091
```

Port: 8090 = bind OLT, 8883 = MQTT-TLS (broker), 8091 = panel web.

Sebelum jalan, ganti nilai placeholder di dalam file:
`MQTT_PASS`, `DASH_PASS`, dan `BIND_CODE` (kode pada URL bind OLT).
Sertifikat CA + server untuk broker dibuat terpisah (openssl, SAN = IP publik).

© 2026 suwazed
