#!/usr/bin/env python3
"""
cms_lite_server.py - CMS Lite milik Ahmad untuk OLT C-Data (aplikasi utuh).
Python 3.8+ stdlib saja. Jalankan SETELAH membuat sertifikat dengan gen_certs.sh.

Komponen (semua dalam satu proses):
  1. HTTP bind (port 8090)  : OLT diarahkan ke broker & CA milikmu.
  2. MQTT-TLS broker (8883) : terima koneksi OLT (tembus NAT), kirim ping agar
     status CMS "Normal", nyalakan laporan, dan tarik data berkala lewat
     httpProxy (terowongan ke CGI web OLT).
  3. SQLite (cms_lite.db)   : simpan daftar ONU + status terbaru.
  4. Panel web (port 8080)  : tampilkan semua ONU (pakai Basic Auth).

Pemakaian:
  python3 cms_lite_server.py 41.216.178.183
  python3 cms_lite_server.py 41.216.178.183 8090 8883 8080

Panel: http://IP-VPS:8080  (login: lihat DASH_USER / DASH_PASS di bawah)
Di OLT: Maintenance > Access Manager > CMS > Server address:
  http://IP-VPS:8090/v1/bind#v=1&code=cdata
"""

import asyncio
import base64
import datetime
import hashlib
import json
import sqlite3
import ssl
import sys
import threading
import time
import urllib.parse
import urllib.request

LOG_FILE = "cms_lite.log"
DB_FILE = "cms_lite.db"

HOST = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
HTTP_PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 8090
MQTT_PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 8883
DASH_PORT = int(sys.argv[4]) if len(sys.argv) > 4 else 8080

# --- GANTI kredensial ini ---
MQTT_USER = "inetolt"
MQTT_PASS = "inetolt-ganti-ini"
DASH_USER = "admin"
DASH_PASS = "admin-ganti-ini"

PING_INTERVAL = 30
BIND_CODE = "cdata"  # kode pada URL bind yang diterima; "" = terima semua kode
TG_BOT_TOKEN = ""       # token bot Telegram untuk notif alarm kritis (kosong = nonaktif)
TG_CHAT_ID = ""         # chat id tujuan notifikasi Telegram
HISTORY_KEEP_DAYS = 7   # histori grafik disimpan selama ini
POLL_INTERVAL = 30
PERF_SET_BODY = {
    "OltRxRate": True, "OltTxRate": True, "PortRate": 4, "PortSfpDdm": True,
    "RamUsage": True, "CpuUsage": True, "Temp": True, "Interval": 10,
}
# Data yang ditarik berkala lewat httpProxy (GET ke CGI OLT).
POLL_REQUESTS = [
    ("GET", "/cgi-bin/h.cgi?module=sys_dev_info", None),
    ("GET", "/cgi-bin/h.cgi?module=sys_dev_mng", None),
    ("GET", "/cgi-bin/h.cgi?module=sys_port_basic_info", None),
    ("GET", "/cgi-bin/h.cgi?module=sys_port_rate", None),
    ("GET", "/cgi-bin/h.cgi?module=onu_list_get&PageSize=100&PageNumber=1", None),
    ("GET", "/cgi-bin/h.cgi?module=ont_optical_list_get&PageSize=100&PageNumber=1", None),
    ("GET", "/cgi-bin/h.cgi?module=onu_autofind_info", None),
    ("GET", "/cgi-bin/h.cgi?module=sys_dev_alarm&PageSize=50&PageNumber=1", None),
]
# Perintah aksi (dikirim saat tombol di panel ditekan). module -> (method, url)
REBOOT_MODULE = "onu_reboot"  # body: {"PonId":"0/0/1","OnuId":N}

# Registry koneksi OLT aktif, supaya panel bisa mengirim perintah ke OLT yang tepat.
ACTIVE_CONNS = {}


def log(peer, msg):
    line = f"[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] {peer} | {msg}"
    print(line, flush=True)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(line + "\n")


# ---------------------------------------------------------------- SQLite
def db():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    c = db()
    c.executescript("""
    CREATE TABLE IF NOT EXISTS olts(
        olt_id TEXT PRIMARY KEY, sn TEXT, model TEXT, last_seen INTEGER);
    CREATE TABLE IF NOT EXISTS onu_detail(
        olt_id TEXT, pon_id TEXT, onu_id INTEGER, json TEXT, updated_at INTEGER,
        PRIMARY KEY(olt_id, pon_id, onu_id));
    CREATE TABLE IF NOT EXISTS alarms(
        olt_id TEXT, sig TEXT, name TEXT, level INTEGER, time INTEGER,
        dev_name TEXT, dev_ip TEXT,
        PRIMARY KEY(olt_id, sig));
    CREATE TABLE IF NOT EXISTS history(
        ts INTEGER, olt_id TEXT, pon_id TEXT, onu_id INTEGER,
        rx REAL, tx REAL, olt_rx REAL, temp REAL, state INTEGER);
    CREATE INDEX IF NOT EXISTS idx_history ON history(olt_id, pon_id, onu_id, ts);
    CREATE TABLE IF NOT EXISTS olt_history(
        ts INTEGER, olt_id TEXT, cpu REAL, ram REAL, temp REAL, up REAL, down REAL);
    CREATE TABLE IF NOT EXISTS autofind(
        olt_id TEXT, sn TEXT, pon_id TEXT, json TEXT, seen_at INTEGER,
        PRIMARY KEY(olt_id, sn));
    CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
    CREATE TABLE IF NOT EXISTS onus(
        olt_id TEXT, pon_id TEXT, onu_id INTEGER,
        onu_name TEXT, onu_desc TEXT, vendor TEXT, equip_id TEXT, pon_sn TEXT,
        sw_version TEXT, hw_version TEXT,
        running_state INTEGER, config_state INTEGER,
        last_down_cause INTEGER, last_down_time INTEGER, last_up_time INTEGER,
        online_time INTEGER, rx_power REAL, tx_power REAL, updated_at INTEGER,
        PRIMARY KEY(olt_id, pon_id, onu_id));
    """)
    for col in ("olt_rx_power REAL", "distance INTEGER", "temperature REAL",
                "optical_at INTEGER", "rx_rate REAL", "tx_rate REAL",
                "running_time INTEGER"):
        try:
            c.execute("ALTER TABLE onus ADD COLUMN " + col)
        except sqlite3.OperationalError:
            pass
    for col in ("mac TEXT", "firmware TEXT", "hardware TEXT", "web_version TEXT",
                "uptime INTEGER", "cpu REAL", "ram REAL", "temp REAL",
                "pon_json TEXT", "health_at INTEGER", "rate_json TEXT"):
        try:
            c.execute("ALTER TABLE olts ADD COLUMN " + col)
        except sqlite3.OperationalError:
            pass
    c.commit()
    c.close()



def tg_send(text):
    """Kirim notifikasi Telegram (konfigurasi dari Pengaturan panel)."""
    token, chat = tg_config()
    if not token or not chat:
        return
    try:
        data = urllib.parse.urlencode({"chat_id": chat, "text": text}).encode()
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendMessage", data=data)
        urllib.request.urlopen(req, timeout=10).read()
    except Exception:  # noqa: BLE001
        pass


def sample_history():
    """Snapshot status ONU + OLT ke tabel histori (dipanggil tiap siklus poll)."""
    now = int(time.time())
    c = db()
    for r in c.execute("SELECT olt_id,pon_id,onu_id,rx_power,tx_power,olt_rx_power,"
                       "temperature,running_state FROM onus").fetchall():
        c.execute("INSERT INTO history(ts,olt_id,pon_id,onu_id,rx,tx,olt_rx,temp,state)"
                  " VALUES(?,?,?,?,?,?,?,?,?)",
                  (now, r["olt_id"], r["pon_id"], r["onu_id"], r["rx_power"],
                   r["tx_power"], r["olt_rx_power"], r["temperature"], r["running_state"]))
    for o in c.execute("SELECT * FROM olts").fetchall():
        up = down = 0.0
        try:
            for p in json.loads(o["rate_json"] or "[]"):
                pts = p if isinstance(p, list) else [p]
                for q in pts:
                    if q.get("Type") == "Up":
                        up = q.get("Speed") or 0
                    elif q.get("Type") == "Down":
                        down = q.get("Speed") or 0
        except (ValueError, TypeError, AttributeError):
            pass
        c.execute("INSERT INTO olt_history(ts,olt_id,cpu,ram,temp,up,down)"
                  " VALUES(?,?,?,?,?,?,?)",
                  (now, o["olt_id"], o["cpu"], o["ram"], o["temp"], up, down))
    cut = now - HISTORY_KEEP_DAYS * 86400
    c.execute("DELETE FROM history WHERE ts<?", (cut,))
    c.execute("DELETE FROM olt_history WHERE ts<?", (cut,))
    c.commit()
    c.close()


def save_autofind(olt_id, items):
    """Simpan daftar ONU belum terdaftar (onu_autofind_info)."""
    now = int(time.time())
    c = db()
    c.execute("DELETE FROM autofind WHERE olt_id=?", (olt_id,))
    for it in items:
        if not isinstance(it, dict):
            continue
        sn = (it.get("OnuSn") or it.get("SnNum") or it.get("SN")
              or it.get("SerialNumber") or it.get("PonSn") or "")
        pon = it.get("PonId") or it.get("PonName") or ""
        c.execute("INSERT INTO autofind(olt_id,sn,pon_id,json,seen_at) VALUES(?,?,?,?,?) "
                  "ON CONFLICT(olt_id,sn) DO UPDATE SET pon_id=excluded.pon_id,"
                  "json=excluded.json,seen_at=excluded.seen_at",
                  (olt_id, str(sn), str(pon), json.dumps(it), now))
    c.commit()
    c.close()


def save_olt(olt_id, model, sn=""):
    c = db()
    c.execute("INSERT INTO olts(olt_id,sn,model,last_seen) VALUES(?,?,?,?) "
              "ON CONFLICT(olt_id) DO UPDATE SET model=excluded.model, "
              "last_seen=excluded.last_seen", (olt_id, sn, model, int(time.time())))
    c.commit()
    c.close()


def save_onu_list(olt_id, items):
    now = int(time.time())
    c = db()
    for o in items:
        c.execute("""
        INSERT INTO onus(olt_id,pon_id,onu_id,onu_name,onu_desc,vendor,equip_id,
            pon_sn,sw_version,hw_version,running_state,config_state,
            last_down_cause,last_down_time,last_up_time,online_time,updated_at)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(olt_id,pon_id,onu_id) DO UPDATE SET
            onu_name=excluded.onu_name, onu_desc=excluded.onu_desc,
            vendor=excluded.vendor, equip_id=excluded.equip_id, pon_sn=excluded.pon_sn,
            sw_version=excluded.sw_version, hw_version=excluded.hw_version,
            running_state=excluded.running_state, config_state=excluded.config_state,
            last_down_cause=excluded.last_down_cause, last_down_time=excluded.last_down_time,
            last_up_time=excluded.last_up_time, online_time=excluded.online_time,
            updated_at=excluded.updated_at
        """, (olt_id, o.get("PonId"), o.get("OnuId"), o.get("OnuName"),
              o.get("OnuDesc"), o.get("OnuVendor"), o.get("EquipId"), o.get("PonSn"),
              o.get("SwVersion"), o.get("HwVersion"), o.get("RunningState"),
              o.get("ConfigState"), o.get("LastDownCause"), o.get("LastDownTime"),
              o.get("LastUpTime"), o.get("OnlineTime"), now))
    c.commit()
    c.close()


def save_optical(olt_id, items):
    """Simpan redaman per ONU (dicocokkan per PonId+OnuId)."""
    now = int(time.time())
    c = db()
    for o in items:
        c.execute("""UPDATE onus SET rx_power=?, tx_power=?, olt_rx_power=?,
                     distance=?, temperature=?, optical_at=?
                     WHERE olt_id=? AND pon_id=? AND onu_id=?""",
                  (o.get("RxPower"), o.get("TxPower"), o.get("OltRxPower"),
                   o.get("Range"), o.get("Temperature"), now,
                   olt_id, o.get("PonId"), o.get("OnuId")))
    c.commit()
    c.close()


def save_olt_info(olt_id, d):
    c = db()
    c.execute("""UPDATE olts SET model=?, sn=?, mac=?, firmware=?, hardware=?,
                 web_version=?, uptime=?, last_seen=? WHERE olt_id=?""",
              (d.get("Model"), d.get("SnNum"), d.get("InBandMac"), d.get("Firmware"),
               d.get("Hardware"), d.get("WebVersion"), d.get("Uptime"),
               int(time.time()), olt_id))
    c.commit()
    c.close()


def save_olt_health(olt_id, d):
    temp = d.get("Temp", {})
    temp = temp.get("Temperature") if isinstance(temp, dict) else temp
    c = db()
    c.execute("""UPDATE olts SET cpu=?, ram=?, temp=?, uptime=?, health_at=? WHERE olt_id=?""",
              (d.get("CpuUsage"), d.get("RamUsage"), temp, d.get("Uptime"),
               int(time.time()), olt_id))
    c.commit()
    c.close()


def save_pon_ports(olt_id, arr):
    c = db()
    c.execute("UPDATE olts SET pon_json=? WHERE olt_id=?",
              (json.dumps(arr), olt_id))
    c.commit()
    c.close()


def save_rate(olt_id, arr):
    c = db()
    c.execute("UPDATE olts SET rate_json=? WHERE olt_id=?",
              (json.dumps(arr), olt_id))
    c.commit()
    c.close()


def save_onu_detail(olt_id, d):
    c = db()
    c.execute("""INSERT INTO onu_detail(olt_id,pon_id,onu_id,json,updated_at)
                 VALUES(?,?,?,?,?)
                 ON CONFLICT(olt_id,pon_id,onu_id) DO UPDATE SET
                 json=excluded.json, updated_at=excluded.updated_at""",
              (olt_id, d.get("PonId"), d.get("OnuId"), json.dumps(d), int(time.time())))
    c.execute("""UPDATE onus SET rx_rate=?, tx_rate=?, running_time=? ,
                 temperature=COALESCE(?,temperature)
                 WHERE olt_id=? AND pon_id=? AND onu_id=?""",
              (d.get("RXRate"), d.get("TXRate"), d.get("RunningTime"),
               d.get("Temperature"), olt_id, d.get("PonId"), d.get("OnuId")))
    c.commit()
    c.close()


def save_alarms(olt_id, items):
    """Simpan alarm (dari poll sys_dev_alarm atau push notification/alarmList)."""
    c = db()
    kritis = []
    for a in items:
        name = a.get("Name") or a.get("alarmDescription") or ""
        lvl = a.get("Lever", a.get("alarmLevel"))
        t = a.get("Time", a.get("alarmTime"))
        dev = a.get("DevName") or (f"PON {a.get('ponId','')} ONU {a.get('onuId','')}" if a.get("onuId") else "")
        ip = a.get("DevIp") or a.get("sn") or ""
        sig = hashlib.sha1(f"{name}|{t}".encode()).hexdigest()[:16]
        cur = c.execute("""INSERT INTO alarms(olt_id,sig,name,level,time,dev_name,dev_ip)
                     VALUES(?,?,?,?,?,?,?) ON CONFLICT(olt_id,sig) DO NOTHING""",
                  (olt_id, sig, name.strip(), lvl, t, dev, ip))
        if cur.rowcount and (lvl or 0) >= 3:
            kritis.append(f"[{'Major' if lvl == 3 else 'Kritis'}] {name.strip()} - {dev or '-'}")
    c.commit()
    c.close()
    for teks in kritis:
        threading.Thread(target=tg_send, args=("CMS Lite ALARM\n" + teks,),
                         daemon=True).start()


def route_response(olt_id, payload_bytes):
    """Parse balasan httpProxy / notification dan simpan ke DB sesuai bentuknya."""
    try:
        obj = json.loads(payload_bytes)
    except ValueError:
        return
    # push notification/alarmList (OLT -> server, tanpa "data")
    if isinstance(obj, dict) and isinstance(obj.get("alarmList"), list):
        save_alarms(olt_id, obj["alarmList"])
        return
    data = obj.get("data", obj)
    # OLT-level: objek (bukan list)
    if isinstance(data, dict) and "list" not in data:
        if "AutofindInfo" in data:
            save_autofind(olt_id, data.get("AutofindInfo") or [])
        elif "CpuUsage" in data or "RamUsage" in data:
            save_olt_health(olt_id, data)
        elif "SysName" in data or "Firmware" in data:
            save_olt_info(olt_id, data)
        elif "RXRate" in data and "RunningTime" in data:
            save_onu_detail(olt_id, data)
        return
    # grafik rate: data berupa list of list ({EndTime,Type,Speed})
    if isinstance(data, list) and data and isinstance(data[0], list):
        save_rate(olt_id, data)
        return
    # list bisa di data.list (ONU/optical) atau data langsung (port PON)
    items = data.get("list") if isinstance(data, dict) else data
    if not isinstance(items, list) or not items:
        return
    sample = items[0]
    if not isinstance(sample, dict):
        return
    if any("utofind" in k for k in sample):
        save_autofind(olt_id, items)
    elif "Name" in sample and ("Lever" in sample or "DevName" in sample):
        save_alarms(olt_id, items)
    elif "Total" in sample and "Online" in sample and "PonId" in sample and "OnuId" not in sample:
        save_pon_ports(olt_id, items)
    elif "RxPower" in sample or "OltRxPower" in sample:
        save_optical(olt_id, items)
    elif "EquipId" in sample or "RunningState" in sample:
        save_onu_list(olt_id, items)


# ---------------------------------------------------------------- bind resp
def load_ca():
    try:
        with open("ca.crt", "r", encoding="utf-8") as f:
            return f.read().strip()
    except FileNotFoundError:
        log("server", "PERINGATAN: ca.crt tidak ada. Jalankan gen_certs.sh dulu.")
        return ""


CA_PEM = load_ca()


def build_bind_response(body):
    sn = "UNKNOWN"
    try:
        sn = json.loads(body).get("sn", "UNKNOWN")
    except Exception:  # noqa: BLE001
        pass
    dev_id = hashlib.sha1(("inet-" + sn).encode()).hexdigest()[:24]
    resp = {
        "code": 0, "msg": "",
        "data": {
            "mqtt": {"url": f"ssl://{HOST}", "port": MQTT_PORT,
                     "username": mqtt_user(), "password": mqtt_password(),
                     "clientId": "dev_" + dev_id, "caCert": CA_PEM},
            "deviceInfo": {"tenantId": "1", "sn": sn, "deviceId": dev_id},
        },
        "ext": None,
    }
    return json.dumps(resp).encode()


# ---------------------------------------------------------------- HTTP bind
async def handle_bind(first, reader, writer, peer):
    data = first
    while b"\r\n\r\n" not in data:
        chunk = await reader.read(4096)
        if not chunk:
            break
        data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    headers = {}
    for h in lines[1:]:
        if ":" in h:
            k, v = h.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    length = int(headers.get("content-length", "0") or 0)
    while len(body) < length:
        chunk = await reader.read(4096)
        if not chunk:
            break
        body += chunk
    parts = lines[0].split(" ")
    method = parts[0] if parts else "?"
    path = parts[1] if len(parts) > 1 else "/"
    log(peer, f"HTTP {method} {path}")
    if path.startswith("/v1/bind") and method == "POST":
        code = (urllib.parse.parse_qs(
            urllib.parse.urlparse(path).query).get("code") or [""])[0]
        want_code = bind_code_now()
        if want_code and code != want_code:
            log(peer, f"   -> bind DITOLAK (code {code!r} tidak cocok)")
            resp = b'{"code":1,"msg":"invalid code","data":null,"ext":null}'
        else:
            resp = build_bind_response(body)
            log(peer, "   -> BALAS bind (broker & CA milikmu)")
    else:
        resp = b'{"code":0,"msg":"","data":null,"ext":null}'
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                 + f"Content-Length: {len(resp)}\r\nConnection: close\r\n\r\n".encode() + resp)
    await writer.drain()


# ---------------------------------------------------------------- MQTT util
def read_varint(buf, pos):
    mult, val = 1, 0
    while True:
        b = buf[pos]
        pos += 1
        val += (b & 0x7F) * mult
        if not b & 0x80:
            return val, pos
        mult *= 128


def encode_varint(n):
    out = bytearray()
    while True:
        d = n % 128
        n //= 128
        if n:
            d |= 0x80
        out.append(d)
        if not n:
            break
    return bytes(out)


def read_str(buf, pos):
    n = int.from_bytes(buf[pos:pos + 2], "big")
    return buf[pos + 2:pos + 2 + n], pos + 2 + n


def encode_publish(topic, payload, level, qos=0, pid=None, correlation=None):
    tb = topic.encode()
    vh = len(tb).to_bytes(2, "big") + tb
    if qos:
        vh += pid.to_bytes(2, "big")
    if level == 5:
        props = b""
        if correlation:
            props += b"\x09" + len(correlation).to_bytes(2, "big") + correlation
        vh += encode_varint(len(props)) + props
    body = vh + payload
    return bytes([0x30 | (qos << 1)]) + encode_varint(len(body)) + body


async def read_packet(reader, first_byte=None):
    b0 = first_byte if first_byte is not None else (await reader.readexactly(1))[0]
    mult, length = 1, 0
    while True:
        b = (await reader.readexactly(1))[0]
        length += (b & 0x7F) * mult
        if not b & 0x80:
            break
        mult *= 128
    body = await reader.readexactly(length) if length else b""
    return b0, body


def http_proxy_payload(url, method="GET", body=None):
    msg = {"headers": {"content-type": "application/json"}, "method": method, "url": url}
    if body is not None:
        msg["body"] = body
    return json.dumps(msg).encode()


class Conn:
    def __init__(self, writer, peer):
        self.writer = writer
        self.peer = peer
        self.level = 4
        self.base = None
        self.olt_id = None
        self.model = None
        self.pid = 0

    def next_pid(self):
        self.pid = (self.pid % 65535) + 1
        return self.pid

    async def publish(self, subtopic, payload, correlation=None):
        pid = self.next_pid()
        self.writer.write(encode_publish(f"{self.base}/{subtopic}", payload,
                                         self.level, qos=1, pid=pid, correlation=correlation))
        await self.writer.drain()


async def ping_loop(conn):
    try:
        while True:
            await conn.publish("acknowledgement/ping",
                               json.dumps({"code": 0, "msg": "", "timestamp": int(time.time())}).encode())
            await asyncio.sleep(PING_INTERVAL)
    except (ConnectionError, asyncio.CancelledError):
        pass


async def enable_reporting(conn):
    await asyncio.sleep(2)
    try:
        await conn.publish("request/httpProxy",
                           http_proxy_payload("/cgi-bin/h.cgi?module=olt_performance_history_set",
                                              "POST", PERF_SET_BODY),
                           correlation=f"inet{int(time.time())}".encode())
        log(conn.peer, "-> nyalakan laporan performa")
    except (ConnectionError, asyncio.CancelledError):
        pass


async def poll_loop(conn):
    await asyncio.sleep(4)
    try:
        while True:
            for method, url, body in POLL_REQUESTS:
                await conn.publish("request/httpProxy",
                                   http_proxy_payload(url, method, body),
                                   correlation=f"poll{int(time.time()*1000)}".encode())
                log(conn.peer, f"-> tarik {url}")
                await asyncio.sleep(1)
            try:
                sample_history()
            except Exception:  # noqa: BLE001
                pass
            await asyncio.sleep(POLL_INTERVAL)
    except (ConnectionError, asyncio.CancelledError):
        pass


async def handle_mqtt(reader, writer, peer):
    conn = Conn(writer, peer)
    b0 = None
    tasks = []
    try:
        while True:
            b0, body = await read_packet(reader, b0)
            ptype = b0 >> 4
            if ptype == 1:  # CONNECT
                proto, p = read_str(body, 0)
                conn.level = body[p]
                flags = body[p + 1]
                p += 4
                if conn.level == 5:
                    plen, p = read_varint(body, p)
                    p += plen
                client_id, p = read_str(body, p)
                log(peer, f"MQTT CONNECT v{conn.level} client={client_id.decode(errors='replace')}")
                writer.write(b"\x20\x03\x00\x00\x00" if conn.level == 5 else b"\x20\x02\x00\x00")
            elif ptype == 3:  # PUBLISH (DATA dari OLT)
                qos = (b0 >> 1) & 3
                topic, p = read_str(body, 0)
                if qos:
                    pidb = body[p:p + 2]
                    p += 2
                if conn.level == 5:
                    plen, pp = read_varint(body, p)
                    p = pp + plen
                payload = body[p:]
                tstr = topic.decode(errors="replace")
                sub = tstr.split("/", 5)[-1] if "/" in tstr else tstr
                log(peer, f"<= DATA {sub} ({len(payload)} bytes)")
                if conn.olt_id:
                    route_response(conn.olt_id, payload)
                if qos == 1:
                    writer.write(b"\x40\x02" + pidb)
                elif qos == 2:
                    writer.write(b"\x50\x02" + pidb)
            elif ptype == 4:  # PUBACK (abaikan)
                pass
            elif ptype == 6:
                writer.write(b"\x70\x02" + body[:2])
            elif ptype == 8:  # SUBSCRIBE
                pid = body[:2]
                p = 2
                if conn.level == 5:
                    plen, p = read_varint(body, p)
                    p += plen
                topics = []
                while p < len(body):
                    t, p = read_str(body, p)
                    p += 1
                    topics.append(t.decode(errors="replace"))
                log(peer, "MQTT SUBSCRIBE " + topics[0] if topics else "MQTT SUBSCRIBE")
                payload = pid + (b"\x00" if conn.level == 5 else b"") + bytes(len(topics))
                writer.write(bytes([0x90, len(payload)]) + payload)
                if conn.base is None:
                    for t in topics:
                        for marker in ("/request/", "/acknowledgement/"):
                            if marker in t:
                                conn.base = t.split(marker)[0]
                                break
                        if conn.base:
                            break
                if conn.base and not tasks:
                    seg = conn.base.split("/")
                    conn.model = seg[2] if len(seg) > 2 else "OLT"
                    conn.olt_id = seg[-1]
                    save_olt(conn.olt_id, conn.model)
                    ACTIVE_CONNS[conn.olt_id] = conn
                    log(peer, f"OLT terhubung: model={conn.model} id={conn.olt_id}")
                    tasks.append(asyncio.create_task(ping_loop(conn)))
                    tasks.append(asyncio.create_task(enable_reporting(conn)))
                    tasks.append(asyncio.create_task(poll_loop(conn)))
            elif ptype == 12:
                writer.write(b"\xd0\x00")
            elif ptype == 14:
                log(peer, "MQTT DISCONNECT")
                return
            await writer.drain()
            b0 = None
    finally:
        for t in tasks:
            t.cancel()
        if conn.olt_id and ACTIVE_CONNS.get(conn.olt_id) is conn:
            del ACTIVE_CONNS[conn.olt_id]


async def reboot_onu(olt_id, pon_id, onu_id):
    """Kirim perintah reboot ke OLT lewat httpProxy. Return (ok, pesan)."""
    conn = ACTIVE_CONNS.get(olt_id)
    if conn is None:
        return False, "OLT tidak terhubung"
    payload = http_proxy_payload("/cgi-bin/h.cgi?module=" + REBOOT_MODULE, "POST",
                                 {"PonId": pon_id, "OnuId": int(onu_id)})
    await conn.publish("request/httpProxy", payload,
                       correlation=f"reboot{int(time.time()*1000)}".encode())
    log(conn.peer, f"-> REBOOT ONU pon={pon_id} onu={onu_id}")
    return True, "Perintah reboot terkirim"


async def set_desc(olt_id, pon_id, onu_id, desc):
    """Ubah deskripsi/nama ONU lewat httpProxy (onu_desc_set)."""
    conn = ACTIVE_CONNS.get(olt_id)
    if conn is None:
        return False, "OLT tidak terhubung"
    body = {"PonId": pon_id, "OnuId": int(onu_id), "OnuDesc": desc}
    await conn.publish("request/httpProxy",
                       http_proxy_payload("/cgi-bin/h.cgi?module=onu_desc_set", "POST", body),
                       correlation=f"desc{int(time.time()*1000)}".encode())
    # perbarui lokal langsung (poll berikutnya akan konfirmasi dari OLT)
    c = db()
    c.execute("UPDATE onus SET onu_desc=? WHERE olt_id=? AND pon_id=? AND onu_id=?",
              (desc, olt_id, pon_id, int(onu_id)))
    c.commit()
    c.close()
    log(conn.peer, f"-> SET DESC pon={pon_id} onu={onu_id} = {desc!r}")
    return True, "Deskripsi dikirim ke OLT"


async def reboot_olt(olt_id):
    """Reboot seluruh OLT lewat httpProxy (sys_reboot_system)."""
    conn = ACTIVE_CONNS.get(olt_id)
    if conn is None:
        return False, "OLT tidak terhubung"
    await conn.publish("request/httpProxy",
                       http_proxy_payload("/cgi-bin/h.cgi?module=sys_reboot_system", "POST", {}),
                       correlation=f"oltrb{int(time.time()*1000)}".encode())
    log(conn.peer, "-> REBOOT OLT " + str(olt_id))
    return True, "Perintah reboot OLT terkirim"


async def request_detail(olt_id, pon_id, onu_id):
    """Minta detail satu ONU (onu_info_detail) ke OLT; hasil masuk tabel onu_detail."""
    conn = ACTIVE_CONNS.get(olt_id)
    if conn is None:
        return False, "OLT tidak terhubung"
    url = f"/cgi-bin/h.cgi?module=onu_info_detail&OnuId={int(onu_id)}&PonId={pon_id}"
    await conn.publish("request/httpProxy", http_proxy_payload(url, "GET"),
                       correlation=f"detail{int(time.time()*1000)}".encode())
    return True, "diminta"


async def onu_action(olt_id, pon_id, onu_id, module, label):
    """Aksi generik pola {PonId, OnuId}: deactive / delete / re_register."""
    conn = ACTIVE_CONNS.get(olt_id)
    if conn is None:
        return False, "OLT tidak terhubung"
    body = {"PonId": pon_id, "OnuId": int(onu_id)}
    await conn.publish("request/httpProxy",
                       http_proxy_payload(f"/cgi-bin/h.cgi?module={module}", "POST", body),
                       correlation=f"act{int(time.time()*1000)}".encode())
    log(conn.peer, f"-> {label} pon={pon_id} onu={onu_id} ({module})")
    return True, f"Perintah {label} terkirim ke OLT"


async def autofind_confirm(olt_id, pon_id, sn):
    """Daftarkan ONU dari autofind (onu_autofind_confirm); pola body BELUM terverifikasi."""
    conn = ACTIVE_CONNS.get(olt_id)
    if conn is None:
        return False, "OLT tidak terhubung"
    body = {"PonId": pon_id, "OnuSn": sn}
    await conn.publish("request/httpProxy",
                       http_proxy_payload("/cgi-bin/h.cgi?module=onu_autofind_confirm",
                                          "POST", body),
                       correlation=f"afc{int(time.time()*1000)}".encode())
    log(conn.peer, f"-> AUTOFIND CONFIRM pon={pon_id} sn={sn}")
    return True, "Perintah daftar terkirim (pola body belum terverifikasi)"


# ---------------------------------------------------------------- Panel web
# Sesi login (cookie) menggantikan Basic Auth.
SESSIONS = {}
SESSION_TTL = 7 * 24 * 3600


def get_setting(key, default=""):
    try:
        c = db()
        c.execute("CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT)")
        r = c.execute("SELECT v FROM settings WHERE k=?", (key,)).fetchone()
        c.close()
        return r["v"] if r else default
    except Exception:  # noqa: BLE001
        return default


def set_setting(key, value):
    c = db()
    c.execute("CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT)")
    c.execute("INSERT INTO settings(k,v) VALUES(?,?) "
              "ON CONFLICT(k) DO UPDATE SET v=excluded.v", (key, value))
    c.commit()
    c.close()


def dash_password():
    return get_setting("dash_pass", DASH_PASS)


def bind_code_now():
    return get_setting("bind_code", BIND_CODE)


def mqtt_password():
    return get_setting("mqtt_pass", MQTT_PASS)


def mqtt_user():
    return get_setting("mqtt_user", MQTT_USER)


def setup_done():
    return get_setting("setup_done") == "1"


def tg_config():
    return (get_setting("tg_token", TG_BOT_TOKEN), get_setting("tg_chat", TG_CHAT_ID))


def parse_cookies(headers):
    out = {}
    for part in headers.get("cookie", "").split(";"):
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def session_ok(headers):
    tok = parse_cookies(headers).get("cmslite", "")
    exp = SESSIONS.get(tok)
    if exp and exp > time.time():
        return True
    if exp:
        SESSIONS.pop(tok, None)
    return False


DASH_HTML = """<!DOCTYPE html>
<html lang="id"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>CMS Lite - INET WIFI</title>
<style>
:root{--bg:#0d1117;--card:#161b22;--line:#30363d;--txt:#e6edf3;--mut:#8b949e;--on:#3fb950;--off:#f85149;--warn:#d29922;--acc:#58a6ff}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--txt);font:13px/1.45 -apple-system,'Segoe UI',Roboto,Arial,sans-serif}
a{color:var(--acc);text-decoration:none}
header{display:flex;align-items:center;gap:10px;padding:8px 14px;background:var(--card);border-bottom:1px solid var(--line);position:sticky;top:0;z-index:5}
header h1{font-size:15px;margin:0;font-weight:600}
header .sp{flex:1}
.hbtn{background:none;border:1px solid var(--line);color:var(--txt);border-radius:6px;padding:4px 10px;cursor:pointer;font-size:12px}
.hbtn:hover{border-color:var(--acc);color:var(--acc)}
.wrap{max-width:1240px;margin:0 auto;padding:14px}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:12px}
.ocard{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:12px 14px;cursor:pointer}
.ocard:hover{border-color:var(--acc)}
.ocard h3{margin:0 0 2px;font-size:14px;display:flex;gap:8px;align-items:center}
.ocard .sn{color:var(--mut);font-size:12px;font-weight:400}
.ocard .g{display:grid;grid-template-columns:1fr 1fr;gap:3px 12px;font-size:12px;margin-top:8px}
.ocard .k{color:var(--mut)}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:5px;vertical-align:1px}
.pill{display:inline-block;border:1px solid var(--line);border-radius:20px;padding:1px 9px;font-size:12px;margin-right:6px}
.pill.on{color:var(--on);border-color:var(--on)}
.pill.off{color:var(--off);border-color:var(--off)}
table{width:100%;border-collapse:collapse;font-size:12.5px}
th,td{padding:5px 7px;border-bottom:1px solid var(--line);text-align:left;white-space:nowrap}
th{color:var(--mut);font-weight:600;font-size:11.5px;text-transform:uppercase;letter-spacing:.03em}
tbody tr:hover{background:rgba(88,166,255,.05)}
.btn{background:none;border:1px solid var(--line);color:var(--txt);border-radius:6px;padding:2px 8px;cursor:pointer;font-size:12px}
.btn:hover{border-color:var(--acc);color:var(--acc)}
.btn.rb:hover{border-color:var(--off);color:var(--off)}
.mut{color:var(--mut)}
.rxgood{color:var(--on);font-weight:600}
.rxwarn{color:var(--warn);font-weight:600}
.rxbad{color:var(--off);font-weight:600}
.edesc{cursor:pointer}.pen{opacity:0;color:var(--mut);font-size:11px}.edesc:hover .pen{opacity:1}
input,select{background:var(--bg);border:1px solid var(--line);color:var(--txt);border-radius:6px;padding:5px 8px;font-size:13px}
.sec{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:12px 14px;margin-bottom:14px}
.sec h2{font-size:13.5px;margin:0 0 10px}
.sec h2 .pill{float:right}
.chart{width:100%;height:150px;background:var(--bg);border:1px solid var(--line);border-radius:6px}
.modal{position:fixed;inset:0;background:rgba(0,0,0,.65);display:none;align-items:center;justify-content:center;padding:16px;z-index:9}
.modal.open{display:flex}
.modal .box{background:var(--card);border:1px solid var(--line);border-radius:10px;max-width:580px;width:100%;max-height:85vh;overflow:auto;padding:16px}
.modal pre{white-space:pre-wrap;word-break:break-word;font-size:12px;color:var(--mut)}
.kv{display:grid;grid-template-columns:170px 1fr;gap:6px 12px;font-size:13px;align-items:center}
.kv .k{color:var(--mut)}
code{background:var(--bg);border:1px solid var(--line);border-radius:6px;padding:5px 8px;font-size:12.5px;word-break:break-all;display:inline-block}
.form label{display:block;color:var(--mut);font-size:12px;margin:10px 0 4px}
.form input{width:100%;max-width:420px}
.note{color:var(--mut);font-size:12px;margin-top:6px}
.back{font-size:13px;margin-bottom:10px;display:inline-block}
.sumline{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:12px}
.meter{height:6px;background:var(--bg);border-radius:4px;overflow:hidden;margin-top:2px}
.meter>i{display:block;height:100%;background:var(--on)}
@media(max-width:640px){.kv{grid-template-columns:120px 1fr}th,td{padding:4px 5px}}
</style></head><body>
<header>
  <h1>CMS Lite — INET WIFI</h1>
  <span class="sp"></span>
  <span class="mut" id="upd"></span>
  <button class="hbtn" onclick="location.hash='#/settings'">Pengaturan</button>
  <button class="hbtn" onclick="location.href='/logout'">Keluar</button>
</header>
<div class="wrap">
  <section id="view-home"></section>
  <section id="view-olt" hidden></section>
  <section id="view-settings" hidden></section>
</div>
<div class="modal" id="modal" onclick="if(event.target===this)this.classList.remove('open')">
  <div class="box"><h3 id="mtitle" style="margin-top:0">Detail ONU</h3><div id="mbody"></div></div>
</div>
<script>
let all=[], olts=[], alarms=[], autofind=[], settings=null;
const DC={0:'-',1:'LOS (sinyal hilang)',2:'Dying Gasp (mati listrik)',3:'LOFi',4:'Nonaktif'};
const LV={1:['Info','#8b949e'],2:['Minor','#d29922'],3:['Major','#f0883e'],4:['Kritis','#f85149']};
function fmt(ts){if(!ts)return '-';return new Date(ts*1000).toLocaleString('id-ID')}
function dur(ms){if(ms==null)return '-';let s=Math.floor(ms/1000),d=Math.floor(s/86400);s%=86400;let h=Math.floor(s/3600);s%=3600;let m=Math.floor(s/60);return (d?d+'h ':'')+h+'j '+m+'m'}
function rxcls(v){if(v==null)return 'mut';return v<-28?'rxbad':(v<=-24?'rxwarn':'rxgood')}
function esc(t){return String(t==null?'':t).replace(/&/g,'&amp;').replace(/</g,'&lt;')}
function spark(series){
  const up=series.filter(s=>s.Type=='Up').slice(-24), dn=series.filter(s=>s.Type=='Down').slice(-24);
  if(Math.max(up.length,dn.length)<2)return '<div class=mut style="font-size:12px">Belum ada data rate</div>';
  const max=Math.max(1,...up.map(s=>s.Speed),...dn.map(s=>s.Speed));
  const W=260,H=44;
  const pts=a=>a.map((s,i)=>`${(i/(a.length-1)*W).toFixed(1)},${(H-s.Speed/max*(H-4)-2).toFixed(1)}`).join(' ');
  const lastU=up.length?up[up.length-1].Speed:0, lastD=dn.length?dn[dn.length-1].Speed:0;
  return `<svg viewBox="0 0 ${W} ${H}" width="100%" height="${H}" preserveAspectRatio="none"><polyline fill="none" stroke="#58a6ff" stroke-width="1.5" points="${pts(dn)}"/><polyline fill="none" stroke="#3fb950" stroke-width="1.5" points="${pts(up)}"/></svg><div class=mut style="font-size:11px">Down <b style="color:#58a6ff">${lastD} Mbps</b> &nbsp; Up <b style="color:#3fb950">${lastU} Mbps</b> &nbsp; (maks ${max.toFixed(0)})</div>`;
}
async function jget(u){for(let i=0;i<3;i++){try{const r=await fetch(u);if(r.status==401){location.href='/login';return null;}if(r.ok)return await r.json();}catch(e){}await new Promise(r=>setTimeout(r,600));}return null;}
async function jpost(u,body){const r=await fetch(u,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)});if(r.status==401){location.href='/login';throw new Error('sesi habis');}return r.json();}
function curOltId(){return location.hash.indexOf('#/olt/')===0?location.hash.slice(6):null;}
function route(){
  const h=location.hash||'#/';
  document.getElementById('view-home').hidden = !(h=='#/'||h=='');
  document.getElementById('view-olt').hidden = !curOltId();
  document.getElementById('view-settings').hidden = h!='#/settings';
  if(h=='#/settings')loadSettings();
  render();
}
function oltById(id){return olts.find(o=>o.olt_id==id);}
function render(){
  const id=curOltId();
  if(location.hash=='#/settings')return;
  if(id){renderOlt(id);}else{renderHome();}
}
function renderHome(){
  const el=document.getElementById('view-home');
  if(!olts.length){el.innerHTML='<div class="sec">Belum ada OLT terhubung. Tempel URL bind dari menu Pengaturan ke OLT (Maintenance &gt; Access Manager &gt; CMS), lalu tunggu 1-2 menit.</div>';return;}
  el.innerHTML='<div class="cards">'+olts.map(o=>{
    const pon=o.pon||[]; let tot=0,on=0; pon.forEach(p=>{tot+=p.Total||0;on+=p.Online||0});
    const alive=o.last_seen && (Date.now()/1000-o.last_seen)<180;
    return `<div class="ocard" onclick="location.hash='#/olt/${o.olt_id}'">
      <h3><span class="dot" style="background:${alive?'var(--on)':'var(--off)'}"></span>${esc(o.model||'OLT')} <span class="sn">${esc(o.sn||'')}</span></h3>
      <div class=mut style="font-size:12px">${alive?'Terhubung':'Tidak terhubung'} &middot; uptime ${dur((o.uptime||0))} &middot; ONU online <b style="color:var(--on)">${on}/${tot}</b></div>
      <div style="margin-top:8px">${spark(o.rate||[])}</div>
      <div class="g">
        <span class=k>CPU</span><span>${o.cpu!=null?o.cpu+' %':'-'}</span>
        <span class=k>RAM</span><span>${o.ram!=null?o.ram+' %':'-'}</span>
        <span class=k>Suhu</span><span>${o.temp!=null?o.temp+' &deg;C':'-'}</span>
        <span class=k>Firmware</span><span>${esc(o.firmware||'-')}</span>
      </div></div>`;}).join('')+'</div>';
}
function renderOlt(id){
  const o=oltById(id); const el=document.getElementById('view-olt');
  if(!o){el.innerHTML='<a class="back" href="#/">&larr; Semua OLT</a><div class="sec">OLT tidak ditemukan.</div>';return;}
  const rows=all.filter(x=>x.olt_id==id);
  const on=rows.filter(x=>x.running_state==1).length;
  const alm=alarms.filter(a=>a.olt_id==id);
  const af=autofind.filter(a=>a.olt_id==id);
  el.innerHTML=`
  <a class="back" href="#/">&larr; Semua OLT</a>
  <div class="sec"><h2 style="display:flex;align-items:center;gap:8px">${esc(o.model||'OLT')} <span class="mut" style="font-weight:400">${esc(o.sn||'')}</span><span style="flex:1"></span><button class="btn rb" onclick="rbOlt('${o.olt_id}','${esc(o.model||'OLT')}')">Reboot OLT</button></h2>
    <div class="kv">
      <span class=k>Status</span><span>${o.last_seen&&(Date.now()/1000-o.last_seen)<180?'<span style="color:var(--on)">Terhubung</span>':'<span style="color:var(--off)">Tidak terhubung</span>'} &middot; terakhir terlihat ${o.last_seen?fmt(o.last_seen):'-'}</span>
      <span class=k>ONU</span><span><span class="pill">Total <b>${rows.length}</b></span><span class="pill on">Online <b>${on}</b></span><span class="pill off">Offline <b>${rows.length-on}</b></span></span>
      <span class=k>CPU / RAM / Suhu</span><span>${o.cpu!=null?o.cpu+' %':'-'} / ${o.ram!=null?o.ram+' %':'-'} / ${o.temp!=null?o.temp+' &deg;C':'-'}</span>
      <span class=k>Uptime</span><span>${dur(o.uptime||0)}</span>
      <span class=k>Firmware / HW</span><span>${esc(o.firmware||'-')} / ${esc(o.hardware||'-')}</span>
      <span class=k>MAC</span><span>${esc(o.mac||'-')}</span>
      <span class=k>Trafik PON</span><span>${spark(o.rate||[])}</span>
    </div></div>
  <div class="sec"><h2>Daftar ONU</h2>
    <input id="q" placeholder="Cari nama / SN / vendor..." style="width:100%;margin-bottom:10px" oninput="renderOnuRows('${id}')">
    <div style="overflow:auto"><table><thead><tr><th>PON</th><th>ONU</th><th>Nama</th><th>Deskripsi</th><th>Vendor</th><th>SN</th><th>Status</th><th>Rx (dBm)</th><th>Tx (dBm)</th><th>OLT Rx (dBm)</th><th>Jarak</th><th>Terakhir naik</th><th>Terakhir down</th><th>Aksi</th></tr></thead><tbody id="tb"></tbody></table></div></div>
  <div class="sec"><h2>Alarm <span class="pill off">${alm.length}</span></h2>
    <div style="display:flex;gap:8px;margin-bottom:8px">
      <select id="almlevel" onchange="renderAlarmRows('${id}')"><option value="">Semua level</option><option value="4">Kritis</option><option value="3">Major</option><option value="2">Minor</option><option value="1">Info</option></select>
      <select id="almhours" onchange="renderAlarmRows('${id}')"><option value="">Semua waktu</option><option value="24">24 jam terakhir</option><option value="168">7 hari terakhir</option></select>
    </div>
    <div style="overflow:auto;max-height:340px"><table><thead><tr><th>Waktu</th><th>Level</th><th>Perangkat</th><th>Keterangan</th></tr></thead><tbody id="almtb"></tbody></table></div></div>
  <div class="sec"><h2>Histori / Grafik Tren</h2>
    <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:8px">
      <select id="hst_onu">${rows.map(x=>`<option value="${x.pon_id}|${x.onu_id}">${x.pon_id}:${x.onu_id} ${esc(x.onu_desc||x.onu_name||x.pon_sn||'')}</option>`).join('')}</select>
      <select id="hst_hours"><option value="6">6 jam</option><option value="24" selected>24 jam</option><option value="168">7 hari</option></select>
      <button class="btn" onclick="loadHist('${id}')">Tampilkan</button>
    </div>
    <div class=mut style="font-size:12px">Rx (biru) &amp; Tx (hijau) ONU terpilih, dBm</div>
    <canvas id="hst_onu_cv" class="chart"></canvas>
    <div class=mut style="font-size:12px;margin-top:10px">Trafik OLT - Down (biru) &amp; Up (hijau), Mbps</div>
    <canvas id="hst_olt_cv" class="chart"></canvas></div>
  <div class="sec"><h2>ONU belum terdaftar (Autofind) <span class="pill off">${af.length}</span></h2>
    <div style="overflow:auto"><table><thead><tr><th>SN</th><th>PON</th><th>Detail</th><th>Aksi</th></tr></thead><tbody>
    ${af.map(a=>{let extra='';try{const j=JSON.parse(a.json);extra=Object.entries(j).slice(0,4).map(([k,v])=>k+'='+v).join(' - ')}catch(e){}
      return `<tr><td>${esc(a.sn)}</td><td>${esc(a.pon_id)}</td><td class=mut style="font-size:12px">${esc(extra)}</td><td><button class="btn" onclick="afConfirm('${a.olt_id}','${a.pon_id}','${a.sn}')">Daftarkan</button></td></tr>`;}).join('')||'<tr><td colspan=4 class=mut>Tidak ada ONU menunggu pendaftaran</td></tr>'}
    </tbody></table></div></div>`;
  renderOnuRows(id); renderAlarmRows(id);
}
function renderOnuRows(id){
  const tb=document.getElementById('tb'); if(!tb)return;
  const q=(document.getElementById('q').value||'').toLowerCase();
  const rows=all.filter(o=>o.olt_id==id&&(!q||[o.onu_name,o.onu_desc,o.pon_sn,o.vendor,o.pon_id].join(' ').toLowerCase().includes(q)));
  tb.innerHTML=rows.map(o=>{
    const up=o.running_state==1;
    return `<tr>
      <td>${esc(o.pon_id)}</td><td>${o.onu_id}</td>
      <td>${esc(o.onu_name||'-')}</td>
      <td class="edesc" title="Klik untuk ubah" onclick="editDesc('${o.olt_id}','${o.pon_id}',${o.onu_id},'${esc(o.onu_desc||'')}')">${esc(o.onu_desc)||'<span class=mut>+ nama</span>'} <span class="pen">&#9998;</span></td>
      <td>${esc(o.vendor||'-')}</td>
      <td class=mut>${esc(o.pon_sn||'-')}</td>
      <td><span class="dot" style="background:${up?'var(--on)':'var(--off)'}"></span>${up?'Online':'Offline'}</td>
      <td class="${rxcls(o.rx_power)}">${o.rx_power!=null?o.rx_power:'<span class=mut>-</span>'}</td>
      <td>${o.tx_power!=null?o.tx_power:'<span class=mut>-</span>'}</td>
      <td class="${rxcls(o.olt_rx_power)}">${o.olt_rx_power!=null?o.olt_rx_power:'<span class=mut>-</span>'}</td>
      <td class=mut>${o.distance!=null?o.distance+' m':'-'}</td>
      <td class=mut>${fmt(o.last_up_time)}</td>
      <td class=mut>${up?'-':(DC[o.last_down_cause]||('kode '+o.last_down_cause))+'<br>'+fmt(o.last_down_time)}</td>
      <td style="white-space:nowrap">
        <button class="btn" onclick="detail('${o.olt_id}','${o.pon_id}',${o.onu_id})">Detail</button>
        <button class="btn rb" onclick="rb('${o.olt_id}','${o.pon_id}',${o.onu_id},'${esc(o.onu_desc||o.onu_name||'')}')">Reboot</button>
        <button class="btn rb" onclick="act('${o.olt_id}','${o.pon_id}',${o.onu_id},'deactive','Nonaktifkan')">Nonaktif</button>
        <button class="btn rb" onclick="act('${o.olt_id}','${o.pon_id}',${o.onu_id},'delete','Hapus')">Hapus</button>
      </td></tr>`;}).join('')||'<tr><td colspan=14 class=mut>Tidak ada data ONU</td></tr>';
}
function renderAlarmRows(id){
  const tb=document.getElementById('almtb'); if(!tb)return;
  const lv=document.getElementById('almlevel').value, hh=document.getElementById('almhours').value;
  const since=hh?(Date.now()/1000-hh*3600):0;
  const list=alarms.filter(a=>a.olt_id==id&&(!lv||a.level==lv)&&(!since||(a.time||0)>=since));
  tb.innerHTML=list.slice(0,300).map(a=>{
    const l=LV[a.level]||['-','#8b949e'];
    return `<tr><td class=mut style="white-space:nowrap">${fmt(a.time)}</td><td><span style="color:${l[1]}">&#9679;</span> ${l[0]}</td><td class=mut>${esc(a.dev_name||'-')}</td><td style="white-space:normal">${esc(a.name||'-')}</td></tr>`;}).join('')
    ||'<tr><td colspan=4 class=mut>Belum ada alarm</td></tr>';
}
async function editDesc(olt,pon,onu,cur){
  const v=prompt('Deskripsi/nama ONU '+pon+':'+onu,cur); if(v==null||v==cur)return;
  try{const j=await jpost('/api/desc',{olt_id:olt,pon_id:pon,onu_id:onu,desc:v}); if(!j.ok)alert(j.message||'Gagal'); load();}catch(e){alert('Gagal: '+e)}
}
async function rbOlt(olt,model){
  if(!confirm('REBOOT OLT '+model+' ? SEMUA pelanggan di OLT ini akan putus beberapa menit.'))return;
  if(!confirm('Yakin? Konfirmasi sekali lagi untuk reboot OLT '+model+'.'))return;
  try{const j=await jpost('/api/reboot_olt',{olt_id:olt}); alert(j.message||'OK');}catch(e){alert('Gagal: '+e)}
}
async function rb(olt,pon,onu,name){
  if(!confirm('Reboot ONU '+pon+':'+onu+(name?(' ('+name+')'):'')+' ? Koneksi pelanggan putus sekitar 1 menit.'))return;
  try{const j=await jpost('/api/reboot',{olt_id:olt,pon_id:pon,onu_id:onu}); alert(j.message||'OK');}catch(e){alert('Gagal: '+e)}
}
async function act(olt,pon,onu,kind,label){
  if(!confirm(label+' ONU '+pon+':'+onu+' ?'))return;
  if(kind=='delete'&&!confirm('Yakin HAPUS? ONU harus didaftarkan ulang agar online lagi.'))return;
  try{const j=await jpost('/api/'+kind,{olt_id:olt,pon_id:pon,onu_id:onu}); alert(j.message||'OK'); load();}catch(e){alert('Gagal: '+e)}
}
async function afConfirm(olt,pon,sn){
  if(!confirm('Daftarkan ONU SN '+sn+' di '+pon+' ? Catatan: pola perintah ini belum terverifikasi, pantau hasilnya di daftar ONU.'))return;
  try{const j=await jpost('/api/autofind_confirm',{olt_id:olt,pon_id:pon,sn:sn}); alert(j.message||'OK');}catch(e){alert('Gagal: '+e)}
}
function fresh(d){return d&&d.OnuId!=null}
async function detail(olt,pon,onu){
  const m=document.getElementById('modal'); const b=document.getElementById('mbody');
  document.getElementById('mtitle').textContent='Detail ONU '+pon+':'+onu;
  b.innerHTML='<div class=mut>Meminta data ke OLT...</div>'; m.classList.add('open');
  try{await jpost('/api/detail',{olt_id:olt,pon_id:pon,onu_id:onu});}catch(e){}
  let d=null;
  for(let i=0;i<6&&!fresh(d);i++){await new Promise(r=>setTimeout(r,800));
    try{d=await jget('/api/detail?olt='+olt+'&pon='+encodeURIComponent(pon)+'&onu='+onu);}catch(e){}}
  if(!d){b.innerHTML='<div class=mut>Belum ada balasan dari OLT.</div>';return;}
  const lo=all.find(o=>o.olt_id==olt&&o.pon_id==pon&&o.onu_id==onu);
  const orx=d.OltRxPower!=null?d.OltRxPower:(lo&&lo.olt_rx_power!=null?lo.olt_rx_power:null);
  const rows=[
    ['Status',d.RunningState==1?'Online':'Offline'],['Tipe',d.OnuType],['Vendor',d.VendorId],
    ['Model',d.EquipId],['SN',d.PonSn],['Lama online',dur((d.RunningTime||0)*1000)],
    ['Download',d.RXRate+' Kbps'],['Upload',d.TXRate+' Kbps'],
    ['Rx',d.RxPower+' dBm'],['Tx',d.TxPower+' dBm'],['Rx OLT',orx!=null?orx+' dBm':null],
    ['Bias',d.BiasCurrent+' mA'],['Suhu',d.Temperature+' C'],['Voltase',d.Voltage+' V'],['Jarak',d.Range+' m'],
    ['Penyebab down',DC[d.LastDownCause]||('kode '+d.LastDownCause)],
    ['SW / HW',(d.SwVersion||'-')+' / '+(d.HwVersion||'-')],
    ['Port','Eth '+(d.EthNum||0)+' - VoIP '+(d.PotsNum||0)+' - CATV '+(d.CatvNum||0)+' - WiFi '+(d.Wifi||0)],
    ['Profil',[d.LineProfileName,d.SrvProfileName,d.TR069ProfileName].filter(Boolean).join(' / ')||'-']];
  let html='<div class="kv">'+rows.map(r=>`<span class=k>${r[0]}</span><span>${r[1]!=null?esc(r[1]):'-'}</span>`).join('')+'</div>';
  const hosts=(d.IPHost||[]), wans=(d.WanConfig||[]);
  if(hosts.length){
    html+='<h3 style="margin:14px 0 6px;font-size:13px">IP Host</h3><table><thead><tr><th>IP</th><th>MAC</th><th>VLAN</th><th>Gateway</th></tr></thead><tbody>'+
      hosts.map(h=>`<tr><td>${esc(h.IpAddr||'-')}</td><td class=mut>${esc(h.Mac||'-')}</td><td>${h.VlanId!=null?h.VlanId:'-'}</td><td class=mut>${esc(h.Gateway||'-')}</td></tr>`).join('')+'</tbody></table>';
  }
  if(wans.length){
    html+='<h3 style="margin:14px 0 6px;font-size:13px">WAN Service</h3><table><thead><tr><th>IP</th><th>MAC</th><th>VLAN</th><th>Mode</th></tr></thead><tbody>'+
      wans.map(w=>`<tr><td>${esc(w.IpAddr||w.Ip||'-')}</td><td class=mut>${esc(w.Mac||'-')}</td><td>${w.VlanId!=null?w.VlanId:(w.Vlan!=null?w.Vlan:'-')}</td><td class=mut>${esc(w.Mode!=null?w.Mode:(w.ServiceType||'-'))}</td></tr>`).join('')+'</tbody></table>';
  }
  if(!hosts.length&&!wans.length)html+='<div class=mut style="margin-top:10px;font-size:12px">Belum ada IP Host / WAN terdeteksi.</div>';
  b.innerHTML=html;
}
function drawChart(cv,series){
  const ctx=cv.getContext('2d'); const W=cv.width=Math.max(300,cv.clientWidth*2), H=cv.height=300;
  ctx.clearRect(0,0,W,H);
  const pts=series.flatMap(s=>s.data).filter(p=>p[1]!=null);
  if(!pts.length){ctx.fillStyle='#8b949e';ctx.font='22px sans-serif';ctx.fillText('Belum ada data histori',16,36);return;}
  let mn=Math.min(...pts.map(p=>p[1])), mx=Math.max(...pts.map(p=>p[1]));
  if(mx-mn<1){mx+=0.5;mn-=0.5;}
  const t0=Math.min(...pts.map(p=>p[0])), t1=Math.max(...pts.map(p=>p[0]));
  ctx.strokeStyle='rgba(139,148,158,.3)';ctx.lineWidth=1;
  for(let i=0;i<=4;i++){const y=16+(H-40)*i/4;ctx.beginPath();ctx.moveTo(46,y);ctx.lineTo(W-8,y);ctx.stroke();}
  series.forEach(sr=>{ctx.strokeStyle=sr.color;ctx.lineWidth=2;ctx.beginPath();let st=false;
    sr.data.forEach(p=>{if(p[1]==null){st=false;return;}
      const x=46+(p[0]-t0)/Math.max(1,(t1-t0))*(W-54), y=16+(1-(p[1]-mn)/(mx-mn))*(H-40);
      st?ctx.lineTo(x,y):ctx.moveTo(x,y); st=true;});
    ctx.stroke();});
  ctx.fillStyle='#8b949e';ctx.font='19px sans-serif';
  ctx.fillText(mx.toFixed(1),4,32); ctx.fillText(mn.toFixed(1),4,H-8);
}
async function loadHist(olt){
  const v=document.getElementById('hst_onu').value; if(!v)return;
  const [pon,onu]=v.split('|'); const hrs=document.getElementById('hst_hours').value;
  const h=await jget('/api/history?olt='+olt+'&pon='+encodeURIComponent(pon)+'&onu='+onu+'&hours='+hrs);
  if(h)drawChart(document.getElementById('hst_onu_cv'),[
    {color:'#58a6ff',data:h.map(p=>[p.ts,p.rx])},
    {color:'#3fb950',data:h.map(p=>[p.ts,p.tx])}]);
  const oh=await jget('/api/olt_history?olt='+olt+'&hours='+hrs);
  if(oh)drawChart(document.getElementById('hst_olt_cv'),[
    {color:'#58a6ff',data:oh.map(p=>[p.ts,p.down])},
    {color:'#3fb950',data:oh.map(p=>[p.ts,p.up])}]);
}
async function loadSettings(){
  settings=await jget('/api/settings'); if(!settings)return;
  const el=document.getElementById('view-settings');
  el.innerHTML=`
  <a class="back" href="#/">&larr; Kembali</a>
  <div class="sec"><h2>Koneksi OLT (Bind &amp; MQTT)</h2>
    <div class="kv">
      <span class=k>URL Bind (tempel di OLT)</span><span><code id="bindurl">${esc(settings.bind_url)}</code> <button class="btn" onclick="copyTxt('bindurl')">Salin</button></span>
      <span class=k>Broker MQTT</span><span><code>${esc(settings.mqtt_url)}</code></span>
      <span class=k>Username MQTT</span><span><code>${esc(settings.mqtt_user)}</code></span>
    </div>
    <div class="note">Di OLT: Maintenance &gt; Access Manager &gt; CMS &gt; Server address. Setelah kode diganti, URL di OLT juga harus diganti dengan URL baru di atas, kalau tidak OLT tidak bisa terhubung.</div>
    <form class="form" onsubmit="return saveCode(event)">
      <label>Kode bind (bagian belakang URL, setelah code=)</label>
      <input id="set_code" value="${esc(settings.bind_code)}" autocomplete="off">
      <div style="margin-top:10px"><button class="btn" type="submit">Simpan kode</button></div>
    </form></div>
  <div class="sec"><h2>Notifikasi Telegram (alarm Major / Kritis)</h2>
    <form class="form" onsubmit="return saveTg(event)">
      <label>Bot token ${settings.tg_token_set?'(sudah terisi - kosongkan tidak mengubah)':''}</label>
      <input id="set_tgtoken" placeholder="123456:ABC..." autocomplete="off">
      <label>Chat ID</label>
      <input id="set_tgchat" value="${esc(settings.tg_chat||'')}" autocomplete="off">
      <div style="margin-top:10px"><button class="btn" type="submit">Simpan Telegram</button></div>
    </form></div>
  <div class="sec"><h2>Password Panel</h2>
    <form class="form" onsubmit="return savePass(event)">
      <label>Password baru</label>
      <input id="set_pass" type="password" autocomplete="new-password">
      <div style="margin-top:10px"><button class="btn" type="submit">Ganti password</button></div>
      <div class="note">Setelah diganti, login berikutnya memakai password baru ini.</div>
    </form></div>`;
}
function copyTxt(id){
  const t=document.getElementById(id).textContent;
  if(navigator.clipboard&&navigator.clipboard.writeText){navigator.clipboard.writeText(t).then(()=>alert('URL tersalin'));}
  else{prompt('Salin URL ini:',t);}
}
async function saveCode(e){e.preventDefault();
  const v=document.getElementById('set_code').value.trim(); if(!v){alert('Kode tidak boleh kosong');return false;}
  const j=await jpost('/api/settings',{bind_code:v}); alert(j.message||'OK'); settings=null; loadSettings(); return false;}
async function saveTg(e){e.preventDefault();
  const body={tg_chat:document.getElementById('set_tgchat').value.trim()};
  const tk=document.getElementById('set_tgtoken').value.trim(); if(tk)body.tg_token=tk;
  const j=await jpost('/api/settings',body); alert(j.message||'OK'); return false;}
async function savePass(e){e.preventDefault();
  const v=document.getElementById('set_pass').value; if(v.length<6){alert('Password minimal 6 karakter');return false;}
  const j=await jpost('/api/settings',{dash_pass:v}); alert(j.message||'OK'); return false;}
async function load(){
  const [a,b,al,af]=await Promise.all([jget('/api/onus'),jget('/api/olts'),jget('/api/alarms'),jget('/api/autofind')]);
  if(a)all=a; if(b)olts=b; if(al)alarms=al; if(af)autofind=af;
  document.getElementById('upd').textContent=(a?'Diperbarui ':'Sebagian gagal dimuat - ')+new Date().toLocaleTimeString('id-ID');
  route();
}
window.addEventListener('hashchange',route);
load(); route(); setInterval(load,15000);
</script></body></html>"""


SETUP_HTML = """<!DOCTYPE html>
<html lang="id"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Setup Awal - CMS Lite</title>
<style>
:root{--bg:#0d1117;--card:#161b22;--line:#30363d;--txt:#e6edf3;--mut:#8b949e;--acc:#58a6ff;--off:#f85149}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--txt);font:14px/1.5 -apple-system,'Segoe UI',Roboto,Arial,sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh;padding:16px}
.box{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:26px 24px;width:100%;max-width:400px}
h1{font-size:17px;margin:0 0 2px;text-align:center}
h2{font-size:14.5px;margin:0 0 6px}
.sub{color:var(--mut);text-align:center;font-size:12.5px;margin-bottom:12px}
#stepLabel{color:var(--mut);font-size:12px}
.bar{height:6px;background:var(--bg);border:1px solid var(--line);border-radius:3px;margin:6px 0 16px}
#barFill{height:100%;background:var(--acc);width:25%;border-radius:3px;transition:width .2s}
label{display:block;color:var(--mut);font-size:12px;margin:12px 0 4px}
input{width:100%;background:var(--bg);border:1px solid var(--line);color:var(--txt);border-radius:6px;padding:8px 10px;font-size:14px}
.hint{color:var(--mut);font-size:11.5px;margin-top:3px}
.nav{display:flex;gap:10px;margin-top:20px}
button{flex:1;background:var(--acc);color:#fff;border:0;border-radius:6px;padding:9px;font-size:14px;cursor:pointer}
button.ghost{background:transparent;border:1px solid var(--line);color:var(--txt)}
.err{background:rgba(248,81,73,.12);border:1px solid var(--off);color:var(--off);border-radius:6px;padding:7px 10px;font-size:12.5px;text-align:center;margin-bottom:10px}
.sumrow{display:flex;justify-content:space-between;border-bottom:1px solid var(--line);padding:7px 0;font-size:13px}
.sumrow span:first-child{color:var(--mut)}
</style></head><body>
<form class="box" method="POST" action="/setup" onsubmit="return checkSubmit(event)">
  <h1>Setup Awal CMS Lite</h1>
  <div class="sub">Sekali saja - ikuti langkahnya sampai selesai</div>
  <!--ERR-->
  <div class="err" id="jsErr" style="display:none"></div>
  <span id="stepLabel">Langkah 1 dari 4</span>
  <div class="bar"><div id="barFill"></div></div>

  <div id="step1">
    <h2>1. Password Panel</h2>
    <label>Password untuk user admin - wajib, min. 6 karakter</label>
    <input id="fPass" name="dash_pass" type="password" autocomplete="new-password" autofocus>
    <div class="hint">Password ini dipakai untuk login ke panel. Bisa diganti lagi di menu Pengaturan.</div>
  </div>

  <div id="step2" style="display:none">
    <h2>2. Kode Bind</h2>
    <label>Kode bind server ini</label>
    <input id="fCode" name="bind_code" placeholder="kosongkan = cdata">
    <div class="hint">Kode ini jadi bagian alamat bind yang ditempel di OLT. Alamat lengkapnya tampil di menu Pengaturan setelah setup selesai.</div>
  </div>

  <div id="step3" style="display:none">
    <h2>3. MQTT untuk OLT</h2>
    <label>Username MQTT</label>
    <input id="fMuser" name="mqtt_user" placeholder="kosongkan = acs">
    <label>Password MQTT</label>
    <input id="fMpass" name="mqtt_pass" placeholder="kosongkan = acs">
    <div class="hint">Username &amp; password MQTT dikirim otomatis ke OLT lewat bind, tidak perlu diketik di OLT.</div>
  </div>

  <div id="step4" style="display:none">
    <h2>4. Ringkasan</h2>
    <div class="sumrow"><span>Password panel</span><span id="sumPass">********</span></div>
    <div class="sumrow"><span>Kode bind</span><span id="sumCode">-</span></div>
    <div class="sumrow"><span>Username MQTT</span><span id="sumMuser">-</span></div>
    <div class="sumrow"><span>Password MQTT</span><span id="sumMpass">-</span></div>
    <div class="hint" style="margin-top:10px">Notifikasi Telegram diatur nanti di menu Pengaturan. Setelah disimpan, wizard ini tidak muncul lagi.</div>
  </div>

  <div class="nav">
    <button type="button" class="ghost" id="btnBack" style="display:none">Kembali</button>
    <button type="button" id="btnNext">Berikutnya</button>
    <button type="submit" id="btnSave" style="display:none">Simpan &amp; Mulai</button>
  </div>
</form>
<script>
var step = 1, total = 4;
function el(id){ return document.getElementById(id); }
function show(n){
  step = n;
  for(var i = 1; i <= total; i++){ el('step' + i).style.display = (i === n) ? 'block' : 'none'; }
  el('stepLabel').textContent = 'Langkah ' + n + ' dari ' + total;
  el('barFill').style.width = (n * 100 / total) + '%';
  el('btnBack').style.display = (n > 1) ? 'block' : 'none';
  el('btnNext').style.display = (n < total) ? 'block' : 'none';
  el('btnSave').style.display = (n === total) ? 'block' : 'none';
  el('jsErr').style.display = 'none';
  if(n === total){ fillSummary(); }
}
function fail(msg){ var e = el('jsErr'); e.textContent = msg; e.style.display = 'block'; }
function next(){
  if(step === 1 && el('fPass').value.length < 6){ fail('Password panel wajib diisi, minimal 6 karakter'); return; }
  if(step < total){ show(step + 1); }
}
function back(){ if(step > 1){ show(step - 1); } }
function valOr(id, def){ var v = el(id).value.trim(); return v ? v : def; }
function fillSummary(){
  el('sumPass').textContent = '********';
  el('sumCode').textContent = valOr('fCode', 'cdata (bawaan)');
  el('sumMuser').textContent = valOr('fMuser', 'acs (bawaan)');
  el('sumMpass').textContent = el('fMpass').value.trim() ? '********' : 'acs (bawaan)';
}
function checkSubmit(e){
  if(step < total){ e.preventDefault(); next(); return false; }
  return true;
}
el('btnNext').onclick = next;
el('btnBack').onclick = back;
show(1);
</script>
</body></html>"""

LOGIN_HTML = """<!DOCTYPE html>
<html lang="id"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Login - CMS Lite INET WIFI</title>
<style>
:root{--bg:#0d1117;--card:#161b22;--line:#30363d;--txt:#e6edf3;--mut:#8b949e;--acc:#58a6ff;--off:#f85149}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--txt);font:14px/1.5 -apple-system,'Segoe UI',Roboto,Arial,sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh;padding:16px}
.box{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:26px 24px;width:100%;max-width:340px}
h1{font-size:17px;margin:0 0 2px;text-align:center}
.sub{color:var(--mut);text-align:center;font-size:12.5px;margin-bottom:18px}
label{display:block;color:var(--mut);font-size:12px;margin:12px 0 4px}
input{width:100%;background:var(--bg);border:1px solid var(--line);color:var(--txt);border-radius:6px;padding:8px 10px;font-size:14px}
button{width:100%;margin-top:18px;background:var(--acc);color:#fff;border:0;border-radius:6px;padding:9px;font-size:14px;cursor:pointer}
.err{background:rgba(248,81,73,.12);border:1px solid var(--off);color:var(--off);border-radius:6px;padding:7px 10px;font-size:12.5px;text-align:center}
</style></head><body>
<form class="box" method="POST" action="/login">
  <h1>CMS Lite</h1>
  <div class="sub">INET WIFI - Panel OLT C-Data</div>
  <!--ERR-->
  <label>Username</label>
  <input name="user" autocomplete="username" autofocus>
  <label>Password</label>
  <input name="pass" type="password" autocomplete="current-password">
  <button type="submit">Masuk</button>
</form>
</body></html>"""



async def handle_dash(first, reader, writer, peer):
    data = first
    while b"\r\n\r\n" not in data:
        chunk = await reader.read(4096)
        if not chunk:
            break
        data += chunk
    head, _, body = data.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    headers = {}
    for h in lines[1:]:
        if ":" in h:
            k, v = h.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    parts = lines[0].split(" ")
    method = parts[0] if parts else "GET"
    path = parts[1] if len(parts) > 1 else "/"
    length = int(headers.get("content-length", "0") or 0)
    while len(body) < length:
        chunk = await reader.read(4096)
        if not chunk:
            break
        body += chunk

    def send(status, ctype, bodyb, extra=None):
        out = f"HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\n".encode()
        out += f"Content-Length: {len(bodyb)}\r\nConnection: close\r\n".encode()
        for k, v in (extra or {}).items():
            out += f"{k}: {v}\r\n".encode()
        writer.write(out + b"\r\n" + bodyb)

    def redirect(loc, extra=None):
        hdrs = {"Location": loc}
        hdrs.update(extra or {})
        send("302 Found", "text/plain", b"", hdrs)

    # --- wizard setup awal: selama belum selesai, semua diarahkan ke /setup ---
    if not setup_done():
        if path.startswith("/setup") and method == "GET":
            err = ""
            if "err=1" in path:
                err = '<div class="err">Password panel wajib diisi, minimal 6 karakter</div>'
            send("200 OK", "text/html; charset=utf-8",
                 SETUP_HTML.replace("<!--ERR-->", err).encode())
            await writer.drain()
            return
        if path.startswith("/setup") and method == "POST":
            form = urllib.parse.parse_qs(body.decode("latin-1"))
            pw = (form.get("dash_pass") or [""])[0].strip()
            if len(pw) < 6:
                redirect("/setup?err=1")
                await writer.drain()
                return
            set_setting("dash_pass", pw)
            code = (form.get("bind_code") or [""])[0].strip()
            set_setting("bind_code", code if code else "cdata")
            muser = (form.get("mqtt_user") or [""])[0].strip()
            set_setting("mqtt_user", muser if muser else "acs")
            mpw = (form.get("mqtt_pass") or [""])[0].strip()
            set_setting("mqtt_pass", mpw if mpw else "acs")
            set_setting("setup_done", "1")
            import secrets as _sec3
            tok = _sec3.token_hex(24)
            SESSIONS[tok] = time.time() + SESSION_TTL
            redirect("/", {"Set-Cookie": f"cmslite={tok}; Path=/; HttpOnly; Max-Age={SESSION_TTL}"})
            await writer.drain()
            return
        if path.startswith("/api/"):
            send("401 Unauthorized", "application/json",
                 b'{"ok":false,"message":"setup belum selesai"}')
        else:
            redirect("/setup")
        await writer.drain()
        return

    # --- login / logout (tanpa sesi) ---
    if path.startswith("/login") and method == "GET":
        if session_ok(headers):
            redirect("/")
            await writer.drain()
            return
        err = ""
        if "err=1" in path:
            err = '<div class="err">Username atau password salah</div>'
        send("200 OK", "text/html; charset=utf-8",
             LOGIN_HTML.replace("<!--ERR-->", err).encode())
        await writer.drain()
        return
    if path.startswith("/login") and method == "POST":
        form = urllib.parse.parse_qs(body.decode("latin-1"))
        user = (form.get("user") or [""])[0]
        pw = (form.get("pass") or [""])[0]
        if user == DASH_USER and pw == dash_password():
            import secrets as _sec
            tok = _sec.token_hex(24)
            SESSIONS[tok] = time.time() + SESSION_TTL
            redirect("/", {"Set-Cookie": f"cmslite={tok}; Path=/; HttpOnly; Max-Age={SESSION_TTL}"})
        else:
            redirect("/login?err=1")
        await writer.drain()
        return
    if path.startswith("/logout"):
        tok = parse_cookies(headers).get("cmslite", "")
        SESSIONS.pop(tok, None)
        redirect("/login", {"Set-Cookie": "cmslite=; Path=/; HttpOnly; Max-Age=0"})
        await writer.drain()
        return

    # --- gerbang sesi ---
    if not session_ok(headers):
        if path.startswith("/api/"):
            send("401 Unauthorized", "application/json", b'{"ok":false,"message":"belum login"}')
        else:
            redirect("/login")
        await writer.drain()
        return

    if path.startswith("/api/settings") and method == "GET":
        code = bind_code_now()
        info = {
            "bind_url": f"http://{HOST}:{HTTP_PORT}/v1/bind#v=1&code={code}",
            "mqtt_url": f"ssl://{HOST}:{MQTT_PORT}",
            "mqtt_user": mqtt_user(),
            "bind_code": code,
            "tg_token_set": bool(tg_config()[0]),
            "tg_chat": tg_config()[1],
        }
        send("200 OK", "application/json", json.dumps(info).encode())
    elif path.startswith("/api/settings") and method == "POST":
        try:
            req = json.loads(body or b"{}")
            if req.get("bind_code"):
                set_setting("bind_code", str(req["bind_code"]).strip())
            if "tg_chat" in req:
                set_setting("tg_chat", str(req["tg_chat"]).strip())
            if req.get("tg_token"):
                set_setting("tg_token", str(req["tg_token"]).strip())
            if req.get("dash_pass"):
                set_setting("dash_pass", str(req["dash_pass"]))
            ok, msg = True, "Pengaturan tersimpan"
        except Exception as e:  # noqa: BLE001
            ok, msg = False, f"error: {e}"
        send("200 OK", "application/json", json.dumps({"ok": ok, "message": msg}).encode())
    elif path.startswith("/api/reboot") and method == "POST":
        try:
            req = json.loads(body or b"{}")
            ok, msg = await reboot_onu(req.get("olt_id"), req.get("pon_id"), req.get("onu_id"))
        except Exception as e:  # noqa: BLE001
            ok, msg = False, f"error: {e}"
        send("200 OK", "application/json", json.dumps({"ok": ok, "message": msg}).encode())
    elif path.startswith("/api/desc") and method == "POST":
        try:
            req = json.loads(body or b"{}")
            ok, msg = await set_desc(req.get("olt_id"), req.get("pon_id"),
                                     req.get("onu_id"), req.get("desc", ""))
        except Exception as e:  # noqa: BLE001
            ok, msg = False, f"error: {e}"
        send("200 OK", "application/json", json.dumps({"ok": ok, "message": msg}).encode())
    elif path.startswith("/api/reboot_olt") and method == "POST":
        try:
            req = json.loads(body or b"{}")
            ok, msg = await reboot_olt(req.get("olt_id"))
        except Exception as e:  # noqa: BLE001
            ok, msg = False, f"error: {e}"
        send("200 OK", "application/json", json.dumps({"ok": ok, "message": msg}).encode())
    elif path.startswith("/api/detail") and method == "POST":
        try:
            req = json.loads(body or b"{}")
            ok, msg = await request_detail(req.get("olt_id"), req.get("pon_id"), req.get("onu_id"))
        except Exception as e:  # noqa: BLE001
            ok, msg = False, f"error: {e}"
        send("200 OK", "application/json", json.dumps({"ok": ok, "message": msg}).encode())
    elif path.startswith("/api/detail"):
        q = urllib.parse.parse_qs(urllib.parse.urlparse(path).query)
        c = db()
        r = c.execute("SELECT json FROM onu_detail WHERE olt_id=? AND pon_id=? AND onu_id=?",
                      (q.get("olt", [""])[0], q.get("pon", [""])[0], q.get("onu", [""])[0])).fetchone()
        c.close()
        send("200 OK", "application/json", r["json"].encode() if r else b"null")
    elif path.startswith("/api/deactive") and method == "POST":
        try:
            req = json.loads(body or b"{}")
            ok, msg = await onu_action(req.get("olt_id"), req.get("pon_id"),
                                       req.get("onu_id"), "onu_deactive", "NONAKTIF ONU")
        except Exception as e:  # noqa: BLE001
            ok, msg = False, f"error: {e}"
        send("200 OK", "application/json", json.dumps({"ok": ok, "message": msg}).encode())
    elif path.startswith("/api/delete") and method == "POST":
        try:
            req = json.loads(body or b"{}")
            ok, msg = await onu_action(req.get("olt_id"), req.get("pon_id"),
                                       req.get("onu_id"), "onu_delete", "HAPUS ONU")
        except Exception as e:  # noqa: BLE001
            ok, msg = False, f"error: {e}"
        send("200 OK", "application/json", json.dumps({"ok": ok, "message": msg}).encode())
    elif path.startswith("/api/reregister") and method == "POST":
        try:
            req = json.loads(body or b"{}")
            ok, msg = await onu_action(req.get("olt_id"), req.get("pon_id"),
                                       req.get("onu_id"), "onu_re_register", "REGISTRASI ULANG ONU")
        except Exception as e:  # noqa: BLE001
            ok, msg = False, f"error: {e}"
        send("200 OK", "application/json", json.dumps({"ok": ok, "message": msg}).encode())
    elif path.startswith("/api/autofind_confirm") and method == "POST":
        try:
            req = json.loads(body or b"{}")
            ok, msg = await autofind_confirm(req.get("olt_id"), req.get("pon_id"), req.get("sn", ""))
        except Exception as e:  # noqa: BLE001
            ok, msg = False, f"error: {e}"
        send("200 OK", "application/json", json.dumps({"ok": ok, "message": msg}).encode())
    elif path.startswith("/api/autofind"):
        c = db()
        rows = [dict(r) for r in c.execute(
            "SELECT * FROM autofind ORDER BY pon_id, sn").fetchall()]
        c.close()
        send("200 OK", "application/json", json.dumps(rows).encode())
    elif path.startswith("/api/history"):
        q = urllib.parse.parse_qs(urllib.parse.urlparse(path).query)
        hours = int(q.get("hours", ["24"])[0])
        since = int(time.time()) - hours * 3600
        oid = q.get("olt", [""])[0]
        pon = q.get("pon", [""])[0]
        onu = int(q.get("onu", ["0"])[0])
        c = db()
        if hours > 48:
            rows = [dict(r) for r in c.execute(
                "SELECT (ts/300)*300 AS ts, AVG(rx) AS rx, AVG(tx) AS tx,"
                " AVG(olt_rx) AS olt_rx, AVG(temp) AS temp FROM history"
                " WHERE olt_id=? AND pon_id=? AND onu_id=? AND ts>=?"
                " GROUP BY ts/300 ORDER BY ts", (oid, pon, onu, since)).fetchall()]
        else:
            rows = [dict(r) for r in c.execute(
                "SELECT ts,rx,tx,olt_rx,temp,state FROM history"
                " WHERE olt_id=? AND pon_id=? AND onu_id=? AND ts>=? ORDER BY ts",
                (oid, pon, onu, since)).fetchall()]
        c.close()
        send("200 OK", "application/json", json.dumps(rows).encode())
    elif path.startswith("/api/olt_history"):
        q = urllib.parse.parse_qs(urllib.parse.urlparse(path).query)
        hours = int(q.get("hours", ["24"])[0])
        since = int(time.time()) - hours * 3600
        c = db()
        if hours > 48:
            rows = [dict(r) for r in c.execute(
                "SELECT (ts/300)*300 AS ts, AVG(cpu) AS cpu, AVG(ram) AS ram,"
                " AVG(temp) AS temp, AVG(up) AS up, AVG(down) AS down FROM olt_history"
                " WHERE olt_id=? AND ts>=? GROUP BY ts/300 ORDER BY ts",
                (q.get("olt", [""])[0], since)).fetchall()]
        else:
            rows = [dict(r) for r in c.execute(
                "SELECT ts,cpu,ram,temp,up,down FROM olt_history"
                " WHERE olt_id=? AND ts>=? ORDER BY ts",
                (q.get("olt", [""])[0], since)).fetchall()]
        c.close()
        send("200 OK", "application/json", json.dumps(rows).encode())
    elif path.startswith("/api/alarms"):
        q = urllib.parse.parse_qs(urllib.parse.urlparse(path).query)
        sql = "SELECT * FROM alarms WHERE 1=1"
        args = []
        if q.get("level"):
            sql += " AND level=?"
            args.append(int(q["level"][0]))
        if q.get("hours"):
            sql += " AND time>=?"
            args.append(int(time.time()) - int(q["hours"][0]) * 3600)
        sql += " ORDER BY time DESC LIMIT 300"
        c = db()
        rows = [dict(r) for r in c.execute(sql, args).fetchall()]
        c.close()
        send("200 OK", "application/json", json.dumps(rows).encode())
    elif path.startswith("/api/olts"):
        c = db()
        rows = [dict(r) for r in c.execute("SELECT * FROM olts ORDER BY olt_id").fetchall()]
        c.close()
        for r in rows:
            try:
                r["pon"] = json.loads(r.get("pon_json") or "[]")
            except ValueError:
                r["pon"] = []
            try:
                r["rate"] = json.loads(r.get("rate_json") or "[]")
            except ValueError:
                r["rate"] = []
            r.pop("pon_json", None)
            r.pop("rate_json", None)
        send("200 OK", "application/json", json.dumps(rows).encode())
    elif path.startswith("/api/onus"):
        c = db()
        rows = [dict(r) for r in c.execute(
            "SELECT onus.*, olts.model AS olt_model, olts.sn AS olt_sn "
            "FROM onus LEFT JOIN olts USING(olt_id) "
            "ORDER BY olt_id, pon_id, onu_id").fetchall()]
        c.close()
        send("200 OK", "application/json", json.dumps(rows).encode())
    else:
        send("200 OK", "text/html; charset=utf-8", DASH_HTML.encode())
    await writer.drain()


# ---------------------------------------------------------------- dispatchers
async def bind_conn(reader, writer):
    ip, rp = writer.get_extra_info("peername")[:2]
    peer = f"{ip}:{rp}->bind"
    try:
        first = await asyncio.wait_for(reader.read(4096), timeout=30)
        if first:
            await handle_bind(first, reader, writer, peer)
    except Exception:  # noqa: BLE001
        pass
    finally:
        writer.close()


async def dash_conn(reader, writer):
    ip, rp = writer.get_extra_info("peername")[:2]
    peer = f"{ip}:{rp}->dash"
    try:
        first = await asyncio.wait_for(reader.read(8192), timeout=30)
        if first:
            await handle_dash(first, reader, writer, peer)
    except Exception:  # noqa: BLE001
        pass
    finally:
        writer.close()


async def mqtt_conn(reader, writer):
    ip, rp = writer.get_extra_info("peername")[:2]
    peer = f"{ip}:{rp}->mqtt"
    log(peer, "KONEKSI MQTT-TLS BARU")
    try:
        await handle_mqtt(reader, writer, peer)
    except (asyncio.IncompleteReadError, ConnectionError, ssl.SSLError) as e:
        log(peer, f"MQTT selesai: {type(e).__name__}")
    except Exception as e:  # noqa: BLE001
        log(peer, f"ERROR {type(e).__name__}: {e}")
    finally:
        writer.close()


def make_ssl_ctx():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain("server.crt", "server.key")
    try:
        ctx.minimum_version = ssl.TLSVersion.TLSv1
    except (ValueError, AttributeError):
        pass
    try:
        ctx.set_ciphers("ALL:@SECLEVEL=0")
    except ssl.SSLError:
        pass
    return ctx


async def main():
    init_db()
    bind_srv = await asyncio.start_server(bind_conn, "0.0.0.0", HTTP_PORT)
    log("server", f"HTTP bind di port {HTTP_PORT}")
    dash_srv = await asyncio.start_server(dash_conn, "0.0.0.0", DASH_PORT)
    log("server", f"Panel web di port {DASH_PORT} (login {DASH_USER})")
    try:
        mqtt_srv = await asyncio.start_server(mqtt_conn, "0.0.0.0", MQTT_PORT, ssl=make_ssl_ctx())
        log("server", f"MQTT-TLS broker di port {MQTT_PORT}")
    except FileNotFoundError:
        log("server", "GAGAL start broker: server.crt/server.key tidak ada. "
                      "Jalankan: sh gen_certs.sh " + HOST)
        return
    log("server", f"Panel: http://{HOST}:{DASH_PORT}  |  OLT: http://{HOST}:{HTTP_PORT}/v1/bind#v=1&code=cdata")
    await asyncio.gather(bind_srv.serve_forever(), dash_srv.serve_forever(), mqtt_srv.serve_forever())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
