#!/usr/bin/env python3
"""
Single-port HTTP/1.1 + WebSocket Reverse Proxy for Render.com Free (512MB RAM).
- ThreadingHTTPServer + HTTP/1.1 + 64KB chunk streaming + ETag/304 + Cache-Control
- Transparent WebSocket upgrade tunnel for /rpc -> 127.0.0.1:GAME_PORT
- Auto-refresh waiting page while game server boots (~15s)
- Internal keep-alive ping
- Remote endpoints:
    /pay/ping   - lightweight healthcheck
    /pay/diag   - remote RAM, ports, backup status, tail logs
    /pay/admin  - Vietnamese admin dashboard (online/accounts, broadcast, giftcode, force backup)
"""

import base64
import hashlib
import hmac
import html
import http.client
from http.cookies import SimpleCookie
import json
import os
import select
import socket
import struct
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from socketserver import ThreadingMixIn

LISTEN_PORT = int(os.environ.get("PORT", "10000"))
GAME_PORT = int(os.environ.get("GAME_PORT", "8080"))
GAME_DIR = Path(os.environ.get("GAME_DIR", "/app/game"))
SAVE_FILE = Path(os.environ.get("SAVE_FILE", str(GAME_DIR / "data" / "save.json")))
GIFTCODE_FILE = GAME_DIR / "data" / "giftcodes.json"
ACL_FILE = GAME_DIR / "data" / "proxy_acl.json"
LOG_DIR = Path("/tmp/naruto_logs")
STATUS_FILE = LOG_DIR / "backup_status.json"
ADMIN_KEY = os.environ.get("ADMIN_KEY", "naruto2026")
START_TIME = time.time()
CHUNK_SIZE = 65536

ACL_LOCK = threading.Lock()


def load_acl():
    with ACL_LOCK:
        if ACL_FILE.exists():
            try:
                d = json.loads(ACL_FILE.read_text(encoding="utf-8"))
                return {
                    "banned": sorted(set(str(x).strip() for x in (d.get("banned") or []) if str(x).strip())),
                    "reg_open": bool(d.get("reg_open", True)),
                }
            except Exception:
                pass
        return {"banned": [], "reg_open": True}


def save_acl(acl):
    with ACL_LOCK:
        ACL_FILE.parent.mkdir(parents=True, exist_ok=True)
        clean = {
            "banned": sorted(set(str(x).strip() for x in (acl.get("banned") or []) if str(x).strip())),
            "reg_open": bool(acl.get("reg_open", True)),
        }
        ACL_FILE.write_text(json.dumps(clean, indent=2, ensure_ascii=False), encoding="utf-8")
    # Sync ACL to Hugging Face in background so bans survive Render restarts
    threading.Thread(
        target=lambda: subprocess.run(
            ["python3", "/app/backup_sync.py", "upload-file", str(ACL_FILE), "proxy_acl.json", "Update proxy ACL"],
            capture_output=True,
        ),
        daemon=True,
    ).start()
    return clean


def resolve_account_by_uid(uid):
    if not SAVE_FILE.exists():
        return None
    try:
        d = json.loads(SAVE_FILE.read_text(encoding="utf-8"))
        for acc_name, acc_obj in (d.get("accounts") or {}).items():
            if isinstance(acc_obj, dict) and str(acc_obj.get("userId")) == str(uid):
                return acc_name
    except Exception:
        pass
    return None


def kick_account_sessions(account):
    kicked = 0
    with HTTP_WS_LOCK:
        targets = [s for s in HTTP_WS_SESSIONS.values() if s.account == account]
    for s in targets:
        s.close()
        kicked += 1
    return kicked


# ---------- HTTPS-to-Local-WebSocket Bridge (/rpc-http/*) for old Android libcocos2djs ----------
HTTP_WS_SESSIONS = {}
HTTP_WS_LOCK = threading.Lock()


def _recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def _ws_send_frame(sock, payload_bytes, opcode=0x1):
    """Send a client-masked RFC-6455 WebSocket frame to local Node.js ws server."""
    mask = os.urandom(4)
    n = len(payload_bytes)
    header = bytearray([0x80 | (opcode & 0x0F)])
    if n < 126:
        header.append(0x80 | n)
    elif n < 65536:
        header.append(0x80 | 126)
        header.extend(struct.pack("!H", n))
    else:
        header.append(0x80 | 127)
        header.extend(struct.pack("!Q", n))
    header.extend(mask)
    masked = bytes(b ^ mask[i & 3] for i, b in enumerate(payload_bytes))
    sock.sendall(bytes(header) + masked)


class HttpWsSession:
    def __init__(self, sid):
        self.sid = sid
        self.account = None
        self.sock = None
        self.closed = False
        self.last_active = time.time()
        self.queue = []
        self.cond = threading.Condition()
        self.send_lock = threading.Lock()

    def connect(self):
        s = socket.create_connection(("127.0.0.1", GAME_PORT), timeout=10)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET /rpc HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{GAME_PORT}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n\r\n"
        ).encode("latin-1")
        s.sendall(req)
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = s.recv(4096)
            if not chunk:
                s.close()
                raise RuntimeError("Local WS handshake failed")
            resp += chunk
        if b" 101 " not in resp.split(b"\r\n", 1)[0]:
            s.close()
            raise RuntimeError("Local WS rejected upgrade")
        s.settimeout(None)
        self.sock = s
        threading.Thread(target=self._reader_loop, daemon=True).start()

    def _reader_loop(self):
        frag = bytearray()
        try:
            while not self.closed:
                hdr = _recv_exact(self.sock, 2)
                if not hdr:
                    break
                b1, b2 = hdr[0], hdr[1]
                fin = (b1 & 0x80) != 0
                opcode = b1 & 0x0F
                masked = (b2 & 0x80) != 0
                length = b2 & 0x7F
                if length == 126:
                    ext = _recv_exact(self.sock, 2)
                    if not ext:
                        break
                    length = struct.unpack("!H", ext)[0]
                elif length == 127:
                    ext = _recv_exact(self.sock, 8)
                    if not ext:
                        break
                    length = struct.unpack("!Q", ext)[0]
                mask_key = _recv_exact(self.sock, 4) if masked else None
                payload = _recv_exact(self.sock, length) if length else b""
                if payload is None:
                    break
                if mask_key:
                    payload = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))

                if opcode == 0x8:  # close
                    break
                elif opcode == 0x9:  # ping -> pong
                    with self.send_lock:
                        _ws_send_frame(self.sock, payload, opcode=0xA)
                    continue
                elif opcode == 0xA:  # pong
                    continue
                elif opcode in (0x1, 0x2, 0x0):
                    frag.extend(payload)
                    if fin:
                        text = frag.decode("utf-8", errors="replace")
                        frag.clear()
                        with self.cond:
                            self.queue.append(text)
                            self.cond.notify_all()
        except Exception:
            pass
        finally:
            self.close()

    def send_text(self, text_bytes):
        self.last_active = time.time()
        if self.closed or not self.sock:
            raise RuntimeError("Session closed")
        with self.send_lock:
            _ws_send_frame(self.sock, text_bytes, opcode=0x1)

    def drain(self, wait_sec=0.0):
        self.last_active = time.time()
        with self.cond:
            if not self.queue and wait_sec > 0 and not self.closed:
                self.cond.wait(timeout=wait_sec)
            msgs = list(self.queue)
            self.queue.clear()
            return msgs

    def close(self):
        if self.closed:
            return
        self.closed = True
        with self.cond:
            self.cond.notify_all()
        try:
            if self.sock:
                self.sock.close()
        except Exception:
            pass
        with HTTP_WS_LOCK:
            HTTP_WS_SESSIONS.pop(self.sid, None)


def _gc_http_ws_loop():
    while True:
        time.sleep(30)
        now = time.time()
        with HTTP_WS_LOCK:
            stale = [s for s in HTTP_WS_SESSIONS.values() if now - s.last_active > 90]
        for s in stale:
            s.close()


def is_game_up():
    try:
        with socket.create_connection(("127.0.0.1", GAME_PORT), timeout=0.5):
            return True
    except Exception:
        return False


def read_mem_mb():
    info = {}
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    info[parts[0].rstrip(":")] = int(parts[1]) // 1024
    except Exception:
        pass
    cgroup_mb = None
    for p in ("/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory/memory.usage_in_bytes"):
        if os.path.exists(p):
            try:
                cgroup_mb = round(int(Path(p).read_text().strip()) / (1024 * 1024), 1)
                break
            except Exception:
                pass
    return {
        "cgroup_used_mb": cgroup_mb,
        "host_avail_mb": info.get("MemAvailable"),
    }


def tail_file(path, lines=25):
    p = Path(path)
    if not p.exists():
        return ""
    try:
        data = p.read_text(encoding="utf-8", errors="replace").splitlines()
        return "\n".join(data[-lines:])
    except Exception as e:
        return f"(read error: {e})"


def load_save_summary():
    if not SAVE_FILE.exists():
        return {"accounts": [], "players_count": 0}
    try:
        d = json.loads(SAVE_FILE.read_text(encoding="utf-8"))
        accs = list((d.get("accounts") or {}).keys())
        return {"accounts": accs, "players_count": len(d.get("players") or {})}
    except Exception as e:
        return {"accounts": [], "players_count": 0, "error": str(e)}


def waiting_html():
    return """<!doctype html>
<html lang="vi"><head><meta charset="utf-8">
<meta http-equiv="refresh" content="5">
<title>Ninja Rebirth Cloud - Đang khởi động...</title>
<style>
body{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}
.box{background:#1e293b;padding:28px 36px;border-radius:14px;max-width:440px;text-align:center;box-shadow:0 10px 30px rgba(0,0,0,.4)}
h2{color:#38bdf8;margin-top:0}p{color:#94a3b8;line-height:1.5}
</style></head><body><div class="box">
<h2>⚡ Server Ninja Rebirth đang thức dậy...</h2>
<p>Hệ thống đang tải dữ liệu và khôi phục bản lưu từ Hugging Face (~15 giây).<br>Trang sẽ tự tải lại sau 5 giây.</p>
</div></body></html>"""


def _gm_auth_token():
    return hmac.new(ADMIN_KEY.encode("utf-8"), b"nr-gm-auth-v1", hashlib.sha256).hexdigest()


def _is_gm_authed(headers, qs):
    key = (qs.get("key") or [""])[0] or headers.get("X-Admin-Key", "")
    if key and hmac.compare_digest(key, ADMIN_KEY):
        return True
    raw_cookie = headers.get("Cookie", "")
    if raw_cookie:
        c = SimpleCookie()
        try:
            c.load(raw_cookie)
        except Exception:
            return False
        morsel = c.get("nr_gm_auth")
        if morsel and hmac.compare_digest(morsel.value, _gm_auth_token()):
            return True
    return False


def gm_login_html(err="", next_url="/gm"):
    banner = f'<div class="err">{html.escape(err)}</div>' if err else ""
    safe_next = next_url if (next_url.startswith("/") and not next_url.startswith("//")) else "/gm"
    return f"""<!doctype html><html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Đăng nhập Admin - Ninja Rebirth</title>
<style>body{{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}}
.card{{background:#1e293b;padding:28px;border-radius:14px;width:90%;max-width:360px;box-sizing:border-box}}
h2{{margin-top:0;color:#38bdf8;font-size:20px}}
input,button{{width:100%;box-sizing:border-box;padding:10px 12px;border-radius:8px;font-size:14px;margin-top:10px}}
input{{border:1px solid #334155;background:#0f172a;color:#e2e8f0}}
button{{background:#0284c7;color:#fff;border:none;font-weight:600;cursor:pointer}}
.err{{background:#7f1d1d;color:#fecaca;padding:9px 12px;border-radius:8px;margin-bottom:10px;font-size:13px}}</style></head>
<body><div class="card"><h2>🔒 Xác thực Admin</h2>{banner}
<form method="POST" action="/pay/gm-login">
<input type="hidden" name="next" value="{html.escape(safe_next)}">
<input type="password" name="key" placeholder="Nhập Admin Key" required autofocus>
<button type="submit">Đăng nhập</button>
</form></div></body></html>"""


def admin_html(msg=""):
    summary = load_save_summary()
    acl = load_acl()
    banned = acl["banned"]
    reg_open = acl["reg_open"]
    status = {}
    if STATUS_FILE.exists():
        try:
            status = json.loads(STATUS_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    codes = {}
    if GIFTCODE_FILE.exists():
        try:
            codes = json.loads(GIFTCODE_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    mem = read_mem_mb()
    accs = summary.get("accounts", [])
    acc_badges = " ".join(
        f'<code style="{"background:#7f1d1d;color:#fecaca" if a in banned else ""}">{html.escape(a)}{" (BAN)" if a in banned else ""}</code>'
        for a in accs[-40:]
    ) or "<i>Chưa có</i>"
    banned_rows = "".join(
        f"""<tr><td><b>{html.escape(a)}</b></td><td>
        <form method="POST" action="/pay/admin/unban" style="margin:0">
          <input type="hidden" name="account" value="{html.escape(a)}">
          <button type="submit" style="background:#16a34a;padding:5px 10px;font-size:12px">Mở khóa</button>
        </form></td></tr>"""
        for a in banned
    ) or "<tr><td colspan=2><i>Chưa có tài khoản nào bị khóa</i></td></tr>"
    code_rows = "".join(
        f"<tr><td><b>{html.escape(k)}</b></td><td><code>{html.escape(json.dumps(v, ensure_ascii=False)[:120])}</code></td></tr>"
        for k, v in codes.items()
    ) or "<tr><td colspan=2>Chưa có giftcode</td></tr>"
    banner = f'<div class="msg">{html.escape(msg)}</div>' if msg else ""
    reg_label = "ĐANG MỞ" if reg_open else "ĐÃ ĐÓNG"
    reg_color = "#4ade80" if reg_open else "#f87171"
    reg_btn_text = "🔒 Đóng đăng ký tài khoản mới" if reg_open else "🔓 Mở lại đăng ký tài khoản mới"
    reg_btn_cls = "danger" if reg_open else "ok"
    return f"""<!doctype html>
<html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Admin - Ninja Rebirth Cloud</title>
<style>
body{{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:18px}}
.wrap{{max-width:860px;margin:0 auto}}
.card{{background:#1e293b;border-radius:12px;padding:18px;margin-bottom:16px}}
h1,h2{{margin-top:0;color:#38bdf8}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px}}
.stat{{background:#0f172a;padding:12px;border-radius:8px}}
.stat b{{font-size:20px;color:#4ade80;display:block}}
input,button{{padding:9px 12px;border-radius:8px;border:1px solid #334155;background:#0f172a;color:#e2e8f0;font-size:14px}}
button{{background:#0284c7;border:none;cursor:pointer;font-weight:600}}
button.warn{{background:#ea580c}}
button.danger{{background:#dc2626}}
button.ok{{background:#16a34a}}
a.btn{{display:inline-block;padding:8px 14px;background:#334155;color:#fff;text-decoration:none;border-radius:8px;margin-right:8px;margin-bottom:6px}}
.msg{{background:#065f46;color:#d1fae5;padding:10px 14px;border-radius:8px;margin-bottom:14px}}
table{{width:100%;border-collapse:collapse}}td,th{{border-bottom:1px solid #334155;padding:8px;text-align:left;font-size:13px}}
code{{background:#0f172a;padding:2px 6px;border-radius:4px;font-size:12px;display:inline-block;margin:2px}}
</style></head><body><div class="wrap">
<h1>🍥 Ninja Rebirth Cloud Admin</h1>
{banner}
<div class="card">
  <div class="grid">
    <div class="stat">Trạng thái Game<b>{"ONLINE" if is_game_up() else "ĐANG BẬT"}</b></div>
    <div class="stat">Tài khoản đăng ký<b>{len(accs)}</b></div>
    <div class="stat">Đăng ký mới<b style="color:{reg_color}">{reg_label}</b></div>
    <div class="stat">RAM Container<b>{mem.get("cgroup_used_mb") or "?"} MB</b></div>
    <div class="stat">Lưu HF gần nhất<b>{html.escape(str(status.get("last_backup_at", "Chưa có")))}</b></div>
  </div>
  <p style="margin-top:14px">
    <a class="btn" href="/gm" target="_blank">🛠️ Mở Web GM (/gm)</a>
    <a class="btn" href="/pay/diag" target="_blank">📊 Xem /pay/diag</a>
    <a class="btn" href="/pay/ping" target="_blank">🏓 /pay/ping</a>
    <a class="btn" href="/pay/gm-logout" style="background:#7f1d1d">🚪 Đăng xuất</a>
  </p>
</div>

<div class="card">
  <h2>🛡️ Khóa tài khoản (Ban) &amp; Kiểm soát đăng ký</h2>
  <form method="POST" action="/pay/admin/toggle-reg" style="margin-bottom:14px">
    <button class="{reg_btn_cls}" type="submit">{reg_btn_text}</button>
  </form>
  <form method="POST" action="/pay/admin/ban" style="display:flex;gap:8px;flex-wrap:wrap">
    <input type="text" name="account" placeholder="Tên tài khoản cần khóa (VD: test1)" required style="min-width:240px">
    <button class="danger" type="submit">⛔ Khóa (Ban) &amp; Đá ngay</button>
  </form>
  <table style="margin-top:12px"><tr><th>Tài khoản đang bị khóa ({len(banned)})</th><th>Thao tác</th></tr>{banned_rows}</table>
</div>

<div class="card">
  <h2>💾 Lưu Save lên Hugging Face khẩn cấp</h2>
  <form method="POST" action="/pay/admin/backup">
    <button class="warn" type="submit">Lưu Save lên HF ngay</button>
  </form>
</div>

<div class="card">
  <h2>🎁 Thêm Giftcode nhanh</h2>
  <form method="POST" action="/pay/admin/giftcode" style="display:flex;gap:8px;flex-wrap:wrap">
    <input type="text" name="code" placeholder="Mã (VD: NARUTO999)" required>
    <input type="number" name="gold" placeholder="Vàng" value="500000" style="width:120px">
    <input type="number" name="diamond" placeholder="Kim cương" value="5000" style="width:120px">
    <button type="submit">Tạo Giftcode</button>
  </form>
  <table style="margin-top:12px"><tr><th>Mã</th><th>Phần thưởng</th></tr>{code_rows}</table>
</div>

<div class="card">
  <h2>👥 Tài khoản mới nhất ({len(accs)})</h2>
  <p>{acc_badges}</p>
</div>
</div></body></html>"""


class ThreadingHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class CloudProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        # Quiet logging to save RAM/IO on Render Free
        pass

    def _send_bytes(self, code, body, content_type="text/plain; charset=utf-8", cache_control="no-cache"):
        etag = '"' + hashlib.md5(body).hexdigest() + '"'
        if self.headers.get("If-None-Match") == etag:
            self.send_response(304)
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", cache_control)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("ETag", etag)
        self.send_header("Cache-Control", cache_control)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def _handle_websocket_tunnel(self):
        """Bidirectional TCP tunnel for WebSocket Upgrade (/rpc) -> 127.0.0.1:GAME_PORT."""
        try:
            upstream = socket.create_connection(("127.0.0.1", GAME_PORT), timeout=10)
            upstream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            upstream.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        except Exception:
            self._send_bytes(503, b"Game server starting...", "text/plain")
            return

        # Forward original HTTP Upgrade request line + headers
        req_lines = [f"{self.command} {self.path} HTTP/1.1"]
        for k, v in self.headers.items():
            req_lines.append(f"{k}: {v}")
        raw_req = ("\r\n".join(req_lines) + "\r\n\r\n").encode("latin-1")
        upstream.sendall(raw_req)

        client_sock = self.connection
        client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        client_sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)

        try:
            sockets = [client_sock, upstream]
            while True:
                rlist, _, elist = select.select(sockets, [], sockets, 60.0)
                if elist:
                    break
                if not rlist:
                    continue
                for s in rlist:
                    data = s.recv(CHUNK_SIZE)
                    if not data:
                        return
                    target = upstream if s is client_sock else client_sock
                    target.sendall(data)
        except Exception:
            pass
        finally:
            try:
                upstream.close()
            except Exception:
                pass
            self.close_connection = True

    def _proxy_http(self, body_override=None):
        if not is_game_up():
            self._send_bytes(503, waiting_html().encode("utf-8"), "text/html; charset=utf-8", "no-store")
            return

        if body_override is not None:
            body = body_override
        else:
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length > 0 else None

        fwd_headers = {}
        for k, v in self.headers.items():
            kl = k.lower()
            if kl in ("connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers", "transfer-encoding", "upgrade"):
                continue
            fwd_headers[k] = v
        fwd_headers["Connection"] = "close"

        conn = http.client.HTTPConnection("127.0.0.1", GAME_PORT, timeout=30)
        try:
            conn.request(self.command, self.path, body=body, headers=fwd_headers)
            resp = conn.getresponse()
            self.send_response(resp.status, resp.reason)
            has_len = False
            for k, v in resp.getheaders():
                kl = k.lower()
                if kl in ("transfer-encoding", "connection", "keep-alive"):
                    continue
                if kl == "content-length":
                    has_len = True
                self.send_header(k, v)
            if has_len:
                self.end_headers()
                while True:
                    chunk = resp.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
            else:
                data = resp.read()
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
        except Exception as e:
            self._send_bytes(502, f"Proxy error: {e}".encode("utf-8"), "text/plain; charset=utf-8", "no-store")
        finally:
            conn.close()

    def _handle_all(self):
        # WebSocket Upgrade check first
        if (self.headers.get("Upgrade") or "").lower() == "websocket":
            return self._handle_websocket_tunnel()

        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        # ---------- /rpc-http/* bridge (native Android HTTPS -> local WS /rpc) ----------
        if path == "/rpc-http/open" and self.command == "POST":
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length > 0:
                self.rfile.read(length)
            if not is_game_up():
                return self._send_bytes(503, b'{"ok":false,"err":"starting"}', "application/json; charset=utf-8", "no-store")
            sid = os.urandom(16).hex()
            sess = HttpWsSession(sid)
            try:
                sess.connect()
            except Exception as e:
                return self._send_bytes(502, json.dumps({"ok": False, "err": str(e)}).encode("utf-8"), "application/json; charset=utf-8", "no-store")
            with HTTP_WS_LOCK:
                HTTP_WS_SESSIONS[sid] = sess
            return self._send_bytes(200, json.dumps({"ok": True, "sid": sid}).encode("utf-8"), "application/json; charset=utf-8", "no-store")

        if path == "/rpc-http/send" and self.command == "POST":
            sid = (qs.get("sid") or [""])[0]
            with HTTP_WS_LOCK:
                sess = HTTP_WS_SESSIONS.get(sid)
            if not sess or sess.closed:
                return self._send_bytes(410, b'{"ok":false,"closed":true}', "application/json; charset=utf-8", "no-store")
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length > 0 else b""
            try:
                if body:
                    # Track account name on Login & enforce live Ban immediately
                    try:
                        pkg = json.loads(body.decode("utf-8", errors="replace"))
                        if isinstance(pkg, dict) and pkg.get("func_name") == "Login":
                            params = pkg.get("params") or []
                            if len(params) >= 1:
                                acc_name = resolve_account_by_uid(params[0])
                                if acc_name:
                                    sess.account = acc_name
                                    if acc_name in load_acl()["banned"]:
                                        sess.close()
                                        err_msg = json.dumps({"func_name": "Login", "error": {"code": 99, "msg": "Tài khoản đã bị khóa!"}})
                                        return self._send_bytes(200, json.dumps({"ok": True, "msgs": [err_msg], "closed": True}).encode("utf-8"), "application/json; charset=utf-8", "no-store")
                    except Exception:
                        pass
                    if sess.account and sess.account in load_acl()["banned"]:
                        sess.close()
                        return self._send_bytes(410, b'{"ok":false,"closed":true}', "application/json; charset=utf-8", "no-store")
                    sess.send_text(body)
                msgs = sess.drain(wait_sec=0.18)
                # Brief extra drain if pushes + response arrive milliseconds apart
                if msgs:
                    time.sleep(0.02)
                    msgs.extend(sess.drain(wait_sec=0.0))
                return self._send_bytes(200, json.dumps({"ok": True, "msgs": msgs, "closed": sess.closed}).encode("utf-8"), "application/json; charset=utf-8", "no-store")
            except Exception as e:
                sess.close()
                return self._send_bytes(410, json.dumps({"ok": False, "closed": True, "err": str(e)}).encode("utf-8"), "application/json; charset=utf-8", "no-store")

        if path == "/rpc-http/poll":
            sid = (qs.get("sid") or [""])[0]
            with HTTP_WS_LOCK:
                sess = HTTP_WS_SESSIONS.get(sid)
            if not sess or sess.closed:
                return self._send_bytes(410, b'{"ok":false,"closed":true}', "application/json; charset=utf-8", "no-store")
            msgs = sess.drain(wait_sec=15.0)
            if msgs:
                time.sleep(0.02)
                msgs.extend(sess.drain(wait_sec=0.0))
            return self._send_bytes(200, json.dumps({"ok": True, "msgs": msgs, "closed": sess.closed}).encode("utf-8"), "application/json; charset=utf-8", "no-store")

        if path == "/rpc-http/close":
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length > 0:
                self.rfile.read(length)
            sid = (qs.get("sid") or [""])[0]
            with HTTP_WS_LOCK:
                sess = HTTP_WS_SESSIONS.get(sid)
            if sess:
                sess.close()
            return self._send_bytes(200, b'{"ok":true}', "application/json; charset=utf-8", "no-store")

        if path == "/auth" and self.command == "POST":
            length = int(self.headers.get("Content-Length", "0") or "0")
            raw_body = self.rfile.read(length) if length > 0 else b""
            api = (qs.get("api") or [""])[0]
            acl = load_acl()
            if api in ("signup", "check_guest_user") and not acl["reg_open"]:
                return self._send_bytes(
                    200,
                    json.dumps({"err_code": 98, "err_msg": "Server tạm đóng đăng ký tài khoản mới!"}, ensure_ascii=False).encode("utf-8"),
                    "application/json; charset=utf-8",
                    "no-store",
                )
            if api == "signin":
                try:
                    params = json.loads(raw_body.decode("utf-8", errors="replace")) if raw_body else []
                    acc_name = str(params[0]).strip() if isinstance(params, list) and params else ""
                    if acc_name and acc_name in acl["banned"]:
                        return self._send_bytes(
                            200,
                            json.dumps({"err_code": 99, "err_msg": "Tài khoản đã bị khóa bởi Admin!"}, ensure_ascii=False).encode("utf-8"),
                            "application/json; charset=utf-8",
                            "no-store",
                        )
                except Exception:
                    pass
            return self._proxy_http(body_override=raw_body)

        if path == "/pay/ping":
            payload = json.dumps(
                {
                    "ok": True,
                    "game_up": is_game_up(),
                    "uptime_sec": int(time.time() - START_TIME),
                }
            ).encode("utf-8")
            return self._send_bytes(200, payload, "application/json; charset=utf-8", "no-store")

        if path == "/pay/diag":
            if not _is_gm_authed(self.headers, qs):
                return self._send_bytes(403, b'{"error":"Unauthorized"}', "application/json; charset=utf-8", "no-store")
            status = {}
            if STATUS_FILE.exists():
                try:
                    status = json.loads(STATUS_FILE.read_text(encoding="utf-8"))
                except Exception:
                    pass
            diag = {
                "ok": True,
                "uptime_sec": int(time.time() - START_TIME),
                "listen_port": LISTEN_PORT,
                "game_port": GAME_PORT,
                "game_up": is_game_up(),
                "acl": load_acl(),
                "memory": read_mem_mb(),
                "save_summary": load_save_summary(),
                "hf_backup": status,
                "logs": {
                    "game": tail_file(LOG_DIR / "game.log", 20),
                    "sync": tail_file(LOG_DIR / "sync.log", 20),
                },
            }
            return self._send_bytes(200, json.dumps(diag, indent=2, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8", "no-store")

        if path == "/pay/admin":
            if not _is_gm_authed(self.headers, qs):
                return self._send_bytes(401, gm_login_html(next_url="/pay/admin").encode("utf-8"), "text/html; charset=utf-8", "no-store")
            return self._send_bytes(200, admin_html().encode("utf-8"), "text/html; charset=utf-8", "no-store")

        if path.startswith("/pay/admin/") and self.command == "POST":
            length = int(self.headers.get("Content-Length", "0") or "0")
            form = urllib.parse.parse_qs(self.rfile.read(length).decode("utf-8", errors="replace"))
            key = (form.get("key") or [""])[0]
            authed = _is_gm_authed(self.headers, qs) or (key and hmac.compare_digest(key, ADMIN_KEY))
            if not authed:
                return self._send_bytes(403, gm_login_html("Sai hoặc thiếu Admin Key!", next_url="/pay/admin").encode("utf-8"), "text/html; charset=utf-8", "no-store")

            if path == "/pay/admin/backup":
                r = subprocess.run(["python3", "/app/backup_sync.py", "backup-save", str(SAVE_FILE), "--force"], capture_output=True, text=True)
                msg = "Đã lưu Save lên Hugging Face thành công!" if r.returncode == 0 else f"Lỗi lưu: {r.stdout} {r.stderr}"
                return self._send_bytes(200, admin_html(msg).encode("utf-8"), "text/html; charset=utf-8", "no-store")

            if path == "/pay/admin/toggle-reg":
                acl = load_acl()
                acl["reg_open"] = not acl["reg_open"]
                save_acl(acl)
                msg = "Đã MỞ đăng ký tài khoản mới!" if acl["reg_open"] else "Đã ĐÓNG đăng ký tài khoản mới (không ai tự tạo acc mới được)!"
                return self._send_bytes(200, admin_html(msg).encode("utf-8"), "text/html; charset=utf-8", "no-store")

            if path == "/pay/admin/ban":
                acc = (form.get("account") or [""])[0].strip()
                if not acc:
                    return self._send_bytes(200, admin_html("Thiếu tên tài khoản!").encode("utf-8"), "text/html; charset=utf-8", "no-store")
                acl = load_acl()
                if acc not in acl["banned"]:
                    acl["banned"].append(acc)
                    save_acl(acl)
                kicked = kick_account_sessions(acc)
                return self._send_bytes(200, admin_html(f"Đã KHÓA tài khoản '{acc}' (đá {kicked} phiên đang online)!").encode("utf-8"), "text/html; charset=utf-8", "no-store")

            if path == "/pay/admin/unban":
                acc = (form.get("account") or [""])[0].strip()
                acl = load_acl()
                acl["banned"] = [x for x in acl["banned"] if x != acc]
                save_acl(acl)
                return self._send_bytes(200, admin_html(f"Đã MỞ KHÓA tài khoản '{acc}'!").encode("utf-8"), "text/html; charset=utf-8", "no-store")

            if path == "/pay/admin/giftcode":
                code = (form.get("code") or [""])[0].strip().upper()
                gold = int((form.get("gold") or ["0"])[0] or "0")
                diamond = int((form.get("diamond") or ["0"])[0] or "0")
                if code:
                    codes = {}
                    if GIFTCODE_FILE.exists():
                        try:
                            codes = json.loads(GIFTCODE_FILE.read_text(encoding="utf-8"))
                        except Exception:
                            codes = {}
                    items = []
                    if diamond > 0:
                        items.append({"type": 4, "item_id": 0, "amount": diamond})
                    if gold > 0:
                        items.append({"type": 3, "item_id": 0, "amount": gold})
                    codes[code] = {"once": True, "items": items}
                    GIFTCODE_FILE.write_text(json.dumps(codes, indent=2, ensure_ascii=False), encoding="utf-8")
                    return self._send_bytes(200, admin_html(f"Đã thêm Giftcode {code} (Vàng: {gold}, KC: {diamond})!").encode("utf-8"), "text/html; charset=utf-8", "no-store")
                return self._send_bytes(200, admin_html("Thiếu mã giftcode!").encode("utf-8"), "text/html; charset=utf-8", "no-store")

        if path == "/pay/gm-logout":
            body = b'<html><head><meta http-equiv="refresh" content="0;url=/pay/admin"></head><body></body></html>'
            self.send_response(302)
            self.send_header("Location", "/pay/admin")
            self.send_header("Set-Cookie", "nr_gm_auth=; Path=/; HttpOnly; Max-Age=0; SameSite=Lax")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if path == "/pay/gm-login" and self.command == "POST":
            length = int(self.headers.get("Content-Length", "0") or "0")
            form = urllib.parse.parse_qs(self.rfile.read(length).decode("utf-8", errors="replace"))
            key = (form.get("key") or [""])[0]
            next_url = (form.get("next") or ["/gm"])[0]
            if not (next_url.startswith("/") and not next_url.startswith("//")):
                next_url = "/gm"
            if not hmac.compare_digest(key, ADMIN_KEY):
                return self._send_bytes(403, gm_login_html("Sai Admin Key!", next_url=next_url).encode("utf-8"), "text/html; charset=utf-8", "no-store")
            token = _gm_auth_token()
            body = f'<html><head><meta http-equiv="refresh" content="0;url={html.escape(next_url)}"></head><body></body></html>'.encode("utf-8")
            self.send_response(302)
            self.send_header("Location", next_url)
            self.send_header("Set-Cookie", f"nr_gm_auth={token}; Path=/; HttpOnly; Max-Age=604800; SameSite=Lax")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if path == "/gm" or path.startswith("/gm/") or path == "/solo" or path.startswith("/solo/"):
            if not _is_gm_authed(self.headers, qs):
                if path in ("/gm", "/gm/", "/solo", "/solo/"):
                    return self._send_bytes(401, gm_login_html(next_url=path).encode("utf-8"), "text/html; charset=utf-8", "no-store")
                return self._send_bytes(403, b'{"error":"Unauthorized"}', "application/json; charset=utf-8", "no-store")
            return self._proxy_http()

        if path == "/":
            if not is_game_up():
                return self._send_bytes(503, waiting_html().encode("utf-8"), "text/html; charset=utf-8", "no-store")
            home = """<!doctype html><html lang="vi"><head><meta charset="utf-8"><title>Ninja Rebirth Cloud</title>
<style>body{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}
.box{background:#1e293b;padding:28px 36px;border-radius:14px;text-align:center}</style></head>
<body><div class="box"><h2>🍥 Ninja Rebirth Cloud đang hoạt động!</h2></div></body></html>"""
            return self._send_bytes(200, home.encode("utf-8"), "text/html; charset=utf-8", "public, max-age=30")

        return self._proxy_http()

    def do_GET(self):
        self._handle_all()

    def do_POST(self):
        self._handle_all()

    def do_PUT(self):
        self._handle_all()

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "*")
        self.send_header("Content-Length", "0")
        self.end_headers()


def keepalive_loop():
    ext_url = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
    while True:
        time.sleep(240)
        targets = [f"http://127.0.0.1:{LISTEN_PORT}/pay/ping"]
        if ext_url:
            targets.append(f"{ext_url}/pay/ping")
        for u in targets:
            try:
                urllib.request.urlopen(u, timeout=10).read()
            except Exception:
                pass


def main():
    threading.Thread(target=keepalive_loop, daemon=True).start()
    threading.Thread(target=_gc_http_ws_loop, daemon=True).start()
    srv = ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), CloudProxyHandler)
    print(f"[cloud_proxy] Listening on 0.0.0.0:{LISTEN_PORT} -> 127.0.0.1:{GAME_PORT}")
    srv.serve_forever()


if __name__ == "__main__":
    main()
