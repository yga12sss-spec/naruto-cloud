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

import hashlib
import html
import http.client
import json
import os
import select
import socket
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
LOG_DIR = Path("/tmp/naruto_logs")
STATUS_FILE = LOG_DIR / "backup_status.json"
ADMIN_KEY = os.environ.get("ADMIN_KEY", "naruto2026")
START_TIME = time.time()
CHUNK_SIZE = 65536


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


def admin_html(msg=""):
    summary = load_save_summary()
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
    acc_badges = " ".join(f"<code>{html.escape(a)}</code>" for a in accs[-30:]) or "<i>Chưa có</i>"
    code_rows = "".join(
        f"<tr><td><b>{html.escape(k)}</b></td><td><code>{html.escape(json.dumps(v, ensure_ascii=False)[:120])}</code></td></tr>"
        for k, v in codes.items()
    ) or "<tr><td colspan=2>Chưa có giftcode</td></tr>"
    banner = f'<div class="msg">{html.escape(msg)}</div>' if msg else ""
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
a.btn{{display:inline-block;padding:8px 14px;background:#334155;color:#fff;text-decoration:none;border-radius:8px;margin-right:8px}}
.msg{{background:#065f46;color:#d1fae5;padding:10px 14px;border-radius:8px;margin-bottom:14px}}
table{{width:100%;border-collapse:collapse}}td,th{{border-bottom:1px solid #334155;padding:8px;text-align:left;font-size:13px}}
code{{background:#0f172a;padding:2px 6px;border-radius:4px;font-size:12px}}
</style></head><body><div class="wrap">
<h1>🍥 Ninja Rebirth Cloud Admin</h1>
{banner}
<div class="card">
  <div class="grid">
    <div class="stat">Trạng thái Game<b>{"ONLINE" if is_game_up() else "ĐANG BẬT"}</b></div>
    <div class="stat">Tài khoản đăng ký<b>{len(accs)}</b></div>
    <div class="stat">RAM Container<b>{mem.get("cgroup_used_mb") or "?"} MB</b></div>
    <div class="stat">Lưu HF gần nhất<b>{html.escape(str(status.get("last_backup_at", "Chưa có")))}</b></div>
  </div>
  <p style="margin-top:14px">
    <a class="btn" href="/gm" target="_blank">🛠️ Mở Web GM (/gm)</a>
    <a class="btn" href="/pay/diag" target="_blank">📊 Xem /pay/diag</a>
    <a class="btn" href="/pay/ping" target="_blank">🏓 /pay/ping</a>
  </p>
</div>

<div class="card">
  <h2>💾 Lưu Save lên Hugging Face khẩn cấp</h2>
  <form method="POST" action="/pay/admin/backup">
    <input type="password" name="key" placeholder="Admin key" value="" required>
    <button class="warn" type="submit">Lưu Save lên HF ngay</button>
  </form>
</div>

<div class="card">
  <h2>🎁 Thêm Giftcode nhanh</h2>
  <form method="POST" action="/pay/admin/giftcode" style="display:flex;gap:8px;flex-wrap:wrap">
    <input type="password" name="key" placeholder="Admin key" required>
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

    def _proxy_http(self):
        if not is_game_up():
            self._send_bytes(503, waiting_html().encode("utf-8"), "text/html; charset=utf-8", "no-store")
            return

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
            return self._send_bytes(200, admin_html().encode("utf-8"), "text/html; charset=utf-8", "no-store")

        if path == "/pay/admin/backup" and self.command == "POST":
            length = int(self.headers.get("Content-Length", "0") or "0")
            form = urllib.parse.parse_qs(self.rfile.read(length).decode("utf-8", errors="replace"))
            key = (form.get("key") or [""])[0]
            if key != ADMIN_KEY:
                return self._send_bytes(403, admin_html("Sai Admin Key!").encode("utf-8"), "text/html; charset=utf-8", "no-store")
            r = subprocess.run(["python3", "/app/backup_sync.py", "backup-save", str(SAVE_FILE), "--force"], capture_output=True, text=True)
            msg = "Đã lưu Save lên Hugging Face thành công!" if r.returncode == 0 else f"Lỗi lưu: {r.stdout} {r.stderr}"
            return self._send_bytes(200, admin_html(msg).encode("utf-8"), "text/html; charset=utf-8", "no-store")

        if path == "/pay/admin/giftcode" and self.command == "POST":
            length = int(self.headers.get("Content-Length", "0") or "0")
            form = urllib.parse.parse_qs(self.rfile.read(length).decode("utf-8", errors="replace"))
            key = (form.get("key") or [""])[0]
            if key != ADMIN_KEY:
                return self._send_bytes(403, admin_html("Sai Admin Key!").encode("utf-8"), "text/html; charset=utf-8", "no-store")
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
                codes[code] = {"gold": gold, "diamond": diamond}
                GIFTCODE_FILE.write_text(json.dumps(codes, indent=2, ensure_ascii=False), encoding="utf-8")
                return self._send_bytes(200, admin_html(f"Đã thêm Giftcode {code} (Vàng: {gold}, KC: {diamond})!").encode("utf-8"), "text/html; charset=utf-8", "no-store")
            return self._send_bytes(200, admin_html("Thiếu mã giftcode!").encode("utf-8"), "text/html; charset=utf-8", "no-store")

        if path == "/":
            if not is_game_up():
                return self._send_bytes(503, waiting_html().encode("utf-8"), "text/html; charset=utf-8", "no-store")
            home = f"""<!doctype html><html lang="vi"><head><meta charset="utf-8"><title>Ninja Rebirth Cloud</title>
<style>body{{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}}
.box{{background:#1e293b;padding:28px 36px;border-radius:14px;text-align:center}}a{{color:#38bdf8;margin:0 8px}}</style></head>
<body><div class="box"><h2>🍥 Ninja Rebirth Cloud đang hoạt động!</h2>
<p><a href="/pay/admin">Admin Panel</a> | <a href="/gm">Web GM</a> | <a href="/pay/diag">Diagnostics</a></p></div></body></html>"""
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
    srv = ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), CloudProxyHandler)
    print(f"[cloud_proxy] Listening on 0.0.0.0:{LISTEN_PORT} -> 127.0.0.1:{GAME_PORT}")
    srv.serve_forever()


if __name__ == "__main__":
    main()
