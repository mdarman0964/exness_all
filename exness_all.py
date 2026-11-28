#!/usr/bin/env python3
"""Exness API বট (M96 সংস্করণ): ড্যাশবোর্ড, চার্ট, অ্যাকাউন্ট ও পজিশন দেখা, হাতে অর্ডার দেওয়া (market / limit / stop), মোড (off / live)।
একটাই স্ট্র্যাটেজি: VAH/VAL Breakout (M5), run_strategies() থেকে ডাকা হয় (worker প্রতি Refresh-এ)।
M96 বদল: প্রোফাইল আগের ৯৬টি বন্ধ M5 ক্যান্ডেল (৪৮০ মিনিট = ৮ ঘণ্টা) থেকে, ২৪ বিন, ৭০% ভ্যালু এরিয়া;
বাফার: সিগন্যাল M5 ক্যান্ডেলের Close VAH/VAL থেকে কমপক্ষে $০.৫ বাইরে হতে হবে (s2_buffer = ০.৫);
ট্রেন্ড M5 Close বনাম SMA50 (M5)। ব্যাকটেস্ট (নিউইয়র্ক সেশন, একই CSV): ৬৯৫ ট্রেড, +$১,০৫০.৫৬ (+১০.৫১%), PF ১.৩৯।
মূল বট EXNESS-ALGO থেকে নেওয়া; শুধু প্রোফাইল/ট্রেন্ডের উৎস বদলানো হয়েছে, বাকি সব একই।"""
import base64, csv, dataclasses, hashlib, hmac, json, os, socket, ssl, struct, sys, threading, time, uuid
import urllib.request, urllib.error
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from urllib.parse import parse_qs, quote, urlparse
import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
# ---- ক্লাউড (Railway) সেটিংস: সবই environment variable থেকে; কিছু না দিলে আগের মতো শুধু নিজের কম্পিউটারে (127.0.0.1) চলে
DATA = os.environ.get("DATA_DIR") or HERE          # settings/ইতিহাস/কী ফাইল এখানে থাকে (Railway-তে Volume-এর পথ, যেমন /data)
os.makedirs(DATA, exist_ok=True)
PORT = int(os.environ.get("PORT") or os.environ.get("DASH_PORT") or "8080")
HOST = os.environ.get("DASH_HOST") or ("0.0.0.0" if os.environ.get("PORT") else "127.0.0.1")
PUBLIC = HOST not in ("127.0.0.1", "localhost")    # বাইরে থেকে খোলা যায় কি না
AUTH_PW = os.environ.get("DASH_PASSWORD", "")      # ড্যাশবোর্ডের পাসওয়ার্ড (বাইরে খুললে বাধ্যতামূলক, কমপক্ষে ৮ অক্ষর)
SET_FILE = os.path.join(DATA, "settings.json")
KEY_FILE = os.path.join(DATA, "exn_private.pem")
DAY_FILE = os.path.join(DATA, "bot_state.json")

DEFAULTS = {"base_url": "", "api_key": "", "account_id": "", "instrument": "XAUUSD",
            "private_key_file": KEY_FILE,
            "mode": "off", "contract": 100.0, "tf": "M5", "strategy_on": False, "lot": 0.01,
            "tg_on": False, "tg_token": "", "tg_chat": "",
            "s2_start": 12, "s2_end": 17, "s2_sl": 8.0, "s2_rr": 3.0, "s2_trail_start": 8.0, "s2_trail_dist": 4.0,
            "s2_max_spread": 1.0, "s2_lookback": 96, "s2_bins": 24, "s2_sma": 50, "s2_trail_on": True, "s2_buffer": 0.5,
            "s2_profile_src": "m5", "s2_m1_minutes": 480,
            "trade_side": "both",
            # সেফটি সীমা (০ = বন্ধ)। সেটিংস পেজ থেকে বদলানো যায়
            "sf_daily_loss_pct": 3.0, "sf_max_trades_day": 10, "sf_max_errors": 10, "sf_max_lot": 1.0,
            "ws_fallback": True,
            # সাপ্তাহিক বন্ধ: এই সময়ে Exness API-তে কোনো রিকোয়েস্ট (REST/WebSocket) যায় না
            "wk_on": True, "wk_tz": 4.0, "wk_close_dow": 4, "wk_close_hm": "23:59", "wk_open_dow": 0, "wk_open_hm": "02:50"}
UA = "exness-bot/1.0"   # সৎ পরিচয়: ব্রাউজারের ভান করা হয় না
POLL = 1.0   # API রিকুয়েস্ট ব্যবধান (সেকেন্ড): ১ বা তার কম, সেটিংসে আর দেখানো হয় না
ENV_MAP = (("base_url", "EXN_BASE_URL"), ("api_key", "EXN_API_KEY"), ("account_id", "EXN_ACCOUNT_ID"),
           ("instrument", "EXN_INSTRUMENT"), ("private_key_file", "EXN_PRIVATE_KEY_FILE"))

LOCK = threading.Lock()
STATE = {"updated": None, "error": None, "is_demo": None, "account": None, "positions": [], "orders": 0,
         "price": None, "spread": None, "signal": None, "info": "", "s2lv": None, "bar": None, "history": [],
         "log": [], "mode": "off", "start_equity": None, "pending": [], "acc_info": None, "deals": [], "events": [], "strategy": {"on": False, "name": "", "live": False}, "limits": None, "api_used": 0, "api_rps": 0, "api_rpm": 0,
         "trade": {"positions": [], "plan": None}}


def write_private(path, text):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)
    os.chmod(path, 0o600)


def load_settings():
    c = dict(DEFAULTS)
    if os.path.exists(SET_FILE):
        try:
            saved = json.load(open(SET_FILE))
            for k, v in saved.items():
                if k in c and v is not None:
                    c[k] = v
            if c.get("mode") not in ("off", "live"):   # পুরনো dry মোড বাদ
                c["mode"] = "off"
            if "b_sl_type" not in saved:   # নতুন সংস্করণে প্রথমবার: B-র ট্রেইলিং বন্ধ, SL স্থির ২%
                c["b_trail_on"] = "off"
                write_private(SET_FILE, json.dumps(c, indent=1))
        except (OSError, ValueError):
            pass
    else:
        for k, e in ENV_MAP:
            if os.environ.get(e):
                c[k] = os.environ[e].strip()
        write_private(SET_FILE, json.dumps(c, indent=1))
    return c


CFG = load_settings()
CFG_VER = 0


def _redact(text):
    """লগে API key বা Telegram token যেন কখনো পুরো না যায় (যেমন Telegram এররের URL-এ token থাকে)।"""
    text = str(text)
    for k in ("api_key", "tg_token"):
        v = str(CFG.get(k) or "")
        if len(v) >= 8:
            text = text.replace(v, "••••" + v[-4:])
    return text


def log(msg):
    line = f"{datetime.now(timezone.utc):%H:%M:%S} {_redact(msg)}"
    print(line, flush=True)
    with LOCK:
        STATE["log"] = ([line] + STATE["log"])[:60]


# ------------------------------------------------------------------ API ক্লায়েন্ট
def b64u(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def load_private_key(path):
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import load_pem_private_key
    raw = open(path, "rb").read().strip()
    if raw.startswith(b"-----BEGIN"):
        return load_pem_private_key(raw, password=None)
    txt = raw.decode().strip()
    try:
        seed = bytes.fromhex(txt)
    except ValueError:
        seed = base64.urlsafe_b64decode(txt + "=" * (-len(txt) % 4))
    if len(seed) != 32:
        raise ValueError("প্রাইভেট কী সিড ৩২ বাইট হতে হবে (অথবা PEM দাও)")
    return Ed25519PrivateKey.from_private_bytes(seed)


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S+00:00")


def parse_t(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def candle_row(c):
    b, a = c["bid"], c["ask"]
    return (parse_t(c["time"]), b["open"], b["high"], b["low"], b["close"],
            c.get("volume", 0), round(a["open"] - b["open"], 5))


import collections as _co
REQ_LOG = _co.deque(maxlen=20000)


def req_count(window):
    cut = time.time() - window
    return sum(1 for t in list(REQ_LOG) if t >= cut)


# ------------------------------------------------------------------ বারবার 401 হলে নিজে থেকে থামা
# ১ মিনিটে ৫টার বেশি 401 এলে ৫ মিনিট কোনো রিকোয়েস্ট পাঠানো হয় না, লগে সতর্কতা আর Telegram-এ খবর।
AUTH401 = _co.deque(maxlen=50)
AUTH_MAX, AUTH_WIN, AUTH_BLOCK = 5, 60, 300
AUTH_BLOCK_UNTIL = [0.0]
AUTH_TG = [0.0]


def auth_note_401():
    now = time.time()
    AUTH401.append(now)
    recent = sum(1 for t in AUTH401 if now - t <= AUTH_WIN)
    if recent > AUTH_MAX and now >= AUTH_BLOCK_UNTIL[0]:
        AUTH_BLOCK_UNTIL[0] = now + AUTH_BLOCK
        log(f"⚠️ ১ মিনিটে {recent}টা 401! API key, সাইনিং বা ফোনের ঘড়ির সময় দেখো। {AUTH_BLOCK // 60} মিনিট কোনো রিকোয়েস্ট পাঠানো হবে না")
        if now - AUTH_TG[0] > 600:
            AUTH_TG[0] = now
            tg_notify(dict(CFG), f"⚠️ বারবার 401 (১ মিনিটে {recent}টা)। API রিকোয়েস্ট {AUTH_BLOCK // 60} মিনিটের জন্য থামানো হয়েছে।\n"
                                 "API key, সাইনিং বা ঘড়ির সময় যাচাই করো।")


# ------------------------------------------------------------------ WebSocket ফলব্যাক (REST 401 দিলে)
def exn_headers(key, sk, method, full, data=b"", idem=""):
    ts = int(time.time() * 1000)
    payload = json.dumps({
        "api_key": key, "idempotency_key": idem, "timestamp": ts, "sign_version": 1,
        "method": method, "path": full, "body_hash": b64u(hashlib.sha256(data).digest())},
        separators=(",", ":")).encode()
    return {"EXN-API-KEY": key, "EXN-IDEMPOTENCY-KEY": idem, "EXN-TIMESTAMP": str(ts),
            "EXN-SIGN-VERSION": "1", "EXN-DATA": b64u(payload), "EXN-SIGN": b64u(sk.sign(payload)),
            "User-Agent": UA}


class MiniWS:
    """শুধু stdlib দিয়ে ছোট WebSocket ক্লায়েন্ট (RFC 6455): handshake, ping/pong, টেক্সট মেসেজ।"""
    def __init__(self, base, path, headers, timeout=5):
        u = urlparse(base)
        tls = u.scheme == "https"
        host = u.hostname
        port = u.port or (443 if tls else 80)
        s = socket.create_connection((host, port), timeout=15)
        if tls:
            s = ssl.create_default_context().wrap_socket(s, server_hostname=host)
        key = base64.b64encode(os.urandom(16)).decode()
        lines = [f"GET {path} HTTP/1.1", f"Host: {u.netloc}", "Upgrade: websocket", "Connection: Upgrade",
                 f"Sec-WebSocket-Key: {key}", "Sec-WebSocket-Version: 13"] + [f"{k}: {v}" for k, v in headers.items()]
        s.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
        buf = b""
        while b"\r\n\r\n" not in buf and len(buf) < 65536:
            ch = s.recv(4096)
            if not ch:
                break
            buf += ch
        head, _, rest = buf.partition(b"\r\n\r\n")
        first = head.split(b"\r\n")[0].decode(errors="ignore")
        if " 101" not in first:
            s.close()
            raise RuntimeError(f"WS handshake ব্যর্থ: {first} {rest[:200].decode(errors='ignore')}")
        self.s = s; self.buf = rest; self.lock = threading.Lock(); self.last_rx = time.time()
        s.settimeout(timeout)

    def _read(self, n):
        while len(self.buf) < n:
            ch = self.s.recv(65536)
            if not ch:
                raise ConnectionError("WS সংযোগ বন্ধ")
            self.buf += ch
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def send(self, op, data=b""):
        n = len(data)
        hdr = bytearray([0x80 | op])
        if n < 126:
            hdr.append(0x80 | n)
        elif n < 65536:
            hdr.append(0x80 | 126); hdr += struct.pack(">H", n)
        else:
            hdr.append(0x80 | 127); hdr += struct.pack(">Q", n)
        mask = os.urandom(4)
        body = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        with self.lock:
            self.s.sendall(bytes(hdr) + mask + body)

    def recv(self):
        """একটা পূর্ণ টেক্সট মেসেজ দেয়। ping-এর উত্তর নিজেই দেয়। টাইমআউটে socket.timeout ওঠে।"""
        msg = b""
        while True:
            b1, b2 = self._read(2)
            fin, op, n = b1 & 0x80, b1 & 0x0F, b2 & 0x7F
            if n == 126:
                n = struct.unpack(">H", self._read(2))[0]
            elif n == 127:
                n = struct.unpack(">Q", self._read(8))[0]
            mk = self._read(4) if b2 & 0x80 else None
            d = self._read(n) if n else b""
            if mk:
                d = bytes(b ^ mk[i % 4] for i, b in enumerate(d))
            self.last_rx = time.time()
            if op == 9:
                self.send(10, d); continue
            if op == 10:
                return ""
            if op == 8:
                raise ConnectionError("WS সার্ভার বন্ধ করেছে")
            msg += d
            if fin:
                return msg.decode(errors="ignore")

    def close(self):
        try:
            self.send(8, b"")
        except Exception:
            pass
        try:
            self.s.close()
        except Exception:
            pass


class LiveHub:
    """/ws/ticks থেকে লাইভ ক্যান্ডেল বানায়, /ws/events থেকে snapshot আর account_state রাখে।
    REST candles/snapshot 401 দিলে Api এখান থেকে ডাটা নেয়।"""
    def __init__(self, api, sig):
        self.api = api; self.sig = sig
        self.lock = threading.Lock(); self.stop_ev = threading.Event()
        self.snap = None
        self.bars = {tf: {} for tf in TF_MIN}   # tf -> {শুরুর epoch: [বিড o,h,l,c, আস্ক o,h,l,c, টিক সংখ্যা]}
        self.tst = {}; self.est = {}; self.n_ticks = 0

    def start(self):
        acc = self.api.acc
        for name, path, subs, fn, st in (
                ("ticks", f"/v1/server-events/accounts/{acc}/ws/ticks",
                 [{"event": "ticks", "instruments": [self.api.inst]}], self._on_tick, self.tst),
                ("events", f"/v1/server-events/accounts/{acc}/ws/events",
                 [{"event": "transactions"}, {"event": "account_state"}], self._on_event, self.est)):
            threading.Thread(target=self._stream, args=(name, path, subs, fn, st), daemon=True).start()

    def stop(self):
        self.stop_ev.set()

    def _stream(self, name, path, subs, on_msg, st):
        back = 2
        while not self.stop_ev.is_set():
            if market_pause(CFG):          # বন্ধের সময় নতুন WebSocket সংযোগও নয়
                self.stop_ev.wait(30); continue
            ws = None; quick = False
            try:
                ws = MiniWS(self.api.base, path, exn_headers(self.api.key, self.api.sk, "GET", path))
                if name == "events":
                    with self.lock:
                        self.snap = None
                for i, sub in enumerate(subs):
                    ws.send(1, json.dumps({"id": f"{name}-{i}", "subscribe": sub}).encode())
                st["conn"] = True; st["rx"] = ws.last_rx
                if st.get("err") is not None or not st.get("seen"):
                    log(f"WS {name} সংযুক্ত"); st["seen"] = True
                st["err"] = None; back = 2; idle = 0
                while not self.stop_ev.is_set():
                    try:
                        m = ws.recv()
                    except (socket.timeout, TimeoutError):
                        idle += 1
                        if idle >= 12:
                            raise ConnectionError("৬০ সেকেন্ড কোনো ডাটা নেই")
                        ws.send(9, b"p"); continue
                    idle = 0; st["rx"] = ws.last_rx
                    if not m:
                        continue
                    try:
                        js = json.loads(m)
                    except ValueError:
                        continue
                    if isinstance(js, dict) and on_msg(js) == "reconnect":
                        quick = True
                        break
            except Exception as e:
                msg = str(e)[:160]
                if msg != st.get("err"):
                    log(f"WS {name} ত্রুটি: {msg}")
                st["err"] = msg
            finally:
                st["conn"] = False
                if ws is not None:
                    ws.close()
            self.stop_ev.wait(0.3 if quick else back); back = min(back * 2, 30)

    # ---- টিক -> ক্যান্ডেল
    def _on_tick(self, js):
        t = js if "bid" in js else (js.get("payload") or js.get("tick") or js.get("data") or {})
        if not isinstance(t, dict) or "bid" not in t or "ask" not in t:
            return
        if t.get("instrument") and t["instrument"] != self.api.inst:
            return
        try:
            bid = float(t["bid"]); ask = float(t["ask"])
            ts = parse_t(t["timestamp"]).timestamp() if t.get("timestamp") else time.time()
        except (ValueError, TypeError):
            return
        with self.lock:
            self.n_ticks += 1
            for tf, m in TF_MIN.items():
                sec = m * 60; k = int(ts // sec * sec); d = self.bars[tf]; b = d.get(k)
                if b is None:
                    d[k] = [bid, bid, bid, bid, ask, ask, ask, ask, 1]
                    if len(d) > 800:
                        del d[min(d)]
                else:
                    b[1] = max(b[1], bid); b[2] = min(b[2], bid); b[3] = bid
                    b[5] = max(b[5], ask); b[6] = min(b[6], ask); b[7] = ask; b[8] += 1

    def has_ticks(self):
        return self.n_ticks > 0 and bool(self.tst.get("conn"))

    def candles(self, tf, frm, to=None, count=None):
        with self.lock:
            items = sorted(self.bars[tf].items())
        out = []
        for k, b in items:
            out.append({"time": iso(datetime.fromtimestamp(k, timezone.utc)),
                        "bid": {"open": b[0], "high": b[1], "low": b[2], "close": b[3]},
                        "ask": {"open": b[4], "high": b[5], "low": b[6], "close": b[7]}, "volume": b[8], "_k": k})
        f = frm.timestamp()
        if count is not None and count < 0:
            out = [c for c in out if c["_k"] < f][count:]
        elif count is not None:
            out = [c for c in out if c["_k"] >= f][:count]
        else:
            e = to.timestamp() if to is not None else float("inf")
            out = [c for c in out if f <= c["_k"] < e]
        for c in out:
            del c["_k"]
        return out

    # ---- events -> snapshot
    def _on_event(self, js):
        et = js.get("event_type")
        if et == "trading_state_snapshot":
            with self.lock:
                self.snap = js.get("payload") or {}
        elif et == "account_state_event":
            a = ((js.get("payload") or {}).get("account_state")) or {}
            with self.lock:
                if self.snap is not None:
                    self.snap.setdefault("account_state", {}).update(a)
        elif et == "transaction_event":
            return "reconnect"   # স্পেক: নতুন সংযোগের snapshot-ই বেসলাইন

    def fresh_snapshot(self):
        with self.lock:
            ok = self.snap is not None and self.est.get("conn") and time.time() - self.est.get("rx", 0) < 15
            return json.loads(json.dumps(self.snap)) if ok else None


class Api:
    def __init__(self, c):
        self.base = str(c["base_url"]).strip().rstrip("/")
        self.key = str(c["api_key"]).strip()
        self.acc = str(c["account_id"]).strip()
        self.inst = str(c["instrument"]).strip()
        self.sk = load_private_key(c["private_key_file"])
        self.hub = None; self.cool = {}; self.warned = {}

    def request(self, method, path, query=None, body=None, idem="", retries=3):
        qs = "&".join(f"{k}={quote(str(v), safe='')}" for k, v in (query or {}).items())
        full = path + ("?" + qs if qs else "")
        data = json.dumps(body, separators=(",", ":")).encode() if body is not None else b""
        rp = market_pause(CFG)
        if rp:
            raise RuntimeError(f"সাপ্তাহিক বন্ধ: {pause_text(CFG, rp)} পর্যন্ত API রিকোয়েস্ট পাঠানো হয় না")
        for attempt in range(retries):
            left = AUTH_BLOCK_UNTIL[0] - time.time()
            if left > 0:
                raise RuntimeError(f"HTTP 401 {method} {path}: বারবার 401 আসায় রিকোয়েস্ট থামানো আছে (আরও {int(left)} সেকেন্ড)")
            REQ_LOG.append(time.time())
            ts = int(time.time() * 1000)
            payload = json.dumps({
                "api_key": self.key, "idempotency_key": idem, "timestamp": ts, "sign_version": 1,
                "method": method, "path": full, "body_hash": b64u(hashlib.sha256(data).digest())},
                separators=(",", ":")).encode()
            headers = {"EXN-API-KEY": self.key, "EXN-IDEMPOTENCY-KEY": idem, "EXN-TIMESTAMP": str(ts),
                       "EXN-SIGN-VERSION": "1", "EXN-DATA": b64u(payload), "EXN-SIGN": b64u(self.sk.sign(payload)),
                       "User-Agent": UA}
            if body is not None:
                headers["Content-Type"] = "application/json"
            req = urllib.request.Request(self.base + full, data=data if body is not None else None,
                                         headers=headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=20) as r:
                    txt = r.read().decode()
                    return json.loads(txt) if txt else {}
            except urllib.error.HTTPError as e:
                txt = e.read().decode(errors="ignore")
                if e.code == 401:
                    auth_note_401()
                if e.code in (429, 503) and attempt < retries - 1:
                    time.sleep(1.5 * (attempt + 1)); continue
                if e.code == 401 and method == "GET" and attempt < 1 and retries > 1 and time.time() >= AUTH_BLOCK_UNTIL[0]:
                    time.sleep(0.7); continue   # মাঝেমধ্যে আসা ভুয়া 401-এর জন্য একবার আবার চেষ্টা
                raise RuntimeError(f"HTTP {e.code} {method} {path}: {txt[:300]}")
            except urllib.error.URLError as e:
                if attempt < retries - 1:
                    time.sleep(1.5); continue
                raise RuntimeError(f"নেটওয়ার্ক সমস্যা: {e}")
            except (TimeoutError, OSError) as e:   # উত্তর পড়ার সময় টাইমআউট/সংযোগ কাটা (idempotency key থাকায় আবার পাঠানো নিরাপদ)
                if attempt < retries - 1:
                    time.sleep(1.5); continue
                raise RuntimeError(f"নেটওয়ার্ক সমস্যা (পড়তে টাইমআউট): {e}")

    def account(self):
        return self.request("GET", f"/v1/configuration/accounts/{self.acc}/account")

    def conditions(self):
        return self.request("GET", f"/v1/configuration/accounts/{self.acc}/instruments/{self.inst}/conditions")

    def limits(self):
        return self.request("GET", f"/v1/configuration/accounts/{self.acc}/limits")

    def _cooling(self, name):
        return time.time() < self.cool.get(name, 0)

    def _fallback_used(self, name, why):
        self.cool[name] = time.time() + 30          # ৩০ সেকেন্ড REST বাদ, তারপর আবার চেষ্টা
        if time.time() - self.warned.get(name, 0) > 60:
            self.warned[name] = time.time(); log(f"{name}: REST 401, WebSocket থেকে নেওয়া হচ্ছে ({why})")

    def snapshot(self):
        h = self.hub
        if h is not None and self._cooling("snapshot"):
            s = h.fresh_snapshot()
            if s is not None:
                return s
        try:
            return self.request("GET", f"/v1/trading/accounts/{self.acc}/snapshot")
        except RuntimeError as e:
            if h is not None and "HTTP 401" in str(e):
                s = h.fresh_snapshot()
                if s is not None:
                    self._fallback_used("snapshot", "/ws/events")
                    return s
            raise

    def candles(self, tf, frm, to=None, count=None):
        q = {"instrument": self.inst, "timeframe": tf, "price_type": "both", "from": iso(frm)}
        if to is not None:
            q["to"] = iso(to)
        if count is not None:
            q["count"] = count
        h = self.hub
        if h is not None and self._cooling("candles"):
            return h.candles(tf, frm, to, count)
        try:
            return self.request("GET", f"/v1/market-data/accounts/{self.acc}/candles", q).get("candles", [])
        except RuntimeError as e:
            if h is not None and "HTTP 401" in str(e) and h.has_ticks():
                self._fallback_used("candles", "/ws/ticks থেকে বানানো ক্যান্ডেল")
                return h.candles(tf, frm, to, count)
            raise

    def place_pending(self, side, typ, volume, price, sl=None, tp=None):
        """POST /orders: typ = limit | stop। SL/TP দিলে অর্ডারের সাথে বসে।"""
        body = {"instrument": self.inst, "side": side, "type": typ, "volume": volume, "price": price,
                "comment": "ui"}
        if sl is not None:
            body["stop_loss_price"] = sl
        if tp is not None:
            body["take_profit_price"] = tp
        return self.request("POST", f"/v1/trading/accounts/{self.acc}/orders",
                            body=body, idem="ui-" + uuid.uuid4().hex[:24])

    def cancel_order(self, order_id):
        return self.request("DELETE", f"/v1/trading/accounts/{self.acc}/orders/{order_id}",
                            idem="uc-" + uuid.uuid4().hex[:24])

    def open_position(self, side, volume, sl, tp, price=None, deviation=None):
        body = {"instrument": self.inst, "side": side, "volume": volume, "comment": "ui"}
        if sl is not None:
            body["stop_loss_price"] = sl
        if tp is not None:
            body["take_profit_price"] = tp
        if price is not None:
            body["price"] = price
            if deviation is not None:
                body["deviation"] = str(deviation)
        return self.request("POST", f"/v1/trading/accounts/{self.acc}/positions",
                            body=body, idem="vp-" + uuid.uuid4().hex[:24])

    def modify_order(self, order_id, sl=None, tp=None):
        """চালু SLTP অর্ডার বদলানো: PATCH /orders/{id}। যে ফিল্ড দেওয়া হয়নি সেটা অপরিবর্তিত থাকে।"""
        body = {}
        if sl is not None:
            body["stop_loss_price"] = sl
        if tp is not None:
            body["take_profit_price"] = tp
        return self.request("PATCH", f"/v1/trading/accounts/{self.acc}/orders/{order_id}",
                            body=body, idem="vm-" + uuid.uuid4().hex[:24])

    def set_sltp(self, position_id, sl=None, tp=None):
        """পজিশনে নতুন SLTP অর্ডার বসানো: POST /orders, type=sltp।"""
        body = {"type": "sltp", "position_id": str(position_id), "comment": "vp-bot-be"}
        if sl is not None:
            body["stop_loss_price"] = sl
        if tp is not None:
            body["take_profit_price"] = tp
        return self.request("POST", f"/v1/trading/accounts/{self.acc}/orders",
                            body=body, idem="vs-" + uuid.uuid4().hex[:24])

    def close_position(self, position_id, volume=None, price=None, deviation=None):
        """DELETE /positions/{id}: volume না দিলে পুরোটা বন্ধ, দিলে আংশিক বন্ধ।"""
        q = {}
        if volume is not None:
            q["volume"] = volume
        if price is not None:
            q["price"] = price
            if deviation is not None:
                q["deviation"] = str(deviation)
        return self.request("DELETE", f"/v1/trading/accounts/{self.acc}/positions/{position_id}",
                            query=q or None, idem="vx-" + uuid.uuid4().hex[:24])

    def deals(self, frm, limit=200):
        q = {"from": iso(frm), "instrument": self.inst, "limit": limit}
        return self.request("GET", f"/v1/history/accounts/{self.acc}/deals", q).get("items", [])


class Feed:
    """স্ট্র্যাটেজি টাইমফ্রেমের ক্যান্ডেল ক্যাশ: প্রথমবার পিছনের কয়েক দিন, তারপর শুধু নতুন অংশ আনে।"""
    def __init__(self, tf="M5"):
        self.rows = {}
        self.tf = tf
        self.tfm = TF_MIN[tf]

    def _pull(self, api, start, end):
        step = timedelta(minutes=self.tfm * 900); cur = start
        while cur < end:
            nxt = min(cur + step, end)
            for c in api.candles(self.tf, cur, nxt):
                r = candle_row(c); self.rows[r[0]] = r
            cur = nxt

    def update(self, api, need):
        now = datetime.now(timezone.utc).replace(microsecond=0)
        if len(self.rows) < need:
            days = max(3, int(need * self.tfm / 1440 * 1.6) + 2)
            while True:
                self.rows = {}
                self._pull(api, now - timedelta(days=days), now)
                if len(self.rows) >= need or days >= 700 or api._cooling("candles"):
                    break
                days = int(days * 1.5) + 2
        else:
            self._pull(api, max(self.rows) - timedelta(minutes=3 * self.tfm), now)
        keys = sorted(self.rows)
        for k in keys[:-3000]:
            del self.rows[k]
        return [self.rows[k] for k in sorted(self.rows)][-need:]


API = None
HUB = None
REAL_OK = False
TF_MIN = {"M1": 1, "M5": 5, "M15": 15, "M30": 30, "H1": 60, "H4": 240}
CH_CACHE = {}
LEVELS = {}


def chart_data(tf, n):
    """চার্ট ট্যাবের ক্যান্ডেল (বিড OHLC + ভলিউম)। স্পেক অনুযায়ী count ঋণাত্মক = from-এর আগের n বার।"""
    api = API
    if api is None:
        raise RuntimeError("API সংযোগ নেই, আগে Settings ঠিক করো")
    hit = CH_CACHE.get((tf, n))
    if hit and time.time() - hit[0] < 2:
        return hit[1]
    now = datetime.now(timezone.utc).replace(microsecond=0)
    raw = []
    try:
        raw = api.candles(tf, now, count=-n)
    except RuntimeError:
        raw = []
    if not raw:
        raw = api.candles(tf, now - timedelta(minutes=TF_MIN[tf] * n * 3), to=now)
    rows = [candle_row(c) for c in raw][-n:]
    out = {"tf": tf, "spread": rows[-1][6] if rows else None,
           "candles": [[int(r[0].timestamp()), r[1], r[2], r[3], r[4], r[5]] for r in rows]}
    CH_CACHE[(tf, n)] = (time.time(), out)
    return out


# ------------------------------------------------------------------ স্ট্র্যাটেজি


# ------------------------------------------------------------------ ট্রেড
DAY = {}


def day_state(now, eq):
    global DAY
    today = now.strftime("%Y-%m-%d")
    if not DAY:
        try:
            DAY = json.load(open(DAY_FILE))
        except (OSError, ValueError):
            DAY = {}
    if DAY.get("day") != today:
        DAY = {"day": today, "start_equity": eq}
        write_private(DAY_FILE, json.dumps(DAY))
    return DAY


def fmt_vol(x, step, vmin, vmax):
    step = Decimal(str(step))
    v = (Decimal(str(x)) / step).to_integral_value(rounding=ROUND_DOWN) * step
    v = max(v, Decimal(str(vmin))); v = min(v, Decimal(str(vmax)))
    return format(v.normalize(), "f")


LAST_ORDER = {}
COND = {}


def _price_str(x, digits):
    d = Decimal(str(x)).quantize(Decimal(1).scaleb(-digits))
    return format(d, "f")


def _opt_price(v, digits):
    v = str(v if v is not None else "").strip()
    if v == "":
        return None
    if float(v) <= 0:
        raise ValueError("দাম শূন্যের বেশি হতে হবে")
    return _price_str(v, digits)


def modify_sltp(d):
    """চার্টে টেনে খোলা পজিশনের SL বা TP বদলানো।"""
    if API is None:
        raise ValueError("API সংযোগ নেই")
    if STATE["is_demo"] is None:
        raise ValueError("অ্যাকাউন্টের ধরন এখনো জানা যায়নি")
    pid = str(d.get("id")); k = d.get("k")
    if k not in ("sl", "tp"):
        raise ValueError("SL বা TP বলে দাও")
    with LOCK:
        pos = next((x for x in (STATE["trade"].get("positions") or []) if str(x.get("id")) == pid), None)
        bid, sp = STATE.get("price"), STATE.get("spread") or 0
    if not pos:
        raise ValueError("পজিশন পাওয়া যায়নি")
    price = _opt_price(d.get("price"), int((COND or {}).get("point_digits", 2) or 2))
    if price is None:
        raise ValueError("দাম দাও")
    v = float(price); buy = pos["side"] == "buy"
    if bid is not None:
        ref = bid if buy else bid + sp
        ok = (v < ref) if (k == "sl") == buy else (v > ref)
        if not ok:
            raise ValueError(f"{k.upper()} বর্তমান দামের ভুল দিকে ({ref:.2f})")
    if pos.get("oid"):
        API.modify_order(pos["oid"], **{k: price})
    else:
        API.set_sltp(pid, **{k: price})
    log(f"{k.upper()} বদলানো হলো: পজিশন {pid} → {price}")


def close_pos(pid):
    if API is None:
        raise ValueError("API সংযোগ নেই")
    API.close_position(str(pid))
    log(f"পজিশন বন্ধের অনুরোধ: {pid}")


def cancel_ord(oid):
    if API is None:
        raise ValueError("API সংযোগ নেই")
    API.cancel_order(str(oid))
    log(f"অর্ডার বাতিলের অনুরোধ: {oid}")


def push_event(text, c="g"):
    with LOCK:
        STATE["events"] = ([{"t": datetime.now(timezone.utc).strftime("%H:%M:%S"), "text": text, "c": c}] + STATE["events"])[:30]


def _num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def sltp_for(pos, orders):
    """পজিশনের SL/TP: স্পেক অনুযায়ী এগুলো পজিশনে নয়, position_id মেলানো sltp অর্ডারে থাকে।"""
    sl, tp = pos.get("stop_loss_price"), pos.get("take_profit_price")
    pid = str(pos.get("position_id"))
    for o in orders or []:
        if o.get("position_id") is None or str(o.get("position_id")) != pid:
            continue
        if o.get("state") not in (None, "placed", "pending_new"):
            continue
        if sl is None and o.get("stop_loss_price") is not None:
            sl = o["stop_loss_price"]
        if tp is None and o.get("take_profit_price") is not None:
            tp = o["take_profit_price"]
    return _num(sl), _num(tp)


def build_trade_view(api, snap, rows, sig, cfg):
    out = {"positions": [], "plan": None}
    orders = snap.get("orders") or []
    contract = float(cfg.get("contract", 100))
    bid = rows[-1][4] if rows else None
    sp = rows[-1][6] if rows else 0
    for p in (snap.get("positions") or []):
        if p.get("instrument") != api.inst or p.get("state") not in (None, "open"):
            continue
        side = p.get("direction") or p.get("side")
        op = _num(p.get("open_price")); vol = _num(p.get("volume"))
        sl, tp = sltp_for(p, orders); src = "api"
        try:
            t = parse_t(p["create_time"]).timestamp()
        except Exception:
            t = None
        lo = LAST_ORDER
        if sl is None and tp is None and lo and lo.get("side") == side and t is not None and abs(t - lo["t"]) < 180:
            sl, tp, src = lo["sl"], lo["tp"], "bot"
        oid = None
        for o in orders:
            if o.get("order_type") == "sltp" and str(o.get("position_id")) == str(p.get("position_id")) and o.get("state") in (None, "placed", "pending_new"):
                oid = o.get("order_id")
        pnl = None
        if bid is not None and op is not None and vol is not None:
            pnl = ((bid - op) if side == "buy" else (op - (bid + sp))) * vol * contract
        out["positions"].append({"id": p.get("position_id"), "side": side, "open": op, "volume": vol,
                                 "sl": sl, "tp": tp, "src": src, "pnl": pnl, "t": t, "oid": oid})
    return out


# মডেল লাগে না। প্রতিটা ট্রেডের দামের পথ (path) রেখে, বন্ধ হওয়ার পরও সর্বোচ্চ SHADOW_SEC সেকেন্ড (বা আসল SL/TP ছোঁয়া পর্যন্ত) দাম
# দেখে। তারপর পুরনো ট্রেডগুলো অন্য BE%/TP% দিয়ে আবার চালিয়ে দেখে কোনটায় মোট লাভ বেশি হতো।
MGR_ERR = [None]


def live_ok(cfg):
    if cfg["mode"] != "live":
        return False
    d = STATE["is_demo"]
    return not (d is None or (d is False and not REAL_OK))


# ---- রিপ্লে


def force_off(why):
    global CFG
    with LOCK:
        CFG = dict(CFG, mode="off"); c = dict(CFG); STATE["mode"] = "off"
    write_private(SET_FILE, json.dumps(c, indent=1))
    log(f"ট্রেড মোড বন্ধ করা হলো: {why}")


def safety_check(cfg, st, eq):
    """সেফটি সীমা পার হলে কারণ (লেখা) রিটার্ন করে, নইলে None। সীমা ০ মানে ওই চেক বন্ধ।"""
    try:
        mx_lot = float(cfg.get("sf_max_lot") or 0)
        if mx_lot > 0 and float(cfg.get("lot") or 0) > mx_lot:
            return f"লট {cfg.get('lot')} সর্বোচ্চ লট সীমা {mx_lot}-এর বেশি"
        pct = float(cfg.get("sf_daily_loss_pct") or 0)
        se = (st or {}).get("start_equity")
        if pct > 0 and se and eq is not None:
            loss = (se - eq) / se * 100
            if loss >= pct:
                return f"আজকের লস {loss:.2f}% (সীমা {pct}%)"
        mt = int(float(cfg.get("sf_max_trades_day") or 0))
        if mt > 0:
            today = (st or {}).get("day")
            with HLOCK:
                n = sum(1 for r in HDATA["trades"] if str(r.get("open_time") or "")[:10] == today)
            if n >= mt:
                return f"আজ {n}টা ট্রেড হয়েছে (সীমা {mt})"
    except Exception as e:
        log(f"সেফটি চেক ত্রুটি: {str(e)[:100]}")
    return None


def safety_stop(why):
    """স্ট্র্যাটেজি বন্ধ করে, লগে লেখে, Telegram-এ জানায়। খোলা ট্রেড নিজের SL/TP-তে চলে, তবে ট্রেইলিং আর সরে না।"""
    global CFG
    try:
        apply_settings({"strategy_on": False})
    except Exception as e:
        log(f"স্ট্র্যাটেজি বন্ধ করতে সমস্যা, সরাসরি বন্ধ করা হচ্ছে: {str(e)[:100]}")
        with LOCK:
            CFG = dict(CFG, strategy_on=False)
    log(f"⛔ সেফটি সীমা: {why}। স্ট্র্যাটেজি বন্ধ করা হলো")
    tg_notify(dict(CFG), f"⛔ সেফটি সীমা: {why}\nস্ট্র্যাটেজি বন্ধ করা হয়েছে। আবার চালাতে ড্যাশবোর্ড বা /on ব্যবহার করো (সীমা Settings-এ বদলানো যায়)।")


# মোড off না হলে A আর B দুটোর সিগন্যালই সবসময় ধরা হয়। আসল অর্ডার না গেলে (ড্রাই রান, ট্রেড চলছে, সীমা শেষ, লট কম,
# অন্য স্ট্র্যাটেজি সক্রিয়) প্রতিটা সিগন্যালে একটা কাল্পনিক ট্রেড চলে, একসাথে অনেকগুলো। লাইভ দামে আসল নিয়মেই।


# ---- A


# ---- B


# সিগন্যাল, TP/SL আর ট্রেইলিংয়ের নিয়ম strategy.py-তে। এখানে শুধু API-র সাথে জোড়া।


def configured(c):
    return bool(c["base_url"] and c["api_key"] and c["account_id"] and os.path.exists(c["private_key_file"]))


# ------------------------------------------------------------------ সেটিংস
# ------------------------------------------------------------------ স্ট্র্যাটেজি স্টেট ফাইল (স্ট্র্যাটেজি ২-ও এটা ব্যবহার করে)
STRAT_FILE = os.path.join(DATA, "strategy_state.json")
SST = {}


def _sst():
    global SST
    if not SST:
        try:
            SST = json.load(open(STRAT_FILE))
        except (OSError, ValueError):
            SST = {}
    return SST


def _sst_save():
    try:
        write_private(STRAT_FILE, json.dumps(SST))
    except OSError:
        pass


# ------------------------------------------------------------------ স্থায়ী ইতিহাস: signal_history.json
# বট বন্ধ করে আবার চালালেও মোছে না। signals = প্রতিটা সিগন্যাল (সময় UTC), trades = প্রতিটা ট্রেড:
# এন্ট্রি দাম, প্রথম SL, TP, ট্রেইলিং-এ SL যতবার সরেছে (সময় ও নতুন SL), সর্বোচ্চ লাভ/লোকসানে যাওয়া দাম, বন্ধের দাম ও ফল।
HIST_FILE = os.path.join(DATA, "signal_history.json")
HIST_MAX = 5000
HLOCK = threading.Lock()
HDATA = {"signals": [], "trades": []}
TRK = {}        # খোলা ট্রেড: position id -> রেকর্ড
TRK_MISS = {}   # পরপর কতবার পজিশন দেখা যায়নি (এক-দুইবারের API গোলমালে ট্রেড বন্ধ ধরা হয় না)


def hist_load():
    global HDATA
    try:
        with open(HIST_FILE, encoding="utf-8") as f:
            d = json.load(f)
        with HLOCK:
            HDATA = {"signals": list(d.get("signals") or [])[-HIST_MAX:], "trades": list(d.get("trades") or [])[-HIST_MAX:]}
    except (OSError, ValueError):
        with HLOCK:
            HDATA = {"signals": [], "trades": []}
    with HLOCK:
        TRK.clear(); TRK_MISS.clear()
        for r in HDATA["trades"]:
            if r.get("close_time") is None and r.get("id") is not None:
                TRK[str(r["id"])] = r
        ch = False
        for r in HDATA["trades"]:       # আগের "অন্যভাবে বন্ধ" লেবেল নতুন নিয়মে আবার মেলানো
            if r.get("close_time") and str(r.get("result", "")).startswith("অন্যভাবে"):
                new = hist_classify(r, CFG)
                if new != r["result"]:
                    r["result"] = new; ch = True
        if ch:
            hist_save()


def hist_save():
    """HLOCK ধরা অবস্থায় ডাকতে হবে।"""
    try:
        tmp = HIST_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(HDATA, f, ensure_ascii=False, indent=1)
        os.replace(tmp, HIST_FILE)
    except OSError as e:
        log(f"ইতিহাস ফাইল সেভ ব্যর্থ: {e}")


def hist_recent(n=20):
    """ড্যাশবোর্ডের জন্য সর্বশেষ n সিগন্যাল, নতুন আগে।"""
    with HLOCK:
        s = list(HDATA["signals"])[-n:]
    return [{"signal": r.get("signal"), "time": str(r.get("time", ""))[11:16], "info": r.get("info", "")} for r in reversed(s)]


def _hist(sig, info):
    with LOCK:
        STATE["history"] = ([{"signal": sig, "time": datetime.now(timezone.utc).strftime("%H:%M"), "info": info}] + STATE["history"])[:20]
    rec = {"time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"), "signal": sig, "info": info,
           "strategy": S2_NAME}
    if rec["strategy"] == S2_NAME and S2.get("ctx"):
        rec.update(S2["ctx"])
    with HLOCK:
        HDATA["signals"].append(rec)
        del HDATA["signals"][:-HIST_MAX]
        hist_save()


def _tfmt(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def hist_classify(r, cfg):
    """বন্ধ ট্রেডের ফল: TP, ট্রেইলিং SL, SL নাকি অন্যভাবে। সহনসীমা ১ ডলার (স্লিপেজ ও SL আপডেটের দেরির জন্য)।
    ট্রেইলিং-এর ক্ষেত্রে শেষ SL আসলে কত হওয়ার কথা (সর্বোচ্চ লাভ − ট্রেইল দূরত্ব) তার সাথেও মেলানো হয়,
    কারণ বটের দেখা শেষ SL এক ধাপ পিছিয়ে থাকতে পারে।"""
    cp = r.get("close_price"); en = r.get("entry")
    if cp is None or en is None:
        return "অজানা"
    tol = 1.0
    hit_tp = r.get("tp") is not None and abs(cp - r["tp"]) <= tol
    hit_sl = r.get("sl_last") is not None and abs(cp - r["sl_last"]) <= tol
    hit_trail = False
    ts_ = float(cfg.get("s2_trail_start", 8) or 8); td = float(cfg.get("s2_trail_dist", 4) or 4)
    if r.get("strategy") == S2_NAME and (r.get("best_gain") or 0) >= ts_:
        g = r["best_gain"] - td
        r["expected_trail_sl"] = round(en + g if r.get("side") == "buy" else en - g, 3)
        hit_trail = abs(cp - r["expected_trail_sl"]) <= tol
    if hit_tp:
        return "TP"
    if hit_trail or (hit_sl and r.get("trail")):
        return "ট্রেইলিং SL"
    if hit_sl:
        return "SL"
    return "অন্যভাবে বন্ধ (হাতে বা অন্য কারণে)"


def track_trades(api, cfg, tv, rows, now):
    """প্রতি রিফ্রেশে খোলা ট্রেড মিলিয়ে ইতিহাস ফাইলে লেখে: নতুন ট্রেড, SL সরা (ট্রেইলিং), বন্ধ হওয়া।"""
    bid = rows[-1][4] if rows else None
    ask = (bid + (rows[-1][6] or 0)) if rows else None
    cur = {str(p["id"]): p for p in (tv.get("positions") or []) if p.get("id") is not None}
    t_now = now.strftime("%Y-%m-%d %H:%M:%S")
    changed = False
    contract = float(cfg.get("contract", 100) or 100)
    with HLOCK:
        for pid, p in cur.items():
            TRK_MISS.pop(pid, None)
            side = p.get("side"); op = p.get("open")
            r = TRK.get(pid)
            if r is None:
                on = bool(cfg.get("strategy_on"))
                r = {"id": pid, "side": side, "entry": op, "volume": p.get("volume"), "sl_first": p.get("sl"), "sl_last": p.get("sl"),
                     "tp": p.get("tp"), "open_time": _tfmt(p["t"]) if p.get("t") else t_now,
                     "strategy": S2_NAME if on else "হাতে/অজানা",
                     "best_gain": 0.0, "worst_gain": 0.0, "trail": [], "close_time": None}
                TRK[pid] = r; HDATA["trades"].append(r); del HDATA["trades"][:-HIST_MAX]; changed = True
                log(f"ইতিহাস: নতুন ট্রেড #{pid} {side} @ {op}")
            if r.get("sl_first") is None and p.get("sl") is not None:
                r["sl_first"] = r["sl_last"] = p["sl"]; changed = True
            if p.get("tp") is not None and r.get("tp") != p.get("tp"):
                r["tp"] = p["tp"]; changed = True
            if op is not None and bid is not None:
                gain = (bid - op) if side == "buy" else (op - ask)
                r["last_price"] = bid
                if gain > r["best_gain"]:
                    r["best_gain"] = round(gain, 3)
                if gain < r["worst_gain"]:
                    r["worst_gain"] = round(gain, 3)
            sl = p.get("sl")
            if sl is not None and r.get("sl_last") is not None and abs(sl - r["sl_last"]) > 0.005:
                r["trail"].append({"time": t_now, "sl": sl, "best_gain": r["best_gain"]})
                r["sl_last"] = sl; changed = True
            elif sl is not None and r.get("sl_last") is None:
                r["sl_last"] = sl; changed = True
        for pid in list(TRK):
            if pid in cur:
                continue
            TRK_MISS[pid] = TRK_MISS.get(pid, 0) + 1
            if TRK_MISS[pid] < 3:
                continue
            r = TRK.pop(pid); TRK_MISS.pop(pid, None)
            cp = None; profit = None; src = "last_price"
            try:
                ds = api.deals(now - timedelta(days=2), 30)
                ds = [d for d in ds if d.get("profit") is not None and str(d.get("create_time", "")) >= str(r["open_time"]).replace(" ", "T")[:16]]
                mine = [d for d in ds if str(d.get("position_id")) == pid] or ds
                if mine:
                    d = sorted(mine, key=lambda d: str(d.get("create_time")))[-1]
                    cp = _num(d.get("price")); profit = _num(d.get("profit")); src = "deal"
            except Exception:
                pass
            if cp is None:
                cp = r.get("last_price")
            r["close_time"] = t_now; r["close_price"] = cp; r["close_price_src"] = src; r["profit"] = profit
            if cp is not None and r.get("entry") is not None:
                diff = (cp - r["entry"]) if r["side"] == "buy" else (r["entry"] - cp)
                r["price_move"] = round(diff, 3)
                if profit is None and r.get("volume") is not None:
                    r["profit_est"] = round(diff * r["volume"] * contract, 2)
                r["result"] = hist_classify(r, cfg)
            else:
                r["result"] = "অজানা"
            changed = True
            log(f"ইতিহাস: ট্রেড #{pid} বন্ধ, ফল {r['result']}")
        if changed:
            hist_save()


def hist_text(n=5):
    with HLOCK:
        tr = list(HDATA["trades"])[-n:]
    if not tr:
        return "এখনো কোনো ট্রেডের ইতিহাস নেই।"
    out = []
    for r in reversed(tr):
        dist = abs(r["tp"] - r["entry"]) if (r.get("tp") is not None and r.get("entry") is not None) else None
        l1 = f"#{r['id']} {str(r.get('side')).upper()} এন্ট্রি {r.get('entry')} | TP {r.get('tp')}" + (f" ({dist:.1f}$ দূরে)" if dist is not None else "")
        l2 = f"SL শুরু {r.get('sl_first')} → এখন {r.get('sl_last')} | ট্রেইলিং {len(r.get('trail') or [])} বার | সর্বোচ্চ লাভে গিয়েছিল {r.get('best_gain')}$"
        if r.get("close_time"):
            pnl = r.get("profit") if r.get("profit") is not None else r.get("profit_est")
            l3 = f"বন্ধ {r.get('close_price')} | {r.get('result')} | P/L {pnl}"
        else:
            l3 = "ট্রেড এখনো খোলা"
        out.append(f"{r.get('open_time')}\n{l1}\n{l2}\n{l3}")
    return "\n\n".join(out)


def tg_post(token, chat, text, markup=None):
    """Telegram-এ মেসেজ পাঠায় (markup দিলে বাটনের মেনু সহ)। ব্যর্থ হলে Exception ছোড়ে।"""
    body = {"chat_id": chat, "text": text}
    if markup:
        body["reply_markup"] = markup
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            r.read()
    except urllib.error.HTTPError as e:
        try:
            d = json.loads(e.read().decode()).get("description", "")
        except Exception:
            d = ""
        raise ValueError("Telegram: " + (d or f"HTTP {e.code}"))
    except Exception as e:
        raise ValueError("Telegram সংযোগ ত্রুটি: " + str(e)[:100])


def tg_notify(cfg, text):
    """সিগন্যালের মেসেজ ব্যাকগ্রাউন্ডে পাঠায় (বট আটকাবে না)।"""
    if not cfg.get("tg_on") or not cfg.get("tg_token") or not cfg.get("tg_chat"):
        return
    def _run():
        try:
            tg_post(cfg["tg_token"], cfg["tg_chat"], text)
            log("Telegram মেসেজ পাঠানো হয়েছে")
        except Exception as e:
            log(f"Telegram ব্যর্থ: {e}")
    threading.Thread(target=_run, daemon=True).start()


# ------------------------------------------------------------------ Telegram কমান্ড: /on /off /status
# শুধু সেটিংসে দেওয়া Chat ID থেকে আসা মেসেজ মানা হয়। অন্য কেউ মেসেজ দিলে কিছুই হয় না।
def levels_text():
    """কখন এন্ট্রি নেবে: এখনকার VAH/VAL লেভেল, ট্রেন্ড, সেশন আর পরের চেকের সময়।"""
    with LOCK:
        lv = STATE.get("s2lv")
    if not lv:
        return "লেভেল এখনো নেই। স্ট্র্যাটেজি চালু (/on) থাকতে হবে, আর প্রথম M5 বার বন্ধ হওয়ার পর দেখা যাবে।"
    up = lv["trend"] == "আপ"
    lines = [f"🎯 এন্ট্রি শর্ত (স্ট্র্যাটেজি ২)",
             f"ট্রেন্ড: {lv['trend']} → এখন শুধু {'Buy' if up else 'Sell'} নেবে",
             (f"Buy: M5 ক্যান্ডেল {lv['vah']:.2f} (VAH)-এর ওপরে বন্ধ হবে আর ওপেন VAH বা নিচে থাকবে" if up else
              f"Sell: M5 ক্যান্ডেল {lv['val']:.2f} (VAL)-এর নিচে বন্ধ হবে আর ওপেন VAL বা ওপরে থাকবে"),
             f"VAH {lv['vah']:.2f} / VAL {lv['val']:.2f} | শেষ বন্ধ বার {lv['bar']} Close {lv['close']:.2f}",
             f"সেশন: {lv['sess']} UTC, পরের ক্যান্ডেল " + ("সেশনের ভেতরে" if lv["in_sess"] else "সেশনের বাইরে, তাই ঢুকবে না"),
             f"পরের চেক: {lv['next']} UTC (M5 বন্ধের পর), স্প্রেড {lv['max_spread']}-এর বেশি হলে ঢুকবে না, ট্রেড খোলা থাকলে ঢুকবে না"]
    return "\n".join(lines)


def tg_command(cfg, text):
    """একটা কমান্ড চালিয়ে উত্তরের লেখা রিটার্ন করে (না চিনলে None)।"""
    cmd = (text or "").strip().split()[0].lower() if (text or "").strip() else ""
    cmd = cmd.split("@")[0]
    if cmd in ("/on", "/start"):
        apply_settings({"strategy_on": True})
        c = dict(CFG)
        extra = "" if live_ok(c) else "\n⚠️ ট্রেড মোড লাইভ নয়, তাই শুধু সিগন্যাল আসবে, অর্ডার যাবে না।"
        return "✅ স্ট্র্যাটেজি চালু" + extra
    if cmd in ("/off", "/stop"):
        apply_settings({"strategy_on": False})
        return "⛔ স্ট্র্যাটেজি বন্ধ। নতুন ট্রেড ঢুকবে না। খোলা ট্রেড থাকলে সেটা নিজের SL/TP-তে চলবে, তবে ট্রেইলিং স্টপ আর সরবে না।"
    if cmd == "/status":
        c = dict(CFG)
        with LOCK:
            acc = STATE.get("account") or {}
            poss = list((STATE.get("trade") or {}).get("positions") or [])
        name = S2_NAME
        lines = [f"স্ট্র্যাটেজি: {'চালু' if c.get('strategy_on') else 'বন্ধ'} ({name})",
                 f"ট্রেড মোড: {'লাইভ' if live_ok(c) else 'বন্ধ'} | দিক: {str(c.get('trade_side', 'both')).upper()} | প্রোফাইল: {str(c.get('s2_profile_src', 'm15')).upper()}",
                 f"ইকুইটি: {acc.get('equity', '-')} | ব্যালেন্স: {acc.get('balance', '-')}",
                 f"খোলা ট্রেড: {len(poss)}"]
        for q in poss[:3]:
            lines.append(f"  {q.get('side')} @ {q.get('open')} SL {q.get('sl')} TP {q.get('tp')}")
        return "\n".join(lines)
    if cmd in ("/levels", "/entry"):
        return levels_text()
    if cmd == "/history":
        return hist_text(5)
    if cmd == "/profile":
        parts = (text or "").strip().split()
        want = parts[1].lower() if len(parts) > 1 else ""
        if want not in ("m1", "m15", "m5"):
            return "ব্যবহার: /profile m1 অথবা /profile m15 অথবা /profile m5\nএখন: " + str(CFG.get("s2_profile_src", "m5"))
        apply_settings({"s2_profile_src": want})
        return f"প্রোফাইলের উৎস: {want.upper()}"
    if cmd == "/help":
        return "/on চালু\n/off বন্ধ\n/status অবস্থা\n/history শেষ ৫টা ট্রেড\n/levels এন্ট্রি লেভেল ও শর্ত\n/profile m1 অথবা m15 অথবা m5\n/menu বাটন মেনু\n/hidemenu মেনু সরান"
    return None


# ---- Telegram বাটন মেনু (টাইপের ঘরের নিচে স্থায়ী বাটন)। বাটন চাপলে বাটনের লেখাটাই মেসেজ হয়ে আসে।
TG_MENU_KB = {"keyboard": [["▶️ চালু", "⏹ বন্ধ"], ["📊 অবস্থা", "📜 ইতিহাস"], ["🎯 এন্ট্রি লেভেল"], ["🔁 প্রোফাইল M1", "🔁 প্রোফাইল M15"]],
              "resize_keyboard": True, "is_persistent": True}
TG_CONFIRM_KB = {"keyboard": [["✅ হ্যাঁ, বন্ধ করো", "❌ না"]], "resize_keyboard": True, "one_time_keyboard": True}
TG_LABELS = {"▶ চালু": "/on", "📊 অবস্থা": "/status", "📜 ইতিহাস": "/history", "🎯 এন্ট্রি লেভেল": "/levels",
             "🔁 প্রোফাইল M1": "/profile m1", "🔁 প্রোফাইল M15": "/profile m15"}
TG_CONF = {"t": 0.0}


def tg_reply(cfg, txt):
    """মেসেজ (কমান্ড বা বাটনের লেখা) থেকে (উত্তর, বাটন-মেনু বা None) রিটার্ন করে। না চিনলে (None, None)।"""
    T = (txt or "").replace("\ufe0f", "").strip()
    now = time.time()
    if T == "⏹ বন্ধ":
        TG_CONF["t"] = now
        return "স্ট্র্যাটেজি বন্ধ করবেন? নিশ্চিত করুন।", TG_CONFIRM_KB
    if T == "✅ হ্যাঁ, বন্ধ করো":
        if now - TG_CONF["t"] <= 60:
            TG_CONF["t"] = 0.0
            return tg_command(cfg, "/off"), TG_MENU_KB
        return "নিশ্চিতকরণের সময় শেষ। আবার ⏹ বন্ধ চাপুন।", TG_MENU_KB
    if T == "❌ না":
        TG_CONF["t"] = 0.0
        return "বাতিল। স্ট্র্যাটেজি যেমন ছিল তেমনই আছে।", TG_MENU_KB
    cmd = TG_LABELS.get(T)
    if cmd:
        return tg_command(cfg, cmd), TG_MENU_KB
    word = T.split()[0].lower().split("@")[0] if T else ""
    if word == "/menu":
        return "মেনু চালু হয়েছে। নিচের বাটন ব্যবহার করুন।", TG_MENU_KB
    if word == "/hidemenu":
        return "মেনু সরানো হলো। আবার চাইলে /menu লিখুন।", {"remove_keyboard": True}
    return tg_command(cfg, T), None


def tg_listener():
    """ব্যাকগ্রাউন্ডে Telegram-এর নতুন মেসেজ শোনে (long polling)।"""
    offset = None
    last_tok = None
    while True:
        try:
            with LOCK:
                cfg = dict(CFG)
            tok, chat = cfg.get("tg_token"), str(cfg.get("tg_chat") or "")
            if not (cfg.get("tg_on") and tok and chat):
                offset = None; time.sleep(10); continue
            if tok != last_tok:
                offset = None; last_tok = tok
            if offset is None:
                # পুরনো মেসেজ বাদ দাও, যাতে বট চালুর আগের কমান্ড আবার না চলে
                u = json.loads(urllib.request.urlopen(
                    f"https://api.telegram.org/bot{tok}/getUpdates?offset=-1&timeout=0", timeout=15).read().decode())
                res = u.get("result") or []
                offset = (res[-1]["update_id"] + 1) if res else 0
                continue
            u = json.loads(urllib.request.urlopen(
                f"https://api.telegram.org/bot{tok}/getUpdates?offset={offset}&timeout=25", timeout=35).read().decode())
            for up in u.get("result") or []:
                offset = up["update_id"] + 1
                m = up.get("message") or {}
                if str((m.get("chat") or {}).get("id")) != chat:
                    continue
                txt = (m.get("text") or "").strip()
                norm = txt.replace("\ufe0f", "")
                known_btn = norm in TG_LABELS or norm in ("⏹ বন্ধ", "✅ হ্যাঁ, বন্ধ করো", "❌ না")
                if not (txt.startswith("/") or known_btn):
                    continue
                try:
                    reply, markup = tg_reply(cfg, txt)
                except Exception as e:
                    reply, markup = "ত্রুটি: " + str(e)[:150], None
                if reply:
                    log(f"Telegram কমান্ড: {txt.split()[0]}")
                    tg_post(tok, chat, reply, markup)
        except urllib.error.HTTPError as e:
            time.sleep(30 if e.code == 409 else 10)
        except Exception:
            time.sleep(10)



# ------------------------------------------------------------------ স্ট্র্যাটেজি ২: VAH/VAL Breakout (XAUUSD, M5 এন্ট্রি)
# ট্রেন্ড : M5 বন্ধ ক্যান্ডেলের Close > SMA50 (M5) হলে শুধু Buy, নিচে হলে শুধু Sell
# প্রোফাইল: আগের ৯৬টা বন্ধ M5 ক্যান্ডেল (৪৮০ মিনিট = ৮ ঘণ্টা), ২৪ বিন, ৭০% ভ্যালু এরিয়া → VAH, VAL
# এন্ট্রি : সদ্য বন্ধ M5 ক্যান্ডেল VAH-এর ওপরে বন্ধ (ওপেন VAH বা নিচে) = Buy; VAL-এর নিচে বন্ধ (ওপেন VAL বা ওপরে) = Sell
# সেশন   : শুধু ১২:00–১৭:00 UTC (s2_start, s2_end)। প্রোফাইলের উৎস s2_profile_src = "m5" (M96, ডিফল্ট), "m15" বা "m1" (শেষ s2_m1_minutes মিনিটের M1 ক্যান্ডেল)
# SL ৮ ডলার, TP ২৪ ডলার (১:৩) | ট্রেইলিং: প্রফিট ৮ ডলার হলে শুরু, সর্বোচ্চ দাম থেকে ৪ ডলার পিছনে | একসাথে একটি ট্রেড
# ব্যাকটেস্টের সাথে হুবহু মেলানো: প্রোফাইল ও ট্রেন্ডে চলমান (অসম্পূর্ণ) ক্যান্ডেল কখনো ধরা হয় না।
S2_NAME = "স্ট্র্যাটেজি ২: VAH/VAL Breakout — M96 (M5 প্রোফাইল ৯৬)"
S2_DEF = {k: v for k, v in DEFAULTS.items() if k.startswith("s2_")}
S2 = {"api": None, "f5": None, "f15": None, "f30": None, "f1": None, "ctx": {}, "try": 0.0, "info": "", "sig": None, "best": {}}


def s2_cfg(cfg):
    c = dict(S2_DEF)
    for k in S2_DEF:
        if cfg.get(k) is not None:
            c[k] = cfg[k]
    return c


def s2_profile(m15, lookback, bins, va=0.70):
    """m15: বন্ধ M15 সারি (পুরনো→নতুন) (time,o,h,l,c,vol,spread)। রিটার্ন (vah, val) বা None।"""
    if len(m15) < lookback:
        return None
    r = m15[-lookback:]
    lo = min(x[3] for x in r); hi = max(x[2] for x in r)
    if hi - lo <= 0:
        return None
    step = (hi - lo) / bins
    prof = [0.0] * bins
    for x in r:
        a = max(0, min(bins - 1, int((x[3] - lo) / step)))
        b = max(0, min(bins - 1, int((x[2] - lo) / step)))
        if a > b:
            a = b
        share = float(x[5] or 0) / (b - a + 1)
        for k in range(a, b + 1):
            prof[k] += share
    p = max(range(bins), key=lambda k: prof[k]); tot = sum(prof); acc = prof[p]; li = hi_i = p
    if tot <= 0:
        return None
    while acc < va * tot:
        up = prof[hi_i + 1] if hi_i + 1 < bins else -1
        dn = prof[li - 1] if li - 1 >= 0 else -1
        if up < 0 and dn < 0:
            break
        if up >= dn:
            hi_i += 1; acc += up
        else:
            li -= 1; acc += dn
    return lo + (hi_i + 1) * step, lo + li * step


def s2_profile_m1(m1, start, minutes, bins, va=0.70):
    """M1 ক্যান্ডেল থেকে প্রোফাইল: start-এর আগের `minutes` মিনিট (বন্ধ M1 সারি)। কমপক্ষে ৯০% ক্যান্ডেল না থাকলে None।
    প্রতি M1 ক্যান্ডেলের ভলিউম তার High-Low রেঞ্জের বিনগুলোতে সমান ভাগ হয় (ব্যাকটেস্টের নিয়ম)।"""
    t0 = start - timedelta(minutes=minutes)
    r = [x for x in m1 if t0 <= x[0] < start]
    if len(r) < minutes * 0.9:
        return None
    lo = min(x[3] for x in r); hi = max(x[2] for x in r)
    if hi - lo <= 0:
        return None
    step = (hi - lo) / bins
    diff = [0.0] * (bins + 1)
    for x in r:
        b = max(0, min(bins - 1, int((x[2] - lo) / step)))
        a = max(0, min(bins - 1, int((x[3] - lo) / step)))
        if a > b:
            a = b
        share = float(x[5] or 0) / (b - a + 1)
        diff[a] += share; diff[b + 1] -= share
    prof = []; run = 0.0
    for k in range(bins):
        run += diff[k]; prof.append(run)
    tot = sum(prof)
    if tot <= 0:
        return None
    p = max(range(bins), key=lambda k: prof[k]); acc = prof[p]; li = hi_i = p
    while acc < va * tot:
        up = prof[hi_i + 1] if hi_i + 1 < bins else -1
        dn = prof[li - 1] if li - 1 >= 0 else -1
        if up < 0 and dn < 0:
            break
        if up >= dn:
            hi_i += 1; acc += up
        else:
            li -= 1; acc += dn
    return lo + (hi_i + 1) * step, lo + li * step


def s2_trend(m30, n):
    """m30: বন্ধ M30 সারি। +1 আপ, -1 ডাউন, 0 অজানা।"""
    if len(m30) < n:
        return 0
    c = [x[4] for x in m30]; sma = sum(c[-n:]) / n
    return 1 if c[-1] > sma else (-1 if c[-1] < sma else 0)


def s2_signal(bar, vah, val, trend, buffer=0.0):
    """bar: সদ্য বন্ধ M5 সারি। রিটার্ন 'buy' / 'sell' / None।
    buffer: ব্রেকআউট কত ডলার ওপরে বন্ধ হতে হবে (ভুয়া ব্রেকআউট কমায়)।"""
    o, c = bar[1], bar[4]
    if trend == 1 and c > vah + buffer and o <= vah:
        return "buy"
    if trend == -1 and c < val - buffer and o >= val:
        return "sell"
    return None


def s2_trail(api, cfg, c2, poss, rows, digits, msg):
    """ট্রেইলিং স্টপ: প্রফিট ≥ trail_start হলে SL = সর্বোচ্চ অনুকূল দাম ∓ trail_dist (শুধু ভালোর দিকে সরে)।"""
    if not c2["s2_trail_on"] or not rows:
        return msg
    S = _sst()
    bid = rows[-1][4]; ask = bid + (rows[-1][6] or 0)
    with LOCK:
        tv = list(STATE["trade"].get("positions") or [])
    for p in tv:
        pid = str(p.get("id")); buy = p.get("side") == "buy"; op = p.get("open")
        if op is None:
            continue
        key = "best_" + pid
        cur = bid if buy else ask
        best = S.get(key, op)
        best = max(best, cur) if buy else min(best, cur)
        if best != S.get(key):
            S[key] = best; _sst_save()
        gain = (best - op) if buy else (op - best)
        if gain < c2["s2_trail_start"]:
            continue
        new = best - c2["s2_trail_dist"] if buy else best + c2["s2_trail_dist"]
        old = p.get("sl")
        better = old is None or (new > old + 0.05 if buy else new < old - 0.05)
        ref_ok = (new < bid - 0.05) if buy else (new > ask + 0.05)
        if better and ref_ok and time.time() - S.get("trail_t_" + pid, 0) > 10 and live_ok(cfg):
            S["trail_t_" + pid] = time.time()
            price = _price_str(new, digits)
            try:
                if p.get("oid"):
                    api.modify_order(p["oid"], sl=price)
                else:
                    api.set_sltp(pid, sl=price)
                log(f"ট্রেইলিং: পজিশন {pid} SL → {price}")
                msg = (msg + " · " if msg else "") + f"ট্রেইলিং SL {price}"
            except Exception as e:
                log(f"ট্রেইলিং ব্যর্থ: {str(e)[:120]}")
    return msg


def run_strategy2(api, cfg, cond, rows, snap, bal, eq, st, now):
    S = _sst(); c2 = s2_cfg(cfg)
    cond = cond if isinstance(cond, dict) else {}
    digits = int(cond.get("point_digits", 2) or 2)
    poss = [p for p in (snap.get("positions") or []) if p.get("instrument") == api.inst]
    bar5 = now.replace(minute=now.minute - now.minute % 5, second=0, microsecond=0)   # চলমান M5-এর শুরু
    b5 = bar5.timestamp()
    out = {"name": S2_NAME, "signal": S2["sig"] if S.get("s2_last") == b5 else None}
    msg = ""
    # ---- ট্রেইলিং (ট্রেড খোলা থাকলে প্রতি রিফ্রেশে)
    if poss:
        msg = "ট্রেড খোলা"
        msg = s2_trail(api, cfg, c2, poss, rows, digits, msg)
    else:
        for k in [k for k in S if k.startswith(("best_", "trail_t_"))]:
            del S[k]
    # ---- নতুন M5 ক্যান্ডেল শুরু: সদ্য বন্ধ M5 দিয়ে সিগন্যাল
    if S.get("s2_last") != b5 and time.time() - S2["try"] >= 5:
        S2["try"] = time.time()
        if S2["api"] is not api:
            S2["api"] = api; S2["f5"] = Feed("M5"); S2["f15"] = Feed("M15"); S2["f30"] = Feed("M30"); S2["f1"] = Feed("M1")
        r5 = S2["f5"].update(api, int(c2["s2_lookback"]) + 15)
        age = (now - bar5).total_seconds()
        cl5 = [r for r in r5 if r[0] < bar5]
        if not cl5 or cl5[-1][0] != bar5 - timedelta(minutes=5):
            if age > 120:
                S["s2_last"] = b5; _sst_save(); S2["sig"] = None
                msg = (msg + " · " if msg else "") + "M5 ডেটা আসেনি, এই বার বাদ"
            else:
                msg = (msg + " · " if msg else "") + "বন্ধ M5 ক্যান্ডেলের ডেটার অপেক্ষা"
        else:
            cb = bar5 - timedelta(minutes=5)          # সদ্য বন্ধ M5-এর শুরু: ব্যাকটেস্টে সিগন্যাল বারের সময়ই ধরা হয়েছে
            hr = cb.hour
            m15_start = cb.replace(minute=cb.minute - cb.minute % 15)
            m30_start = cb.replace(minute=cb.minute - cb.minute % 30)
            if str(c2["s2_profile_src"]) == "m5":
                # M96: প্রোফাইল ও ট্রেন্ড দুটোই M5 থেকে — সিগন্যাল বারের আগের ৯৬টা বন্ধ M5 ক্যান্ডেলের প্রোফাইল, M5 SMA50 ট্রেন্ড
                _cl5 = cl5[:-1]
                prof = s2_profile(_cl5, int(c2["s2_lookback"]), int(c2["s2_bins"]))
                trd = s2_trend(_cl5, int(c2["s2_sma"]))
            elif str(c2["s2_profile_src"]) == "m1":
                mins = int(c2["s2_m1_minutes"])
                r1 = [r for r in S2["f1"].update(api, mins + 25) if r[0] < m15_start]
                prof = s2_profile_m1(r1, m15_start, mins, int(c2["s2_bins"]))
            else:
                r15 = [r for r in S2["f15"].update(api, c2["s2_lookback"] + 5) if r[0] < m15_start]
                prof = s2_profile(r15, int(c2["s2_lookback"]), int(c2["s2_bins"]))
                r30 = [r for r in S2["f30"].update(api, c2["s2_sma"] + 5) if r[0] < m30_start]
                trd = s2_trend(r30, int(c2["s2_sma"]))
            S["s2_last"] = b5
            in_sess = c2["s2_start"] <= hr < c2["s2_end"]
            sig = None
            if prof and trd:
                sig = s2_signal(cl5[-1], prof[0], prof[1], trd, float(c2.get("s2_buffer", 0.5)))
            S2["sig"] = sig; out["signal"] = sig
            S2["ctx"] = ({"bar": cl5[-1][0].strftime("%Y-%m-%d %H:%M"), "close": round(cl5[-1][4], 3), "vah": round(prof[0], 3), "val": round(prof[1], 3),
                          "trend": "আপ" if trd == 1 else "ডাউন", "profile_src": str(c2["s2_profile_src"]),
                          "spread": round(float(rows[-1][6] or 0), 3) if rows else None} if (prof and trd) else {})
            if prof and trd:
                S2["info"] = (f"বার {cl5[-1][0].strftime('%H:%M')} · Close {cl5[-1][4]:.2f} · VAH {prof[0]:.2f} / VAL {prof[1]:.2f} · "
                              f"প্রোফাইল {str(c2['s2_profile_src']).upper()} · ট্রেন্ড {'আপ' if trd == 1 else 'ডাউন'} · সেশন {c2['s2_start']:02d}–{c2['s2_end']:02d} UTC "
                              f"{'ভেতরে' if in_sess else 'বাইরে'}")
            else:
                S2["info"] = "ডেটা কম (প্রোফাইলের ক্যান্ডেল আর ৫০টা বন্ধ ক্যান্ডেল লাগে)"
            spread = rows[-1][6] if rows else 0
            ts_ = str(cfg.get("trade_side", "both"))
            if sig and ts_ in ("buy", "sell") and sig != ts_:
                msg = (msg + " · " if msg else "") + f"{sig.upper()} সিগন্যাল, শুধু {ts_.upper()} নেওয়ার সেটিং তাই ঢুকিনি"
                _hist(sig, f"বাদ: শুধু {ts_.upper()} চালু")
            elif sig and not in_sess:
                msg = (msg + " · " if msg else "") + f"{sig.upper()} সিগন্যাল, সেশনের বাইরে তাই ঢুকিনি"
                _hist(sig, "সেশনের বাইরে")
            elif sig and poss:
                msg = (msg + " · " if msg else "") + f"{sig.upper()} সিগন্যাল উপেক্ষা (ট্রেড খোলা)"
                _hist(sig, "উপেক্ষা: ট্রেড খোলা")
            elif sig and age > ENTRY_S2:
                msg = f"{sig.upper()} সিগন্যাল, ক্যান্ডেল খোলার {int(age)}s পরে ধরা, ঢুকিনি"
                _hist(sig, "দেরি, ঢোকা হয়নি")
            elif sig and spread and spread > c2["s2_max_spread"]:
                msg = f"{sig.upper()} সিগন্যাল, স্প্রেড {spread:.2f} বেশি, ঢুকিনি"
                _hist(sig, "স্প্রেড বেশি")
            elif sig and not live_ok(cfg):
                msg = f"{sig.upper()} সিগন্যাল, ট্রেড মোড লাইভ নয় তাই অর্ডার যায়নি"
                _hist(sig, "ট্রেড মোড বন্ধ, অর্ডার যায়নি")
            elif sig:
                bid = rows[-1][4]; ask = bid + (rows[-1][6] or 0)
                entry = ask if sig == "buy" else bid
                sgn = 1 if sig == "buy" else -1
                sl = entry - sgn * c2["s2_sl"]; tp = entry + sgn * c2["s2_sl"] * c2["s2_rr"]
                vol = fmt_vol(cfg.get("lot", 0.01), cond.get("volume_step", "0.01"), cond.get("volume_min", "0.01"), cond.get("volume_max", "100"))
                S["s2_sent"] = b5; _sst_save()          # আগে চিহ্ন, পরে অর্ডার (এক বারে একবারই)
                try:
                    api.open_position(sig, vol, _price_str(sl, digits), _price_str(tp, digits))
                except Exception:
                    S["s2_sent"] = None; _sst_save(); raise
                LAST_ORDER.clear(); LAST_ORDER.update({"side": sig, "sl": float(sl), "tp": float(tp), "t": time.time()})
                log(f"স্ট্র্যাটেজি ২ অর্ডার: {sig} {vol} lot, SL {sl:.2f}, TP {tp:.2f}")
                _hist(sig, f"{sig.upper()} {vol} lot · SL {sl:.2f} · TP {tp:.2f}")
                msg = f"{sig.upper()} অর্ডার পাঠানো হয়েছে"
            else:
                msg = (msg + " · " if msg else "") + "এই বারে সিগন্যাল নেই"
            if sig:
                tg_notify(cfg, f"📢 {cfg.get('instrument', '')} {sig.upper()} সিগন্যাল (স্ট্র্যাটেজি ২)\n" + (S2["info"] or "") + "\n" + msg)
            _sst_save()
    out["info"] = (msg + "\n" if msg else "") + (S2["info"] or "")
    ctx = S2.get("ctx") or {}
    if ctx:      # এন্ট্রির শর্ত ও লেভেল (চার্ট আর Telegram /levels-এর জন্য)
        nxt = bar5 + timedelta(minutes=5)
        in_sess = c2["s2_start"] <= bar5.hour < c2["s2_end"]
        out["s2lv"] = {"vah": ctx["vah"], "val": ctx["val"], "trend": ctx["trend"], "bar": ctx["bar"][-5:], "close": ctx["close"],
                       "next": nxt.strftime("%H:%M"), "in_sess": in_sess, "sess": f"{c2['s2_start']:02d}–{c2['s2_end']:02d}",
                       "max_spread": c2["s2_max_spread"]}
        out["info"] += f"\nপরের চেক: {nxt.strftime('%H:%M')} UTC (M5 বন্ধের পর) · " + ("সেশনের ভেতরে" if in_sess else "সেশনের বাইরে, এন্ট্রি নেবে না")
    return out


ENTRY_S2 = 90     # নতুন M5 ক্যান্ডেল খোলার কত সেকেন্ডের মধ্যে ঢুকবে


def run_strategies(api, cfg, cond, rows, snap, bal, eq, st, now):
    """একটাই স্ট্র্যাটেজি: VAH/VAL Breakout (M5)।"""
    return run_strategy2(api, cfg, cond, rows, snap, bal, eq, st, now)


# ------------------------------------------------------------------ সাপ্তাহিক বন্ধ (শুক্রবার রাত → সোমবার ভোর)
def _hm(s):
    h, m = str(s).strip().split(":")
    h, m = int(h), int(m)
    if not (0 <= h < 24 and 0 <= m < 60):
        raise ValueError("সময় HH:MM হতে হবে")
    return h * 60 + m


def market_pause(cfg, now=None):
    """সাপ্তাহিক বন্ধের সময় হলে খোলার সময় (UTC datetime) রিটার্ন করে, নইলে None।
    wk_tz = UTC থেকে ঘণ্টার পার্থক্য; দিন: ০=সোম … ৪=শুক্র … ৬=রবি। বন্ধের মিনিট থেকে খোলার মিনিটের আগ পর্যন্ত বন্ধ।"""
    try:
        if not cfg.get("wk_on"):
            return None
        now = now or datetime.now(timezone.utc)
        off = float(cfg.get("wk_tz", 0))
        loc = now + timedelta(hours=off)
        t = loc.weekday() * 1440 + loc.hour * 60 + loc.minute
        ct = int(cfg["wk_close_dow"]) * 1440 + _hm(cfg["wk_close_hm"])
        ot = int(cfg["wk_open_dow"]) * 1440 + _hm(cfg["wk_open_hm"])
        if ct == ot:
            return None
        paused = (ct <= t < ot) if ct < ot else (t >= ct or t < ot)
        if not paused:
            return None
        mins = (ot - t) % 10080
        return loc.replace(second=0, microsecond=0) + timedelta(minutes=mins) - timedelta(hours=off)
    except Exception:
        return None


def pause_text(cfg, rp):
    loc = rp + timedelta(hours=float(cfg.get("wk_tz", 0)))
    return f"{loc:%a %H:%M} (UTC{float(cfg.get('wk_tz', 0)):+g})"


def worker():
    global API
    global COND
    global HUB
    api = None; feed = None; cond = None; ver = -1; last_err = None; err_n = 0; was_paused = False
    prev_pos = None; prev_ord = None; prev_bal = None; last_deals = 0; acc_info = None; last_lim = 0; lim_info = None
    while True:
        poll = 10
        try:
            with LOCK:
                cfg = dict(CFG); v = CFG_VER
            poll = POLL
            rp = market_pause(cfg)
            if rp:
                # সাপ্তাহিক বন্ধ: সব সংযোগ বন্ধ, API-তে কিছুই পাঠানো হয় না
                if not was_paused:
                    was_paused = True
                    if HUB is not None:
                        HUB.stop(); HUB = None
                    api = None; API = None; feed = None
                    prev_pos = prev_ord = prev_bal = None
                    log(f"🌙 সাপ্তাহিক বন্ধ শুরু। {pause_text(cfg, rp)} পর্যন্ত API-তে কোনো রিকোয়েস্ট যাবে না")
                    tg_notify(dict(cfg), f"🌙 সাপ্তাহিক বন্ধ শুরু। {pause_text(cfg, rp)} পর্যন্ত API রিকোয়েস্ট বন্ধ। খোলা ট্রেড থাকলে সেটা নিজের SL/TP-তে থাকবে, ট্রেইলিং চলবে না।")
                last_err = None; err_n = 0
                with LOCK:
                    STATE.update(error=None, info=f"🌙 সাপ্তাহিক বন্ধ, {pause_text(cfg, rp)}-এ আবার চালু হবে",
                                 updated=datetime.now(timezone.utc).strftime("%H:%M:%S") + " UTC")
                time.sleep(max(1.0, min(30.0, (rp - datetime.now(timezone.utc)).total_seconds())))
                continue
            if was_paused:
                was_paused = False
                log("☀️ সাপ্তাহিক বন্ধ শেষ, সংযোগ নতুন করে করা হচ্ছে")
                tg_notify(dict(cfg), "☀️ সাপ্তাহিক বন্ধ শেষ, বট আবার সংযোগ করছে।")
            if api is None or v != ver:
                api = None; API = None
                if not configured(cfg):
                    raise RuntimeError("Settings ট্যাবে API তথ্য আর প্রাইভেট কী দাও")
                tmp = Api(cfg)
                acc = tmp.account(); cond = tmp.conditions()
                api = tmp; API = tmp; feed = Feed(cfg["tf"]); COND = cond if isinstance(cond, dict) else {}
                sg = (tmp.base, tmp.key, tmp.acc, tmp.inst)
                if not cfg.get("ws_fallback", True):
                    if HUB is not None:
                        HUB.stop(); HUB = None
                elif HUB is None or HUB.sig != sg:
                    if HUB is not None:
                        HUB.stop()
                    HUB = LiveHub(tmp, sg); HUB.start()
                tmp.hub = HUB
                prev_pos = prev_ord = prev_bal = None; last_deals = 0; last_lim = 0; lim_info = None
                st_ = acc.get("settings") or {}
                acc_info = {"id": acc.get("account_id") or cfg["account_id"], "name": acc.get("account_name"),
                            "demo": acc.get("is_demo"), "leverage": st_.get("leverage") or acc.get("leverage"),
                            "currency": st_.get("currency") or acc.get("currency"), "trade_mode": st_.get("trade_mode") or acc.get("trade_mode"),
                            "inst": api.inst, "digits": (cond or {}).get("point_digits") if isinstance(cond, dict) else None}
                ver = v
                with LOCK:
                    STATE["is_demo"] = acc.get("is_demo"); STATE["history"] = hist_recent()
                log(f"সংযোগ ঠিক | {api.inst} | {'ডেমো' if acc.get('is_demo') is True else 'আসল/অজানা'} অ্যাকাউন্ট")
                if cfg["mode"] == "live" and acc.get("is_demo") is not True and not REAL_OK:
                    force_off("আসল অ্যাকাউন্টে লাইভ আবার নিশ্চিত করতে হবে"); cfg["mode"] = "off"
            now = datetime.now(timezone.utc)
            rows = feed.update(api, 60)
            snap = api.snapshot()
            ast = snap.get("account_state") or {}
            bal = float(ast.get("balance", 0) or 0); eq = float(ast.get("equity", bal) or bal)
            st = day_state(now, eq)
            try:
                tv = build_trade_view(api, snap, rows, None, cfg)
            except Exception:
                tv = {"positions": [], "plan": None}
            try:
                track_trades(api, cfg, tv, rows, now)
            except Exception as e:
                m = str(e)[:150]
                if m != MGR_ERR[0]:
                    MGR_ERR[0] = m; log(f"ইতিহাস ত্রুটি: {m}")
            # রিয়েল-টাইম ইভেন্ট: আগের স্ন্যাপশটের সাথে মিলিয়ে
            ords = [o for o in (snap.get("orders") or []) if o.get("order_type") != "sltp" and o.get("state") in (None, "placed", "pending_new")]
            cur_pos = {str(p.get("position_id")): p for p in (snap.get("positions") or []) if p.get("instrument") == api.inst}
            cur_ord = {str(o.get("order_id")): o for o in ords}
            if prev_pos is not None:
                for i, p in cur_pos.items():
                    if i not in prev_pos:
                        push_event(f"Position opened: {api.inst} {str(p.get('direction') or p.get('side') or '').title()} {p.get('volume')}")
                for i in prev_pos:
                    if i not in cur_pos:
                        push_event(f"Position closed: #{i}", "b")
                for i, o in cur_ord.items():
                    if i not in prev_ord:
                        push_event(f"Order placed: #{i} {o.get('order_type')} {o.get('price')}", "b")
                for i in prev_ord:
                    if i not in cur_ord and i not in cur_pos:
                        push_event(f"Order removed/filled: #{i}", "b")
                if prev_bal is not None and abs(bal - prev_bal) >= 0.005:
                    push_event(f"Balance updated: {bal - prev_bal:+.2f}", "b")
            prev_pos, prev_ord, prev_bal = cur_pos, cur_ord, bal
            if time.time() - last_deals > 15:
                last_deals = time.time()
                try:
                    ds = sorted(api.deals(now - timedelta(days=7), 30), key=lambda d: str(d.get("create_time")), reverse=True)[:10]
                    dl = [{"id": d.get("deal_id"), "sym": d.get("instrument"), "type": d.get("direction") or d.get("type"),
                           "vol": d.get("volume"), "price": d.get("price"), "time": str(d.get("create_time"))[5:16].replace("T", " "),
                           "profit": d.get("profit")} for d in ds]
                    with LOCK:
                        STATE["deals"] = dl
                except Exception:
                    pass
            pend = [{"id": o.get("order_id"), "side": o.get("direction") or o.get("side"), "type": o.get("order_type"),
                     "price": o.get("price"), "volume": o.get("volume")} for o in ords]
            if time.time() - last_lim > 300:
                last_lim = time.time()
                try:
                    rest = ((api.limits().get("limits") or {}).get("rest")) or {}
                    gl = rest.get("global_account_rate") or {}
                    ms = [{"method": m.get("http_method"), "path": m.get("path"), "limit": (m.get("rate_limit") or {}).get("limit"),
                           "win": (m.get("rate_limit") or {}).get("window_seconds")}
                          for m in rest.get("methods") or [] if any(x in str(m.get("path")) for x in ("/snapshot", "/candles", "/orders", "/positions"))][:8]
                    lim_info = {"limit": gl.get("limit"), "win": gl.get("window_seconds") or 60, "methods": ms}
                except Exception:
                    pass
            sres = None
            if cfg.get("strategy_on"):
                why = safety_check(cfg, st, eq)
                if why:
                    safety_stop(why); cfg = dict(cfg, strategy_on=False)
            try:
                if cfg.get("strategy_on"):
                    sres = run_strategies(api, cfg, cond, rows, snap, bal, eq, st, now)
                    sres = sres if isinstance(sres, dict) else None
            except Exception as e:
                m = str(e)[:150]
                if m != MGR_ERR[0]:
                    MGR_ERR[0] = m; log(f"স্ট্র্যাটেজি ত্রুটি: {m}")
            with LOCK:
                STATE.update(error=None, updated=now.strftime("%H:%M:%S") + " UTC", account=ast,
                             positions=snap.get("positions") or [],
                             orders=len([o for o in (snap.get("orders") or []) if o.get("order_type") != "sltp" and o.get("state") in (None, "placed", "pending_new")]),
                             signal=(sres or {}).get("signal"), s2lv=(sres or {}).get("s2lv"),
                             info=(sres or {}).get("info") or ("স্ট্র্যাটেজি বন্ধ আছে" if not cfg.get("strategy_on") else "অপেক্ষা করছে"),
                             strategy={"on": bool(cfg.get("strategy_on")), "name": (sres or {}).get("name") or S2_NAME, "live": live_ok(cfg), "lot": cfg.get("lot")},
                             limits=lim_info, api_used=req_count((lim_info or {}).get("win") or 60), api_rps=req_count(1), api_rpm=req_count(60),
                             mode=cfg["mode"],
                             start_equity=st["start_equity"], trade=tv, pending=pend, acc_info=acc_info)
                if rows:
                    STATE["price"] = rows[-1][4]; STATE["spread"] = rows[-1][6]
                    STATE["bar"] = rows[-1][0].strftime("%H:%M")
            last_err = None; err_n = 0
        except Exception as e:
            msg = str(e)[:300]
            with LOCK:
                STATE["error"] = msg
            if msg != last_err:
                log(f"ত্রুটি: {msg}"); last_err = msg
            err_n += 1
            try:
                mx_err = int(float(CFG.get("sf_max_errors") or 0))
            except (TypeError, ValueError):
                mx_err = 0
            if mx_err > 0 and err_n == mx_err and CFG.get("strategy_on"):
                safety_stop(f"টানা {err_n}টা ত্রুটি")
            if err_n % 5 == 0 and api is not None:
                log("কয়েকবার টানা ত্রুটি, API সংযোগ নতুন করে করা হচ্ছে (অ্যাকাউন্ট আর শর্ত আবার আনা হবে)")
                api = None; API = None
            poll = min(30, max(2, poll) * min(err_n, 10))
        time.sleep(poll)


def public_cfg():
    with LOCK:
        c = dict(CFG)
    k = str(c["api_key"])
    out = {x: c[x] for x in DEFAULTS if x not in ("api_key", "private_key_file", "tg_token")}
    out["api_key_mask"] = ("••••" + k[-4:]) if k else ""
    t = str(c.get("tg_token") or "")
    out["tg_token_mask"] = ("••••" + t[-4:]) if t else ""
    out["key_saved"] = os.path.exists(c["private_key_file"])
    return out


STR_KEYS = ("base_url", "api_key", "account_id", "instrument", "mode", "tf")
def _i(x):
    return int(float(x))


NUM_KEYS = (("wk_tz", float), ("wk_close_dow", _i), ("wk_open_dow", _i), ("contract", float), ("lot", float), ("sf_daily_loss_pct", float), ("sf_max_trades_day", _i),
            ("sf_max_errors", _i), ("sf_max_lot", float))


def apply_settings(d):
    global CFG, CFG_VER, REAL_OK
    with LOCK:
        c = dict(CFG)
        old = dict(CFG)
    prev_mode = c["mode"]
    for k in STR_KEYS:
        v = str(d.get(k, "")).strip()
        if v:
            c[k] = v
    for k, t in NUM_KEYS:
        v = str(d.get(k, "")).strip()
        if v != "":
            c[k] = t(v)
    if "strategy_on" in d:
        c["strategy_on"] = bool(d["strategy_on"])
    for k in [k for k in DEFAULTS if k.startswith("s2_") and k in d and str(d[k]).strip() != ""]:
        v = d[k]
        if k == "s2_trail_on":
            c[k] = str(v).lower() in ("on", "true", "1")
        elif k == "s2_profile_src":
            if str(v) not in ("m15", "m1", "m5"):
                raise ValueError("প্রোফাইল m15, m1 বা m5")
            c[k] = str(v)
        else:
            c[k] = type(DEFAULTS[k])(float(v)) if isinstance(DEFAULTS[k], int) else float(v)
    if str(d.get("tg_token", "")).strip():
        c["tg_token"] = str(d["tg_token"]).strip()
    if "tg_chat" in d:
        c["tg_chat"] = str(d["tg_chat"]).strip()
    if "trade_side" in d:
        v = str(d["trade_side"]).strip().lower()
        if v not in ("both", "buy", "sell"):
            raise ValueError("ট্রেডের দিক: both, buy বা sell")
        c["trade_side"] = v
    if "tg_on" in d:
        c["tg_on"] = str(d["tg_on"]).lower() in ("on", "true", "1")
    if "wk_on" in d:
        c["wk_on"] = str(d["wk_on"]).lower() in ("on", "true", "1")
    for k in ("wk_close_hm", "wk_open_hm"):
        if str(d.get(k, "")).strip():
            c[k] = str(d[k]).strip()
    if "ws_fallback" in d:
        c["ws_fallback"] = str(d["ws_fallback"]).lower() in ("on", "true", "1")
    if c["tg_on"] and not (c["tg_token"] and c["tg_chat"]):
        raise ValueError("Telegram চালু করতে Bot Token আর Chat ID দুটোই লাগবে")
    if c["base_url"] and not (c["base_url"].startswith("https://") or c["base_url"].startswith(("http://127.0.0.1", "http://localhost"))):
        raise ValueError("Base URL https:// দিয়ে শুরু হতে হবে")
    if c["tf"] not in TF_MIN:
        raise ValueError("টাইমফ্রেম: " + ", ".join(TF_MIN))
    if c["mode"] not in ("off", "live"):
        raise ValueError("মোড off বা live")
    try:
        _hm(c["wk_close_hm"]); _hm(c["wk_open_hm"])
    except Exception:
        raise ValueError("সাপ্তাহিক বন্ধের সময় HH:MM ফরম্যাটে দাও (যেমন 23:59)")
    if not (-12 <= c["wk_tz"] <= 14) or not (0 <= c["wk_close_dow"] <= 6) or not (0 <= c["wk_open_dow"] <= 6):
        raise ValueError("সাপ্তাহিক বন্ধ: সময় অঞ্চল -12 থেকে 14, দিন সোম–রবির মধ্যে হতে হবে")
    if c["contract"] <= 0:
        raise ValueError("contract শূন্যের বেশি হতে হবে")
    if not (0 < c["lot"] <= 100):
        raise ValueError("লট 0 এর বেশি এবং 100 এর কম হতে হবে")
    if not (0 <= c["sf_daily_loss_pct"] <= 100):
        raise ValueError("দৈনিক লস সীমা 0 থেকে 100 এর মধ্যে হতে হবে (0 = বন্ধ)")
    if not (0 <= c["s2_start"] <= 23) or not (1 <= c["s2_end"] <= 24) or c["s2_start"] >= c["s2_end"]:
        raise ValueError("এন্ট্রি সেশন: শুরু 0–23, শেষ 1–24 (UTC ঘণ্টা) আর শুরু < শেষ হতে হবে। ডিফল্ট 12–17")
    if c["sf_max_trades_day"] < 0 or c["sf_max_errors"] < 0 or c["sf_max_lot"] < 0:
        raise ValueError("সেফটি সীমা ঋণাত্মক হতে পারে না (0 = বন্ধ)")
    if ("lot" in d or "sf_max_lot" in d) and c["sf_max_lot"] > 0 and c["lot"] > c["sf_max_lot"]:
        raise ValueError(f"লট ({c['lot']}) সর্বোচ্চ লট সীমা ({c['sf_max_lot']})-এর বেশি। আগে সীমা বাড়াও বা লট কমাও")
    pk = str(d.get("private_key", "")).strip()
    creds_changed = bool(pk) or any(str(c[k]).strip() != str(old[k]).strip() for k in ("api_key", "account_id", "base_url"))
    if creds_changed and c["mode"] != "off":
        c["mode"] = "off"; REAL_OK = False
        log("API তথ্য বদলেছে, নিরাপত্তার জন্য ট্রেড মোড বন্ধ করা হলো। নতুন অ্যাকাউন্ট দেখে আবার চালু করো")
    if c["mode"] == "live" and prev_mode != "live":
        is_demo = STATE["is_demo"]
        if is_demo is None:
            raise ValueError("অ্যাকাউন্টের ধরন এখনো জানা যায়নি, কয়েক সেকেন্ড পরে আবার চেষ্টা করো")
        if is_demo is False:
            if str(d.get("confirm_account", "")).strip() != str(c["account_id"]).strip():
                raise ValueError("এটা আসল অ্যাকাউন্ট। অ্যাকাউন্ট নম্বর ঠিকভাবে লিখে নিশ্চিত করো")
            REAL_OK = True
    if pk:
        tmp = KEY_FILE + ".tmp"
        write_private(tmp, pk + "\n")
        try:
            load_private_key(tmp)
        except Exception:
            os.remove(tmp)
            raise ValueError("প্রাইভেট কী পড়া যায়নি (PEM বা ৩২-বাইট সিড দাও)")
        os.replace(tmp, KEY_FILE)
        c["private_key_file"] = KEY_FILE
    write_private(SET_FILE, json.dumps(c, indent=1))
    with LOCK:
        CFG = c; CFG_VER += 1
        STATE["error"] = None; STATE["mode"] = c["mode"]
    log(f"সেটিংস সেভ হয়েছে (মোড: {c['mode']})")


# ------------------------------------------------------------------ ওয়েব UI
PAGE = r'''<!doctype html><html lang="bn"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#04080c"><meta name="color-scheme" content="dark"><title>Exness Bot</title>
<style>
:root{--bg:#04080c;--line:rgba(0,229,255,.16);--tx:#e4f6fa;--mut:#6c8693;--acc:#00e5ff;--acc2:#19f5d0;--up:#19f5d0;--dn:#ff4d6d;--warn:#ffd24d;--peek:92px;--r:14px}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html,body{height:100%}
body{margin:0;background:radial-gradient(120% 55% at 50% -10%,rgba(0,229,255,.11),transparent 60%),var(--bg);color:var(--tx);font:15px/1.4 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;overflow:hidden;overscroll-behavior:none}
.mono,.v,.pc-g b,.ro,.log,.pcpl{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
button{font-family:inherit;cursor:pointer}
button:focus-visible,input:focus-visible,textarea:focus-visible,.shh:focus-visible{outline:2px solid var(--acc);outline-offset:2px}
.hide{display:none!important}
.grow{flex:1}
.up{color:var(--up)}.dn{color:var(--dn)}
.mut{color:var(--mut);font-size:13px}
#app{display:flex;flex-direction:column;height:100vh;height:100dvh}
.top{display:flex;align-items:center;gap:10px;padding:max(8px,env(safe-area-inset-top)) 12px 8px}
.brand{display:flex;align-items:center;gap:7px;font-weight:800;letter-spacing:.16em;font-size:15px}
.brand i{font-style:normal;color:var(--acc);text-shadow:0 0 12px rgba(0,229,255,.75)}
.logo{width:10px;height:10px;border-radius:3px;background:var(--acc);box-shadow:0 0 12px var(--acc);transform:rotate(45deg)}
.tag{padding:3px 9px;border-radius:99px;font-size:11px;font-weight:700;letter-spacing:.08em;border:1px solid var(--line);color:var(--acc);background:rgba(0,229,255,.08)}
.tag.real{color:#fff;background:rgba(255,77,109,.28);border-color:var(--dn)}
.pill{min-height:38px;padding:0 14px;border-radius:99px;border:1px solid var(--line);background:rgba(255,255,255,.04);color:var(--tx);font-size:12px;font-weight:700;letter-spacing:.04em;white-space:nowrap}
.pill.m-dry{color:var(--warn);border-color:rgba(255,210,77,.4)}
.pill.m-live{color:var(--up);border-color:rgba(25,245,208,.5);box-shadow:0 0 12px rgba(25,245,208,.2)}
.pill.danger{color:#fff;background:rgba(255,77,109,.3);border-color:var(--dn)}
.ib{width:44px;height:44px;border-radius:12px;border:1px solid var(--line);background:rgba(255,255,255,.03);color:var(--acc);display:grid;place-items:center}
.tools{display:flex;gap:6px;padding:2px 12px 6px}
.chip{flex:1;min-width:0;min-height:36px;padding:0 4px;border-radius:10px;border:1px solid var(--line);background:rgba(255,255,255,.03);color:var(--mut);font-size:12.5px;font-weight:700;display:inline-flex;align-items:center;justify-content:center;gap:5px;white-space:nowrap}
.chip.on{color:var(--acc);border-color:rgba(0,229,255,.55);background:rgba(0,229,255,.1)}
.chip.tf.on{background:var(--acc);color:#001318;border-color:var(--acc);box-shadow:0 0 14px rgba(0,229,255,.45)}
.dot{width:7px;height:7px;border-radius:50%;background:var(--c);box-shadow:0 0 8px var(--c)}
.sep{flex:none;width:1px;background:var(--line);margin:5px 2px}
.ro{padding:0 14px 6px;font-size:11px;color:var(--mut);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;min-height:18px}
.ro b{color:var(--tx);font-weight:600}
.cw{position:relative;flex:1;min-height:0;margin-bottom:var(--peek);border-top:1px solid var(--line)}
.cw canvas{position:absolute;inset:0;width:100%;height:100%;display:block;touch-action:none}
.cerr{position:absolute;left:12px;right:12px;top:8px;color:var(--dn);font-size:12px;pointer-events:none}
.sheet{position:fixed;left:0;right:0;bottom:0;height:var(--peek);max-width:720px;margin:0 auto;z-index:20;display:flex;flex-direction:column;background:linear-gradient(180deg,#0d1922,#050a0e);border-top:1px solid rgba(0,229,255,.38);border-radius:22px 22px 0 0;box-shadow:0 -12px 40px rgba(0,0,0,.65),0 -2px 26px rgba(0,229,255,.14);transition:height .28s cubic-bezier(.2,.8,.2,1)}
.shh{flex:none;padding:8px 18px calc(10px + env(safe-area-inset-bottom));touch-action:none;cursor:grab;user-select:none;-webkit-user-select:none}
.grab{width:42px;height:4px;border-radius:4px;background:rgba(0,229,255,.45);margin:0 auto 10px}
.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}
.stat i{display:block;font-style:normal;font-size:10.5px;letter-spacing:.08em;text-transform:uppercase;color:var(--mut)}
.stat .v{font-size:18px;font-weight:700;white-space:nowrap}
.v.up{text-shadow:0 0 14px rgba(25,245,208,.45)}.v.dn{text-shadow:0 0 14px rgba(255,77,109,.45)}
.shb{flex:1;overflow-y:auto;padding:2px 14px calc(22px + env(safe-area-inset-bottom));overscroll-behavior:contain}
.card{background:rgba(255,255,255,.03);border:1px solid var(--line);border-radius:var(--r);padding:12px;margin-top:10px}
.card h4{margin:0 0 6px;font-size:11px;letter-spacing:.1em;text-transform:uppercase;color:var(--acc);font-weight:700;display:flex;justify-content:space-between}
.row{display:flex;justify-content:space-between;gap:8px;padding:6px 0;font-size:14px;border-top:1px solid rgba(0,229,255,.07)}
.row b{text-align:right}
.pc{border:1px solid var(--line);border-radius:12px;padding:10px;margin-top:8px;background:rgba(0,229,255,.04)}
.pc-h{display:flex;align-items:center;gap:8px;font-size:14px}
.pcpl{margin-left:auto;font-weight:700}
.side{padding:2px 8px;border-radius:6px;font-size:11px;font-weight:800;letter-spacing:.06em}
.side.up{background:rgba(25,245,208,.15)}.side.dn{background:rgba(255,77,109,.15)}
.vol{color:var(--mut);font-size:12px}
.pc-g{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin-top:8px}
.pc-g i{display:block;font-style:normal;font-size:10px;letter-spacing:.08em;color:var(--mut)}
.pc-g b{font-size:14px}
.empty{color:var(--mut);font-size:13px;padding:6px 0}
.seg{display:flex;gap:6px;margin-top:4px}
.seg button{flex:1;min-height:44px;border-radius:10px;border:1px solid var(--line);background:rgba(255,255,255,.03);color:var(--mut);font-weight:700;font-size:13px}
.seg button.on{background:var(--acc);color:#001318;border-color:var(--acc);box-shadow:0 0 16px rgba(0,229,255,.4)}
.seg button.on.danger{background:var(--dn);border-color:var(--dn);color:#fff;box-shadow:0 0 16px rgba(255,77,109,.45)}
.h{font-size:13px;border-top:1px solid rgba(0,229,255,.07);padding:6px 0;word-break:break-word}
.log{font-size:11.5px;line-height:1.6;color:#9fb6c0;word-break:break-word}
.err{color:var(--dn);font-size:13px;word-break:break-word;margin-top:10px}
.st{position:fixed;inset:0;z-index:40;background:var(--bg);overflow-y:auto;padding:0 14px 48px}
.stw{max-width:640px;margin:0 auto}
.sth{position:sticky;top:0;z-index:2;display:flex;align-items:center;gap:10px;padding:max(10px,env(safe-area-inset-top)) 0 10px;background:linear-gradient(var(--bg) 75%,transparent)}
.sth b{font-size:17px;letter-spacing:.04em}
.sec{margin:22px 0 0;font-size:12px;letter-spacing:.1em;text-transform:uppercase;color:var(--acc)}
label{display:block;margin-top:12px;font-size:13px;color:var(--mut)}
input,textarea{width:100%;min-height:44px;padding:10px 12px;margin-top:5px;border-radius:10px;border:1px solid var(--line);background:#050b10;color:var(--tx);font-size:16px;font-family:inherit}
input:focus,textarea:focus{outline:none;border-color:var(--acc);box-shadow:0 0 0 3px rgba(0,229,255,.15)}
textarea{height:100px;font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12px}
.save{width:100%;min-height:50px;margin-top:18px;border:0;border-radius:12px;background:linear-gradient(90deg,var(--acc),var(--acc2));color:#001318;font-size:16px;font-weight:800;box-shadow:0 6px 24px rgba(0,229,255,.3)}
button.busy{opacity:.65;pointer-events:none}
button.busy::after{content:"";display:inline-block;width:14px;height:14px;margin-left:8px;border:2px solid currentColor;border-right-color:transparent;border-radius:50%;animation:sp .7s linear infinite;vertical-align:-2px}
@keyframes sp{to{transform:rotate(360deg)}}
@media (prefers-reduced-motion:reduce){*{transition:none!important;animation:none!important}}
.top .ib{width:40px;height:40px;flex:none}
.tools{align-items:center}
.tfwrap{position:relative;flex:none}
.tfb{min-width:68px;padding:0 12px}
.chip svg{flex:none}
.menu{position:absolute;top:42px;left:0;z-index:30;min-width:104px;padding:6px;border-radius:12px;border:1px solid var(--line);background:#0a141b;box-shadow:0 12px 30px rgba(0,0,0,.6);display:flex;flex-direction:column;gap:4px}
.menu button{min-height:38px;border-radius:8px;border:0;background:transparent;color:var(--mut);font-weight:700;font-size:13px;text-align:left;padding:0 12px}
.menu button.on{background:var(--acc);color:#001318}
.bd{position:fixed;inset:0;z-index:50;background:rgba(0,0,0,.55);backdrop-filter:blur(2px)}
.drawer{position:fixed;top:0;bottom:0;z-index:60;width:min(92vw,400px);display:flex;flex-direction:column;background:linear-gradient(180deg,#0d1922,#050a0e);box-shadow:0 0 40px rgba(0,0,0,.7);visibility:hidden;transition:transform .28s cubic-bezier(.2,.8,.2,1),visibility 0s .28s}
.drawer.right{right:0;border-left:1px solid rgba(0,229,255,.38);border-radius:22px 0 0 22px;transform:translateX(105%)}
.drawer.left{left:0;border-right:1px solid rgba(0,229,255,.38);border-radius:0 22px 22px 0;transform:translateX(-105%)}
.drawer.open{transform:none;visibility:visible;transition:transform .28s cubic-bezier(.2,.8,.2,1),visibility 0s}
.dh{flex:none;display:flex;align-items:center;gap:8px;padding:max(10px,env(safe-area-inset-top)) 12px 10px;border-bottom:1px solid var(--line)}
.dh b{font-size:16px;letter-spacing:.04em}
.db{flex:1;overflow-y:auto;padding:4px 14px calc(24px + env(safe-area-inset-bottom));overscroll-behavior:contain}
.ib.on{background:rgba(0,229,255,.16);border-color:var(--acc)}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:10px}
.grid3{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin-top:10px}
.tile{padding:10px;border:1px solid var(--line);border-radius:12px;background:rgba(255,255,255,.03)}
.tile i{display:block;font-style:normal;font-size:10.5px;letter-spacing:.08em;text-transform:uppercase;color:var(--mut)}
.tile .v{font-size:17px;font-weight:700;white-space:nowrap}
.mini{min-height:32px;padding:0 10px;border-radius:8px;border:1px solid var(--line);background:rgba(255,255,255,.05);color:var(--tx);font-size:12px;font-weight:700}
.tb{display:grid;grid-template-columns:1.1fr .8fr 1.2fr 1.2fr 1fr;gap:4px;font-size:12px;padding:6px 0 0;border-top:1px solid rgba(0,229,255,.07);font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
.tb.th{color:var(--mut);font-size:10.5px;letter-spacing:.06em;text-transform:uppercase;border-top:0;padding-top:2px}
.tb span:last-child{text-align:right}
.tbt{font-size:11px;padding-bottom:4px}
.ev{display:flex;align-items:center;gap:8px;font-size:12.5px;padding:6px 0;border-top:1px solid rgba(0,229,255,.07)}
.ev span:nth-child(2){flex:1}
.shh{padding:10px 18px 4px}
.grab{margin:0 auto 6px}
.qwrap{flex:none;padding:0 14px calc(10px + env(safe-area-inset-bottom))}
.qrow{display:grid;grid-template-columns:1fr auto 1fr;gap:8px;align-items:stretch}
.qb{min-height:52px;border-radius:12px;border:1px solid;display:flex;flex-direction:column;align-items:center;justify-content:center;color:var(--tx);font-weight:800}
.qb i{font-style:normal;font-size:11px;letter-spacing:.1em;opacity:.85}
.qb b{font-size:16px;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
.qb.sell{background:rgba(255,77,109,.2);border-color:var(--dn)}
.qb.buy{background:rgba(25,245,208,.16);border-color:var(--up)}
.lot{display:flex;align-items:center;gap:4px}
.lot button{width:34px;min-height:52px;border-radius:10px;border:1px solid var(--line);background:rgba(255,255,255,.04);color:var(--acc);font-size:20px;font-weight:700}
.lot input{width:68px;min-height:52px;margin:0;padding:0 4px;text-align:center;font-weight:700}
.otypes{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:4px}
.ot{min-height:46px;border-radius:10px;border:1px solid var(--line);background:rgba(255,255,255,.03);color:var(--mut);font-weight:700;font-size:13px}
.ot.b{color:var(--up)}.ot.s{color:var(--dn)}
.ot.on{background:var(--acc);color:#001318;border-color:var(--acc);box-shadow:0 0 16px rgba(0,229,255,.4)}
.save.gb{background:linear-gradient(90deg,var(--up),var(--acc))}
.save.gs{background:linear-gradient(90deg,var(--dn),#ff8a5c);color:#fff;box-shadow:0 6px 24px rgba(255,77,109,.3)}
.two{display:grid;grid-template-columns:1fr 1fr;gap:8px}
.toast{position:fixed;left:50%;transform:translateX(-50%);bottom:calc(var(--peek) + 12px);z-index:70;max-width:92vw;padding:10px 14px;border-radius:12px;border:1px solid var(--acc);background:#0a141b;font-size:13px;box-shadow:0 8px 30px rgba(0,0,0,.6)}
.toast.bad{border-color:var(--dn);color:var(--dn)}
.modal{position:fixed;inset:0;z-index:80;background:rgba(0,0,0,.6);display:flex;align-items:flex-end;justify-content:center}
.mbox{width:100%;max-width:520px;max-height:82dvh;display:flex;flex-direction:column;background:linear-gradient(180deg,#0d1922,#050a0e);border:1px solid rgba(0,229,255,.38);border-radius:22px 22px 0 0}
.ir{display:flex;align-items:center;gap:10px;padding:10px 0;border-top:1px solid rgba(0,229,255,.07)}
.ir .in{flex:1;font-size:14px}
.pin{width:64px;min-height:34px;margin:0;padding:0 8px;text-align:center;font-size:14px}
.sw{flex:none;width:46px;height:26px;border-radius:99px;border:1px solid var(--line);background:rgba(255,255,255,.06);position:relative}
.sw::after{content:"";position:absolute;top:2px;left:2px;width:20px;height:20px;border-radius:50%;background:var(--mut);transition:left .2s}
.sw.on{background:rgba(0,229,255,.25);border-color:var(--acc)}
.sw.on::after{left:22px;background:var(--acc)}
:root{--peek:0px}
.cw{margin-bottom:env(safe-area-inset-bottom)}
.toast{bottom:24px}
.lbar{height:8px;border-radius:6px;background:rgba(255,255,255,.08);overflow:hidden;margin:6px 0}
.lbar i{display:block;height:100%;background:linear-gradient(90deg,var(--up),var(--acc))}
.lbar.hot i{background:linear-gradient(90deg,#ffd24d,var(--dn))}
</style><script>(function(){const f=window.fetch;window.fetch=async function(){const r=await f.apply(this,arguments);if(r.status===401){location.href="/login";}return r;};})();</script></head><body>
<div id="app">
<header class="top">
<button class="ib" onclick="openDrawer('l')" aria-label="অ্যাকাউন্ট প্যানেল"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M4 6h16M4 12h16M4 18h10"/></svg></button>
<div class="brand"><span class="logo"></span>EXNESS<i>BOT</i></div><span id="demo" class="tag hide"></span><div class="grow"></div>
<button id="modepill" class="pill m-off" onclick="openDrawer('r')" aria-label="ট্রেড মোড">বন্ধ</button>
<button class="ib" onclick="openDrawer('r')" aria-label="ডান প্যানেল"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M3 6h9M18 6h3M3 12h3M12 12h9M3 18h11M20 18h1"/><circle cx="15" cy="6" r="2.2"/><circle cx="9" cy="12" r="2.2"/><circle cx="17" cy="18" r="2.2"/></svg></button>
</header>
<div class="tools">
<div id="tfwrap" class="tfwrap"><button id="tfb" class="chip tfb" onclick="toggleTf(event)" aria-haspopup="true">5m ▾</button>
<div id="tfm" class="menu hide"><button data-tf="M1" onclick="setTF('M1')">1m</button><button data-tf="M5" class="on" onclick="setTF('M5')">5m</button><button data-tf="M15" onclick="setTF('M15')">15m</button><button data-tf="M30" onclick="setTF('M30')">30m</button><button data-tf="H1" onclick="setTF('H1')">1h</button><button data-tf="H4" onclick="setTF('H4')">4h</button></div></div>
<button class="chip" onclick="openInd()"><svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 17l5-6 4 3 5-8 4 5"/></svg>Indicators</button>
<button class="chip" onclick="MANUAL=false;YS=1;YOFF=0;draw()">অটো</button>
</div>
<div id="ro" class="ro">-</div>
<main class="cw" id="cw"><canvas id="cv"></canvas><div id="cerr" class="cerr"></div></main>
</div>


<div id="bd" class="bd hide" onclick="closeDrawers()"></div>

<aside id="ld" class="drawer left" aria-label="অ্যাকাউন্ট প্যানেল">
<div class="dh"><b>অ্যাকাউন্ট</b><div class="grow"></div><button class="ib" onclick="closeDrawers()" aria-label="বন্ধ"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"><path d="M6 6l12 12M18 6L6 18"/></svg></button></div>
<div class="db">
<div class="grid2" style="margin-top:6px">
<div class="tile"><i>Balance</i><span class="v" id="l_bal">-</span></div><div class="tile"><i>Equity</i><span class="v" id="l_eq">-</span></div>
<div class="tile"><i>Free Margin</i><span class="v" id="l_fm">-</span></div><div class="tile"><i>Margin Level</i><span class="v" id="l_ml">-</span></div>
<div class="tile" style="grid-column:span 2"><i>আজকের P/L</i><span class="v" id="pnl">-</span></div>
</div>
<div class="card"><h4>মার্কেট (Buy / Sell)</h4><div id="mw"></div></div>
<div class="card"><h4>ওপেন পজিশন <span id="pcount">0</span></h4><div id="pos"></div></div>
<div class="card"><h4>পেন্ডিং অর্ডার <span id="ordc">0</span></h4><div id="pend"></div></div>
<div class="card"><h4>ট্রেড মোড</h4>
<div class="seg"><button id="m_off" onclick="setMode('off')">বন্ধ</button><button id="m_live" onclick="setMode('live')">লাইভ (ডেমো)</button></div></div>
<div class="card"><h4>API Limits</h4><div id="lim"></div></div>
<div class="card"><h4>Account Info</h4><div id="ai"></div></div>
<div class="card"><h4>Order History</h4><div id="oh"></div></div>
<div class="card"><h4>Real-Time Events</h4><div id="ev"></div></div>
</div></aside>

<aside id="rd" class="drawer right" aria-label="ডান প্যানেল">
<div class="dh"><b id="rd_t">স্ট্র্যাটেজি</b><div class="grow"></div>
<button id="stbtn" class="ib on" onclick="showSet(false)" aria-label="স্ট্র্যাটেজি"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 17l5-6 4 3 6-8"/><path d="M15 6h4v4"/><path d="M4 21h16"/></svg></button>
<button id="gear" class="ib" onclick="toggleSet()" aria-label="Settings"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg></button>
<button class="ib" onclick="closeDrawers()" aria-label="বন্ধ"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"><path d="M6 6l12 12M18 6L6 18"/></svg></button></div>
<div class="db" id="rd_main">
<div class="card" style="margin-top:6px"><h4>স্ট্র্যাটেজি</h4>
<div class="row"><b id="st_name">-</b><button id="st_sw" class="sw" onclick="toggleStrategy()" aria-pressed="false" aria-label="স্ট্র্যাটেজি চালু বা বন্ধ"></button></div>
<div class="row"><span>অবস্থা</span><b id="st_state">-</b></div>
<div class="row"><span>লট</span><span style="display:flex;gap:6px;align-items:center"><input id="st_lot" class="pin" style="width:84px" inputmode="decimal" aria-label="লট"><button class="mini" onclick="saveLot()">সেভ</button></span></div>
<div class="row"><span>ট্রেড মোড</span><b id="st_mode">-</b></div>
<div class="row"><span>সিগন্যাল</span><b class="mono" id="sig">-</b></div>
<div class="row"><span>বার</span><b class="mono" id="bar">-</b></div>
<div class="mut" id="info" style="margin-top:6px;white-space:pre-line"></div>
<details style="margin-top:10px"><summary class="mut" style="cursor:pointer">নিয়ম দেখো</summary>
<div class="mut" style="margin-top:6px;line-height:1.6">M5 এন্ট্রি, সেশন Settings-এ বদলানো যায় (ডিফল্ট ১২:০০–১৭:০০ UTC)।<br>প্রোফাইল: M5 (আগের ৯৬ ক্যান্ডেল, ২৪ বিন, ৭০% ভ্যালু এরিয়া) থেকে VAH, VAL।<br>Buy: বন্ধ M5 ক্যান্ডেল VAH-এর ওপরে বন্ধ (ওপেন VAH বা নিচে)।<br>Sell: VAL-এর নিচে বন্ধ (ওপেন VAL বা ওপরে)।<br>Entry: ক্যান্ডেল খোলার ৯০ সেকেন্ডের মধ্যে মার্কেট অর্ডার।<br>ডিফল্ট: SL ৮ ডলার, TP ২৪ ডলার (১:৩), ৮ ডলার লাভে ট্রেইলিং শুরু, ৪ ডলার পিছনে।<br>একসাথে একটি ট্রেড।</div></details></div>
<div class="card"><h4>সিগন্যাল ইতিহাস</h4><div id="hist"></div></div>
<div class="card"><h4>লগ</h4><div class="log" id="log">-</div></div>
<div class="err" id="err"></div><div class="mut" id="upd" style="margin-top:6px"></div>
</div>
<div class="db hide" id="rd_set">
<div class="card" style="margin-top:6px">
<h3 class="sec" style="margin-top:0">API</h3>
<label>Base URL</label><input id="base_url" placeholder="https://..." autocomplete="off">
<label>API Key <span class="mut" id="km"></span></label><input id="api_key" type="password" autocomplete="new-password" placeholder="ফাঁকা রাখলে আগেরটাই থাকবে">
<label>Account ID</label><input id="account_id" inputmode="numeric" autocomplete="off">
<label>Instrument</label><input id="instrument" autocomplete="off">
<label>Private Key (PEM বা সিড) <span class="mut" id="pm"></span></label><textarea id="private_key" autocomplete="off" placeholder="ফাঁকা রাখলে আগেরটাই থাকবে"></textarea>
<h3 class="sec">Telegram সিগন্যাল</h3>
<label>Bot Token <span class="mut" id="tgm"></span></label><input id="tg_token" type="password" autocomplete="new-password" placeholder="ফাঁকা রাখলে আগেরটাই থাকবে">
<label>Chat ID</label><input id="tg_chat" autocomplete="off" inputmode="text" placeholder="যেমন 123456789">
<label>সিগন্যালে মেসেজ</label><select id="tg_on"><option value="off">বন্ধ</option><option value="on">চালু</option></select>
<button class="mini" style="margin-top:8px" onclick="tgTest()">টেস্ট মেসেজ পাঠাও</button>
<h3 class="sec">এন্ট্রি সেশন (UTC ঘণ্টা)</h3>
<label>শুরু (০–২৩)</label><input id="s2_start" inputmode="numeric" autocomplete="off">
<label>শেষ (১–২৪, এই ঘণ্টা থেকে আর নতুন এন্ট্রি নয়)</label><input id="s2_end" inputmode="numeric" autocomplete="off">
<button class="mini" style="margin-top:8px" onclick="s2Reset()">ডিফল্ট (১২–১৭)</button>
<div class="mut" style="margin-top:4px">ডিফল্ট ১২–১৭ UTC (দুবাই UTC+4: বিকাল ৪টা–রাত ৯টা)। ঘণ্টা UTC-তে দিতে হবে। শুধু নতুন এন্ট্রির সময় বদলায়, খোলা ট্রেডে প্রভাব পড়ে না। সেভ চাপলে সাথে সাথে কার্যকর।</div>
<h3 class="sec">ট্রেডের দিক</h3>
<label>কোন দিকে ট্রেড নেবে</label><select id="trade_side"><option value="both">দুই দিকেই (Buy + Sell)</option><option value="buy">শুধু Buy</option><option value="sell">শুধু Sell</option></select>
<div class="mut" style="margin-top:4px">উল্টো দিকের সিগন্যাল এলে বট ঢোকে না, শুধু ইতিহাসে "বাদ" লিখে রাখে। খোলা ট্রেডে কোনো প্রভাব পড়ে না।</div>
<h3 class="sec">সেফটি সীমা (০ দিলে ওই সীমা বন্ধ)</h3>
<label>দৈনিক সর্বোচ্চ লস (% ইকুইটি)</label><input id="sf_daily_loss_pct" inputmode="decimal" autocomplete="off">
<label>দিনে সর্বোচ্চ ট্রেড সংখ্যা</label><input id="sf_max_trades_day" inputmode="numeric" autocomplete="off">
<label>টানা কতবার ত্রুটিতে স্ট্র্যাটেজি বন্ধ</label><input id="sf_max_errors" inputmode="numeric" autocomplete="off">
<label>সর্বোচ্চ লট</label><input id="sf_max_lot" inputmode="decimal" autocomplete="off">
<div class="mut" style="margin-top:4px">সীমা পার হলে স্ট্র্যাটেজি বন্ধ হয়, Telegram-এ খবর যায়। খোলা ট্রেড নিজের SL/TP-তে চলে।</div>
<h3 class="sec">সাপ্তাহিক বন্ধ (এই সময়ে API-তে কোনো রিকোয়েস্ট যায় না)</h3>
<label>সাপ্তাহিক বন্ধ</label><select id="wk_on"><option value="on">চালু</option><option value="off">বন্ধ</option></select>
<label>সময় অঞ্চল (UTC থেকে ঘণ্টা, যেমন দুবাই 4, ঢাকা 6)</label><input id="wk_tz" inputmode="decimal" autocomplete="off">
<label>বন্ধ হবে (বার)</label><select id="wk_close_dow"><option value="0">সোম</option><option value="1">মঙ্গল</option><option value="2">বুধ</option><option value="3">বৃহস্পতি</option><option value="4">শুক্র</option><option value="5">শনি</option><option value="6">রবি</option></select>
<label>বন্ধের সময়</label><input id="wk_close_hm" type="time">
<label>চালু হবে (বার)</label><select id="wk_open_dow"><option value="0">সোম</option><option value="1">মঙ্গল</option><option value="2">বুধ</option><option value="3">বৃহস্পতি</option><option value="4">শুক্র</option><option value="5">শনি</option><option value="6">রবি</option></select>
<label>চালুর সময়</label><input id="wk_open_hm" type="time">
<div class="mut" style="margin-top:4px">রাত পেরিয়ে গেলে পরের দিন ধরা হয়: "রবিবার রাত ২:৫০" মানে বাস্তবে সোমবার ভোর ০২:৫০। বন্ধের সময় খোলা ট্রেডের ট্রেইলিং চলে না, শুধু SL/TP থাকে।</div>
<h3 class="sec">ডেটা সংযোগ</h3>
<label>WebSocket (ticks/events), REST 401 দিলে ফলব্যাক</label><select id="ws_fallback"><option value="on">চালু</option><option value="off">বন্ধ</option></select>
<button class="save" onclick="save()">সেভ করো</button><div id="msg" class="mut" style="margin-top:8px"></div>
</div>
<div class="mut" style="margin-top:10px">তথ্য শুধু এই ডিভাইসে settings.json-এ সেভ হয় (শুধু তুমি পড়তে পারো)।</div>
</div></aside>

<div id="indm" class="modal hide" onclick="if(event.target===this)closeInd()"><div class="mbox">
<div class="dh"><b>Indicators</b><div class="grow"></div><button class="mini" onclick="indAll(1)">সব চালু</button><button class="mini" onclick="indAll(0)">সব বন্ধ</button><button class="ib" onclick="closeInd()" aria-label="বন্ধ"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"><path d="M6 6l12 12M18 6L6 18"/></svg></button></div>
<div class="db" id="indl"></div></div></div>
<div id="toast" class="toast hide"></div>

<script>
const $=id=>document.getElementById(id);
const esc=s=>String(s==null?"":s).replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const WK=["wk_on","wk_tz","wk_close_dow","wk_close_hm","wk_open_dow","wk_open_hm"];
const SIDE=["trade_side"];
const S2=["s2_start","s2_end"];
function s2Reset(){$("s2_start").value=12;$("s2_end").value=17;}
const NUM=["sf_daily_loss_pct","sf_max_trades_day","sf_max_errors","sf_max_lot"];
const STRK=["base_url","account_id","instrument","tg_chat"];
const C={up:"#19f5d0",dn:"#ff4d6d",ent:"#4dd8ff",sl:"#ff4d6d",tp:"#2dff9a",sma:"#ffd24d",ema:"#c77dff",mut:"#6c8693",grid:"rgba(0,229,255,.07)",dark:"#001318",bb:"#7aa2ff",bbm:"rgba(122,162,255,.45)",rsi:"#ff9f43",macd:"#4dd8ff",sig:"#ffd24d"};
const MONO="ui-monospace,Menlo,Consolas,monospace";
const setMsg=t=>{const e=$("msg");if(e)e.textContent=t;};
const f2=v=>(v==null||v===""||!isFinite(Number(v)))?"-":Number(v).toFixed(2);
const money=v=>{const n=Number(v);return(v==null||v===""||!isFinite(n))?"-":n.toLocaleString("en-US",{minimumFractionDigits:2,maximumFractionDigits:2});};
const sgn=n=>(n>=0?"+":"")+n.toFixed(2);
const dcls=g=>g=="buy"?"up":(g=="sell"?"dn":"");

/* ---------- বটম শিট ---------- */

/* ---------- ড্রয়ার (বাম: অ্যাকাউন্ট, ডান: প্যানেল + Settings) ---------- */
function openDrawer(w){closeDrawers(true);$("bd").classList.remove("hide");$(w=="l"?"ld":"rd").classList.add("open");}
function closeDrawers(keep){const wasSet=!$("rd_set").classList.contains("hide");$("bd").classList.add("hide");$("ld").classList.remove("open");$("rd").classList.remove("open");showSet(false);if(!keep&&wasSet)loadChart();}
function showSet(on){$("rd_main").classList.toggle("hide",on);$("rd_set").classList.toggle("hide",!on);$("rd_t").textContent=on?"Settings":"স্ট্র্যাটেজি";$("gear").classList.toggle("on",on);$("stbtn").classList.toggle("on",!on);if(on)loadSettings();}
function toggleSet(){showSet($("rd_set").classList.contains("hide"));}
function openInd(){renderInd();$("indm").classList.remove("hide");}
function closeInd(){$("indm").classList.add("hide");}
document.addEventListener("keydown",e=>{if(e.key=="Escape"){closeInd();closeDrawers();}});
let TT=null;
function toast(t,bad){const e=$("toast");e.textContent=t;e.className="toast"+(bad?" bad":"");clearTimeout(TT);TT=setTimeout(()=>e.classList.add("hide"),3500);}

/* ---------- স্ট্যাটাস ---------- */
let ISDEMO=null,DIG=2,LAST=null;
const sid=x=>String(x==null?"":x).replace(/[^\w-]/g,"");
function render(s){
 ISDEMO=s.is_demo;
 const T=(id,v)=>{const e=$(id);if(e)e.textContent=v;};
 const dm=$("demo");dm.textContent=s.is_demo===true?"DEMO":(s.is_demo===false?"REAL":"");
 dm.className="tag"+(s.is_demo===false?" real":"")+(s.is_demo==null?" hide":"");
 const real=s.is_demo===false,mp=$("modepill");
 mp.textContent={off:"বন্ধ",live:real?"LIVE REAL":"LIVE"}[s.mode]||s.mode;
 mp.className="pill m-"+s.mode+(s.mode=="live"&&real?" danger":"");
 const a=s.account||{},E=parseFloat(a.equity),UM=parseFloat(a.used_margin),ai=s.acc_info||{};
 if(ai.digits!=null&&isFinite(+ai.digits))DIG=+ai.digits;
 T("bal",money(a.balance));T("eq",money(a.equity));
 const pl=(s.start_equity!=null&&a.equity)?(E-s.start_equity):null;
 T("pnl",pl==null?"-":sgn(pl));$("pnl").className="v "+(pl==null?"":(pl>=0?"up":"dn"));
 const FM=(isFinite(E)&&isFinite(UM))?E-UM:null,ML=(isFinite(E)&&UM>0)?E/UM*100:null;
 T("l_bal",money(a.balance));T("l_eq",money(a.equity));T("l_fm",FM==null?"-":money(FM));T("l_ml",ML==null?"—":ML.toFixed(1)+"%");
 const g=s.signal;T("sig",g?g.toUpperCase():"-");$("sig").className="mono "+dcls(g);
 T("info",s.info||"");T("bar",s.bar||"-");
 const ask=s.price==null||s.spread==null?null:s.price+s.spread;
 LAST=s.price==null?null:{bid:s.price,ask:ask==null?s.price:ask};
 T("price",s.price==null?"-":(s.price.toFixed(2)+" / "+(ask==null?"-":ask.toFixed(2))));
 T("spread",s.spread==null?"-":s.spread);
 T("q_sp",s.price==null?"-":s.price.toFixed(DIG));T("q_bp",ask==null?"-":ask.toFixed(DIG));
 for(const m of ["off","live"])$("m_"+m).classList.toggle("on",s.mode==m);
 $("m_live").classList.toggle("danger",real);$("m_live").textContent=real?"লাইভ (আসল)":"লাইভ (ডেমো)";
 const TV=(s.trade&&s.trade.positions)||[],ps=s.positions||[];
 T("pcount",ps.length);
 const tvOf=p=>TV.find(x=>String(x.id)==String(p.position_id))||{};
 $("pos").innerHTML=ps.length?ps.map(p=>{
  const t=tvOf(p),sd=String(p.direction||p.side||"").toLowerCase(),c=dcls(sd);
  return "<div class='pc'><div class='pc-h'><span class='side "+c+"'>"+esc(sd.toUpperCase())+"</span><b>"+esc(p.instrument)+"</b><span class='vol'>"+esc(p.volume)+" lot</span>"
  +"<span class='pcpl "+(t.pnl==null?"":(t.pnl>=0?"up":"dn"))+"'>"+(t.pnl==null?"":sgn(t.pnl)+"$")+"</span></div>"
  +"<div class='pc-g'><div><i>ENTRY</i><b>"+esc(p.open_price)+"</b></div><div><i>SL</i><b class='dn'>"+f2(t.sl)+"</b></div><div><i>TP</i><b class='up'>"+f2(t.tp)+"</b></div></div>"
  +"<div style='text-align:right;margin-top:8px'><button class='mini' onclick=\"closePos('"+sid(p.position_id)+"')\">পজিশন বন্ধ করো</button></div></div>";
 }).join(""):"<div class='empty'>কোনো ওপেন পজিশন নেই</div>";
 const pd=s.pending||[];T("ordc",pd.length);
 $("pend").innerHTML=pd.length?pd.map(o=>"<div class='pc'><div class='pc-h'><span class='side "+dcls(o.side)+"'>"+esc((o.side||"")+" "+(o.type||"")).toUpperCase()+"</span><span class='vol'>"+esc(o.volume)+" lot @ "+esc(o.price)+"</span><button class='mini' style='margin-left:auto' onclick=\"cancelOrd('"+sid(o.id)+"')\">বাতিল</button></div></div>").join(""):"<div class='empty'>কোনো পেন্ডিং অর্ডার নেই</div>";
 $("mw").innerHTML=s.price==null?"<div class='empty'>দাম আসেনি</div>":"<div class='row' style='border-top:0'><b>"+esc(ai.inst||"")+"</b><span class='mut'>"+(s.spread==null?"":"স্প্রেড "+s.spread)+"</span></div><div class='grid2' style='margin-top:6px'><div class='tile'><i class='dn'>SELL (বিড)</i><span class='v dn'>"+s.price.toFixed(DIG)+"</span></div><div class='tile'><i class='up'>BUY (আস্ক)</i><span class='v up'>"+(ask==null?"-":ask.toFixed(DIG))+"</span></div></div>";
 $("ai").innerHTML=s.acc_info?[["Account ID",ai.id],["নাম",ai.name],["ধরন",s.is_demo===true?"Demo":(s.is_demo===false?"Real":"-")],["Leverage",ai.leverage?"1:"+ai.leverage:"-"],["Currency",ai.currency],["Trade mode",ai.trade_mode]].filter(r=>r[1]!=null&&r[1]!=="").map(r=>"<div class='row'><span>"+r[0]+"</span><b>"+esc(r[1])+"</b></div>").join(""):"<div class='empty'>তথ্য আসেনি</div>";
 const dl=s.deals||[];
 $("oh").innerHTML=dl.length?"<div class='tb th'><span>#</span><span>Type</span><span>Vol</span><span>Price</span><span>P/L</span></div>"+dl.map(d=>{const ty=String(d.type||"").toLowerCase();
  return "<div class='tb'><span>"+esc(d.id)+"</span><span class='"+dcls(ty)+"'>"+esc(ty.toUpperCase())+"</span><span>"+esc(d.vol)+"</span><span>"+esc(d.price)+"</span><span class='"+(Number(d.profit)>0?"up":(Number(d.profit)<0?"dn":""))+"'>"+(d.profit==null?"-":f2(d.profit))+"</span></div><div class='tbt mut'>"+esc(d.time)+" · "+esc(d.sym)+"</div>";}).join(""):"<div class='empty'>এখনো নেই</div>";
 const ev=s.events||[];
 $("ev").innerHTML=ev.length?ev.map(e=>"<div class='ev'><i class='dot' style='--c:"+(e.c=="b"?"#4d8dff":"#19f5d0")+"'></i><span>"+esc(e.text)+"</span><span class='mut'>"+esc(e.t)+"</span></div>").join(""):"<div class='empty'>এখনো কোনো ইভেন্ট নেই</div>";
 const hs=s.history||[];
 $("hist").innerHTML=hs.length?hs.map(h=>"<div class='h'><b class='"+dcls(h.signal)+"'>"+esc(h.signal)+"</b> "+esc(h.time)+"<br><span class='mut'>"+esc(h.info)+"</span></div>").join(""):"<div class='empty'>এখনো নেই</div>";
 $("log").innerHTML=(s.log||[]).length?s.log.slice(0,25).map(esc).join("<br>"):"-";
 const sg=s.strategy||{},sw=$("st_sw");sw.classList.toggle("on",!!sg.on);sw.setAttribute("aria-pressed",sg.on?"true":"false");
 T("st_name",sg.name||"কোনো স্ট্র্যাটেজি যুক্ত নেই");
 const sl_=$("st_lot");if(sl_&&document.activeElement!==sl_&&sg.lot!=null)sl_.value=sg.lot;
 T("st_state",!sg.on?"বন্ধ":(sg.live?"চালু · অর্ডার পাঠাতে পারবে":"চালু · অর্ডার যাবে না (ট্রেড মোড বন্ধ)"));
 T("st_mode",{off:"বন্ধ",live:real?"লাইভ (আসল)":"লাইভ (ডেমো)"}[s.mode]||s.mode);
 const lm=s.limits,used=s.api_used||0;
 if(lm&&lm.limit){const pc=Math.min(100,used/lm.limit*100);
  $("lim").innerHTML="<div class='row' style='border-top:0'><span>রিকুয়েস্ট / "+lm.win+" সেকেন্ড</span><b class='mono'>"+used+" / "+lm.limit+"</b></div><div class='lbar"+(pc>80?" hot":"")+"'><i style='width:"+pc.toFixed(0)+"%'></i></div>"
  +"<div class='row'><span>গত ১ সেকেন্ডে</span><b class='mono'>"+(s.api_rps||0)+"</b></div>"
  +((lm.methods||[]).length?"<div class='mut' style='margin:8px 0 2px'>এন্ডপয়েন্ট লিমিট</div>"+lm.methods.map(m=>"<div class='row'><span class='mono' style='font-size:11px'>"+esc(m.method)+" "+esc(String(m.path||"").replace(/\{[^}]*\}/g,"{…}").replace("/v1/",""))+"</span><b class='mono'>"+esc(m.limit)+"/"+esc(m.win)+"s</b></div>").join(""):"")
  +"<div class='mut' style='margin-top:6px'>শুধু এই প্রোগ্রামের রিকুয়েস্ট গোনা হয়; একই অ্যাকাউন্টে অন্য বট চললে সেটা যোগ হয় না।</div>";}
 else $("lim").innerHTML="<div class='row' style='border-top:0'><span>গত ১ মিনিটে রিকুয়েস্ট</span><b class='mono'>"+(s.api_rpm||0)+"</b></div><div class='mut'>সার্ভারের লিমিট এখনো আনা যায়নি।</div>";
 $("err").textContent=s.error||"";$("upd").textContent=s.updated?"আপডেট: "+s.updated:"";
}
async function load(){try{const r=await fetch("/api/status");render(await r.json());}catch(e){$("err").textContent="সার্ভারে সংযোগ নেই";}}
async function post(d){const r=await fetch("/api/settings",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(d)});return r.json();}
async function closePos(id){if(!confirm("পজিশন #"+id+" বন্ধ করবে?"))return;
 try{const j=await postTo("/api/close",{id});toast(j.ok?"বন্ধের অনুরোধ গেছে":"ত্রুটি: "+j.error,!j.ok);load();}catch(e){toast("সংযোগ ত্রুটি",true);}}
async function cancelOrd(id){if(!confirm("অর্ডার #"+id+" বাতিল করবে?"))return;
 try{const j=await postTo("/api/cancel",{id});toast(j.ok?"বাতিলের অনুরোধ গেছে":"ত্রুটি: "+j.error,!j.ok);load();}catch(e){toast("সংযোগ ত্রুটি",true);}}
async function setMode(m){
 const d={mode:m};
 if(m=="live"){
  if(ISDEMO===true){if(!confirm("ডেমো অ্যাকাউন্টে অর্ডার যাবে। নিশ্চিত?"))return;}
  else if(ISDEMO===false){const a=prompt("এটা আসল টাকার অ্যাকাউন্ট। চালু করতে অ্যাকাউন্ট নম্বরটা লেখো:");if(!a)return;d.confirm_account=a;}
  else{alert("অ্যাকাউন্টের ধরন এখনো জানা যায়নি, একটু পরে চেষ্টা করো");return;}
 }
 const j=await post(d);if(!j.ok)alert(j.error);load();}
async function loadSettings(){const r=await fetch("/api/settings");const c=await r.json();
 $("trade_side").value=c.trade_side||"both";
 for(const k of STRK.concat(NUM,S2))if($(k))$(k).value=(c[k]!==undefined&&c[k]!==null&&c[k]!=="")?c[k]:"";
 $("km").textContent=c.api_key_mask?"(সেভ করা: "+c.api_key_mask+")":"(নেই)";
 $("tgm").textContent=c.tg_token_mask?"(সেভ করা: "+c.tg_token_mask+")":"(নেই)";$("tg_on").value=c.tg_on?"on":"off";$("ws_fallback").value=c.ws_fallback===false?"off":"on";$("wk_on").value=c.wk_on===false?"off":"on";for(const k of WK.slice(1))if($(k))$(k).value=c[k];
 $("pm").textContent=c.key_saved?"(সেভ করা আছে)":"(নেই)";}
async function save(){const d={};
 for(const k of STRK.concat(["api_key","private_key","tg_token","tg_on","ws_fallback"],WK,NUM,SIDE,S2))if($(k))d[k]=$(k).value;
 try{const j=await post(d);setMsg(j.ok?"সেভ হয়েছে, নতুন সেটিংসে চলছে":("ত্রুটি: "+j.error));
 if(j.ok){$("api_key").value="";$("private_key").value="";$("tg_token").value="";loadSettings();load();}}catch(e){setMsg("সংযোগ ত্রুটি");}}

async function tgTest(){try{const j=await postTo("/api/tgtest",{});setMsg(j.ok?"টেস্ট মেসেজ গেছে, Telegram দেখো":("ত্রুটি: "+j.error));}catch(e){setMsg("সংযোগ ত্রুটি");}}

/* ---------- চার্ট ---------- */
let TF="M5",VIS=80,CD=[],IDXT=null,PAN=0,SP=null,MANUAL=false,YS=1,YOFF=0,RNG=1,PHs=1,TR=null,LV2=null;
let UI={tl:1,sma:1,ema:0,bb:0,vol:1,rsi:0,macd:0,vp:0,ss_a:0,ss_l:0,ss_n:0,p:{sma:50,ema:21,bb:20,rsi:14}};
try{Object.assign(UI,JSON.parse(localStorage.getItem("xb_ui")||"{}"));}catch(_){}
UI.p=Object.assign({sma:50,ema:21,bb:20,rsi:14},UI.p||{});
function saveUI(){try{localStorage.setItem("xb_ui",JSON.stringify(UI));}catch(_){}}
const TFL={M1:"1m",M5:"5m",M15:"15m",M30:"30m",H1:"1h",H4:"4h"};
function toggleTf(e){e.stopPropagation();$("tfm").classList.toggle("hide");}
document.addEventListener("click",()=>$("tfm").classList.add("hide"));
const IND=[["tl","SL/TP লাইন","#4dd8ff",null],["sma","SMA","#ffd24d","sma"],["ema","EMA","#c77dff","ema"],["bb","Bollinger Bands","#7aa2ff","bb"],["vol","Volume","#6c8693",null],["rsi","RSI","#ff9f43","rsi"],["macd","MACD (12, 26, 9)","#4dd8ff",null],["vp","Volume Profile (POC/VA)","#ffd24d",null],["ss_a","Asia সেশন (Tokyo 09–18)","#ffd24d",null],["ss_l","London সেশন (08–17)","#4dd8ff",null],["ss_n","New York সেশন (08–17)","#c77dff",null]];
const SF={},SCH={};
function inSess(tz,t,h0,h1){const key=tz+t;let v=SCH[key];if(v!==undefined)return v;
 const f=SF[tz]||(SF[tz]=new Intl.DateTimeFormat("en-GB",{timeZone:tz,hour:"numeric",minute:"numeric",hourCycle:"h23",weekday:"short"}));
 let h=0,m=0,wd="";for(const p of f.formatToParts(new Date(t*1000))){if(p.type=="hour")h=+p.value;else if(p.type=="minute")m=+p.value;else if(p.type=="weekday")wd=p.value;}
 const hf=h+m/60;v=hf>=h0&&hf<h1&&wd!="Sat"&&wd!="Sun";SCH[key]=v;return v;}
async function postTo(u,d){const r=await fetch(u,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(d)});return r.json();}
async function saveLot(){try{const j=await post({lot:$("st_lot").value});toast(j.ok?"লট সেভ হয়েছে":j.error,!j.ok);}catch(e){toast("সংযোগ ত্রুটি",true);}load();}
async function toggleStrategy(){const on=!$("st_sw").classList.contains("on");
 if(on&&!confirm("স্ট্র্যাটেজি চালু করবে?"+(ISDEMO===false?"\nআসল অ্যাকাউন্ট! অর্ডার তখনই যাবে যদি ট্রেড মোড লাইভ থাকে।":"")))return;
 try{const j=await post({strategy_on:on});if(!j.ok)toast(j.error,true);}catch(e){toast("সংযোগ ত্রুটি",true);}load();}
function renderInd(){$("indl").innerHTML=IND.map(([k,n,c,p])=>"<div class='ir'><i class='dot' style='--c:"+c+"'></i><span class='in'>"+n+"</span>"+(p?"<input class='pin' inputmode='numeric' value='"+UI.p[p]+"' onchange=\"setP('"+p+"',this.value)\" aria-label='"+n+" period'>":"")+"<button class='sw"+(UI[k]?" on":"")+"' onclick=\"tog('"+k+"')\" aria-pressed='"+(UI[k]?"true":"false")+"' aria-label='"+n+"'></button></div>").join("");}
function tog(k){UI[k]=UI[k]?0:1;saveUI();renderInd();draw();}
function setP(k,v){UI.p[k]=Math.max(2,Math.min(200,parseInt(v)||UI.p[k]));saveUI();renderInd();draw();}
function indAll(on){for(const x of IND)UI[x[0]]=on?1:0;saveUI();renderInd();draw();}
function bbArr(n){const m=smaArr(n),u=new Array(CD.length).fill(null),l=u.slice();for(let i=n-1;i<CD.length;i++){let s=0;for(let j=i-n+1;j<=i;j++){const d=CD[j][4]-m[i];s+=d*d;}const sd=Math.sqrt(s/n);u[i]=m[i]+2*sd;l[i]=m[i]-2*sd;}return{u,m,l};}
function emaFull(v,n){const k=2/(n+1),o=new Array(v.length).fill(null);let e=null;for(let i=0;i<v.length;i++){if(v[i]==null)continue;e=e==null?v[i]:v[i]*k+e*(1-k);o[i]=e;}return o;}
function rsiArr(n){const o=new Array(CD.length).fill(null);if(CD.length<=n)return o;let ag=0,al=0;for(let i=1;i<=n;i++){const d=CD[i][4]-CD[i-1][4];if(d>=0)ag+=d;else al-=d;}ag/=n;al/=n;o[n]=al==0?100:100-100/(1+ag/al);
 for(let i=n+1;i<CD.length;i++){const d=CD[i][4]-CD[i-1][4];ag=(ag*(n-1)+(d>0?d:0))/n;al=(al*(n-1)+(d<0?-d:0))/n;o[i]=al==0?100:100-100/(1+ag/al);}return o;}
function macdArr(){const c=CD.map(r=>r[4]),a=emaFull(c,12),b=emaFull(c,26),m=a.map((v,i)=>(v==null||b[i]==null)?null:v-b[i]),s=emaFull(m,9),h=m.map((v,i)=>(v==null||s[i]==null)?null:v-s[i]);return{m,s,h};}
const PR=58,PB=20;let HIT=[],SC=null,DRAGV=null,LV=null;
const pvv=(p,k)=>(DRAGV&&String(DRAGV.id)==String(p.id)&&DRAGV.k==k)?DRAGV.v:p[k];
function p2(n){return String(n).padStart(2,"0");}
function fmtT(ts,full){const t=new Date(ts*1000);const hm=p2(t.getHours())+":"+p2(t.getMinutes());
 return (full||TF=="M15"||TF=="M30"||TF=="H1"||TF=="H4")?p2(t.getDate())+"/"+p2(t.getMonth()+1)+" "+hm:hm;}
function setTF(t){TF=t;IDXT=null;CD=[];$("tfb").textContent=TFL[t]+" ▾";for(const b of document.querySelectorAll("#tfm button"))b.classList.toggle("on",b.dataset.tf==t);$("tfm").classList.add("hide");draw();loadChart();}
function smaArr(n){const o=new Array(CD.length).fill(null);let s=0;for(let i=0;i<CD.length;i++){s+=CD[i][4];if(i>=n)s-=CD[i-n][4];if(i>=n-1)o[i]=s/n;}return o;}
function emaArr(n){const k=2/(n+1),o=new Array(CD.length);let e=0;for(let i=0;i<CD.length;i++){e=i?CD[i][4]*k+e*(1-k):CD[0][4];o[i]=i>=n-1?e:null;}return o;}
function tlLv(){const a=[];if(!TR)return a;for(const p of TR.positions||[]){for(const v of [p.open,p.sl,p.tp])if(v!=null)a.push(v);}
 const q=TR.plan;if(q){for(const v of [q.entry,q.sl,q.tp])if(v!=null)a.push(v);}return a;}
async function loadChart(){
 const want=TF;
 try{const r=await fetch("/api/candles?tf="+want+"&n=300");const j=await r.json();
  if(want!=TF)return;
  if(j.error){$("cerr").textContent=j.error;return;}
  $("cerr").textContent="";const ol=CD.length;CD=j.candles;if(PAN>0&&ol&&CD.length>=ol)PAN+=CD.length-ol;
  TR=j.trade||null;LV2=j.s2lv||null;SP=j.spread==null?null:j.spread;draw();}
 catch(e){$("cerr").textContent="চার্ট ডেটা আসেনি";}}
function draw(){
 const cv=$("cv"),dpr=window.devicePixelRatio||1,W=cv.clientWidth,H=cv.clientHeight;
 if(!W||!H)return;
 cv.width=Math.round(W*dpr);cv.height=Math.round(H*dpr);
 const g=cv.getContext("2d");g.setTransform(dpr,0,0,dpr,0,0);
 if(!CD.length){$("ro").textContent="ডেটা লোড হচ্ছে…";return;}
 const vis=Math.min(VIS,CD.length);
 PAN=Math.max(-Math.floor(vis/2),Math.min(PAN,CD.length-vis));
 const end=CD.length-PAN,endc=Math.min(end,CD.length),off=end-vis,s0=Math.max(0,off),lead=s0-off,d=CD.slice(s0,endc);
 const top=10,VH=UI.vol?48:0,RH=UI.rsi?62:0,MH=UI.macd?62:0,SB=VH+RH+MH,pH=H-PB-SB-top-(SB?8:6),pW=W-PR,vb=top+pH+8+VH;PHs=pH;
 let hi=-1e18,lo=1e18,vmax=0;
 for(const c of d){hi=Math.max(hi,c[2]);lo=Math.min(lo,c[3]);vmax=Math.max(vmax,c[5]);}
 if(UI.tl&&!MANUAL){const cr=hi-lo;for(const v of tlLv()){if(v>hi&&v-hi<=cr*1.5)hi=v;else if(v<lo&&lo-v<=cr*1.5)lo=v;}}
 const pad=(hi-lo)*0.07||1;hi+=pad;lo-=pad;
 if(MANUAL){const c0=(hi+lo)/2+YOFF,h0=(hi-lo)/2*YS;hi=c0+h0;lo=c0-h0;}
 RNG=hi-lo;SC={hi,lo,top,pH};HIT=[];
 const y=v=>top+(hi-v)/(hi-lo)*pH,cw=pW/vis,x=i=>(i+0.5)*cw;
 g.font="10.5px "+MONO;g.textBaseline="middle";g.lineWidth=1;
 for(let k=0;k<=4;k++){const v=lo+(hi-lo)*k/4,yy=y(v);g.strokeStyle=C.grid;g.beginPath();g.moveTo(0,yy);g.lineTo(pW,yy);g.stroke();g.fillStyle=C.mut;g.fillText(v.toFixed(2),pW+5,yy);}
 g.strokeStyle="rgba(0,229,255,.18)";g.beginPath();g.moveTo(pW+.5,0);g.lineTo(pW+.5,H-PB);g.stroke();
 const bw=Math.max(1,cw*0.68);
 {const TFSEC={M1:60,M5:300,M15:900,M30:1800,H1:3600,H4:14400}[TF]||300;
  if(UI.vp){const NB=Math.max(24,Math.min(60,Math.round(pH/9))),bs=(hi-lo)/NB,bins=new Array(NB).fill(0);let tot=0;
   for(let i=Math.max(0,off);i<endc;i++){const c=CD[i],v=c[5]||1,l=c[3],h=c[2];const a=Math.max(0,Math.floor((l-lo)/bs)),b=Math.min(NB-1,Math.floor((h-lo)/bs));if(b<a)continue;
    if(h<=l){bins[a]+=v;tot+=v;continue;}
    for(let k=a;k<=b;k++){const ov=Math.min(h,lo+(k+1)*bs)-Math.max(l,lo+k*bs);if(ov>0){const w=v*ov/(h-l);bins[k]+=w;tot+=w;}}}
   if(tot>0){let poc=0;for(let k=1;k<NB;k++)if(bins[k]>bins[poc])poc=k;
    let a2=poc,b2=poc,acc=bins[poc];while(acc<tot*0.7&&(a2>0||b2<NB-1)){const dn=a2>0?bins[a2-1]:-1,up=b2<NB-1?bins[b2+1]:-1;if(up>=dn){b2++;acc+=bins[b2];}else{a2--;acc+=bins[a2];}}
    const mx=bins[poc],mw=pW*0.3;g.save();
    for(let k=0;k<NB;k++){if(!bins[k])continue;const yt=y(lo+(k+1)*bs),yb=y(lo+k*bs);g.fillStyle=k==poc?"rgba(255,210,77,.55)":(k>=a2&&k<=b2?"rgba(77,216,255,.26)":"rgba(108,134,147,.2)");g.fillRect(0,yt+.5,mw*bins[k]/mx,Math.max(1,yb-yt-1));}
    const pl=(v,t,col)=>{const yy=y(v);g.strokeStyle=col;g.lineWidth=1;g.setLineDash([4,4]);g.beginPath();g.moveTo(0,yy);g.lineTo(pW,yy);g.stroke();g.setLineDash([]);g.fillStyle=col;g.textAlign="left";g.font="10px "+MONO;g.textBaseline="bottom";g.fillText(t+" "+v.toFixed(2),4,yy-2);};
    pl(lo+(poc+.5)*bs,"POC","#ffd24d");pl(lo+(b2+1)*bs,"VAH","rgba(77,216,255,.8)");pl(lo+a2*bs,"VAL","rgba(77,216,255,.8)");g.restore();}}
  const SS=[["ss_a","Asia","Asia/Tokyo",9,18,"255,210,77"],["ss_l","London","Europe/London",8,17,"77,216,255"],["ss_n","New York","America/New_York",8,17,"199,125,255"]];
  SS.forEach(([k,nm,tz,h0,h1,rgb],si)=>{if(!UI[k])return;let i=Math.max(0,off);
   while(i<endc){if(!inSess(tz,CD[i][0],h0,h1)){i++;continue;}let j=i,hh=-1e18,ll=1e18;while(j<endc&&inSess(tz,CD[j][0],h0,h1)){hh=Math.max(hh,CD[j][2]);ll=Math.min(ll,CD[j][3]);j++;}
    const x0=Math.max(0,x(i-off)-cw/2),x1=Math.min(pW,x(j-1-off)+cw/2);g.fillStyle="rgba("+rgb+",.07)";g.fillRect(x0,top,x1-x0,pH);
    g.strokeStyle="rgba("+rgb+",.35)";g.lineWidth=1;g.beginPath();g.moveTo(x0+.5,top);g.lineTo(x0+.5,top+pH);g.stroke();
    const hrs=(j-i)*TFSEC/3600;g.save();g.beginPath();g.rect(x0,top,x1-x0,pH);g.clip();g.fillStyle="rgb("+rgb+")";g.font="10px "+MONO;g.textAlign="left";g.textBaseline="top";
    g.fillText(nm+" "+(hh-ll).toFixed(2)+" · "+(hrs<10?hrs.toFixed(1):Math.round(hrs))+"h",x0+4,top+22+si*12);g.restore();i=j;}});}
 d.forEach((c,i0)=>{const i=i0+lead,col=c[4]>=c[1]?C.up:C.dn;g.strokeStyle=col;g.fillStyle=col;
  g.beginPath();g.moveTo(x(i),y(c[2]));g.lineTo(x(i),y(c[3]));g.stroke();
  const y1=y(Math.max(c[1],c[4])),y2=y(Math.min(c[1],c[4]));g.fillRect(x(i)-bw/2,y1,bw,Math.max(1,y2-y1));
  if(UI.vol&&vmax>0){g.globalAlpha=0.3;const vh=c[5]/vmax*VH;g.fillRect(x(i)-bw/2,vb-vh,bw,vh);g.globalAlpha=1;}});
 const line=(arr,col)=>{g.save();g.beginPath();g.rect(0,0,pW,top+pH);g.clip();g.strokeStyle=col;g.lineWidth=1.6;g.shadowColor=col;g.shadowBlur=6;g.beginPath();let st=false;
  for(let i=Math.max(0,off);i<endc;i++){if(arr[i]==null)continue;const xx=x(i-off),yy=y(arr[i]);if(!st){g.moveTo(xx,yy);st=true;}else g.lineTo(xx,yy);}
  g.stroke();g.restore();};
 let lx=8;g.textAlign="left";
 const lab=(t,c)=>{g.fillStyle=c;g.fillText(t,lx,top+8);lx+=g.measureText(t).width+12;};
 if(UI.sma&&CD.length>=UI.p.sma){line(smaArr(UI.p.sma),C.sma);lab("SMA "+UI.p.sma,C.sma);}
 if(UI.ema&&CD.length>=UI.p.ema){line(emaArr(UI.p.ema),C.ema);lab("EMA "+UI.p.ema,C.ema);}
 if(UI.bb&&CD.length>=UI.p.bb){const bb=bbArr(UI.p.bb);line(bb.u,C.bb);line(bb.m,C.bbm);line(bb.l,C.bb);lab("BB "+UI.p.bb,C.bb);}
 const pill=(txt,yy,col)=>{const tw=g.measureText(txt).width;g.fillStyle="rgba(4,8,12,.9)";g.fillRect(pW-tw-14,yy-9,tw+12,18);g.strokeStyle=col;g.lineWidth=1;g.strokeRect(pW-tw-13.5,yy-8.5,tw+11,17);g.fillStyle=col;g.fillText(txt,pW-8,yy);};
 if(UI.tl&&TR){g.save();g.textBaseline="middle";g.textAlign="right";
  const TFS={M1:60,M5:300,M15:900,M30:1800,H1:3600,H4:14400}[TF]||300,items=[];
  for(const p of TR.positions||[]){const sd=(p.side||"").toUpperCase();
   if(p.open!=null)items.push([p.open,sd+" "+(p.volume==null?"":p.volume)+(p.pnl==null?"":"  "+sgn(p.pnl)+"$"),C.ent,false]);
   const sv=pvv(p,"sl"),tv=pvv(p,"tp");
   if(sv!=null)items.push([sv,"SL "+sv.toFixed(2),C.sl,false,{id:p.id,k:"sl"}]);
   if(tv!=null)items.push([tv,"TP "+tv.toFixed(2),C.tp,false,{id:p.id,k:"tp"}]);}
  const q=TR.plan;
  if(q){items.push([q.entry,"প্ল্যান "+q.side.toUpperCase()+" "+q.entry.toFixed(2),C.ent,true]);items.push([q.sl,"প্ল্যান SL "+q.sl.toFixed(2),C.sl,true]);
   if(q.tp!=null)items.push([q.tp,"প্ল্যান TP "+q.tp.toFixed(2),C.tp,true]);}
  if(LV2){const tu=LV2.trend==="আপ";
   items.push([LV2.vah,(tu?"Buy ট্রিগার (M5 Close > VAH) ":"VAH ")+LV2.vah.toFixed(2),tu?C.up:C.mut,true]);
   items.push([LV2.val,(tu?"VAL ":"Sell ট্রিগার (M5 Close < VAL) ")+LV2.val.toFixed(2),tu?C.mut:C.dn,true]);}
  let up=0,dn=0;
  for(const [v,txt,col,dash,meta] of items){if(v==null)continue;let yy;
   if(v>=lo&&v<=hi){yy=y(v);g.save();g.strokeStyle=col;g.lineWidth=dash?1.2:1.6;g.shadowColor=col;g.shadowBlur=dash?0:5;g.setLineDash(dash?[3,3]:[]);g.beginPath();g.moveTo(0,yy);g.lineTo(pW,yy);g.stroke();g.restore();}
   else{const upv=v>hi;yy=upv?top+20+up*20:top+pH-12-dn*20;if(upv)up++;else dn++;}
   if(meta&&v>=lo&&v<=hi)HIT.push({id:meta.id,k:meta.k,y:yy});
   pill((v>hi?"▲ ":v<lo?"▼ ":"")+txt,yy,col);}
  for(const p of TR.positions||[]){if(p.t==null||p.open==null)continue;const ix=CD.findIndex(c=>c[0]<=p.t&&p.t<c[0]+TFS);
   if(ix>=off&&ix<end&&p.open>=lo&&p.open<=hi){const xx=x(ix-off),yy=y(p.open),b=p.side=="buy";
    g.fillStyle=b?C.up:C.dn;g.beginPath();if(b){g.moveTo(xx,yy+2);g.lineTo(xx-5,yy+11);g.lineTo(xx+5,yy+11);}else{g.moveTo(xx,yy-2);g.lineTo(xx-5,yy-11);g.lineTo(xx+5,yy-11);}g.fill();}}
  g.restore();}
 const L=CD[CD.length-1],ly=y(L[4]),lc=L[4]>=L[1]?C.up:C.dn;
 g.textAlign="left";g.textBaseline="middle";
 if(L[4]>=lo&&L[4]<=hi){g.setLineDash([4,3]);g.strokeStyle=C.mut;g.beginPath();g.moveTo(0,ly);g.lineTo(pW,ly);g.stroke();g.setLineDash([]);
  g.fillStyle=lc;g.fillRect(pW,ly-9,PR,18);g.fillStyle=C.dark;g.font="bold 10.5px "+MONO;g.fillText(L[4].toFixed(2),pW+4,ly);
  if(SP!=null){const av=L[4]+SP,ay=y(av),ly2=Math.min(ay,ly-18);
   g.setLineDash([2,3]);g.strokeStyle=C.ent;g.beginPath();g.moveTo(0,ay);g.lineTo(pW,ay);g.stroke();g.setLineDash([]);
   g.fillStyle=C.ent;g.fillRect(pW,ly2-9,PR,18);g.fillStyle=C.dark;g.fillText(av.toFixed(2),pW+4,ly2);}}
  {const pane=(y0,h,title,lo2,hi2,fn)=>{g.save();g.beginPath();g.rect(0,y0,pW,h);g.clip();g.strokeStyle="rgba(0,229,255,.18)";g.lineWidth=1;g.setLineDash([]);g.beginPath();g.moveTo(0,y0+.5);g.lineTo(pW,y0+.5);g.stroke();
   const yy=v=>y0+4+(hi2-v)/(hi2-lo2)*(h-8);fn(yy);g.restore();g.fillStyle=C.mut;g.textAlign="left";g.textBaseline="middle";g.font="10px "+MONO;g.fillText(title,6,y0+9);};
  const ser=(arr,yy,col)=>{g.strokeStyle=col;g.lineWidth=1.4;g.beginPath();let st=false;for(let i=Math.max(0,off);i<endc;i++){if(arr[i]==null)continue;const xx=x(i-off),y2=yy(arr[i]);if(!st){g.moveTo(xx,y2);st=true;}else g.lineTo(xx,y2);}g.stroke();};
  const yb=top+pH+8+VH;
  if(RH){pane(yb,RH,"RSI "+UI.p.rsi,0,100,yy=>{g.setLineDash([3,3]);g.strokeStyle=C.grid;for(const lv of [30,70]){g.beginPath();g.moveTo(0,yy(lv));g.lineTo(pW,yy(lv));g.stroke();}g.setLineDash([]);ser(rsiArr(UI.p.rsi),yy,C.rsi);});
   g.fillStyle=C.mut;g.font="10px "+MONO;g.textAlign="left";g.textBaseline="middle";g.fillText("70",pW+5,yb+4+(30/100)*(RH-8));g.fillText("30",pW+5,yb+4+(70/100)*(RH-8));}
  if(MH){const m=macdArr();let mx=1e-9;for(let i=Math.max(0,off);i<endc;i++)for(const v of [m.m[i],m.s[i],m.h[i]])if(v!=null)mx=Math.max(mx,Math.abs(v));
   pane(yb+RH,MH,"MACD 12 26 9",-mx,mx,yy=>{g.strokeStyle=C.grid;g.beginPath();g.moveTo(0,yy(0));g.lineTo(pW,yy(0));g.stroke();
    for(let i=Math.max(0,off);i<endc;i++){const h=m.h[i];if(h==null)continue;const y1=yy(0),y2=yy(h);g.globalAlpha=.5;g.fillStyle=h>=0?C.up:C.dn;g.fillRect(x(i-off)-bw/2,Math.min(y1,y2),bw,Math.max(1,Math.abs(y2-y1)));g.globalAlpha=1;}
    ser(m.m,yy,C.macd);ser(m.s,yy,C.sig);});}}
 g.font="10.5px "+MONO;
 const step=Math.max(1,Math.ceil(76/cw));g.fillStyle=C.mut;g.textBaseline="alphabetic";g.textAlign="center";
 for(let i=Math.min(vis-1,CD.length-1-off);i>=lead;i-=step){const xx=x(i);if(xx>24&&xx<pW-24)g.fillText(fmtT(CD[off+i][0]),xx,H-5);}
 let ci=IDXT==null?-1:CD.findIndex(c=>c[0]==IDXT);
 if(ci>=0&&ci>=off&&ci<endc){g.strokeStyle="rgba(0,229,255,.55)";g.setLineDash([3,3]);g.beginPath();g.moveTo(x(ci-off),top);g.lineTo(x(ci-off),H-PB);g.stroke();g.setLineDash([]);}
 else ci=endc-1;
 const c=CD[ci];
 $("ro").innerHTML=fmtT(c[0])+" O <b>"+c[1].toFixed(2)+"</b>  H <b>"+c[2].toFixed(2)+"</b>  L <b>"+c[3].toFixed(2)+"</b>  C <b class='"+(c[4]>=c[1]?"up":"dn")+"'>"+c[4].toFixed(2)+"</b>  V <b>"+c[5]+"</b>";
}
function pick(e){const r=$("cv").getBoundingClientRect();if(!CD.length)return;
 const vis=Math.min(VIS,CD.length),off=CD.length-Math.max(-Math.floor(vis/2),Math.min(PAN,CD.length-vis))-vis,cw=(r.width-PR)/vis;
 let i=Math.floor((e.clientX-r.left)/cw);i=Math.max(0,Math.min(vis-1,i));if(off+i<0||!CD[off+i])return;IDXT=CD[off+i][0];draw();}
const PT=new Map();let PD0=0,PV0=80,PINCH=false,DRAG=false,SX=0,SY=0,SPAN=0,ZONE="plot",YS0=1,YOFF0=0,RNG0=1;
function setVis(v){const mx=Math.max(15,Math.min(400,CD.length||400));VIS=Math.max(15,Math.min(mx,Math.round(v)));draw();}
function pdist(){const a=[...PT.values()];return Math.hypot(a[0].x-a[1].x,a[0].y-a[1].y)||1;}
function setYS(v){MANUAL=true;YS=Math.max(0.05,Math.min(20,v));draw();}
const cvs=$("cv");
cvs.addEventListener("pointerdown",e=>{PT.set(e.pointerId,{x:e.clientX,y:e.clientY});
 try{cvs.setPointerCapture(e.pointerId);}catch(_){}
 if(PT.size==2){PINCH=true;PD0=pdist();PV0=Math.min(VIS,CD.length||VIS);}
 else if(PT.size==1){PINCH=false;DRAG=false;SX=e.clientX;SY=e.clientY;SPAN=PAN;YS0=YS;YOFF0=YOFF;RNG0=RNG;
  const r=cvs.getBoundingClientRect();
  ZONE=(e.clientX-r.left>r.width-PR)?"y":(e.clientY-r.top>r.height-PB-6)?"x":"plot";
  LV=null;if(ZONE=="plot"&&UI.tl){const px=e.clientX-r.left,py=e.clientY-r.top;
   if(px>=r.width-PR-120)for(const h of HIT)if(Math.abs(py-h.y)<=14){LV={id:h.id,k:h.k,moved:false};break;}}}});
cvs.addEventListener("pointermove",e=>{if(!PT.has(e.pointerId))return;PT.set(e.pointerId,{x:e.clientX,y:e.clientY});
 if(PT.size==2){setVis(PV0*PD0/pdist());return;}
 if(LV&&PT.size==1&&SC){const r=cvs.getBoundingClientRect(),yy=e.clientY-r.top;
  if(Math.abs(e.clientY-SY)>4)LV.moved=true;
  if(LV.moved){const v=SC.hi-(yy-SC.top)/SC.pH*(SC.hi-SC.lo);DRAGV={id:LV.id,k:LV.k,v:Math.round(v*Math.pow(10,DIG))/Math.pow(10,DIG)};draw();}return;}
 if(PINCH||!CD.length)return;
 const dx=e.clientX-SX,dy=e.clientY-SY;
 if(!DRAG&&Math.hypot(dx,dy)>6)DRAG=true;
 if(!DRAG)return;
 if(ZONE=="y"){setYS(YS0*Math.exp(dy/150));return;}
 const r=cvs.getBoundingClientRect(),vis=Math.min(VIS,CD.length),cw=(r.width-PR)/vis;
 PAN=Math.max(-Math.floor(vis/2),Math.min(CD.length-vis,SPAN+Math.round(dx/cw)));
 if(ZONE=="plot"&&MANUAL)YOFF=YOFF0+dy/Math.max(1,PHs)*RNG0;
 draw();});
async function endLV(l,ok){
 if(!l||!l.moved||!DRAGV){DRAGV=null;draw();return;}
 const d=DRAGV;if(!ok){DRAGV=null;draw();return;}
 if(ISDEMO==null){DRAGV=null;draw();toast("অ্যাকাউন্টের ধরন এখনো জানা যায়নি",true);return;}
 if(!confirm((ISDEMO===false?"আসল অ্যাকাউন্ট!\n":"")+"পজিশন #"+d.id+" এর "+d.k.toUpperCase()+" বদলে "+d.v.toFixed(DIG)+" করবে?")){DRAGV=null;draw();return;}
 try{const j=await postTo("/api/sltp",{id:d.id,k:d.k,price:String(d.v)});
  if(j.ok){toast(d.k.toUpperCase()+" বদলের অনুরোধ গেছে");setTimeout(()=>{DRAGV=null;draw();},3000);load();loadChart();}
  else{DRAGV=null;draw();toast("ত্রুটি: "+j.error,true);}}
 catch(e){DRAGV=null;draw();toast("সংযোগ ত্রুটি",true);}}
function pend(e){const had=PT.has(e.pointerId);PT.delete(e.pointerId);
 if(had&&PT.size==0&&LV){const l=LV;LV=null;DRAG=false;PINCH=false;endLV(l,e.type=="pointerup");return;}
 if(had&&PT.size==0){if(!PINCH&&!DRAG&&ZONE=="plot"&&e.type=="pointerup")pick(e);PINCH=false;DRAG=false;}
 else if(PT.size==1)PINCH=true;}
for(const ev of ["pointerup","pointercancel"])cvs.addEventListener(ev,pend);
cvs.addEventListener("wheel",e=>{e.preventDefault();const r=cvs.getBoundingClientRect();
 if(e.clientX-r.left>r.width-PR)setYS(YS*(e.deltaY>0?1.15:0.87));
 else setVis(Math.min(VIS,CD.length||VIS)*(e.deltaY>0?1.15:0.87));},{passive:false});
window.addEventListener("resize",()=>{draw();});
if(window.ResizeObserver)new ResizeObserver(()=>draw()).observe($("cw"));
setInterval(()=>{if(!document.hidden)loadChart();},4000);
function wrapBusy(n){const f=window[n];if(typeof f!=="function")return;window[n]=async function(...a){const ev=window.event;const b=(ev&&ev.currentTarget&&ev.currentTarget.tagName==="BUTTON")?ev.currentTarget:null;if(b){if(b.classList.contains("busy"))return;b.classList.add("busy");b.disabled=true;}try{return await f.apply(this,a);}finally{if(b){b.classList.remove("busy");b.disabled=false;}}};}
["save","setMode"].forEach(wrapBusy);
renderInd();
load();loadChart();setInterval(load,5000);
</script></body></html>'''


# ------------------------------------------------------------------ লগইন (পাসওয়ার্ড দিলে সব পেজ ও API সুরক্ষিত)
_SESS_KEY = hashlib.sha256(("dash-session:" + AUTH_PW).encode()).digest()
SESS_DAYS = 30
_FAILS = {}      # ip -> ব্যর্থ চেষ্টার সময়
_GFAILS = []     # সব মিলিয়ে ব্যর্থ চেষ্টা


def make_session():
    exp = int(time.time()) + SESS_DAYS * 86400
    return f"{exp}." + hmac.new(_SESS_KEY, str(exp).encode(), hashlib.sha256).hexdigest()


def check_session(tok):
    try:
        exp, sig = tok.split(".", 1)
        if int(exp) < time.time():
            return False
        return hmac.compare_digest(sig, hmac.new(_SESS_KEY, exp.encode(), hashlib.sha256).hexdigest())
    except (ValueError, AttributeError):
        return False


def login_blocked(ip):
    now = time.time()
    _GFAILS[:] = [x for x in _GFAILS if now - x < 600]
    f = [x for x in _FAILS.get(ip, []) if now - x < 600]
    _FAILS[ip] = f
    return len(f) >= 5 or len(_GFAILS) >= 30


def login_failed(ip):
    now = time.time()
    _FAILS.setdefault(ip, []).append(now); _GFAILS.append(now)


LOGIN_PAGE = """<!doctype html><html lang="bn"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>লগইন</title>
<style>html,body{margin:0;height:100%;background:#0b1117;color:#e6edf3;font-family:system-ui,sans-serif}
.b{min-height:100%;display:flex;align-items:center;justify-content:center;padding:16px;box-sizing:border-box}
form{width:100%;max-width:340px;background:#141c24;border:1px solid #243242;border-radius:14px;padding:22px}
h1{font-size:18px;margin:0 0 16px}input{width:100%;box-sizing:border-box;padding:12px;font-size:16px;border-radius:10px;border:1px solid #2e4054;background:#0b1117;color:inherit}
button{width:100%;margin-top:12px;padding:12px;font-size:16px;border:0;border-radius:10px;background:#2f81f7;color:#fff}
.e{color:#ff7b72;font-size:14px;margin:10px 0 0;min-height:18px}</style></head><body><div class="b">
<form method="post" action="/login"><h1>Exness বট</h1>
<input type="password" name="password" placeholder="পাসওয়ার্ড" autocomplete="current-password" autofocus required>
<button type="submit">ঢুকুন</button><p class="e">__ERR__</p></form></div></body></html>"""


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "same-origin")
        self.end_headers()
        self.wfile.write(data)

    def _redir(self, loc, cookie=None):
        self.send_response(303)
        self.send_header("Location", loc)
        if cookie:
            self.send_header("Set-Cookie", cookie)
        self.send_header("Content-Length", "0")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

    def _cookie(self, val, age):
        secure = "; Secure" if (self.headers.get("X-Forwarded-Proto", "") == "https") else ""
        return f"dash_s={val}; Max-Age={age}; Path=/; HttpOnly; SameSite=Strict{secure}"

    def _ip(self):
        xf = self.headers.get("X-Forwarded-For", "")
        return (xf.split(",")[-1].strip() if xf else "") or self.client_address[0]

    def _authed(self):
        if not AUTH_PW:
            return True
        for part in self.headers.get("Cookie", "").split(";"):
            k, _, v = part.strip().partition("=")
            if k == "dash_s" and check_session(v):
                return True
        return False

    def _ok(self):
        h = self.headers.get("Host", "")
        o = self.headers.get("Origin")
        if PUBLIC:      # ক্লাউড: নিরাপত্তা আসে লগইন থেকে; ক্রস-সাইট অনুরোধ আটকাতে Origin থাকলে অবশ্যই একই সাইটের হতে হবে
            xh = self.headers.get("X-Forwarded-Host", "").split(",")[0].strip()
            okh = {x for x in (h, xh) if x}
            return (not o) or any(o in ("https://" + x, "http://" + x) for x in okh)
        hosts = (f"localhost:{PORT}", f"127.0.0.1:{PORT}")
        if h not in hosts:
            return False
        return not o or o in ["http://" + x for x in hosts]

    def _login(self):
        ip = self._ip()
        if login_blocked(ip):
            return self._send(429, LOGIN_PAGE.replace("__ERR__", "অনেকবার ভুল হয়েছে। ১০ মিনিট পরে চেষ্টা করুন।"), "text/html")
        try:
            n = int(self.headers.get("Content-Length", "0"))
            if n > 2000:
                raise ValueError
            pw = parse_qs(self.rfile.read(n).decode()).get("password", [""])[0]
        except ValueError:
            pw = ""
        if AUTH_PW and hmac.compare_digest(hashlib.sha256(pw.encode()).digest(), hashlib.sha256(AUTH_PW.encode()).digest()):
            return self._redir("/", self._cookie(make_session(), SESS_DAYS * 86400))
        login_failed(ip)
        time.sleep(1)
        self._send(401, LOGIN_PAGE.replace("__ERR__", "পাসওয়ার্ড ভুল"), "text/html")

    def do_GET(self):
        if not self._ok():
            return self._send(403, '{"error":"forbidden"}')
        u = urlparse(self.path)
        if u.path == "/health":
            return self._send(200, "ok", "text/plain")
        if u.path == "/logout":
            return self._redir("/login", self._cookie("", 0))
        if u.path == "/login":
            return self._redir("/") if self._authed() else self._send(200, LOGIN_PAGE.replace("__ERR__", ""), "text/html")
        if not self._authed():
            return self._redir("/login") if u.path == "/" else self._send(401, '{"error":"login"}')
        if u.path == "/":
            self._send(200, PAGE, "text/html")
        elif u.path == "/api/status":
            with LOCK:
                self._send(200, json.dumps(STATE))
        elif u.path == "/api/settings":
            self._send(200, json.dumps(public_cfg()))
        elif u.path == "/api/history":
            with HLOCK:
                self._send(200, json.dumps(HDATA, ensure_ascii=False))
        elif u.path == "/api/candles":
            try:
                q = parse_qs(u.query)
                tf = q.get("tf", ["M5"])[0]
                if tf not in TF_MIN:
                    raise ValueError("টাইমফ্রেম " + ", ".join(TF_MIN))
                n = max(30, min(300, int(q.get("n", ["250"])[0])))
                with LOCK:
                    tr_view = STATE.get("trade"); s2lv = STATE.get("s2lv")
                self._send(200, json.dumps(dict(chart_data(tf, n), levels=LEVELS, spread=STATE.get("spread"), trade=tr_view, s2lv=s2lv)))
            except Exception as e:
                self._send(200, json.dumps({"error": str(e)[:200]}, ensure_ascii=False))
        else:
            self._send(404, '{"error":"not found"}')

    def do_POST(self):
        if not self._ok():
            return self._send(403, '{"ok":false,"error":"forbidden"}')
        if self.path == "/login":
            return self._login()
        if not self._authed():
            return self._send(401, '{"ok":false,"error":"login"}')
        if self.path not in ("/api/settings", "/api/close", "/api/cancel", "/api/sltp", "/api/tgtest"):
            return self._send(404, '{"ok":false,"error":"not found"}')
        try:
            n = int(self.headers.get("Content-Length", "0"))
            if n > 20000:
                raise ValueError("অনেক বড় রিকুয়েস্ট")
            body = json.loads(self.rfile.read(n) or b"{}")
            if self.path == "/api/close":
                close_pos(body.get("id"))
            elif self.path == "/api/sltp":
                modify_sltp(body)
            elif self.path == "/api/tgtest":
                with LOCK:
                    c = dict(CFG)
                if not (c.get("tg_token") and c.get("tg_chat")):
                    raise ValueError("আগে Bot Token আর Chat ID সেভ করো")
                tg_post(c["tg_token"], c["tg_chat"], "✅ Exness Bot: Telegram টেস্ট মেসেজ ঠিকভাবে এসেছে")
            elif self.path == "/api/cancel":
                cancel_ord(body.get("id"))
            else:
                apply_settings(body)
            self._send(200, '{"ok":true}')
        except Exception as e:
            self._send(200, json.dumps({"ok": False, "error": str(e)[:200]}, ensure_ascii=False))


def harden_perms():
    """key, সেটিংস আর স্টেট ফাইল শুধু তোমার জন্য (600)। অন্য কেউ পড়তে পারলে ঠিক করে দেয়।"""
    for pth in (CFG.get("private_key_file"), SET_FILE, DAY_FILE, STRAT_FILE):
        try:
            if pth and os.path.exists(pth) and (os.stat(pth).st_mode & 0o077):
                os.chmod(pth, 0o600)
                log(f"নিরাপত্তা: {os.path.basename(pth)} অন্যদের জন্য খোলা ছিল, এখন শুধু তোমার জন্য (600)")
        except OSError:
            pass


if __name__ == "__main__":
    if PUBLIC and len(AUTH_PW) < 8:
        sys.exit("বাইরে থেকে খোলা হলে DASH_PASSWORD (কমপক্ষে ৮ অক্ষর) দিতে হবে। না দিলে বট চালু হবে না।")
    try:
        srv = ThreadingHTTPServer((HOST, PORT), H)
    except OSError:
        sys.exit(f"পোর্ট {PORT} ব্যস্ত। আগের প্রোগ্রাম বন্ধ করো (pkill -f exness_all.py) অথবা DASH_PORT=8081 দিয়ে চালাও")
    hist_load()
    harden_perms()
    with LOCK:
        STATE["history"] = hist_recent()
    threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=tg_listener, daemon=True).start()
    print(f"চালু: {HOST}:{PORT}  " + ("(লগইন চালু)" if AUTH_PW else "(লগইন ছাড়া, শুধু এই ডিভাইসে)") + "  (বন্ধ করতে Ctrl+C)", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nবন্ধ")
