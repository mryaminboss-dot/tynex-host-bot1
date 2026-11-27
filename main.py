import os
import sys
import re
import ast
import html
import json
import random
import shutil
import asyncio
import logging
import zipfile
import warnings
import textwrap
import threading
import traceback
import subprocess
import importlib.util
import importlib.metadata
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

try:
    import psutil
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "psutil"])
    import psutil

import httpx
from telegram import (
    Update, ReplyKeyboardMarkup, InlineKeyboardButton,
    InlineKeyboardMarkup
)
from telegram.ext import (
    Application, CommandHandler, MessageHandler,
    filters, ContextTypes, CallbackQueryHandler
)
from telegram.error import RetryAfter, BadRequest, NetworkError

# ============ কনফিগারেশন ============
BOT_TOKEN = os.environ.get("BOT_TOKEN", "9276447453:AAG8aCaMixGT-T6N6RLWgdtm-Iy6Z0N8TDA").strip()
OWNER_ID = int(os.environ.get("OWNER_ID", "8017553129"))
WORK_DIR  = os.path.join(os.getcwd(), "hosted_projects")
DB_FILE   = os.path.join(os.getcwd(), "database.json")
PORT      = int(os.environ.get("PORT", 8080))
VERSION   = "v9.1 (Python 3.12 Compatible + Secure ZIP)"

SELF_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")

# ---- লাইভ লগ / কোড-পেস্ট সেটিংস (দরকার মতো বদলাতে পারো) ----
MAX_LOG_LINES        = 1000   # প্রতি প্রজেক্টের জন্য মেমরিতে সর্বোচ্চ কত লাইন লগ থাকবে
LOG_FLUSH_SECONDS    = 1.2    # নতুন লগ কত সেকেন্ড পরপর টেলিগ্রামে যাবে
ONE_LINE_PER_MESSAGE = False  # True দিলে প্রতিটা লগ লাইন আলাদা মেসেজে যাবে (ফ্লাড লিমিটের কারণে একটু ধীর)
MAX_FLUSH_LINES      = 60     # এক দফায় সর্বোচ্চ কত লাইন পাঠাবে (এর বেশি হলে পুরনোগুলো বাদ)
HISTORY_LINES        = 25     # View Logs চাপলে আগে কত লাইন পুরনো লগ দেখাবে
LINE_MAX             = 1500   # এক লাইন এর চেয়ে লম্বা হলে কেটে দেবে
CODE_WAIT_SECONDS    = 2.0    # টেলিগ্রাম লম্বা কোড ভেঙে পাঠালে জোড়া লাগাতে এত সেকেন্ড অপেক্ষা
PIP_TIMEOUT          = 900    # একটা pip ইন্সটলের সর্বোচ্চ সময় (সেকেন্ড)
MAX_AUTO_FIX         = 6      # "No module named" এরর পেলে সর্বোচ্চ কতবার অটো-ইন্সটল করে রিস্টার্ট দেবে
STREAM_LIMIT         = 1024 * 1024

logging.basicConfig(format="%(asctime)s | %(message)s", level=logging.INFO)
log = logging.getLogger("VOID")

# ============ ডাটাবেস ভেরিয়েবল ============
PROJECTS = {}
USER_STATES = {}
NEXT_CHILD_PORT = 9000
CODE_BUFFERS = {}   # chat_id -> টেক্সটে পাঠানো কোডের অংশগুলো
LIVE_STREAMS = {}   # (chat_id, p_id) -> লাইভ লগ টাস্ক
BG_TASKS = set()


def is_owner(update):
    """Only the configured Telegram account may control this runner."""
    user = getattr(update, "effective_user", None)
    return bool(user and OWNER_ID and user.id == OWNER_ID)



def spawn(coro):
    """ব্যাকগ্রাউন্ড টাস্ক চালায় (রেফারেন্স ধরে রাখে, যাতে মাঝপথে হারিয়ে না যায়)।"""
    task = asyncio.create_task(coro)
    BG_TASKS.add(task)

    def _done(t):
        BG_TASKS.discard(t)
        if not t.cancelled() and t.exception():
            log.error("Task Error", exc_info=t.exception())

    task.add_done_callback(_done)
    return task


# ============ প্রজেক্ট মডেল + ডাটাবেস সেভ/লোড ============
def new_project(name, work_dir, entry, first_log="Preparing..."):
    return {
        "name": name, "dir": work_dir, "entry": entry,
        "logs": [first_log], "log_total": 1,
        "process": None, "pip_proc": None,
        "busy": False,       # সেটআপ / লাইব্রেরি ইন্সটল চলছে কিনা
        "running": False,    # স্ক্রিপ্ট চলছে (বা শেষ লগ লেখা হচ্ছে)
        "gen": 0, "manual_stop": False,
        "autofix": 0, "tried": set(),
    }


def new_pid():
    while True:
        pid = str(random.randint(1000, 9999))
        if pid not in PROJECTS:
            return pid


def save_db():
    data = {}
    for pid, p in PROJECTS.items():
        data[pid] = {"name": p["name"], "dir": p["dir"], "entry": p["entry"]}
    try:
        with open(DB_FILE, "w") as f:
            json.dump(data, f)
    except Exception as e:
        log.error(f"DB Save Error: {e}")


def load_db():
    if os.path.exists(DB_FILE):
        try:
            with open(DB_FILE, "r") as f:
                data = json.load(f)
            for pid, info in data.items():
                if os.path.exists(info["dir"]):  # ফোল্ডার থাকলে রিকভার করবে
                    PROJECTS[pid] = new_project(
                        info["name"], info["dir"], info["entry"],
                        first_log="🔄 সার্ভার রিস্টার্ট হয়েছিল, ডাটাবেস থেকে রিকভার করা হলো..."
                    )
        except Exception as e:
            log.error(f"DB Load Error: {e}")


# ============ ডামি HTTP সার্ভার ============
class PingHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"VOID SERVER ALIVE - V9")

    def log_message(self, *args):
        pass


def start_dummy_http():
    server = HTTPServer(("0.0.0.0", PORT), PingHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


async def self_ping_loop():
    if not SELF_URL:
        return
    async with httpx.AsyncClient(timeout=10.0) as client:
        while True:
            await asyncio.sleep(random.randint(60, 180))
            try:
                await client.get(f"{SELF_URL}/")
            except Exception:
                pass


# ============ হেল্পার ফাংশনস ============
def get_main_keyboard():
    keyboard = [
        ["📦 New ZIP Project", "📄 Single File Upload"],
        ["📂 All Projects", "📜 View Logs"],
        ["📊 System Status", "⏹ Stop Live Logs"]
    ]
    return ReplyKeyboardMarkup(keyboard, resize_keyboard=True)



def safe_extract_zip(zip_path, destination, max_uncompressed=100 * 1024 * 1024):
    """Reject path traversal, symlinks and oversized ZIP archives."""
    root = os.path.realpath(destination)
    with zipfile.ZipFile(zip_path, "r") as archive:
        infos = archive.infolist()
        if sum(info.file_size for info in infos) > max_uncompressed:
            raise ValueError("ZIP-এর মোট uncompressed size 100 MB-এর বেশি")
        for info in infos:
            name = info.filename.replace("\\", "/")
            if name.startswith("/") or any(part == ".." for part in name.split("/")):
                raise ValueError("ZIP-এ নিরাপদ নয় এমন file path পাওয়া গেছে")
            target = os.path.realpath(os.path.join(root, name))
            if os.path.commonpath((root, target)) != root:
                raise ValueError("ZIP path destination-এর বাইরে চলে যাচ্ছে")
            mode = (info.external_attr >> 16) & 0o170000
            if mode == 0o120000:
                raise ValueError("ZIP symbolic link গ্রহণ করা হয় না")
        archive.extractall(root)

def find_entry_point(base_dir):
    for root, dirs, files in os.walk(base_dir):
        for file in files:
            if file in ["main.py", "app.py", "bot.py"]:
                return os.path.relpath(os.path.join(root, file), base_dir)
    return None


def esc(s):
    return html.escape(str(s), quote=False)


def _retry_secs(e):
    ra = getattr(e, "retry_after", 3)
    try:
        return float(ra.total_seconds())
    except AttributeError:
        return float(ra)


async def safe_send(bot, chat_id, text, **kw):
    """ফ্লাড-লিমিট / নেটওয়ার্ক এরর সামলে মেসেজ পাঠায়।"""
    for _ in range(5):
        try:
            return await bot.send_message(chat_id, text, **kw)
        except RetryAfter as e:
            await asyncio.sleep(_retry_secs(e) + 0.5)
        except BadRequest as e:
            log.error(f"Send BadRequest: {e}")
            return None
        except NetworkError:
            await asyncio.sleep(2)
        except Exception as e:
            log.error(f"Send Error: {e}")
            return None
    return None


async def say(bot, chat_id, msg, text, **kw):
    """আগের স্ট্যাটাস মেসেজ থাকলে এডিট করে, না হলে নতুন মেসেজ পাঠায়।"""
    if msg is not None:
        try:
            return await msg.edit_text(text, **kw)
        except Exception:
            pass
    return await safe_send(bot, chat_id, text, **kw)


# ============ কোড বিশ্লেষণ: লাইব্রেরি খোঁজা ============
STD_LIBS = sys.stdlib_module_names if hasattr(sys, "stdlib_module_names") else set()

# import নাম ≠ pip প্যাকেজ নাম — এমন কমন কেসগুলো (বাকিগুলো import নামেই ইন্সটল হবে)
PIP_MAP = {
    "cv2": "opencv-python-headless", "PIL": "Pillow", "bs4": "beautifulsoup4",
    "yaml": "PyYAML", "dotenv": "python-dotenv", "decouple": "python-decouple",
    "sklearn": "scikit-learn", "skimage": "scikit-image", "dateutil": "python-dateutil",
    "Crypto": "pycryptodome", "Cryptodome": "pycryptodomex",
    "discord": "discord.py", "telebot": "pyTelegramBotAPI", "telegram": "python-telegram-bot",
    "tgcrypto": "TgCrypto", "serial": "pyserial", "jwt": "PyJWT", "OpenSSL": "pyOpenSSL",
    "attr": "attrs", "git": "GitPython", "docx": "python-docx", "pptx": "python-pptx",
    "fitz": "PyMuPDF", "zmq": "pyzmq", "psycopg2": "psycopg2-binary", "socks": "PySocks",
    "nacl": "PyNaCl", "bson": "pymongo", "magic": "python-magic", "usb": "pyusb",
    "slugify": "python-slugify", "socketio": "python-socketio", "engineio": "python-engineio",
    "multipart": "python-multipart", "jose": "python-jose", "ffmpeg": "ffmpeg-python",
    "speech_recognition": "SpeechRecognition", "gtts": "gTTS", "yt_dlp": "yt-dlp",
    "youtube_dl": "youtube-dl", "dns": "dnspython", "Levenshtein": "python-Levenshtein",
    "pkg_resources": "setuptools", "pyaudio": "PyAudio", "faker": "Faker",
    "mysql": "mysql-connector-python", "websocket": "websocket-client",
    "Xlib": "python-xlib", "ruamel": "ruamel.yaml", "Bio": "biopython",
    "mpl_toolkits": "matplotlib", "flask_cors": "flask-cors",
    "flask_sqlalchemy": "Flask-SQLAlchemy", "flask_login": "Flask-Login",
    "googleapiclient": "google-api-python-client", "google_auth_oauthlib": "google-auth-oauthlib",
    "google.generativeai": "google-generativeai", "google.genai": "google-genai",
    "google.protobuf": "protobuf", "google.oauth2": "google-auth", "google.auth": "google-auth",
    "google.cloud.storage": "google-cloud-storage", "google.cloud.firestore": "google-cloud-firestore",
    "google.cloud.translate": "google-cloud-translate",
}


def _map_key(mod_name):
    parts = mod_name.split(".")
    for i in range(len(parts), 0, -1):
        key = ".".join(parts[:i])
        if key in PIP_MAP:
            return key
    return None


def pip_name_for(mod_name):
    key = _map_key(mod_name)
    if key:
        return PIP_MAP[key]
    top = mod_name.split(".")[0]
    return None if top == "google" else top   # 'google' নেমস্পেস — প্যাকেজ চেনা যায় না


def is_installed(mod_name):
    top = mod_name.split(".")[0]
    if top in STD_LIBS:
        return True
    key = _map_key(mod_name)
    if key and "." in key:   # যেমন google.generativeai — ডিস্ট্রিবিউশন দিয়ে চেক
        try:
            importlib.metadata.version(PIP_MAP[key])
            return True
        except Exception:
            return False
    try:
        return importlib.util.find_spec(top) is not None
    except ValueError:
        return True
    except Exception:
        return False


def extract_imports(code):
    """কোডের সব import নাম বের করে (AST দিয়ে; সিনট্যাক্স ভুল থাকলে regex দিয়ে)।"""
    names = set()
    try:
        tree = ast.parse(code)
    except Exception:
        tree = None
    if tree is not None:
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names.update(a.name for a in node.names)
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names.add(node.module)
    else:
        pat = r"^[ \t]*(?:from[ \t]+([A-Za-z_][\w.]*)[ \t]+import\b|import[ \t]+([A-Za-z_][\w.,\t ]*))"
        for m in re.finditer(pat, code, re.MULTILINE):
            if m.group(1):
                names.add(m.group(1))
            else:
                for part in m.group(2).split(","):
                    part = part.strip().split(" as ")[0].strip()
                    if part:
                        names.add(part)
    return names


def resolve_requirements(code, local_names=()):
    """যে লাইব্রেরিগুলো এখনো ইন্সটল নেই সেগুলোর {pip_নাম: import_নাম} রিটার্ন করে।"""
    importlib.invalidate_caches()
    reqs = {}
    for name in sorted(extract_imports(code)):
        top = name.split(".")[0]
        if top in local_names or top.startswith("_"):
            continue
        if is_installed(name):
            continue
        pip_name = pip_name_for(name)
        if pip_name and pip_name not in reqs:
            reqs[pip_name] = name
    return reqs


# ============ কোড বিশ্লেষণ: পেস্ট করা টেক্সট ঠিকঠাক করা ============
FENCE_RE = re.compile(r"^\s*```[^\n]*\n(.*?)\n?```\s*$", re.DOTALL)


def strip_code_fences(code):
    m = FENCE_RE.match(code)
    return m.group(1) if m else code


def check_syntax(code):
    """ঠিক থাকলে None, ভুল থাকলে এরর অবজেক্ট রিটার্ন করে (কোড রান করে না)।"""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            compile(code, "script.py", "exec", dont_inherit=True)
        return None
    except Exception as e:
        return e


def fix_code_text(code):
    """সিনট্যাক্স ভুল হলে কপি-পেস্টের কমন সমস্যা (NBSP, স্মার্ট কোট, বাড়তি ইনডেন্ট) ঠিক করার চেষ্টা।"""
    if check_syntax(code) is None:
        return code
    fixed = (code.replace("\u00a0", " ").replace("\u200b", "").replace("\ufeff", "")
                 .replace("\u201c", '"').replace("\u201d", '"')
                 .replace("\u2018", "'").replace("\u2019", "'"))
    fixed = textwrap.dedent(fixed)
    return fixed if check_syntax(fixed) is None else code


def merge_code_parts(parts):
    """টেলিগ্রাম বড় মেসেজ ভেঙে পাঠালে অংশগুলো সঠিকভাবে জোড়া লাগায়।"""
    if len(parts) == 1:
        return fix_code_text(strip_code_fences(parts[0]))
    for sep in ("\n", "", " "):
        cand = fix_code_text(strip_code_fences(sep.join(parts)))
        if check_syntax(cand) is None:
            return cand
    return strip_code_fences("\n".join(parts))


def format_syntax_error(err):
    line = getattr(err, "lineno", None)
    reason = getattr(err, "msg", None) or str(err)
    bad = (getattr(err, "text", None) or "").rstrip()
    out = "❌ <b>কোডে ভুল আছে</b>"
    if line:
        out += f" (লাইন {line})"
    out += f"\n<pre>{esc(reason)}"
    if bad:
        out += f"\n{esc(bad[:300])}"
    out += "</pre>\nঠিক করে আবার পাঠাও (বাতিল করতে /cancel)।"
    return out


# ============ প্রসেস রানার ও লগস ============
ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
MISSING_RE = re.compile(r"No module named ['\"]([A-Za-z_][\w.]*)['\"]")


def add_log(p_id, text):
    """প্রজেক্টের লগে লাইন যোগ করে (ANSI কালার / progress-bar পরিষ্কার করে)।"""
    proj = PROJECTS.get(p_id)
    if not proj:
        return
    for raw in str(text).split("\n"):
        raw = ANSI_RE.sub("", raw.rstrip("\r"))
        if "\r" in raw:
            segs = [s for s in raw.split("\r") if s.strip()]
            raw = segs[-1] if segs else ""
        raw = raw.rstrip()
        if not raw.strip():
            continue
        if len(raw) > LINE_MAX:
            raw = raw[:LINE_MAX] + " …"
        proj["logs"].append(raw)
        proj["log_total"] += 1
    extra = len(proj["logs"]) - MAX_LOG_LINES
    if extra > 0:
        del proj["logs"][:extra]


async def stream_logs(stream, p_id):
    """প্রসেসের আউটপুট লাইন ধরে ধরে লগে জমায় (পাইপ সবসময় খালি করে রাখে)।"""
    try:
        while True:
            try:
                line = await stream.readline()
            except ValueError:   # খুব লম্বা লাইন
                add_log(p_id, "⚠️ খুব লম্বা একটা লাইন বাদ দেওয়া হয়েছে")
                continue
            if not line:
                break
            add_log(p_id, line.decode(errors="replace"))
    except Exception as e:
        log.error(f"Stream Error: {e}")


def child_env(port=None):
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"        # print() সাথে সাথে লগে আসবে
    env["PYTHONIOENCODING"] = "utf-8"
    if port is not None:
        env["PORT"] = str(port)
    return env


def find_missing_module(lines):
    for line in reversed(lines[-40:]):
        m = MISSING_RE.search(line)
        if m:
            return m.group(1)
    return None


async def start_project_process(p_id):
    global NEXT_CHILD_PORT
    proj = PROJECTS.get(p_id)
    if not proj:
        return False
    if proj.get("process") and proj["process"].returncode is None:
        return False

    add_log(p_id, f"🚀 Started at {datetime.now(timezone.utc).strftime('%H:%M:%S')} UTC")

    # পোর্ট ক্র্যাশ ফিক্স (Smart Port Assigner)
    port = NEXT_CHILD_PORT
    NEXT_CHILD_PORT += 1

    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-u", proj["entry"], cwd=proj["dir"],
            env=child_env(port),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            limit=STREAM_LIMIT
        )
    except Exception as e:
        add_log(p_id, f"❌ চালু করা যায়নি: {e}")
        proj["running"] = False
        return False

    proj["gen"] += 1
    proj["manual_stop"] = False
    proj["process"] = proc
    proj["running"] = True
    reader = spawn(stream_logs(proc.stdout, p_id))
    spawn(monitor_process(p_id, proc, reader, proj["gen"]))
    return True


async def kill_process(p_id):
    proj = PROJECTS.get(p_id)
    if not proj:
        return
    proj["manual_stop"] = True
    for key in ("pip_proc", "process"):
        proc = proj.get(key)
        if proc and proc.returncode is None:
            try:
                proc.kill()
                await proc.wait()
            except Exception:
                pass
    proj["process"] = None
    proj["pip_proc"] = None


async def monitor_process(p_id, proc, reader, gen):
    """প্রসেস শেষ হলে লগে জানায়; 'No module named' হলে অটো-ইন্সটল করে আবার চালায়।"""
    code = await proc.wait()
    try:
        await asyncio.wait_for(reader, timeout=3)   # বাকি আউটপুট শেষ পর্যন্ত পড়ে নেয়
    except Exception:
        pass

    proj = PROJECTS.get(p_id)
    if not proj or proj.get("gen") != gen:
        return

    restarted = False
    try:
        if proj.get("manual_stop"):
            add_log(p_id, "🛑 প্রজেক্ট বন্ধ করা হয়েছে।")
        elif code == 0:
            add_log(p_id, "✅ স্ক্রিপ্ট কাজ শেষ করে বন্ধ হয়েছে (exit code 0)।")
        else:
            hint = " — সম্ভবত RAM শেষ হয়ে গেছে" if code == -9 else ""
            add_log(p_id, f"💥 স্ক্রিপ্ট বন্ধ হয়ে গেছে (exit code {code}){hint}")

            mod = find_missing_module(proj["logs"])
            pkg = pip_name_for(mod) if mod else None
            if pkg and pkg not in proj["tried"] and proj["autofix"] < MAX_AUTO_FIX:
                proj["autofix"] += 1
                proj["busy"] = True
                try:
                    add_log(p_id, f"🔧 '{mod}' মডিউল পাওয়া যায়নি — '{pkg}' ইন্সটল করে আবার চালাচ্ছি...")
                    ok = await install_packages(p_id, [pkg])
                    if ok and p_id in PROJECTS:
                        restarted = await start_project_process(p_id)
                finally:
                    proj["busy"] = False
    except Exception:
        log.error(traceback.format_exc())
    finally:
        if not restarted:
            proj["running"] = False


# ============ লাইব্রেরি ইন্সটল (pip) ============
async def run_pip(p_id, args):
    """একটা pip install চালায়; আউটপুটের প্রতিটা লাইন লাইভ লগে যায়।"""
    proj = PROJECTS.get(p_id)
    if not proj:
        return False
    env = child_env()
    env["PIP_BREAK_SYSTEM_PACKAGES"] = "1"
    cmd = [sys.executable, "-m", "pip", "install", "--disable-pip-version-check",
           "--no-input", "--progress-bar", "off", *args]
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd, cwd=proj["dir"], env=env,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            limit=STREAM_LIMIT
        )
    except Exception as e:
        add_log(p_id, f"❌ pip চালানো যায়নি: {e}")
        return False

    proj["pip_proc"] = proc
    try:
        await asyncio.wait_for(stream_logs(proc.stdout, p_id), timeout=PIP_TIMEOUT)
        await asyncio.wait_for(proc.wait(), timeout=60)
    except asyncio.TimeoutError:
        add_log(p_id, "⏰ pip অনেক সময় নিচ্ছে — বন্ধ করা হলো")
        try:
            proc.kill()
        except Exception:
            pass
        return False
    finally:
        proj["pip_proc"] = None
    return proc.returncode == 0


async def install_packages(p_id, pip_names):
    """প্যাকেজগুলো একটা একটা করে ইন্সটল করে (একটা ফেল করলেও বাকিগুলো হবে)।"""
    all_ok = True
    total = len(pip_names)
    for i, pkg in enumerate(pip_names, 1):
        proj = PROJECTS.get(p_id)
        if not proj:
            return False
        proj["tried"].add(pkg)
        add_log(p_id, f"⬇️ [{i}/{total}] '{pkg}' ইন্সটল হচ্ছে...")
        ok = await run_pip(p_id, [pkg])
        if ok:
            add_log(p_id, f"✅ '{pkg}' ইন্সটল সম্পন্ন")
        else:
            all_ok = False
            add_log(p_id, f"❌ '{pkg}' ইন্সটল হয়নি")
    return all_ok


async def scan_and_install(p_id):
    """সিঙ্গেল ফাইলের কোড পড়ে, যেসব লাইব্রেরি লাগবে সেগুলো ইন্সটল করে।"""
    proj = PROJECTS.get(p_id)
    if not proj:
        return
    path = os.path.join(proj["dir"], proj["entry"])
    add_log(p_id, "🔍 কোড পড়ে দরকারি লাইব্রেরি খোঁজা হচ্ছে...")
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            code = f.read()
    except Exception as e:
        add_log(p_id, f"❌ ফাইল পড়া যায়নি: {e}")
        return
    reqs = resolve_requirements(code)
    if not reqs:
        add_log(p_id, "✅ নতুন কোনো লাইব্রেরি লাগছে না")
        return
    add_log(p_id, "📦 ইন্সটল করতে হবে: " + ", ".join(reqs.keys()))
    await install_packages(p_id, list(reqs.keys()))


async def setup_project(p_id, is_zip):
    """লাইব্রেরি ইন্সটল করে তারপর প্রজেক্ট চালু করে (ব্যাকগ্রাউন্ডে চলে)।"""
    proj = PROJECTS.get(p_id)
    if not proj:
        return
    try:
        if is_zip:
            req = os.path.join(proj["dir"], "requirements.txt")
            if os.path.isfile(req):
                add_log(p_id, "⚙️ requirements.txt থেকে লাইব্রেরি ইন্সটল হচ্ছে...")
                ok = await run_pip(p_id, ["-r", req])
                add_log(p_id, "✅ requirements ইন্সটল সম্পন্ন" if ok else "⚠️ requirements ইন্সটলে সমস্যা হয়েছে")
            else:
                add_log(p_id, "ℹ️ requirements.txt নেই — সরাসরি চালু করছি")
        else:
            await scan_and_install(p_id)

        if p_id in PROJECTS:
            await start_project_process(p_id)
    except Exception as e:
        log.error(traceback.format_exc())
        add_log(p_id, f"💀 সেটআপে এরর: {e}")
    finally:
        if p_id in PROJECTS:
            PROJECTS[p_id]["busy"] = False


# ============ লাইভ লগ: নতুন লগ গুলো একটা একটা করে চ্যাটে ============
def build_chunks(lines, limit=3500):
    """লাইনগুলোকে HTML-escape করে টেলিগ্রামের সাইজ-লিমিটের মধ্যে ভাগ করে।"""
    pieces = []
    for line in lines:
        e = html.escape(line, quote=False)
        if len(e) <= limit:
            pieces.append(e)
        else:
            cur, cur_len = [], 0
            for ch in line:
                ec = html.escape(ch, quote=False)
                if cur_len + len(ec) > limit:
                    pieces.append("".join(cur))
                    cur, cur_len = [], 0
                cur.append(ec)
                cur_len += len(ec)
            if cur:
                pieces.append("".join(cur))
    chunks, cur, cur_len = [], [], 0
    for p in pieces:
        if cur and cur_len + len(p) + 1 > limit:
            chunks.append("\n".join(cur))
            cur, cur_len = [], 0
        cur.append(p)
        cur_len += len(p) + 1
    if cur:
        chunks.append("\n".join(cur))
    return chunks


def active_streams(chat_id):
    return sum(1 for (cid, _), t in LIVE_STREAMS.items() if cid == chat_id and not t.done())


async def send_log_lines(bot, chat_id, p_id, lines):
    if not lines:
        return
    if len(lines) > MAX_FLUSH_LINES:
        skipped = len(lines) - MAX_FLUSH_LINES
        lines = [f"… আগের {skipped} লাইন ফ্লাড লিমিটের কারণে বাদ গেছে"] + lines[-MAX_FLUSH_LINES:]

    proj = PROJECTS.get(p_id)
    tag = ""
    if proj and active_streams(chat_id) > 1:   # একসাথে একাধিক প্রজেক্টের লগ চললে নাম দেখাবে
        tag = f"📜 <b>{esc(proj['name'])}</b>\n"

    if ONE_LINE_PER_MESSAGE:
        chunks = []
        for ln in lines:
            chunks.extend(build_chunks([ln]))
    else:
        chunks = build_chunks(lines)

    for ch in chunks:
        await safe_send(bot, chat_id, f"{tag}<pre>{ch}</pre>",
                        parse_mode="HTML", disable_notification=True)
        if ONE_LINE_PER_MESSAGE:
            await asyncio.sleep(0.4)


async def live_log_streamer(bot, chat_id, p_id, start_at=None, history=0):
    proj = PROJECTS.get(p_id)
    if not proj:
        return

    total = proj["log_total"]
    first = total - len(proj["logs"])
    if start_at is not None:
        sent = max(start_at, first)
    else:
        sent = max(first, total - history)

    name = esc(proj["name"])
    if proj["busy"] or proj["running"]:
        head = (f"📡 <b>Live Logs:</b> <code>{name}</code>\n"
                f"<i>বন্ধ করতে নিচের মেনু থেকে ⏹ Stop Live Logs চাপো</i>")
    else:
        head = f"📜 <b>Logs:</b> <code>{name}</code>"
    await safe_send(bot, chat_id, head, parse_mode="HTML", disable_notification=True)

    while True:
        proj = PROJECTS.get(p_id)
        if not proj:
            break
        total = proj["log_total"]
        first = total - len(proj["logs"])
        if sent < first:
            sent = first
        if sent < total:
            lines = proj["logs"][sent - first:]
            sent = total
            await send_log_lines(bot, chat_id, p_id, lines)
        elif not (proj["busy"] or proj["running"]):
            break   # প্রসেস শেষ আর নতুন লগও নেই
        await asyncio.sleep(LOG_FLUSH_SECONDS)


def start_live_logs(bot, chat_id, p_id, start_at=None, history=0):
    """এই প্রজেক্টের লাইভ লগ চ্যাটে চালু করে (আগেরটা থাকলে সেটা বদলে দেয়)।"""
    key = (chat_id, p_id)
    old = LIVE_STREAMS.get(key)
    if old and not old.done():
        old.cancel()
    task = spawn(live_log_streamer(bot, chat_id, p_id, start_at, history))
    LIVE_STREAMS[key] = task

    def _cleanup(t, k=key):
        if LIVE_STREAMS.get(k) is t:
            LIVE_STREAMS.pop(k, None)

    task.add_done_callback(_cleanup)
    return task


# ============ আপলোড হ্যান্ডলার ============
async def handle_upload(bot, chat_id, doc, tg_file, is_zip):
    p_id = new_pid()
    name = os.path.splitext(doc.file_name)[0][:30]
    work = os.path.join(WORK_DIR, f"{name}_{p_id}")
    os.makedirs(work, exist_ok=True)
    file_path = os.path.join(work, doc.file_name)

    msg = await bot.send_message(chat_id, f"📥 `{doc.file_name}` ডাউনলোড হচ্ছে...", parse_mode="Markdown")
    await tg_file.download_to_drive(
        file_path,
        read_timeout=300,
        write_timeout=300,
        connect_timeout=30,
        pool_timeout=30,
    )

    entry = None
    if is_zip:
        safe_extract_zip(file_path, work)
        os.remove(file_path)
        entry = find_entry_point(work)
    else:
        entry = doc.file_name

    if not entry:
        await msg.edit_text("❌ ফোল্ডারের ভেতর কোনো main.py/app.py/bot.py পাইনি!")
        shutil.rmtree(work, ignore_errors=True)
        return

    PROJECTS[p_id] = new_project(doc.file_name, work, entry, first_log=f"📥 ফাইল পেয়েছি: {doc.file_name}")
    PROJECTS[p_id]["busy"] = True
    save_db()  # ডাটাবেসে সেভ

    await msg.edit_text(f"✅ `{doc.file_name}` পেয়েছি, সেটআপ শুরু হচ্ছে...", parse_mode="Markdown")
    start_live_logs(bot, chat_id, p_id, start_at=0)
    spawn(setup_project(p_id, is_zip))


async def handle_code_text(bot, chat_id, code, msg=None):
    """সরাসরি টেক্সটে পাঠানো কোড ফাইল বানিয়ে লাইব্রেরি ইন্সটল করে রান করে। সফল হলে True।"""
    if not code.strip():
        await say(bot, chat_id, msg, "❌ খালি কোড পাঠিয়েছো, আবার পাঠাও।")
        return False

    err = check_syntax(code)
    if err is not None:
        await say(bot, chat_id, msg, format_syntax_error(err), parse_mode="HTML")
        return False

    p_id = new_pid()
    fname = f"script_{p_id}.py"
    work = os.path.join(WORK_DIR, f"script_{p_id}")
    os.makedirs(work, exist_ok=True)
    with open(os.path.join(work, fname), "w", encoding="utf-8") as f:
        f.write(code.rstrip() + "\n")

    n_lines = code.count("\n") + 1
    PROJECTS[p_id] = new_project(
        fname, work, fname,
        first_log=f"📥 কোড পেয়েছি ({n_lines} লাইন, {len(code)} অক্ষর)"
    )
    PROJECTS[p_id]["busy"] = True
    save_db()

    await say(bot, chat_id, msg, f"✅ `{fname}` তৈরি হয়েছে — সেটআপ শুরু হচ্ছে...", parse_mode="Markdown")
    start_live_logs(bot, chat_id, p_id, start_at=0)
    spawn(setup_project(p_id, False))
    return True


async def collect_code_part(update, ctx, text):
    """পেস্ট করা কোডের অংশ জমায়; কিছুক্ষণ নতুন অংশ না এলে পুরোটা একসাথে প্রসেস করে।"""
    chat_id = update.effective_chat.id
    buf = CODE_BUFFERS.get(chat_id)
    if buf is None:
        buf = CODE_BUFFERS[chat_id] = {"parts": [], "task": None, "msg": None}
        try:
            buf["msg"] = await update.message.reply_text("📥 কোড নিচ্ছি...")
        except Exception:
            pass
    buf["parts"].append(text)
    if buf["task"] and not buf["task"].done():
        buf["task"].cancel()
    buf["task"] = spawn(flush_code_buffer(ctx.bot, chat_id))


async def flush_code_buffer(bot, chat_id):
    await asyncio.sleep(CODE_WAIT_SECONDS)
    buf = CODE_BUFFERS.pop(chat_id, None)
    if not buf or not buf["parts"]:
        return
    try:
        code = merge_code_parts(buf["parts"])
        ok = await handle_code_text(bot, chat_id, code, buf.get("msg"))
    except Exception as e:
        log.error(traceback.format_exc())
        await safe_send(bot, chat_id, f"💀 এরর: {e}")
        return
    if ok:
        USER_STATES.pop(chat_id, None)


# ============ টেলিগ্রাম মেসেজ হ্যান্ডলার ============
async def msg_handler(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        return

    if not update.message:
        return
    text = update.message.text
    chat_id = update.effective_chat.id

    if text == "📦 New ZIP Project":
        USER_STATES[chat_id] = "WAIT_ZIP"
        await update.message.reply_text("📂 তোমার `.zip` ফাইলটি পাঠাও।")

    elif text == "📄 Single File Upload":
        USER_STATES[chat_id] = "WAIT_PY"
        await update.message.reply_text(
            "📜 তোমার Python কোড সরাসরি টেক্সট হিসেবে পেস্ট করে পাঠাও।\n"
            "📎 চাইলে .py ফাইলও পাঠাতে পারো।\n"
            "📏 কোড বড় হলে টেলিগ্রাম ভেঙে পাঠালেও আমি নিজেই জোড়া লাগিয়ে নেব।\n\n"
            "❎ বাতিল করতে /cancel"
        )

    elif text == "📂 All Projects":
        await send_projects_page(update, 0)

    elif text == "📜 View Logs":
        if not PROJECTS:
            await update.message.reply_text("❌ কোনো প্রজেক্ট আপলোড করা নেই।")
            return
        keys = [[InlineKeyboardButton(p["name"], callback_data=f"log_{p_id}")] for p_id, p in PROJECTS.items()]
        await update.message.reply_text("যেকোনো একটি প্রজেক্ট সিলেক্ট করো:", reply_markup=InlineKeyboardMarkup(keys))

    elif text == "⏹ Stop Live Logs":
        stopped = 0
        for (cid, _pid), task in list(LIVE_STREAMS.items()):
            if cid == chat_id and not task.done():
                task.cancel()
                stopped += 1
        if stopped:
            await update.message.reply_text(f"⏹ {stopped}টি লাইভ লগ বন্ধ করা হলো (প্রজেক্ট চলতেই থাকবে)।")
        else:
            await update.message.reply_text("ℹ️ এখন কোনো লাইভ লগ চালু নেই।")

    elif text == "📊 System Status":
        msg = await update.message.reply_text("🔄 স্ট্যাটাস চেক করা হচ্ছে...")
        try:
            bot_proc = psutil.Process(os.getpid())
            bot_ram = bot_proc.memory_info().rss / (1024 * 1024)
            bot_cpu = bot_proc.cpu_percent(interval=0.2)

            status = f"💻 **Server Status**\n\n🤖 **Bot Core:**\n  ↳ CPU: `{bot_cpu:.1f}%` | RAM: `{bot_ram:.1f} MB`\n\n⚙️ **Active Projects:**\n"
            total_ram = bot_ram

            for pid, proj in PROJECTS.items():
                proc = proj["process"]
                if proc and proc.returncode is None:
                    try:
                        p = psutil.Process(proc.pid)
                        p_ram = p.memory_info().rss / (1024 * 1024)
                        p_cpu = p.cpu_percent(interval=0.1)
                        total_ram += p_ram
                        status += f" 🟢 {proj['name']}\n  ↳ CPU: `{p_cpu:.1f}%` | RAM: `{p_ram:.1f} MB`\n"
                    except psutil.NoSuchProcess:
                        status += f" 🔴 {proj['name']} - `Exited/Closed`\n"
                else:
                    status += f" 🔴 {proj['name']} - `Stopped`\n"

            status += f"\n📊 **Total RAM Used:** `{total_ram:.1f} / 512.0 MB`"
            await msg.edit_text(status, parse_mode="Markdown")
        except Exception as e:
            await msg.edit_text("❌ স্ট্যাটাস চেক করতে সমস্যা হয়েছে।")
    else:
        state = USER_STATES.get(chat_id)
        if state == "WAIT_PY":
            await collect_code_part(update, ctx, text)   # সরাসরি টেক্সটে পাঠানো কোড
        elif state is None:
            await update.message.reply_text("নিচের বাটনগুলো ব্যবহার করো।", reply_markup=get_main_keyboard())


async def doc_handler(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        return

    if not update.message:
        return
    chat_id = update.effective_chat.id
    doc = update.message.document
    state = USER_STATES.get(chat_id)
    if not state:
        await update.message.reply_text("❌ আগে মেনু থেকে সিলেক্ট করো।")
        return
    fname = (doc.file_name or "").lower()
    try:
        tg_file = await doc.get_file(
            read_timeout=300,
            write_timeout=300,
            connect_timeout=30,
            pool_timeout=30,
        )
        if state == "WAIT_ZIP" and fname.endswith(".zip"):
            await handle_upload(ctx.bot, chat_id, doc, tg_file, True)
        elif state == "WAIT_PY" and fname.endswith(".py"):
            await handle_upload(ctx.bot, chat_id, doc, tg_file, False)
        else:
            await update.message.reply_text("❌ ভুল ফাইল ফরম্যাট।")
    except Exception as e:
        await update.message.reply_text(f"💀 এরর:\n{e}")
    USER_STATES.pop(chat_id, None)


# ============ Pagination & Callbacks ============
async def send_projects_page(update, page):
    proj_ids = list(PROJECTS.keys())
    is_cb = update.callback_query is not None
    chat_msg = update.callback_query.message if is_cb else update.message

    async def show(text, markup=None, parse=None):
        try:
            if is_cb:
                await chat_msg.edit_text(text, reply_markup=markup, parse_mode=parse)
            else:
                await chat_msg.reply_text(text, reply_markup=markup, parse_mode=parse)
        except Exception:
            pass

    if not proj_ids:
        await show("❌ বর্তমানে কোনো প্রজেক্ট আপলোড করা নেই।")
        return

    items_per_page = 5
    total_pages = (len(proj_ids) + items_per_page - 1) // items_per_page
    if page >= total_pages:
        page = total_pages - 1

    current_ids = proj_ids[page * items_per_page: (page + 1) * items_per_page]
    keyboard = []

    for p_id in current_ids:
        proj = PROJECTS[p_id]
        name = proj["name"]
        proc = proj["process"]
        is_running = proc is not None and proc.returncode is None

        if proj.get("busy"):
            status = "🟡"
            action_btn = InlineKeyboardButton("Setup চলছে ⏳", callback_data="ignore")
        else:
            status = "🟢" if is_running else "🔴"
            action_btn = InlineKeyboardButton("Stop ⏹" if is_running else "Start ▶️",
                                              callback_data=f"tog_{p_id}_{page}")

        keyboard.append([InlineKeyboardButton(f"{status} {name}", callback_data="ignore")])
        keyboard.append([
            action_btn,
            InlineKeyboardButton("Delete 🗑", callback_data=f"del_{p_id}_{page}")
        ])

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"pg_{page-1}"))
    if page < total_pages - 1:
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"pg_{page+1}"))
    if nav:
        keyboard.append(nav)

    await show(f"📂 **All Projects (Page {page+1}/{total_pages})**",
               InlineKeyboardMarkup(keyboard), "Markdown")


async def callback_handler(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        if update.callback_query:
            await update.callback_query.answer("অনুমতি নেই", show_alert=True)
        return

    query = update.callback_query
    data = query.data
    try:
        await query.answer()
    except Exception:
        pass

    if data.startswith("pg_"):
        await send_projects_page(update, int(data.split("_")[1]))

    elif data.startswith("tog_"):
        _, p_id, page = data.split("_")
        if p_id in PROJECTS:
            proj = PROJECTS[p_id]
            name = proj["name"]
            proc = proj["process"]
            if proj.get("busy"):
                await query.edit_message_text(f"⏳ `{name}` এর সেটআপ চলছে, একটু অপেক্ষা করো...", parse_mode="Markdown")
            elif proc and proc.returncode is None:
                await kill_process(p_id)
                await query.edit_message_text(f"🛑 `{name}` বন্ধ করা হয়েছে!", parse_mode="Markdown")
            else:
                mark = proj["log_total"]
                await start_project_process(p_id)
                await query.edit_message_text(f"▶️ `{name}` চালু করা হয়েছে!", parse_mode="Markdown")
                start_live_logs(ctx.bot, query.message.chat.id, p_id, start_at=mark)

            await asyncio.sleep(1.5)
            await send_projects_page(update, int(page))

    elif data.startswith("del_"):
        _, p_id, page = data.split("_")
        if p_id in PROJECTS:
            name = PROJECTS[p_id]["name"]
            await kill_process(p_id)
            shutil.rmtree(PROJECTS[p_id]["dir"], ignore_errors=True)
            del PROJECTS[p_id]
            save_db()  # ডিলিট হওয়ার পর ডাটাবেস আপডেট

            await query.edit_message_text(f"🗑 `{name}` চিরতরে ডিলিট করা হয়েছে!", parse_mode="Markdown")
            await asyncio.sleep(1.5)

        await send_projects_page(update, int(page))

    elif data.startswith("log_"):
        p_id = data.replace("log_", "")
        if p_id in PROJECTS:
            start_live_logs(ctx.bot, query.message.chat.id, p_id, history=HISTORY_LINES)


# ============ মেইন ও ইনিশিয়ালাইজেশন ============
async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        return

    await update.message.reply_text(
        f"✅ **VOID RUNNER {VERSION}**\nসার্ভার সফলভাবে চালু হয়েছে!",
        reply_markup=get_main_keyboard(), parse_mode="Markdown"
    )


async def cmd_cancel(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        return

    chat_id = update.effective_chat.id
    USER_STATES.pop(chat_id, None)
    buf = CODE_BUFFERS.pop(chat_id, None)
    if buf and buf.get("task"):
        buf["task"].cancel()
    await update.message.reply_text("❎ বাতিল করা হয়েছে।", reply_markup=get_main_keyboard())


async def post_init(app: Application):
    spawn(self_ping_loop())

    # ডাটাবেস রিকভারি
    load_db()
    for pid in list(PROJECTS.keys()):
        spawn(start_project_process(pid))

    try:
        await app.bot.send_message(
            OWNER_ID,
            f"🚀 **VOID SERVER ONLINE**\n🔖 Version: `{VERSION}`\n🌐 URL: {SELF_URL or 'N/A'}\n"
            f"🔄 Recovered Projects: {len(PROJECTS)}",
            reply_markup=get_main_keyboard(), parse_mode="Markdown"
        )
    except Exception:
        pass


def main():
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN environment variable সেট করা নেই")
    if not OWNER_ID:
        raise RuntimeError("OWNER_ID environment variable সেট করা নেই")
    os.makedirs(WORK_DIR, exist_ok=True)
    start_dummy_http()
    try:
        loop = asyncio.get_event_loop()
        if loop.is_closed():
            raise RuntimeError
    except RuntimeError:
        asyncio.set_event_loop(asyncio.new_event_loop())

    app = Application.builder().token(BOT_TOKEN).post_init(post_init).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("cancel", cmd_cancel))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, msg_handler))
    app.add_handler(MessageHandler(filters.Document.ALL, doc_handler))
    app.add_handler(CallbackQueryHandler(callback_handler))

    log.info(f"Booting {VERSION}...")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
