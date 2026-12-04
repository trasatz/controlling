"""Lebensplanung 2027 – lokaler Webserver.

Liefert "Lebensplanung 2027.html" aus und stellt die Laufzeit bereit, die die
Seite ursprünglich von claude.ai bekam (window.claude.use(...)):

  db         Dokumentenspeicher (Firestore-artig) in SQLite, Live-Updates per SSE
  assets     Foto-Upload, ausgeliefert unter /_blob/<id>
  user       lokaler Einzelnutzer mit Schreibrechten
  downloads  Datei-Download im Browser (Backup)
  sample     Foto-Erkennung über die Claude API (nur wenn Zugangsdaten vorhanden)
"""

import json
import mimetypes
import os
import queue
import secrets
import socket
import sqlite3
import threading
import time
import base64
from pathlib import Path

from flask import Flask, Response, abort, jsonify, request, send_from_directory

BASE = Path(__file__).parent
PAGE = BASE / "Lebensplanung 2027.html"
DB_PATH = BASE / "data" / "lebensplanung.db"
BLOB_DIR = BASE / "data" / "blobs"
MAX_BLOB = 20 * 1024 * 1024
MAX_DOC = 256 * 1024

app = Flask(__name__, static_folder="static", static_url_path="/static")
app.config["MAX_CONTENT_LENGTH"] = MAX_BLOB + 1024 * 1024


# ---------------------------------------------------------------- Speicher

def conn():
    c = sqlite3.connect(DB_PATH, timeout=10)
    c.row_factory = sqlite3.Row
    return c


def init_storage():
    BLOB_DIR.mkdir(parents=True, exist_ok=True)
    with conn() as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute(
            """CREATE TABLE IF NOT EXISTS docs (
                 path    TEXT PRIMARY KEY,   -- z. B. projekte/abc123
                 coll    TEXT NOT NULL,      -- z. B. projekte
                 id      TEXT NOT NULL,
                 data    TEXT NOT NULL,      -- JSON-Objekt
                 updated REAL NOT NULL)"""
        )
        c.execute("CREATE INDEX IF NOT EXISTS docs_coll ON docs(coll)")
        c.execute(
            """CREATE TABLE IF NOT EXISTS blobs (
                 id TEXT PRIMARY KEY, mime TEXT NOT NULL, name TEXT, size INTEGER, created REAL)"""
        )


def split_doc(path):
    parts = [p for p in path.split("/") if p]
    if not parts or len(parts) % 2 or any(p in (".", "..") for p in parts):
        abort(400, "invalid_argument: Dokumentpfad braucht gerade Segmentanzahl")
    return "/".join(parts[:-1]), parts[-1], "/".join(parts)


def check_coll(path):
    parts = [p for p in path.split("/") if p]
    if not parts or len(parts) % 2 == 0:
        abort(400, "invalid_argument: Collection-Pfad braucht ungerade Segmentanzahl")
    return "/".join(parts)


def deep_merge(dst, src):
    for k, v in src.items():
        if isinstance(v, dict) and isinstance(dst.get(k), dict):
            deep_merge(dst[k], v)
        else:
            dst[k] = v
    return dst


# ---------------------------------------------------------------- Live-Updates (SSE)

subscribers = set()
sub_lock = threading.Lock()


def notify(path):
    msg = json.dumps({"path": path})
    with sub_lock:
        for q in list(subscribers):
            try:
                q.put_nowait(msg)
            except queue.Full:
                pass


@app.get("/api/db/stream")
def stream():
    q = queue.Queue(maxsize=1000)
    with sub_lock:
        subscribers.add(q)

    def gen():
        try:
            yield "retry: 2000\n\n"
            while True:
                try:
                    yield f"data: {q.get(timeout=20)}\n\n"
                except queue.Empty:
                    yield ": ping\n\n"
        finally:
            with sub_lock:
                subscribers.discard(q)

    return Response(gen(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ---------------------------------------------------------------- db-API

def doc_json(row):
    return {"id": row["id"], "exists": True, "data": json.loads(row["data"])}


@app.get("/api/db/doc")
def get_doc():
    _, did, path = split_doc(request.args.get("path", ""))
    with conn() as c:
        row = c.execute("SELECT * FROM docs WHERE path = ?", (path,)).fetchone()
    return jsonify(doc_json(row) if row else {"id": did, "exists": False})


def body_obj():
    data = request.get_json(force=True, silent=True)
    if not isinstance(data, dict):
        abort(400, "invalid_argument: Dokument muss ein JSON-Objekt sein")
    if len(json.dumps(data)) > MAX_DOC:
        abort(400, "invalid_argument: Dokument größer als 256 KiB")
    return data


@app.put("/api/db/doc")
def set_doc():
    coll, did, path = split_doc(request.args.get("path", ""))
    data = body_obj()
    with conn() as c:
        c.execute(
            "INSERT INTO docs(path, coll, id, data, updated) VALUES (?,?,?,?,?) "
            "ON CONFLICT(path) DO UPDATE SET data = excluded.data, updated = excluded.updated",
            (path, coll, did, json.dumps(data), time.time()),
        )
    notify(path)
    return "", 204


@app.patch("/api/db/doc")
def update_doc():
    _, _, path = split_doc(request.args.get("path", ""))
    patch = body_obj()
    with conn() as c:
        c.execute("BEGIN IMMEDIATE")
        row = c.execute("SELECT data FROM docs WHERE path = ?", (path,)).fetchone()
        if not row:
            abort(400, "invalid_argument: update() auf nicht vorhandenes Dokument")
        merged = deep_merge(json.loads(row["data"]), patch)
        c.execute("UPDATE docs SET data = ?, updated = ? WHERE path = ?",
                  (json.dumps(merged), time.time(), path))
    notify(path)
    return "", 204


@app.delete("/api/db/doc")
def delete_doc():
    _, _, path = split_doc(request.args.get("path", ""))
    with conn() as c:
        c.execute("DELETE FROM docs WHERE path = ?", (path,))
    notify(path)
    return "", 204


OPS = {
    "==": lambda a, b: a == b,
    "!=": lambda a, b: a != b,
    "<": lambda a, b: a is not None and a < b,
    "<=": lambda a, b: a is not None and a <= b,
    ">": lambda a, b: a is not None and a > b,
    ">=": lambda a, b: a is not None and a >= b,
    "in": lambda a, b: a in b,
    "not-in": lambda a, b: a not in b,
    "array-contains": lambda a, b: isinstance(a, list) and b in a,
}


def matches(data, filters):
    for field, op, value in filters:
        if op not in OPS:
            abort(400, f"invalid_argument: unbekannter Operator {op}")
        if op not in ("!=", "not-in") and field not in data:
            return False
        try:
            if not OPS[op](data.get(field), value):
                return False
        except TypeError:
            return False
    return True


@app.post("/api/db/query")
def query():
    q = request.get_json(force=True)
    coll = check_coll(q.get("collection", ""))
    filters = q.get("where") or []
    order = q.get("orderBy")
    limit = q.get("limit")
    with conn() as c:
        rows = c.execute("SELECT * FROM docs WHERE coll = ? ORDER BY id", (coll,)).fetchall()
    docs = [doc_json(r) for r in rows]
    docs = [d for d in docs if matches(d["data"], filters)]
    if order:
        field, desc = order["field"], order.get("dir") == "desc"
        have = [d for d in docs if d["data"].get(field) is not None]
        missing = [d for d in docs if d["data"].get(field) is None]
        try:
            have.sort(key=lambda d: d["data"][field], reverse=desc)
        except TypeError:
            have.sort(key=lambda d: str(d["data"][field]), reverse=desc)
        docs = have + missing
    if limit:
        docs = docs[: int(limit)]
    return jsonify(docs)


# ---------------------------------------------------------------- Assets

@app.post("/api/assets")
def upload_asset():
    f = request.files.get("file")
    if not f:
        abort(400)
    raw = f.read()
    if len(raw) > MAX_BLOB:
        return jsonify({"code": "too_large"}), 413
    mime = f.mimetype or mimetypes.guess_type(f.filename or "")[0] or "application/octet-stream"
    bid = secrets.token_urlsafe(16)
    (BLOB_DIR / bid).write_bytes(raw)
    with conn() as c:
        c.execute("INSERT INTO blobs VALUES (?,?,?,?,?)", (bid, mime, f.filename, len(raw), time.time()))
    return jsonify({"id": bid, "url": f"/_blob/{bid}", "mime": mime, "size": len(raw)})


@app.get("/_blob/<bid>")
def blob(bid):
    with conn() as c:
        row = c.execute("SELECT mime FROM blobs WHERE id = ?", (bid,)).fetchone()
    if not row:
        abort(404)
    resp = send_from_directory(BLOB_DIR, bid, mimetype=row["mime"])
    resp.headers["Cache-Control"] = "public, max-age=31536000, immutable"
    return resp


@app.errorhandler(413)
def too_large(_e):
    return jsonify({"code": "too_large"}), 413


# ---------------------------------------------------------------- KI (sample)

MODEL = os.environ.get("CLAUDE_MODEL", "claude-opus-5-5")
_client = None


def claude_client():
    """Anthropic-Client, falls Paket und Zugangsdaten vorhanden sind – sonst None."""
    global _client
    if _client is None:
        try:
            import anthropic
            c = anthropic.Anthropic()
            _client = c if (getattr(c, "api_key", None) or getattr(c, "auth_token", None)) else False
        except Exception:
            _client = False
    return _client or None


@app.get("/api/sample/limits")
def sample_limits():
    ok = claude_client() is not None
    return jsonify({"available": ok, "images": ok})


@app.post("/api/sample/json")
def sample_json():
    client = claude_client()
    if not client:
        return jsonify({"code": "not_granted"}), 403
    prompt = request.form.get("prompt", "")
    content = []
    for f in request.files.getlist("images"):
        content.append({"type": "image", "source": {
            "type": "base64", "media_type": f.mimetype or "image/jpeg",
            "data": base64.standard_b64encode(f.read()).decode()}})
    content.append({"type": "text", "text": prompt + "\n\nAntworte ausschließlich mit gültigem JSON, ohne Markdown."})
    import anthropic
    try:
        msg = client.beta.messages.create(
            model=MODEL,
            max_tokens=16000,
            betas=["server-side-fallback-2026-07-01"],
            messages=[{"role": "user", "content": content}],
            extra_body={"fallbacks": "default", "output_config": {"effort": "low"}},
        )
    except anthropic.RateLimitError:
        return jsonify({"code": "rate_limited"}), 429
    except anthropic.APIError as e:
        app.logger.warning("Claude API Fehler: %s", e)
        return jsonify({"code": "unavailable"}), 502
    if msg.stop_reason == "refusal":
        return jsonify({"code": "refused"}), 422
    text = "".join(b.text for b in msg.content if b.type == "text").strip()
    if text.startswith("```"):
        text = text.strip("`").split("\n", 1)[-1].rsplit("```", 1)[0]
    try:
        return jsonify(json.loads(text[text.find("{"): text.rfind("}") + 1]))
    except ValueError:
        return jsonify({"code": "invalid_response"}), 502


# ---------------------------------------------------------------- Seite

HEAD_EXTRA = """<script src="/static/claude-runtime.js"></script>
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="default">
<meta name="apple-mobile-web-app-title" content="Lebensplanung">
<meta name="theme-color" content="#ffffff" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#11151c" media="(prefers-color-scheme: dark)">
<meta name="format-detection" content="telephone=no">
<link rel="apple-touch-icon" href="/static/apple-touch-icon.png">
<link rel="icon" type="image/png" href="/static/favicon.png">
<link rel="manifest" href="/manifest.webmanifest">"""


@app.get("/")
def index():
    html = PAGE.read_text(encoding="utf-8")
    html = html.replace("<head>", "<head>" + HEAD_EXTRA, 1)
    resp = Response(html, mimetype="text/html")
    resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.get("/manifest.webmanifest")
def manifest():
    return send_from_directory(BASE / "static", "manifest.webmanifest",
                               mimetype="application/manifest+json")


# ---------------------------------------------------------------- Start

def local_ip():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("10.255.255.255", 1))
            return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"


if __name__ == "__main__":
    init_storage()
    port = int(os.environ.get("PORT", 8000))
    print(f"\n  Am Mac:     http://localhost:{port}")
    print(f"  Am iPhone:  http://{local_ip()}:{port}   (gleiches WLAN)")
    print(f"  Foto-KI:    {'aktiv (' + MODEL + ')' if claude_client() else 'aus (keine Claude-API-Zugangsdaten)'}\n")
    app.run(host="0.0.0.0", port=port, threaded=True, debug=False)
