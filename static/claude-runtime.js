/* Lokaler Ersatz für die claude.ai-Artifact-Laufzeit: window.claude.use(name).
   Spricht mit app.py (REST + Server-Sent Events). */
(() => {
  "use strict";
  const SEG = /^[A-Za-z0-9_\-.~:@+]+$/;

  const err = (code, message) => Object.assign(new Error(message || code), { code });
  const freeze = o => { if (o && typeof o === "object") { Object.values(o).forEach(freeze); Object.freeze(o); } return o; };

  function segs(path, wantEven) {
    if (typeof path !== "string") throw new TypeError("Pfad muss ein String sein");
    const p = path.split("/").filter(Boolean);
    if (!p.length || p.length > 16) throw new TypeError(`Ungültiger Pfad "${path}"`);
    for (const s of p) if (!SEG.test(s) || s === "." || s === "..") throw new TypeError(`Ungültiges Segment "${s}" in "${path}"`);
    if ((p.length % 2 === 0) !== wantEven)
      throw new TypeError(`"${path}" hat ${p.length} Segmente – ${wantEven ? "Dokumente brauchen eine gerade" : "Collections brauchen eine ungerade"} Anzahl`);
    return p.join("/");
  }

  async function call(method, url, body) {
    let r;
    try {
      r = await fetch(url, { method, headers: body ? { "Content-Type": "application/json" } : {}, body: body ? JSON.stringify(body) : undefined });
    } catch (e) { throw err("unavailable", "Server nicht erreichbar"); }
    if (!r.ok) {
      const t = await r.text();
      throw err(r.status === 400 ? "invalid_argument" : "unavailable", t);
    }
    return r.status === 204 ? null : r.json();
  }

  const newId = () => {
    const a = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    const b = crypto.getRandomValues(new Uint8Array(20));
    return Array.from(b, x => a[x % a.length]).join("");
  };

  const META = Object.freeze({ fromCache: false, hasPendingWrites: false });
  function docSnap(raw) {
    const data = raw.exists ? freeze(raw.data) : undefined;
    return Object.freeze({ id: raw.id, exists: !!raw.exists, data: () => data, metadata: META });
  }

  /* ---------- Live-Updates ---------- */
  const listeners = new Set();
  let es = null;
  function ensureStream() {
    if (es) return;
    es = new EventSource("/api/db/stream");
    es.onmessage = e => {
      let path; try { path = JSON.parse(e.data).path; } catch { return; }
      const coll = path.split("/").slice(0, -1).join("/");
      for (const l of listeners) if (l.matches(path, coll)) l.refresh();
    };
    // Nach Verbindungsabbruch (z. B. iOS im Hintergrund) alles neu laden
    es.onopen = () => { for (const l of listeners) l.refresh(); };
  }
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") for (const l of listeners) l.refresh();
  });
  window.addEventListener("pageshow", e => { if (e.persisted) for (const l of listeners) l.refresh(); });

  function listen(matches, fetcher, next, error) {
    let alive = true, running = false, again = false, last = null;
    const l = {
      matches,
      async refresh() {
        if (!alive) return;
        if (running) { again = true; return; }
        running = true;
        try {
          const raw = await fetcher();
          const sig = JSON.stringify(raw);
          if (alive && sig !== last) { last = sig; next(raw); }
        } catch (e) {
          if (e.code === "invalid_argument") { alive = false; listeners.delete(l); error ? error({ code: e.code, message: e.message }) : reportError(e); return; }
        } finally { running = false; }
        if (again) { again = false; l.refresh(); }
      },
    };
    listeners.add(l);
    ensureStream();
    setTimeout(() => l.refresh(), 0);
    return () => { alive = false; listeners.delete(l); };
  }

  /* ---------- Refs ---------- */
  function docRef(path) {
    path = segs(path, true);
    const id = path.split("/").pop();
    const q = "/api/db/doc?path=" + encodeURIComponent(path);
    const local = () => { for (const l of listeners) if (l.matches(path, path.split("/").slice(0, -1).join("/"))) l.refresh(); };
    const plain = d => { if (!d || typeof d !== "object" || Array.isArray(d)) throw err("invalid_argument", "Dokument muss ein Objekt sein"); return JSON.parse(JSON.stringify(d)); };
    return Object.freeze({
      id, path,
      get: async () => docSnap(await call("GET", q)),
      set: async d => { await call("PUT", q, plain(d)); local(); },
      update: async d => { await call("PATCH", q, plain(d)); local(); },
      delete: async () => { await call("DELETE", q); local(); },
      acquire: async () => ({ acquired: true, holder: "local", expiresAt: new Date(Date.now() + 30000).toISOString() }),
      onSnapshot: (next, error) => listen(p => p === path, () => call("GET", q), raw => next(docSnap(raw)), error),
      collection: sub => collRef(path + "/" + sub),
    });
  }

  function makeQuery(coll, spec) {
    const run = () => call("POST", "/api/db/query", { collection: coll, ...spec });
    const toSnap = (list, prev) => {
      const docs = list.map(r => docSnap({ ...r, exists: true }));
      const prevIds = prev ? prev.map(d => d.id) : [];
      const changes = [];
      docs.forEach((d, i) => {
        const o = prevIds.indexOf(d.id);
        if (o < 0) changes.push({ type: "added", doc: d, oldIndex: -1, newIndex: i });
        else if (JSON.stringify(prev[o].data()) !== JSON.stringify(d.data())) changes.push({ type: "modified", doc: d, oldIndex: o, newIndex: i });
      });
      if (prev) prev.forEach((d, o) => { if (!docs.some(x => x.id === d.id)) changes.push({ type: "removed", doc: d, oldIndex: o, newIndex: -1 }); });
      return Object.freeze({ docs, size: docs.length, empty: !docs.length, docChanges: () => changes, metadata: META, forEach: f => docs.forEach(f) });
    };
    return Object.freeze({
      where: (field, op, value) => makeQuery(coll, { ...spec, where: [...(spec.where || []), [field, op, value]] }),
      orderBy: (field, dir = "asc") => makeQuery(coll, { ...spec, orderBy: { field, dir } }),
      limit: n => makeQuery(coll, { ...spec, limit: n }),
      get: async () => toSnap(await run(), null),
      onSnapshot: (next, error) => {
        let prev = null;
        return listen((p, c) => c === coll, run, list => { const s = toSnap(list, prev); prev = s.docs; next(s); }, error);
      },
    });
  }

  function collRef(path) {
    path = segs(path, false);
    return Object.freeze({
      ...makeQuery(path, {}),
      path,
      doc: id => docRef(path + "/" + (id || newId())),
      add: async data => { const r = docRef(path + "/" + newId()); await r.set(data); return r; },
    });
  }

  const db = Object.freeze({ doc: docRef, collection: collRef });

  /* ---------- Weitere Fähigkeiten ---------- */
  const user = Object.freeze({
    id: async () => "local",
    name: async () => "Ich",
    can: async () => true,
    canEdit: async () => true,
    isOwner: async () => true,
  });

  const assets = Object.freeze({
    upload: async file => {
      const fd = new FormData();
      fd.append("file", file, file.name || "foto.jpg");
      let r;
      try { r = await fetch("/api/assets", { method: "POST", body: fd }); } catch { throw err("unavailable"); }
      if (r.status === 413) throw err("too_large", "Datei zu groß");
      if (!r.ok) throw err("unavailable");
      return r.json();
    },
    url: id => "/_blob/" + encodeURIComponent(id),
  });

  const downloads = Object.freeze({
    save: async ({ filename, data }) => {
      const blob = data instanceof Blob ? data : new Blob([typeof data === "string" ? data : JSON.stringify(data)]);
      const file = new File([blob], filename, { type: blob.type || "application/octet-stream" });
      // iOS: Teilen-Menü bietet "In Dateien sichern"
      if (/iP(hone|ad|od)/.test(navigator.userAgent) && navigator.canShare && navigator.canShare({ files: [file] })) {
        try { await navigator.share({ files: [file] }); return; }
        catch (e) { if (e && e.name === "AbortError") throw err("declined"); }
      }
      const a = document.createElement("a");
      a.href = URL.createObjectURL(blob); a.download = filename;
      document.body.append(a); a.click(); a.remove();
      setTimeout(() => URL.revokeObjectURL(a.href), 10000);
    },
  });

  let samplePromise = null;
  async function loadSample() {
    const lim = await fetch("/api/sample/limits").then(r => r.json()).catch(() => null);
    if (!lim || !lim.available) return null;
    return Object.freeze({
      limits: async () => lim,
      json: async (prompt, opts = {}) => {
        const fd = new FormData();
        fd.append("prompt", prompt);
        for (const img of opts.images || []) fd.append("images", img, "bild.jpg");
        let r;
        try { r = await fetch("/api/sample/json", { method: "POST", body: fd }); } catch { throw err("unavailable"); }
        const body = await r.json().catch(() => null);
        if (!r.ok) throw err((body && body.code) || "unavailable");
        return body;
      },
    });
  }

  const caps = { db, user, assets, downloads };
  const use = name => new Promise(resolve => setTimeout(() => {
    if (name === "sample") return resolve(samplePromise || (samplePromise = loadSample()));
    resolve(caps[name] || null);
  }, 0));

  Object.defineProperty(window, "claude", { value: Object.freeze({ use }), writable: false, configurable: false });
})();
