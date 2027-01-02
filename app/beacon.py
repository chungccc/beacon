#!/usr/bin/env python3
"""Beacon 原型：mihomo 连接增量 -> SQLite 小时汇总 -> 独立页面。仅标准库。"""
import base64, gzip, hashlib, io, json, os, re, shutil, sqlite3, ssl, struct, threading, time, urllib.request, urllib.error, ipaddress, socket, uuid, zipfile
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

DATA = os.environ.get("BEACON_DATA", os.path.join(os.path.dirname(__file__), "..", "data"))
os.makedirs(DATA, exist_ok=True)
DB = os.path.join(DATA, "beacon.db")
SETTINGS = os.path.join(DATA, "settings.json")
RETENTION_DAYS = int(os.environ.get("BEACON_RETENTION_DAYS", "30"))
MAX_ROWS = int(os.environ.get("BEACON_MAX_ROWS", "500000"))
MAX_DB_BYTES = int(os.environ.get("BEACON_MAX_DB_MB", "200")) * 1024 * 1024
DEVICE_DOMAIN_RETENTION_DAYS = 30
DEVICE_DOMAIN_MAX_ROWS = max(0, int(os.environ.get("BEACON_DEVICE_DOMAIN_MAX_ROWS", "150000")))
FULL_PATH_RETENTION_DAYS = 30
FULL_PATH_MAX_ROWS = max(0, int(os.environ.get("BEACON_FULL_PATH_MAX_ROWS", "250000")))
POLL_SEC = float(os.environ.get("BEACON_POLL_SEC", "2"))
FLUSH_SEC = float(os.environ.get("BEACON_FLUSH_SEC", "10"))
WS_ENABLED = os.environ.get("BEACON_WS", "1") != "0"
WS_BACKOFF_MAX = float(os.environ.get("BEACON_WS_BACKOFF_MAX", "60"))
WS_MAX_FRAME = 64 * 1024 * 1024
VERSION = "0.8.74"
_PROCESS_START = time.time()
DEFAULT_DELAY_TEST_URL = "https://www.gstatic.com/generate_204"
# 核心运行时间只认后端核心本身：mihomo API 字段、本机核心进程启动时刻，
# 或 Beacon 亲眼看到累计流量清零的重启时刻。
# 绝不用 Beacon 容器启动/首次连通时刻冒充；无可靠数据时返回 None，前端不显示。
_core_uptime_state = {"loaded": False, "known_start": None, "source": "",
                      "last_up": None, "last_down": None, "last_seen": 0,
                      "last_saved": 0, "proc_checked": 0, "proc_start": None}
_core_uptime_lock = threading.Lock()
DIMS = ("route", "group", "node", "domain", "device", "region")
ROUTE_SPLIT_DIMS = ("group", "node", "domain", "device", "region")  # 全局全部/代理/直连筛选；旧数据 route='' 只计全部
DIM_LABEL = {"route": "代理/直连", "group": "策略组", "node": "节点",
             "domain": "主域名", "device": "设备", "region": "地区"}
# 主域名×策略组交叉账：替代新数据的 domain/group 两本账，可汇总出两者并支持域名溯源。
CROSS_DIM = "domain_group"
CROSS_SEP = "\x1f"

_lock = threading.Lock()
_settings_lock = threading.RLock()  # settings 读-改-写串行化，防分类被其它保存覆盖
_db_maintenance_lock = threading.RLock()  # 恢复期间暂停采集落盘（flush 等待），防旧连接写已替换的库
_status_rows_cache = [0.0, 0]  # /api/status 行数缓存10秒，不每次全表 COUNT
_status_rows_lock = threading.Lock()
_pending = {}          # (hour, dim, key) -> [up, down]
_seen = {}             # conn id -> (up, down, last_seen_ts)
_status = {"ok": False, "msg": "未配置", "mode": "未启动", "last_poll": 0, "connections": 0, "total_up": 0, "total_down": 0, "ws_failures": 0, "ws_backoff_sec": 0}
_live = {"ts": 0, "connections": [], "uploadTotal": 0, "downloadTotal": 0,
         "rates": {"代理": 0, "直连": 0, "up": 0, "down": 0, "total": 0,
                       "proxy_up": 0, "proxy_down": 0, "direct_up": 0, "direct_down": 0}}
_live_prev = {}        # conn id -> (up, down, route)
_live_prev_ts = [0.0]
_empty_streak = [0]    # 活动闪现宽限：上一帧有连接时，连续空帧计数（第二帧才确认全关）
_api_cache = {}        # path -> (ts, data) 失败保留旧值；请求路径只读快照
_api_refreshing = set()  # 后台单飞刷新中的 path，避免慢接口堆积线程
_api_next_try = {}       # path -> 下次允许后台刷新的时刻（失败退避）
_api_refresh_lock = threading.Lock()
LIVE_API_TIMEOUT = max(0.2, min(5.0, float(os.environ.get("BEACON_LIVE_API_TIMEOUT", "2"))))
_geo = []              # (start_int, end_int, country)
_geo_status = {"source": "无", "rows": 0, "updated": 0, "msg": "未加载"}
COUNTRY_ZH = {"CN":"中国大陆","HK":"中国香港","TW":"中国台湾","MO":"中国澳门","JP":"日本","KR":"韩国","SG":"新加坡","US":"美国","GB":"英国","DE":"德国","FR":"法国","NL":"荷兰","CA":"加拿大","AU":"澳大利亚","IN":"印度","RU":"俄罗斯","BR":"巴西","IT":"意大利","ES":"西班牙","CH":"瑞士","SE":"瑞典","NO":"挪威","FI":"芬兰","DK":"丹麦","PL":"波兰","TR":"土耳其","AE":"阿联酋","TH":"泰国","VN":"越南","MY":"马来西亚","ID":"印度尼西亚","PH":"菲律宾","NZ":"新西兰","ZA":"南非","MX":"墨西哥","AR":"阿根廷","CL":"智利","IE":"爱尔兰","AT":"奥地利","BE":"比利时","CZ":"捷克","HU":"匈牙利","PT":"葡萄牙","GR":"希腊","IL":"以色列","SA":"沙特阿拉伯","EG":"埃及","NG":"尼日利亚","KE":"肯尼亚","UA":"乌克兰","RO":"罗马尼亚","BG":"保加利亚","HR":"克罗地亚","SK":"斯洛伐克","SI":"斯洛文尼亚","LT":"立陶宛","LV":"拉脱维亚","EE":"爱沙尼亚","IS":"冰岛","LU":"卢森堡","MT":"马耳他","CY":"塞浦路斯"}
_arp_cache = (0, {})

# 节点地区关键字兜底：GeoIP 查不到（Fake-IP 等）时按节点名识别。
# 设置里可改，格式每行「地区: 关键字1, 关键字2」，清空恢复默认。
DEFAULT_REGION_KEYWORDS = {
 "中国香港": ["HKG", "HK", "香港", "Hong Kong", "🇭🇰"],
 "中国台湾": ["TWN", "TW", "台湾", "Taiwan", "🇹🇼"],
 "日本": ["JPN", "JP", "日本", "Japan", "Tokyo", "东京", "大阪", "🇯🇵"],
 "新加坡": ["SGP", "SG", "新加坡", "Singapore", "🇸🇬"],
 "美国": ["USA", "US", "美国", "United States", "America", "Los Angeles", "San Jose", "Seattle", "🇺🇸"],
 "英国": ["GBR", "GB", "UK", "英国", "United Kingdom", "London", "🇬🇧"],
 "德国": ["DEU", "DE", "德国", "Germany", "Frankfurt", "🇩🇪"],
 "法国": ["FRA", "FR", "法国", "France", "Paris", "🇫🇷"],
 "荷兰": ["NLD", "NL", "荷兰", "Netherlands", "Amsterdam", "🇳🇱"],
 "加拿大": ["CAN", "CA", "加拿大", "Canada", "Toronto", "Vancouver", "🇨🇦"],
 "澳大利亚": ["AUS", "AU", "澳大利亚", "Australia", "Sydney", "🇦🇺"],
 "韩国": ["KOR", "KR", "韩国", "Korea", "Seoul", "🇰🇷"],
 "印度": ["IND", "IN", "印度", "India", "Mumbai", "🇮🇳"],
 "俄罗斯": ["RUS", "RU", "俄罗斯", "Russia", "Moscow", "🇷🇺"],
 "巴西": ["BRA", "BR", "巴西", "Brazil", "🇧🇷"],
 "卢森堡": ["LUX", "LU", "卢森堡", "Luxembourg", "🇱🇺"],
 "瑞士": ["CHE", "CH", "瑞士", "Switzerland", "Zurich", "🇨🇭"],
 "瑞典": ["SWE", "SE", "瑞典", "Sweden", "Stockholm", "🇸🇪"],
 "西班牙": ["ESP", "ES", "西班牙", "Spain", "Madrid", "🇪🇸"],
 "意大利": ["ITA", "IT", "意大利", "Italy", "Milan", "🇮🇹"],
}

def region_keywords_text(mapping=None):
    mapping = mapping or DEFAULT_REGION_KEYWORDS
    return "\n".join("%s: %s" % (k, ", ".join(v)) for k, v in mapping.items())

def parse_region_keywords(value):
    """接受 dict 或文本；无效/为空回退默认。"""
    if isinstance(value, dict) and value:
        out = {}
        for k, v in value.items():
            kws = [str(x).strip() for x in (v if isinstance(v, list) else str(v).split(",")) if str(x).strip()]
            if str(k).strip() and kws:
                out[str(k).strip()] = kws
        return out or dict(DEFAULT_REGION_KEYWORDS)
    if isinstance(value, str) and value.strip():
        out = {}
        for line in value.splitlines():
            line = line.strip()
            if not line:
                continue
            m = re.split(r"[:：=]", line, maxsplit=1)
            if len(m) != 2:
                continue
            kws = [x.strip() for x in re.split(r"[,，、;；]", m[1]) if x.strip()]
            if m[0].strip() and kws:
                out[m[0].strip()] = kws
        return out or dict(DEFAULT_REGION_KEYWORDS)
    return dict(DEFAULT_REGION_KEYWORDS)

_region_kw_cache = (None, [])
def _compiled_region_keywords(mapping):
    """短英文代码要求字母边界，避免 US 误伤其它词；中文/国旗直接包含匹配。"""
    out = []
    for region, kws in mapping.items():
        pats = []
        for kw in kws:
            if re.fullmatch(r"[A-Za-z]{2,3}", kw):
                pats.append(re.compile(r"(?<![A-Za-z])" + re.escape(kw) + r"(?![A-Za-z])", re.I))
            elif re.fullmatch(r"[A-Za-z ]+", kw):
                pats.append(re.compile(r"(?<![A-Za-z])" + re.escape(kw) + r"(?![A-Za-z])", re.I))
            else:
                pats.append(re.compile(re.escape(kw)))
        out.append((region, pats))
    return out

def node_region(node, mapping=None):
    if mapping is None:
        text = load_settings().get("region_keywords", "")
        global _region_kw_cache
        if _region_kw_cache[0] != text:
            _region_kw_cache = (text, _compiled_region_keywords(parse_region_keywords(text)))
        compiled = _region_kw_cache[1]
    else:
        compiled = _compiled_region_keywords(mapping)
    name = node or ""
    alias = {"中国": "中国大陆", "香港": "中国香港", "台湾": "中国台湾", "澳门": "中国澳门"}
    for region, pats in compiled:
        if any(p.search(name) for p in pats):
            return alias.get(region, region)
    return "未知"

def _safe_int(v, default, lo=None, hi=None):
    """设置坏值容错：非数字/布尔/NaN 回退默认，数字字符串可转，范围钳制。"""
    if isinstance(v, bool):
        return default
    try:
        n = float(str(v).strip()) if isinstance(v, str) else float(v)
    except Exception:
        return default
    if n != n or n in (float("inf"), float("-inf")):
        return default
    n = int(n)
    if lo is not None: n = max(lo, n)
    if hi is not None: n = min(hi, n)
    return n

def _safe_bool(v, default):
    if isinstance(v, bool):
        return v
    if isinstance(v, str):
        if v.strip().lower() in ("true", "1", "yes", "on"): return True
        if v.strip().lower() in ("false", "0", "no", "off", ""): return False
        return default
    if isinstance(v, (int, float)):
        return bool(v)
    return default

def load_settings():
    try:
        with open(SETTINGS, encoding="utf-8") as f:
            s = json.load(f)
    except Exception:
        s = {}
    if not isinstance(s, dict):  # 设置文件被写成列表/字符串等坏值，整份回退默认不崩
        s = {}
    # 自定义背景只认显式 bg_history/bg_realtime=custom；旧版仅 bg_mode=custom 仍迁移为热力，不复活旧图
    bg_history = s.get("bg_history") if s.get("bg_history") in ("default", "heat", "custom") else ("heat" if s.get("bg_mode") in ("heat", "custom") else "default")
    bg_realtime = s.get("bg_realtime") if s.get("bg_realtime") in ("default", "blue", "custom") else "blue"
    custom_bg_version = _safe_int(s.get("custom_bg_version"), 0, 0)
    mihomo_url = s.get("mihomo_url")
    if not isinstance(mihomo_url, str) or not mihomo_url.strip():
        mihomo_url = os.environ.get("MIHOMO_URL", "http://127.0.0.1:9090")
    secret = s.get("secret")
    if not isinstance(secret, str):
        secret = os.environ.get("MIHOMO_SECRET", "")
    return {"mihomo_url": mihomo_url,
            "secret": secret,
            "retention_days": _safe_int(s.get("retention_days"), RETENTION_DAYS, 1, 365),
            "auto_refresh": _safe_bool(s.get("auto_refresh"), True),
            "refresh_sec": _safe_int(s.get("refresh_sec"), 30, 5, 600),
            "region_keywords": s.get("region_keywords", "") if isinstance(s.get("region_keywords", ""), str)
                else region_keywords_text(parse_region_keywords(s.get("region_keywords"))),
            "bg_mode": bg_history,
            "bg_history": bg_history,
            "bg_realtime": bg_realtime,
            "custom_bg_version": custom_bg_version,
            "card_opacity": _safe_int(s.get("card_opacity"), 92, 40, 100),
            "layout": normalize_layout(s.get("layout")),
            "group_categories": normalize_group_categories(s.get("group_categories")),
            "group_category_tab": normalize_group_category_tab(s.get("group_category_tab")),
            "delay_thresholds": normalize_delay_thresholds(s.get("delay_thresholds")),
            "language": s.get("language") if s.get("language") in ("zh", "en") else "zh",
            "mobile_default_mode": normalize_mobile_default_mode(s.get("mobile_default_mode")),
            "node_display": normalize_node_display(s.get("node_display")),
            "delay_test": normalize_delay_test(s.get("delay_test"))}

def normalize_group_category_tab(v):
    """全部策略组上次选择的固定分类页签，存路由器同步手机/网页。"""
    return v if v in ("全部", "一级策略组", "二级策略组") else "全部"

def normalize_mobile_default_mode(v):
    """手机默认模式存路由器，跨入口/PWA/设备同步；未设置返回 None 供前端迁移旧本机值。"""
    return v if v in ("history", "live") else None

def normalize_node_display(v):
    """节点排序/隐藏不可用：全局设置，对所有策略组生效，存路由器同步桌面与手机。
    未设置过返回 None，前端据此把旧本机选择迁移到路由器。"""
    if not isinstance(v, dict):
        return None
    sort = v.get("sort") if v.get("sort") in ("delay", "name", "weight", "provider") else "delay"
    return {"sort": sort, "hide_unavailable": bool(v.get("hide_unavailable"))}

def _timeout_ms(v, default=2000):
    """测速超时统一转 int 毫秒：设置/恢复数据里可能是字符串（如 "2500"/"2500.0"），
    直接传给 socket/urlopen 会报 must be real number, not str；坏值回退默认。"""
    if isinstance(v, bool):
        return default
    try:
        n = float(str(v).strip()) if isinstance(v, str) else float(v)
    except Exception:
        return default
    if n != n or n in (float("inf"), float("-inf")):
        return default
    return max(500, min(15000, int(n)))

def _timeout_sec(v, default=6.0):
    """urlopen 超时统一转 float 秒：字符串数字可转，坏值/非正回退默认，绝不把 str 传给 socket。"""
    if isinstance(v, bool):
        return default
    try:
        n = float(str(v).strip()) if isinstance(v, str) else float(v)
    except Exception:
        return default
    return n if n > 0 and n == n and n != float("inf") else default

def normalize_delay_test(v):
    """测速设置存路由器同步两端：core=核心/组 testUrl，panel=面板自定义地址；
    independent=各组可用自己的测试链接；timeout 毫秒。"""
    v = v if isinstance(v, dict) else {}
    url = str(v.get("url") or DEFAULT_DELAY_TEST_URL).strip()[:500]
    if not re.match(r"^https?://", url):
        url = DEFAULT_DELAY_TEST_URL
    timeout = _timeout_ms(v.get("timeout", 2000))
    group_urls = {}
    raw = v.get("group_urls") if isinstance(v.get("group_urls"), dict) else {}
    for k, u in list(raw.items())[:100]:
        k, u = str(k).strip()[:200], str(u or "").strip()[:500]
        if k and re.match(r"^https?://", u):
            group_urls[k] = u
    return {"mode": v.get("mode") if v.get("mode") in ("core", "panel") else "core",
            "url": url, "timeout": timeout,
            "independent": bool(v.get("independent", True)),
            "group_urls": group_urls}

def normalize_delay_thresholds(v):
    """延迟数值分档（毫秒）：<=green 绿色，<=yellow 黄色，>yellow 红色；存路由器同步。"""
    v = v if isinstance(v, dict) else {}
    try: green = int(v.get("green", 150))
    except Exception: green = 150
    try: yellow = int(v.get("yellow", 400))
    except Exception: yellow = 400
    green = max(1, min(9999, green))
    yellow = max(green + 1, min(10000, yellow))
    return {"green": green, "yellow": yellow}

AUTO_GROUP_CATS = {"策略", "策略组", "Smart", "smart", "节点", "全部"}
def normalize_group_categories(v):
    """全部策略组分类存路由器设置，电脑/手机同步；未设置过返回 None（前端据此迁移旧本机分类）。"""
    if not isinstance(v, dict):
        return None
    raw_members = v.get("members") if isinstance(v.get("members"), dict) else {}
    keep = []
    for k in (v.get("keep_empty") if isinstance(v.get("keep_empty"), list) else []):
        if isinstance(k, str) and k.strip() and k.strip() not in AUTO_GROUP_CATS and k.strip() not in keep:
            keep.append(k.strip()[:60])
    members = {}
    for k, arr in list(raw_members.items())[:50]:
        name = str(k).strip()[:60]
        if not name or name in AUTO_GROUP_CATS or not isinstance(arr, list):
            continue
        clean = []
        for x in arr[:500]:
            if isinstance(x, str) and x and x not in clean:
                clean.append(x[:200])
        if clean or name in keep:
            members[name] = clean
    keep = [k for k in keep if k in members]
    try: version = max(0, int(v.get("version") or 0))
    except Exception: version = 0
    try: updated_at = max(0, int(v.get("updated_at") or 0))
    except Exception: updated_at = 0
    return {"members": members, "keep_empty": keep, "version": version, "updated_at": updated_at}

LAYOUT_ROWS = ("top", "group", "node", "map", "pair2")
def _normalize_layout_side(v):
    v = v if isinstance(v, dict) else {}
    rows = []
    for x in (v.get("rows") if isinstance(v.get("rows"), list) else []):
        # 迁移：donut 行丢弃，pair1 在原位拆成 group,node
        cand = ("group", "node") if x == "pair1" else (x,)
        for c in cand:
            if c in LAYOUT_ROWS and c not in rows:
                rows.append(c)
    for i, x in enumerate(LAYOUT_ROWS):
        if x not in rows:
            rows.insert(min(i, len(rows)), x)
    pairs = {}
    for k, default in (("pair2", ["domain", "device"]),):
        pairs_in = v.get("pairs") if isinstance(v.get("pairs"), dict) else {}
        cur_in = pairs_in.get(k) if isinstance(pairs_in.get(k), list) else []
        cur = [x for x in cur_in if x in default]
        cur += [x for x in default if x not in cur]
        pairs[k] = cur
    hidden_in = v.get("hidden") if isinstance(v.get("hidden"), dict) else {}
    hidden = {k: True for k in LAYOUT_ROWS if hidden_in.get(k)}
    if hidden_in.get("pair1"):
        hidden["group"] = True; hidden["node"] = True
    return {"rows": rows, "pairs": pairs, "hidden": hidden}
def normalize_layout(v):
    v = v if isinstance(v, dict) else {}
    if isinstance(v.get("history"), dict) or isinstance(v.get("live"), dict):
        hist = _normalize_layout_side(v.get("history"))
        live = _normalize_layout_side(v.get("live") or v.get("history"))
        return {"history": hist, "live": live}
    hist = _normalize_layout_side(v)
    import copy as _copy
    return {"history": hist, "live": _copy.deepcopy(hist)}

def save_settings(s):
    tmp = SETTINGS + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(s, f, ensure_ascii=False)
    os.replace(tmp, SETTINGS)

# 自定义背景（仅网页端）：单图存数据目录 custom-bg.*，≤8MB、只留一张、换图删旧，
# 不进 settings.json base64；settings 只存 bg_*=custom 与 custom_bg_version 防缓存。
CUSTOM_BG_MAX_BYTES = 8 * 1024 * 1024
_CUSTOM_BG_TYPES = {".jpg": "image/jpeg", ".png": "image/png",
                    ".webp": "image/webp", ".gif": "image/gif"}

def _custom_bg_ext(data):
    """按魔数认图片格式，不信扩展名/Content-Type。"""
    if data[:3] == b"\xff\xd8\xff":
        return ".jpg"
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return ".png"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return ".gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return ".webp"
    return None

def custom_bg_path():
    for ext in _CUSTOM_BG_TYPES:
        fp = os.path.join(DATA, "custom-bg" + ext)
        if os.path.isfile(fp):
            return fp
    return None

def custom_bg_info():
    fp = custom_bg_path()
    if not fp:
        return {"exists": False, "version": 0, "bytes": 0, "ext": ""}
    st = os.stat(fp)
    return {"exists": True, "version": int(st.st_mtime * 1000),
            "bytes": st.st_size, "ext": os.path.splitext(fp)[1]}

def _bump_custom_bg_version():
    with _settings_lock:
        s = load_settings()
        s["custom_bg_version"] = int(time.time() * 1000)
        save_settings(s)
        return s["custom_bg_version"]

def save_custom_bg(data):
    if not data:
        raise ValueError("图片为空")
    if len(data) > CUSTOM_BG_MAX_BYTES:
        raise ValueError("图片超过 8MB")
    ext = _custom_bg_ext(data)
    if not ext:
        raise ValueError("只支持 jpg/png/webp/gif 图片")
    os.makedirs(DATA, exist_ok=True)
    dst = os.path.join(DATA, "custom-bg" + ext)
    tmp = dst + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, dst)
    for old_ext in _CUSTOM_BG_TYPES:  # 只留一张：换图删旧格式
        if old_ext != ext:
            try:
                os.remove(os.path.join(DATA, "custom-bg" + old_ext))
            except OSError:
                pass
    version = _bump_custom_bg_version()
    info = custom_bg_info()
    info["version"] = version
    return info

def delete_custom_bg():
    removed = False
    for ext in _CUSTOM_BG_TYPES:
        try:
            os.remove(os.path.join(DATA, "custom-bg" + ext))
            removed = True
        except OSError:
            pass
    version = _bump_custom_bg_version()
    return {"exists": False, "version": version, "bytes": 0, "ext": "", "removed": removed}

def connection_configured():
    """首次启动判断：设置文件写过连接，或环境变量明确给了连接，才算已配置。"""
    if os.environ.get("MIHOMO_URL") or os.environ.get("MIHOMO_SECRET"):
        return True
    try:
        with open(SETTINGS, encoding="utf-8") as f:
            s = json.load(f)
        return bool(str(s.get("mihomo_url") or "").strip() or str(s.get("secret") or "").strip())
    except Exception:
        return False

def export_data_bytes():
    """导出历史数据库与非敏感设置；密钥不进导出包，恢复后需重新填写。"""
    if not os.path.exists(DB): db().close()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        if os.path.exists(DB):
            # 唯一临时名：两人同时导出不互相覆盖；finally 清理残留
            tmp = DB + ".export-" + uuid.uuid4().hex + ".tmp"
            try:
                src = sqlite3.connect(DB); dst = sqlite3.connect(tmp)
                try:
                    src.backup(dst)
                finally:
                    dst.close(); src.close()
                z.write(tmp, "beacon.db")
            finally:
                for suffix in ("", "-wal", "-shm"):
                    try: os.remove(tmp + suffix)
                    except OSError: pass
        settings = load_settings(); settings.pop("secret", None)
        z.writestr("settings.json", json.dumps(settings, ensure_ascii=False, indent=2))
        for name in ("device-names.json",):
            fp = os.path.join(DATA, name)
            if os.path.exists(fp): z.write(fp, name)
        z.writestr("manifest.json", json.dumps({"app":"Beacon","version":VERSION,
            "exported_at":int(time.time()),"secret_included":False}, ensure_ascii=False))
    return buf.getvalue()

# 恢复包解压上限：防压缩炸弹。ZIP 本身 250MB，解压后逐文件+总量再限，
# 分块读实际计数，不只信 ZIP 元数据里的 file_size。
_RESTORE_LIMITS = {"beacon.db": 300 * 1024 * 1024,
                   "settings.json": 1024 * 1024,
                   "device-names.json": 1024 * 1024,
                   "manifest.json": 1024 * 1024}
_RESTORE_TOTAL_MAX = 310 * 1024 * 1024

def _read_restore_entry(z, info, limit, total_so_far):
    chunks, total = [], 0
    with z.open(info) as f:
        while True:
            chunk = f.read(256 * 1024)
            if not chunk:
                break
            total += len(chunk)
            if total > limit:
                raise ValueError("恢复包文件过大：" + info.filename)
            if total_so_far + total > _RESTORE_TOTAL_MAX:
                raise ValueError("恢复包解压总量过大")
            chunks.append(chunk)
    return b"".join(chunks)

def restore_data_bytes(raw):
    """恢复导出包：先全部校验再替换，任一步失败回滚到恢复前；
    恢复期间持维护锁，采集落盘（flush）等待，不写已替换的库。"""
    if len(raw) > 250 * 1024 * 1024: raise ValueError("恢复包超过 250MB")
    try: z = zipfile.ZipFile(io.BytesIO(raw))
    except Exception: raise ValueError("恢复包不是有效 ZIP")
    infos = z.infolist()
    if len(infos) > 4: raise ValueError("恢复包文件过多")
    names = [i.filename for i in infos]
    if len(set(names)) != len(names): raise ValueError("恢复包含重复文件")
    if "beacon.db" not in names: raise ValueError("恢复包缺少 beacon.db")
    if set(names) - set(_RESTORE_LIMITS): raise ValueError("恢复包含未知文件")
    # 解压前先按元数据拦一道，再分块实读计数拦造假
    payload, total = {}, 0
    for info in infos:
        if info.file_size > _RESTORE_LIMITS[info.filename]:
            raise ValueError("恢复包文件过大：" + info.filename)
        payload[info.filename] = _read_restore_entry(
            z, info, _RESTORE_LIMITS[info.filename], total)
        total += len(payload[info.filename])
    # 全部校验（DB 完整性 + JSON 可解析）通过后才动现有数据
    incoming_settings = None
    if "settings.json" in payload:
        try:
            incoming_settings = json.loads(payload["settings.json"].decode("utf-8"))
        except Exception:
            raise ValueError("恢复包 settings.json 无效")
        if not isinstance(incoming_settings, dict):
            raise ValueError("恢复包 settings.json 无效")
    if "device-names.json" in payload:
        try:
            dn = json.loads(payload["device-names.json"].decode("utf-8"))
        except Exception:
            raise ValueError("恢复包 device-names.json 无效")
        if not isinstance(dn, dict):
            raise ValueError("恢复包 device-names.json 无效")
    if "manifest.json" in payload:
        try:
            json.loads(payload["manifest.json"].decode("utf-8"))
        except Exception:
            raise ValueError("恢复包 manifest.json 无效")
    with _db_maintenance_lock, _settings_lock:
        tmp = DB + ".restore-" + uuid.uuid4().hex + ".tmp"
        bak = None
        # 回滚快照：现有设置/设备名原文（不存在记 None）
        def _snapshot(fp):
            try:
                with open(fp, "rb") as f: return f.read()
            except OSError:
                return None
        old_settings_raw = _snapshot(SETTINGS)
        device_fp = os.path.join(DATA, "device-names.json")
        old_device_raw = _snapshot(device_fp)
        db_existed = os.path.exists(DB)
        replaced = False
        try:
            with open(tmp, "wb") as f: f.write(payload["beacon.db"])
            c = sqlite3.connect(tmp)
            try:
                ok = c.execute("PRAGMA integrity_check").fetchone()[0]
                tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            finally:
                c.close()
            if ok != "ok" or "hourly" not in tables: raise ValueError("恢复包数据库无效")
            if db_existed:
                bak = DB + ".pre-restore-" + time.strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:8]
                src = sqlite3.connect(DB); dst = sqlite3.connect(bak)
                try: src.backup(dst)
                finally: dst.close(); src.close()
            os.replace(tmp, DB); replaced = True
            for suffix in ("-wal", "-shm"):
                try: os.remove(DB + suffix)
                except OSError: pass
            if incoming_settings is not None:
                cur = load_settings()
                incoming = dict(incoming_settings); incoming.pop("secret", None)
                cur.update({k: v for k, v in incoming.items() if k in cur})
                save_settings(cur)
            if "device-names.json" in payload:
                dtmp = device_fp + "." + uuid.uuid4().hex + ".tmp"
                try:
                    with open(dtmp, "wb") as f: f.write(payload["device-names.json"])
                    os.replace(dtmp, device_fp)
                finally:
                    try: os.remove(dtmp)
                    except OSError: pass
                _device_names["loaded"] = False
            with _status_rows_lock:
                _status_rows_cache[0] = 0.0
        except Exception:
            if replaced:  # 已替换才需回滚；校验阶段失败现有数据未动
                try:
                    if bak and os.path.exists(bak):
                        shutil.copyfile(bak, DB)
                    elif not db_existed:
                        os.remove(DB)
                    for suffix in ("-wal", "-shm"):
                        try: os.remove(DB + suffix)
                        except OSError: pass
                    for fp, old_raw in ((SETTINGS, old_settings_raw), (device_fp, old_device_raw)):
                        if old_raw is None:
                            try: os.remove(fp)
                            except OSError: pass
                        else:
                            with open(fp, "wb") as f: f.write(old_raw)
                    _device_names["loaded"] = False
                except Exception:
                    pass
            raise
        finally:
            try: os.remove(tmp)
            except OSError: pass
    return {"ok": True, "msg": "数据恢复完成，密钥未包含在导出包中，请确认连接设置"}


FAVICON = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><rect x="9" y="9" width="13" height="13" rx="5" fill="#ffedd5"/><rect x="26" y="9" width="13" height="13" rx="5" fill="#fed7aa"/><rect x="43" y="9" width="13" height="13" rx="5" fill="#fdba74"/><rect x="9" y="26" width="13" height="13" rx="5" fill="#fb923c"/><rect x="26" y="26" width="13" height="13" rx="5" fill="#f97316"/><rect x="43" y="26" width="13" height="13" rx="5" fill="#ea580c"/><rect x="9" y="43" width="13" height="13" rx="5" fill="#ffedd5"/><rect x="26" y="43" width="13" height="13" rx="5" fill="#fdba74"/><rect x="43" y="43" width="13" height="13" rx="5" fill="#f97316"/></svg>"""

def db():
    c = sqlite3.connect(DB, timeout=10)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("""CREATE TABLE IF NOT EXISTS hourly(
        hour_ts INTEGER NOT NULL, dim TEXT NOT NULL, key TEXT NOT NULL,
        route TEXT NOT NULL DEFAULT '',
        up INTEGER NOT NULL DEFAULT 0, down INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(hour_ts, dim, key, route))""")
    cols = [r[1] for r in c.execute("PRAGMA table_info(hourly)")]
    if "route" not in cols:  # 旧库迁移：旧数据 route='' 只计入全部
        c.execute("ALTER TABLE hourly RENAME TO hourly_old")
        c.execute("""CREATE TABLE hourly(
            hour_ts INTEGER NOT NULL, dim TEXT NOT NULL, key TEXT NOT NULL,
            route TEXT NOT NULL DEFAULT '',
            up INTEGER NOT NULL DEFAULT 0, down INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(hour_ts, dim, key, route))""")
        c.execute("INSERT INTO hourly SELECT hour_ts,dim,key,'',up,down FROM hourly_old")
        c.execute("DROP TABLE hourly_old")
        c.commit()
    c.execute("CREATE INDEX IF NOT EXISTS idx_hourly_dim_hour ON hourly(dim, hour_ts)")
    return c

SECOND_LEVEL = {"co.uk", "com.cn", "net.cn", "org.cn", "com.hk", "com.tw", "co.jp", "com.au", "co.kr"}
def main_domain(host):
    host = (host or "").strip().lower().rstrip(".")
    if not host:
        return "未知"
    try:
        ipaddress.ip_address(host)
        return host
    except ValueError:
        pass
    parts = host.split(".")
    if len(parts) <= 2:
        return host
    if ".".join(parts[-2:]) in SECOND_LEVEL and len(parts) >= 3:
        return ".".join(parts[-3:])
    return ".".join(parts[-2:])

def _parse_geo_lines(lines):
    rows = []
    for line in lines:
        if isinstance(line, bytes): line = line.decode("utf-8", "ignore")
        p = line.strip().strip('"').split(",")
        if len(p) >= 3:
            try:
                a, b = ipaddress.ip_address(p[0].strip('" ')), ipaddress.ip_address(p[1].strip('" '))
                if a.version == b.version:
                    rows.append((a.version, int(a), int(b), COUNTRY_ZH.get(p[2].strip('" '), p[2].strip('" '))))
            except ValueError:
                pass
    rows.sort()
    return rows

def load_geo(path=None):
    """手动 CSV 优先，其次缓存的 DB-IP Lite。失败返回空，地区显示未知。"""
    candidates = []
    manual = os.environ.get("BEACON_GEOIP_CSV", "")
    if manual: candidates.append((manual, "手动 CSV"))
    if path: candidates.append((path, "DB-IP Lite 缓存"))
    candidates.append((os.path.join(DATA, "geoip.csv"), "手动 CSV"))
    candidates.append((os.path.join(DATA, "dbip-country-lite.csv.gz"), "DB-IP Lite 缓存"))
    for fp, src in candidates:
        try:
            opener = gzip.open if fp.endswith(".gz") else open
            with opener(fp, "rt", encoding="utf-8", errors="ignore") as f:
                rows = _parse_geo_lines(f)
            if rows:
                _geo_status.update(source=src, rows=len(rows), updated=int(os.path.getmtime(fp)), msg="已加载")
                return rows
        except OSError:
            continue
    _geo_status.update(source="无", rows=0, msg="无 GeoIP 数据，地区显示未知")
    return []

def geo_urls(now=None):
    lt = time.localtime(now or time.time())
    y, m = lt.tm_year, lt.tm_mon
    urls = []
    for _ in range(2):
        urls.append("https://download.db-ip.com/free/dbip-country-lite-%04d-%02d.csv.gz" % (y, m))
        m -= 1
        if m == 0: y, m = y - 1, 12
    return urls

def refresh_geo(force=False):
    """自动获取 DB-IP IP to Country Lite（CC BY 4.0，月更新）。缓存 25 天，失败保留旧缓存。"""
    global _geo
    if os.environ.get("BEACON_GEOIP_AUTO", "1") == "0":
        _geo = load_geo(); return _geo_status
    cache = os.path.join(DATA, "dbip-country-lite.csv.gz")
    fresh = os.path.exists(cache) and time.time() - os.path.getmtime(cache) < 25 * 86400
    if fresh and not force:
        _geo = load_geo(); return _geo_status
    custom = os.environ.get("BEACON_GEOIP_URL", "")
    for url in ([custom] if custom else geo_urls()):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Beacon/0.1"})
            with urllib.request.urlopen(req, timeout=30) as r:
                data = r.read(60 * 1024 * 1024 + 1)
            if len(data) > 60 * 1024 * 1024: raise ValueError("文件过大")
            rows = _parse_geo_lines(gzip.decompress(data).splitlines())
            if len(rows) < 1000: raise ValueError("记录太少")
            tmp = cache + ".tmp"
            with open(tmp, "wb") as f: f.write(data)
            os.replace(tmp, cache)
            _geo = rows
            _geo_status.update(source="DB-IP Lite", rows=len(rows), updated=int(time.time()), msg="已更新")
            return _geo_status
        except Exception as e:
            _geo_status.update(msg="GeoIP 更新失败，保留旧数据：" + str(e)[:80])
    _geo = load_geo()
    return _geo_status

def geo_loop():
    while True:
        try: refresh_geo()
        except Exception: pass
        time.sleep(86400)

def region_of(ip):
    try:
        addr = ipaddress.ip_address(ip or "")
    except ValueError:
        return "未知"
    if addr.version == 4 and int(addr) >> 17 == 0x6309:  # 198.18.0.0/15 Fake-IP
        return "未知"
    if addr.is_private or addr.is_loopback or addr.is_link_local:
        return "局域网"
    n = int(addr)
    lo, hi = 0, len(_geo) - 1
    while lo <= hi:
        mid = (lo + hi) // 2
        v, s, e, c = _geo[mid]
        if v != addr.version:
            if v < addr.version: lo = mid + 1
            else: hi = mid - 1
            continue
        if n < s: hi = mid - 1
        elif n > e: lo = mid + 1
        else: return c
    return "未知"

_MAC_RE = re.compile(r"^[0-9A-Fa-f]{2}(?::[0-9A-Fa-f]{2}){5}$")
_device_names = {"loaded": False, "mac": {}, "ip": {}}

def _load_device_names():
    if _device_names["loaded"]:
        return
    _device_names["loaded"] = True
    try:
        with open(os.path.join(DATA, "device-names.json")) as f:
            d = json.load(f)
        if isinstance(d, dict):
            _device_names["mac"] = {str(k).upper(): str(v) for k, v in (d.get("mac") or {}).items() if v}
            _device_names["ip"] = {str(k): str(v) for k, v in (d.get("ip") or {}).items() if v}
    except (OSError, ValueError):
        pass

def _save_device_names():
    try:
        tmp = os.path.join(DATA, "device-names.json.tmp")
        with open(tmp, "w") as f:
            json.dump({"mac": dict(list(_device_names["mac"].items())[-512:]),
                       "ip": dict(list(_device_names["ip"].items())[-512:])}, f, ensure_ascii=False)
        os.replace(tmp, os.path.join(DATA, "device-names.json"))
    except OSError:
        pass

def arp_map():
    """ip -> 显示名（主机名优先，其次 MAC）。合并所有候选租约文件，不因
    第一个文件存在但为空/过期就停：单文件 bind mount 在 dnsmasq 原子替换
    /tmp/dhcp.leases 后会钉住旧 inode，容器里看到的可能是空文件。"""
    global _arp_cache
    now = time.time()
    if now - _arp_cache[0] < 60:
        return _arp_cache[1]
    _load_device_names()
    ip_mac, mac_host, ip_host = {}, dict(_device_names["mac"]), {}
    try:
        with open("/proc/net/arp") as f:
            next(f, None)
            for line in f:
                q = line.split()
                if len(q) >= 4 and _MAC_RE.match(q[3]) and q[3] != "00:00:00:00:00:00":
                    ip_mac[q[0]] = q[3].upper()
    except OSError:
        pass
    env = os.environ.get("BEACON_DHCP_LEASES", "")
    leases = [env, os.path.join(DATA, "dhcp.leases"), "/data/dhcp.leases",
              "/host-tmp/dhcp.leases", "/tmp/dhcp.leases",
              "/var/lib/misc/dnsmasq.leases", "/var/lib/dhcp/dhcpd.leases"]
    seen = set()
    for lease in leases:
        if not lease:
            continue
        if os.path.isdir(lease):
            lease = os.path.join(lease, "dhcp.leases")
        if lease in seen:
            continue
        seen.add(lease)
        try:
            with open(lease) as f:
                lines = f.readlines()
        except OSError:
            continue
        for line in lines:
            q = line.split()
            # dnsmasq: timestamp mac ip hostname client-id
            if len(q) >= 4 and _MAC_RE.match(q[1]):
                mac = q[1].upper()
                ip_mac.setdefault(q[2], mac)
                if q[3] != "*":
                    mac_host.setdefault(mac, q[3])
                    ip_host.setdefault(q[2], q[3])
    m = {}
    for ip, mac in ip_mac.items():
        m[ip] = ip_host.get(ip) or mac_host.get(mac) or mac
    for ip, host in ip_host.items():
        m.setdefault(ip, host)
    # 学到的映射落盘：租约过期/文件暂时读不到时，历史 MAC/IP 仍能回填主机名
    changed = False
    for mac, host in mac_host.items():
        if _device_names["mac"].get(mac) != host:
            _device_names["mac"][mac] = host; changed = True
    for ip, label in m.items():
        if label and not _MAC_RE.match(label) and _device_names["ip"].get(ip) != label:
            _device_names["ip"][ip] = label; changed = True
    if changed:
        _save_device_names()
    _arp_cache = (now, m)
    return m

def device_label(key):
    """历史账里存的 MAC/IP 在显示时回填当前已知主机名。"""
    if not key:
        return key
    _load_device_names()
    if _MAC_RE.match(str(key)):
        host = _device_names["mac"].get(str(key).upper())
        if host:
            return host
        arp_map()
        return _device_names["mac"].get(str(key).upper(), key)
    try:
        ipaddress.ip_address(str(key))
    except ValueError:
        return key
    return arp_map().get(str(key)) or _device_names["ip"].get(str(key), key)

def device_of(ip):
    if not ip:
        return "未知设备"
    return arp_map().get(ip) or _device_names["ip"].get(ip) or ip

def classify(conn):
    meta = conn.get("metadata") or {}
    chains = conn.get("chains") or []
    node = chains[0] if chains else "未知"
    group = chains[-1] if len(chains) > 1 else (chains[0] if chains else "未知")
    route = "直连" if node.upper() in ("DIRECT", "直连") else "代理"
    host = meta.get("host") or meta.get("destinationIP") or ""
    region = region_of(meta.get("destinationIP") or "")
    if region in ("未知", "局域网") and route == "代理":
        fallback = node_region(node)
        if fallback != "未知":
            region = fallback
    elif region == "未知" and route == "直连":
        # 直连多为 Fake-IP 查不到真实 IP，按用户决定归中国大陆；
        # GeoIP 能查到真实地区时仍用真实结果。
        region = "中国大陆"
    return {
        "route": route, "group": group, "node": node,
        "rule": conn.get("rulePayload") or conn.get("rule") or "未知规则",
        "chain": list(reversed(chains)) if chains else ["未知"],
        "domain": main_domain(host),
        "device": device_of(meta.get("sourceIP") or ""),
        "region": region,
    }

def add_delta(dims, up, down, ts=None):
    if up <= 0 and down <= 0:
        return
    hour = int((ts or time.time()) // 3600) * 3600
    with _lock:
        # 省空间：交叉账替代 domain/group 两本账，采集时少记一本。
        entries = [(dim, dims[dim]) for dim in DIMS if dim not in ("domain", "group")]
        entries.append((CROSS_DIM, dims["domain"] + CROSS_SEP + dims["group"]))
        chain = dims.get("chain") or [dims["group"], dims["node"]]
        entries.append(("chain", CROSS_SEP.join(chain)))
        entries.append(("domain_chain", dims["domain"] + CROSS_SEP + CROSS_SEP.join(chain)))
        entries.append(("region_chain", dims["region"] + CROSS_SEP + CROSS_SEP.join(chain)))
        entries.append(("region_domain_chain", dims["region"] + CROSS_SEP + dims["domain"] + CROSS_SEP + CROSS_SEP.join(chain)))
        entries.append(("device_group", dims["device"] + CROSS_SEP + dims["route"] + CROSS_SEP + dims["group"]))
        # 超级导图完整路径账：一条同时记设备/域名/规则/地区/完整策略链，
        # 任意两维度可直接关联；只记小时汇总，保留30天并有独立行数硬上限。
        entries.append(("full_path", CROSS_SEP.join(
            [dims["device"], dims["domain"], str(dims.get("rule") or "未知规则"),
             dims["region"]] + list(chain))))
        # 超级导图规则维度：只记规则->一级策略组，基数低；旧时段无此账时前端注明。
        entries.append(("rule_group", str(dims.get("rule") or "未知规则") + CROSS_SEP + dims["group"]))
        for dim, key in entries:
            route = dims["route"] if dim in ROUTE_SPLIT_DIMS or dim in (CROSS_DIM, "chain", "domain_chain", "region_chain", "region_domain_chain", "device_group", "device_domain", "rule_group", "full_path") else ""
            k = (hour, dim, key, route)
            cur = _pending.setdefault(k, [0, 0])
            cur[0] += max(up, 0); cur[1] += max(down, 0)
        # 30分钟粒度只记代理/直连总量，供3/6/12小时趋势细化；30天约2880行
        bucket10 = int((ts or time.time()) // 1800) * 1800
        k = (bucket10, "route10", dims["route"], "")
        cur = _pending.setdefault(k, [0, 0])
        cur[0] += max(up, 0); cur[1] += max(down, 0)

def process_snapshot(conns, ts=None):
    """连接累计 -> 增量。新连接全量计入；消失连接保留墓碑防重连重复计。"""
    now = ts or time.time()
    live = set()
    for conn in conns:
        cid = conn.get("id")
        if not cid:
            continue
        live.add(cid)
        up = int(conn.get("upload") or 0); down = int(conn.get("download") or 0)
        prev = _seen.get(cid)
        if prev is None:
            dup, ddown = up, down
        else:
            dup = up - prev[0] if up >= prev[0] else up
            ddown = down - prev[1] if down >= prev[1] else down
        _seen[cid] = (up, down, now)
        if dup or ddown:
            add_delta(classify(conn), dup, ddown, now)
    # 墓碑保留 10 分钟
    for cid in [c for c, v in _seen.items() if c not in live and now - v[2] > 600]:
        del _seen[cid]

def flush():
    # 恢复期间等待维护锁：采集增量留在 _pending 内存，恢复完再落盘，不写旧库/半替换库
    with _db_maintenance_lock:
        return _flush_locked()

def _flush_locked():
    with _lock:
        items = list(_pending.items()); _pending.clear()
    if not items:
        return 0
    c = db()
    try:
        c.executemany("""INSERT INTO hourly(hour_ts,dim,key,route,up,down) VALUES(?,?,?,?,?,?)
            ON CONFLICT(hour_ts,dim,key,route) DO UPDATE SET up=up+excluded.up, down=down+excluded.down""",
            [(h, d, k, r, v[0], v[1]) for (h, d, k, r), v in items])
        c.commit()
    finally:
        c.close()
    cleanup()
    return len(items)

def cleanup(now=None):
    """30 天保留 + 行数/体积双硬上限，超限删最旧小时。"""
    now = now or time.time()
    cutoff = int((now - load_settings()["retention_days"] * 86400) // 3600) * 3600
    device_domain_cutoff = int((now - DEVICE_DOMAIN_RETENTION_DAYS * 86400) // 3600) * 3600
    full_path_cutoff = int((now - FULL_PATH_RETENTION_DAYS * 86400) // 3600) * 3600
    c = db()
    try:
        c.execute("DELETE FROM hourly WHERE hour_ts < ?", (cutoff,))
        # 设备×域名账独立保留30天：即使全局保留期调得更长，也不继续积累。
        c.execute("DELETE FROM hourly WHERE dim='device_domain' AND hour_ts < ?",
                  (device_domain_cutoff,))
        c.execute("DELETE FROM hourly WHERE dim='full_path' AND hour_ts < ?",
                  (full_path_cutoff,))
        # 独立行数硬上限，超限删该账最旧小时；全局500000行/200MB上限仍在下方兜底。
        while c.execute("SELECT COUNT(*) FROM hourly WHERE dim='device_domain'").fetchone()[0] > DEVICE_DOMAIN_MAX_ROWS:
            oldest = c.execute(
                "SELECT MIN(hour_ts) FROM hourly WHERE dim='device_domain'").fetchone()[0]
            if oldest is None:
                break
            c.execute("DELETE FROM hourly WHERE dim='device_domain' AND hour_ts = ?", (oldest,))
            c.commit()
        while c.execute("SELECT COUNT(*) FROM hourly WHERE dim='full_path'").fetchone()[0] > FULL_PATH_MAX_ROWS:
            oldest = c.execute(
                "SELECT MIN(hour_ts) FROM hourly WHERE dim='full_path'").fetchone()[0]
            if oldest is None:
                break
            c.execute("DELETE FROM hourly WHERE dim='full_path' AND hour_ts = ?", (oldest,))
            c.commit()
        while True:
            rows = c.execute("SELECT COUNT(*) FROM hourly").fetchone()[0]
            size = os.path.getsize(DB) if os.path.exists(DB) else 0
            if rows <= MAX_ROWS and size <= MAX_DB_BYTES:
                break
            oldest = c.execute("SELECT MIN(hour_ts) FROM hourly").fetchone()[0]
            if oldest is None:
                break
            c.execute("DELETE FROM hourly WHERE hour_ts = ?", (oldest,))
            c.commit()
            if size > MAX_DB_BYTES:
                c.execute("VACUUM")
        c.commit()
    finally:
        c.close()

def fetch_connections(s):
    url = s["mihomo_url"].rstrip("/") + "/connections"
    req = urllib.request.Request(url, headers={"Authorization": "Bearer " + s["secret"]} if s["secret"] else {})
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.loads(r.read().decode("utf-8"))

# ---- WebSocket 客户端（纯标准库，RFC 6455 子集）----
# mihomo /connections 支持 WebSocket 推送（约每 0.5 秒一帧全量快照）。
# 只实现客户端需要的部分：握手、文本/二进制帧、分片重组、ping->pong、close。
class WSConn:
    def __init__(self, sock, buf=b""):
        self.sock = sock
        self.buf = bytearray(buf)
        self._frag = bytearray()
        self._frag_op = None

    def _fill(self, n):
        """缓冲至少 n 字节；超时返回 False 且不消费已缓冲数据，下次续读不丢帧。"""
        while len(self.buf) < n:
            try:
                chunk = self.sock.recv(65536)
            except (socket.timeout, TimeoutError):
                return False
            if not chunk:
                raise ConnectionError("WebSocket 连接已关闭")
            self.buf += chunk
        return True

    def _send_frame(self, opcode, payload=b""):
        mask = os.urandom(4)
        head = bytearray([0x80 | opcode])
        ln = len(payload)
        if ln < 126:
            head.append(0x80 | ln)
        elif ln < 65536:
            head.append(0x80 | 126); head += struct.pack(">H", ln)
        else:
            head.append(0x80 | 127); head += struct.pack(">Q", ln)
        head += mask
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(head) + masked)

    def recv_message(self):
        """返回一条完整消息 bytes；socket 超时返回 None（供上层做落盘/设置检查）。
        整帧到齐才消费缓冲，超时发生在帧中间也不会错位。"""
        while True:
            if not self._fill(2):
                return None
            fin, opcode = bool(self.buf[0] & 0x80), self.buf[0] & 0x0F
            masked, ln = bool(self.buf[1] & 0x80), self.buf[1] & 0x7F
            head_len = 2
            if ln == 126:
                if not self._fill(4): return None
                ln = struct.unpack(">H", bytes(self.buf[2:4]))[0]; head_len = 4
            elif ln == 127:
                if not self._fill(10): return None
                ln = struct.unpack(">Q", bytes(self.buf[2:10]))[0]; head_len = 10
            if ln > WS_MAX_FRAME:
                raise ConnectionError("WebSocket 帧过大")
            if masked:
                head_len += 4
            if not self._fill(head_len + ln):
                return None
            frame = bytes(self.buf[:head_len + ln]); del self.buf[:head_len + ln]
            payload = frame[head_len:]
            if masked:
                mask = frame[head_len - 4:head_len]
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if opcode == 0x9:            # ping -> pong
                self._send_frame(0xA, payload); continue
            if opcode == 0xA:            # pong，忽略
                continue
            if opcode == 0x8:            # close
                raise ConnectionError("WebSocket 被服务端关闭")
            if opcode in (0x1, 0x2):     # text / binary
                if fin:
                    return payload
                self._frag = bytearray(payload); self._frag_op = opcode; continue
            if opcode == 0x0:            # continuation
                self._frag += payload
                if len(self._frag) > WS_MAX_FRAME:
                    raise ConnectionError("WebSocket 消息过大")
                if fin:
                    out = bytes(self._frag); self._frag = bytearray(); self._frag_op = None
                    return out
                continue
            raise ConnectionError("未知 WebSocket 帧类型 %d" % opcode)

    def close(self):
        try: self._send_frame(0x8)
        except Exception: pass
        try: self.sock.close()
        except Exception: pass

def ws_connect(s, timeout=5):
    """连接 mihomo /connections WebSocket。http->ws，https->wss（TLS）。"""
    u = urlparse(s["mihomo_url"].rstrip("/") + "/connections")
    if u.scheme not in ("http", "https") or not u.hostname:
        raise ValueError("mihomo 地址无效")
    secure = u.scheme == "https"
    port = u.port or (443 if secure else 80)
    path = u.path or "/"
    if u.query:
        path += "?" + u.query
    sock = socket.create_connection((u.hostname, port), timeout=timeout)
    try:
        if secure:
            sock = ssl.create_default_context().wrap_socket(sock, server_hostname=u.hostname)
        key = base64.b64encode(os.urandom(16)).decode()
        lines = ["GET %s HTTP/1.1" % path,
                 "Host: %s:%d" % (u.hostname, port),
                 "Upgrade: websocket", "Connection: Upgrade",
                 "Sec-WebSocket-Key: " + key, "Sec-WebSocket-Version: 13"]
        if s["secret"]:
            lines.append("Authorization: Bearer " + s["secret"])
        sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                raise ConnectionError("WebSocket 握手被关闭")
            buf += chunk
            if len(buf) > 65536:
                raise ConnectionError("WebSocket 握手响应过大")
        head, rest = buf.split(b"\r\n\r\n", 1)
        status = head.split(b"\r\n", 1)[0].decode("latin1")
        if " 101" not in status:
            raise ConnectionError("WebSocket 握手失败：" + status[:80])
        expect = base64.b64encode(hashlib.sha1(
            (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
        if expect.encode() not in head:
            raise ConnectionError("WebSocket 握手校验失败")
        sock.settimeout(1.0)
        return WSConn(sock, rest)
    except Exception:
        try: sock.close()
        except Exception: pass
        raise

def ws_backoff(failures):
    """指数退避：1,2,4,8,... 秒，封顶 WS_BACKOFF_MAX。"""
    return min(WS_BACKOFF_MAX, float(2 ** max(0, failures - 1)))

def _handle_data(data, mode):
    _observe_core_totals(data.get("uploadTotal"), data.get("downloadTotal"))
    raw = data.get("connections")
    if not isinstance(raw, list):
        # connections 缺失/null/非列表视为无效帧：保留上一快照，不发布空、
        # 不计流量、不动墓碑与速率基线，也不计入连续空帧。
        return
    conns = raw
    if not conns and (_live.get("connections") or []):
        _empty_streak[0] += 1
        if _empty_streak[0] < 2:
            # 一帧宽限：偶发空帧不闪空活动卡；保留上一快照与统计基线，
            # 恢复帧按 _seen/_live_prev 差值计，dt 跨两帧速率取平均。
            _status.update(ok=True, msg="采集中", mode=mode, last_poll=int(time.time()),
                           connections=len(_live.get("connections") or []))
            return
    _empty_streak[0] = 0
    _update_live(conns, data)
    process_snapshot(conns)
    _status.update(ok=True, msg="采集中", mode=mode, last_poll=int(time.time()),
                   connections=len(conns),
                   total_up=int(data.get("uploadTotal") or 0),
                   total_down=int(data.get("downloadTotal") or 0))

def _maybe_flush(state):
    if time.time() - state[0] >= FLUSH_SEC:
        try: flush()
        except Exception as e: _status.update(msg="写入失败：" + str(e)[:120])
        state[0] = time.time()

# ---- 实时模式：后端代理 mihomo 官方 API，密钥只在后端 ----
def _update_live(conns, data, ts=None):
    global _live
    now = ts or time.time()
    dt = now - _live_prev_ts[0] if _live_prev_ts[0] else 0
    rates = {"代理": 0, "直连": 0, "up": 0, "down": 0,
             "proxy_up": 0, "proxy_down": 0, "direct_up": 0, "direct_down": 0}
    group_rates = {}
    out, seen = [], set()
    for conn in conns:
        cid = conn.get("id") or ""
        up = int(conn.get("upload") or 0); down = int(conn.get("download") or 0)
        dims = classify(conn)
        prev = _live_prev.get(cid)
        if prev is not None and dt > 0:
            du = up - prev[0] if up >= prev[0] else up
            dd = down - prev[1] if down >= prev[1] else down
            rates[dims["route"]] += du + dd; rates["up"] += du; rates["down"] += dd
            _rk = "proxy" if dims["route"] == "代理" else "direct"
            rates[_rk + "_up"] += du; rates[_rk + "_down"] += dd
            chain = dims["chain"][:-1] if len(dims["chain"]) > 1 else dims["chain"]
            for gname in chain:
                group_rates[gname] = group_rates.get(gname, 0) + du + dd
        if cid:
            seen.add(cid); _live_prev[cid] = (up, down, dims["route"])
        meta = conn.get("metadata") or {}
        out.append({"id": cid, "up": up, "down": down, "total": up + down,
                    "route": dims["route"], "group": dims["group"], "node": dims["node"],
                    "chain": dims["chain"], "domain": dims["domain"], "device": dims["device"],
                    "region": dims["region"],
                    "host": meta.get("host") or meta.get("destinationIP") or "",
                    "sourceIP": meta.get("sourceIP") or "", "destinationIP": meta.get("destinationIP") or "",
                    "destinationPort": str(meta.get("destinationPort") or ""),
                    "network": meta.get("network") or "", "type": meta.get("type") or "",
                    "rule": conn.get("rule") or "", "rulePayload": conn.get("rulePayload") or "",
                    "start": conn.get("start") or ""})
    for cid in [c for c in _live_prev if c not in seen]:
        del _live_prev[cid]
    if dt > 0:
        rates = {k: int(v / dt) for k, v in rates.items()}
    else:
        rates = {k: 0 for k in rates}
    rates["total"] = rates["代理"] + rates["直连"]
    if dt > 0:
        group_rates = {k: int(v / dt) for k, v in group_rates.items()}
    _live_prev_ts[0] = now
    # v0.8.25 规则与策略命中都只看当前连接，不再累积账本（累积看历史模式）
    # 原子发布新快照：/api/live 只读当前引用，不等采集锁，
    # 也不会读到采集线程写一半的 connections/rates。
    snapshot = {"ts": int(now), "connections": out,
                "memory": int(data.get("memory") or 0),
                "uploadTotal": int(data.get("uploadTotal") or 0),
                "downloadTotal": int(data.get("downloadTotal") or 0),
                "rates": rates, "group_rates": group_rates}
    _live = snapshot
    return snapshot










def mihomo_api(method, path, body=None, timeout=6):
    """调用 mihomo 官方 API。只允许相对路径，密钥不下发浏览器。"""
    if not path.startswith("/") or "://" in path:
        raise ValueError("路径无效")
    timeout = _timeout_sec(timeout)
    s = load_settings()
    url = s["mihomo_url"].rstrip("/") + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
        headers={**({"Authorization": "Bearer " + s["secret"]} if s["secret"] else {}),
                 **({"Content-Type": "application/json"} if data else {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(8 * 1024 * 1024)
    except urllib.error.HTTPError as e:
        # 带上状态码与 mihomo 返回信息，测速才能区分 404/400/503 换路径/参数重试
        try:
            msg = e.read(4096).decode("utf-8", "ignore").strip()
        except Exception:
            msg = ""
        raise ValueError("mihomo HTTP %s %s" % (e.code, msg[:160])) from None
    return json.loads(raw.decode("utf-8")) if raw.strip() else {}

def _fetch_memory(timeout=3.5):
    """GET /memory 是每秒推送一行的流接口（首行 inuse 恒为 0），
    不能按普通接口整读（会一直等到超时）。逐行读到真实值即返回。"""
    s = load_settings()
    url = s["mihomo_url"].rstrip("/") + "/memory"
    req = urllib.request.Request(url, headers={"Authorization": "Bearer " + s["secret"]} if s["secret"] else {})
    timeout = _timeout_sec(timeout, 3.5)
    deadline = time.time() + timeout
    last = {}
    with urllib.request.urlopen(req, timeout=timeout) as r:
        while time.time() < deadline:
            line = r.readline(65536)
            if not line:
                break
            try:
                last = json.loads(line.decode("utf-8")) or {}
            except Exception:
                continue
            if int(last.get("inuse") or 0) > 0:
                return last
    if last:
        return last
    raise TimeoutError("/memory 无数据")

def _core_state_path():
    return os.path.join(DATA, "core-uptime.json")

def _load_core_state():
    if _core_uptime_state["loaded"]:
        return
    _core_uptime_state["loaded"] = True
    try:
        with open(_core_state_path(), encoding="utf-8") as f:
            d = json.load(f)
        start = float(d.get("known_start") or 0)
        source = str(d.get("source") or "")
        if source not in ("mihomo-api", "proc", "totals-reset"):
            start, source = 0, ""  # 旧版外部监控来源已移除，不再沿用
        _core_uptime_state.update(
            known_start=start if start > 0 else None,
            source=source,
            last_up=d.get("last_up"), last_down=d.get("last_down"),
            last_seen=float(d.get("last_seen") or 0))
    except Exception:
        pass

def _save_core_state(now=None):
    now = now or time.time()
    _core_uptime_state["last_saved"] = now
    try:
        tmp = _core_state_path() + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({k: _core_uptime_state.get(k) for k in
                       ("known_start", "source", "last_up", "last_down", "last_seen")}, f)
        os.replace(tmp, _core_state_path())
    except Exception:
        pass

def _set_core_start(start, source, now=None):
    now = now or time.time()
    try:
        start = float(start)
    except Exception:
        return None
    if start <= 0 or start > now + 5:
        return None
    with _core_uptime_lock:
        _load_core_state()
        old = _core_uptime_state.get("known_start")
        _core_uptime_state.update(known_start=start, source=source)
        if old is None or abs(old - start) > 2:
            _save_core_state(now)
    return start

def _observe_core_totals(up, down, now=None):
    """累计流量清零是核心重启的可靠信号；首次看到大累计不猜启动时刻。"""
    now = now or time.time()
    try:
        up, down = int(up), int(down)
    except Exception:
        return
    with _core_uptime_lock:
        _load_core_state()
        pu, pd = _core_uptime_state.get("last_up"), _core_uptime_state.get("last_down")
        restarted = (isinstance(pu, int) and isinstance(pd, int)
                     and pu + pd > 1024 * 1024
                     and up + down < (pu + pd) // 2)
        _core_uptime_state.update(last_up=up, last_down=down, last_seen=now)
        if restarted:
            _core_uptime_state.update(known_start=now, source="totals-reset")
            _save_core_state(now)
        elif now - _core_uptime_state.get("last_saved", 0) >= 60:
            _save_core_state(now)

def _parse_core_start(obj, fetched_ts=None):
    """解析官方/兼容 API 可能给出的 uptime 或启动时刻；没有就返回 None。"""
    fetched_ts = fetched_ts or time.time()
    if not isinstance(obj, dict):
        return None
    scopes = [obj] + [obj[k] for k in ("core", "runtime", "configs", "version")
                      if isinstance(obj.get(k), dict)]
    for d in scopes:
        for key in ("uptime_sec", "uptimeSec", "uptime", "run_time", "runtime_sec"):
            try:
                sec = float(d.get(key))
            except Exception:
                continue
            if 0 <= sec < 10 * 365 * 86400:
                return fetched_ts - sec
        for key in ("start_time", "startTime", "started_at", "startedAt",
                    "boot_time", "bootTime", "start"):
            v = d.get(key)
            if v in (None, ""):
                continue
            try:
                ts = float(v)
                if ts > 10_000_000_000:  # 毫秒
                    ts /= 1000
                if 946684800 <= ts <= fetched_ts + 5:
                    return ts
                continue
            except Exception:
                pass
            try:
                dt = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                ts = dt.timestamp()
                if 946684800 <= ts <= fetched_ts + 5:
                    return ts
            except Exception:
                pass
    return None

def _proc_core_start(proc_root="/proc", now=None):
    """同机可见核心进程时，按 /proc 启动时刻算精确运行时间。"""
    now = now or time.time()
    with _core_uptime_lock:
        _load_core_state()
        if now - _core_uptime_state.get("proc_checked", 0) < 10:
            return _core_uptime_state.get("proc_start")
        _core_uptime_state["proc_checked"] = now
    start = None
    try:
        host_up = float(open(os.path.join(proc_root, "uptime")).read().split()[0])
        clk = os.sysconf("SC_CLK_TCK") or 100
        for pid in os.listdir(proc_root):
            if not pid.isdigit():
                continue
            try:
                comm = open(os.path.join(proc_root, pid, "comm")).read().strip().lower()
                cmd = open(os.path.join(proc_root, pid, "cmdline"), "rb").read()\
                    .replace(b"\0", b" ").decode("utf-8", "ignore").lower()
                exe = os.path.basename(cmd.split()[0]) if cmd.split() else ""
                names = {comm, exe}
                if not names.intersection({"clash", "clash_meta", "mihomo", "mihomo-meta"}):
                    continue
                stat = open(os.path.join(proc_root, pid, "stat")).read()
                fields = stat[stat.rfind(")") + 2:].split()
                start_ticks = int(fields[19])  # stat 第 22 字段
                cand = now - (host_up - start_ticks / clk)
                if 0 < cand <= now + 5 and (start is None or cand > start):
                    start = cand
            except Exception:
                continue
    except Exception:
        start = None
    with _core_uptime_lock:
        _core_uptime_state["proc_start"] = start
    if start:
        _set_core_start(start, "proc", now)
    return start

def _core_uptime(cfg=None, cfg_ts=None, ver=None, ver_ts=None, now=None):
    now = now or time.time()
    for obj, ts, source in ((cfg, cfg_ts, "mihomo-api"), (ver, ver_ts, "mihomo-api")):
        start = _parse_core_start(obj, ts or now)
        if start:
            _set_core_start(start, source, now)
            return max(0, int(now - start)), source
    start = _proc_core_start(now=now)
    if start:
        return max(0, int(now - start)), "proc"
    with _core_uptime_lock:
        _load_core_state()
        start = _core_uptime_state.get("known_start")
        source = _core_uptime_state.get("source") or ""
    if start:
        return max(0, int(now - float(start))), source
    return None, ""

def _refresh_api(path):
    try:
        data = _fetch_memory() if path == "/memory" else \
            mihomo_api("GET", path, timeout=LIVE_API_TIMEOUT)
        _api_cache[path] = (time.time(), data)
        _api_next_try.pop(path, None)
    except Exception:
        # 失败保留旧快照并退避，避免每秒轮询反复打慢/坏接口。
        _api_next_try[path] = time.time() + 5
    finally:
        with _api_refresh_lock:
            _api_refreshing.discard(path)

def _schedule_api_refresh(path):
    """后台单飞刷新；已在刷新或处于失败退避时不重复启动。"""
    if _api_next_try.get(path, 0) > time.time():
        return False
    with _api_refresh_lock:
        if path in _api_refreshing:
            return False
        _api_refreshing.add(path)
    threading.Thread(target=_refresh_api, args=(path,), daemon=True,
                     name="beacon-api-refresh").start()
    return True

def _invalidate_api(path):
    _api_cache.pop(path, None)
    _api_next_try.pop(path, None)
    _schedule_api_refresh(path)

def _cached_api(path, ttl):
    """只读内存快照，立即返回 (data|None, stale)。

    缺失/过期时只启动后台刷新（单飞、LIVE_API_TIMEOUT 超时），
    请求线程绝不同步等待 mihomo，避免 /api/live 被慢接口卡死。
    """
    hit = _api_cache.get(path)
    if hit and time.time() - hit[0] < ttl:
        return hit[1], False
    _schedule_api_refresh(path)
    return (hit[1], True) if hit else (None, True)

def _strip_sensitive(obj):
    if isinstance(obj, dict):
        return {k: _strip_sensitive(v) for k, v in obj.items()
                if k.lower() not in ("url", "secret", "token", "password", "subscriptionurl")}
    if isinstance(obj, list):
        return [_strip_sensitive(v) for v in obj]
    return obj

_measured_delays = {}
_measured_delay_at = {}
_measured_delay_url = {}
MEASURED_DELAY_TTL = 60
def _remember_measured_delay(name, delay, url=""):
    if name and delay:
        _measured_delays[name] = int(delay)
        _measured_delay_at[name] = time.time()
        _measured_delay_url[name] = url or ""
def _measured_delay(name, url=None):
    """手动测速只短时优先，过期回到核心最新值；指定地址时不借其它地址结果。"""
    d = _measured_delays.get(name)
    if not d:
        return 0
    if time.time() - _measured_delay_at.get(name, 0) > MEASURED_DELAY_TTL:
        return 0
    if url and _measured_delay_url.get(name) and _measured_delay_url.get(name) != url:
        return 0
    return int(d)
def _latest_delay_record(rows):
    rows = [h for h in (rows or []) if isinstance(h, dict) and "delay" in h]
    if not rows:
        return None
    def ts(h):
        v = h.get("time") or h.get("timestamp") or h.get("ts") or ""
        if isinstance(v, (int, float)):
            return float(v)
        try:
            return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
        except Exception:
            return 0
    # 有时间按最新；无时间按数组末尾为最新。最新失败 delay=0 也尊重，不拿旧成功值。
    return max(enumerate(rows), key=lambda x: (ts(x[1]), x[0]))[1]
def _delay_of(info, url=None):
    """延迟属于 节点+测速地址：指定 url 只取 extra[url] 最新一条；
    未指定取 history/extra 中时间最新的一条，不再任意拿第一个正数。"""
    info = info or {}
    extra = info.get("extra") if isinstance(info.get("extra"), dict) else {}
    if url:
        rec = _latest_delay_record((extra.get(url) or {}).get("history")
                                   if isinstance(extra.get(url), dict) else [])
        if rec is not None:
            return int(rec.get("delay") or 0)
        # history 无地址标记：仅当 extra 完全没有该地址记录时才兜底
        rec = _latest_delay_record(info.get("history"))
        return int((rec or {}).get("delay") or 0) if rec else 0
    candidates = []
    rec = _latest_delay_record(info.get("history"))
    if rec: candidates.append(rec)
    for v in extra.values():
        if isinstance(v, dict):
            rec = _latest_delay_record(v.get("history"))
            if rec: candidates.append(rec)
    rec = _latest_delay_record(candidates)
    return int((rec or {}).get("delay") or 0) if rec else 0
def _delay_ts(v):
    if isinstance(v, (int, float)):
        return float(v) / 1000 if v > 1e11 else float(v)
    try:
        return datetime.fromisoformat(str(v or "").replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0
def _delay_history(info, limit=30):
    """节点历史延迟：合并 mihomo /proxies 的 history 与 extra[测速URL].history，
    按时间最新在前；同时间同延迟去重（优先带测速地址的 extra 记录）。"""
    info = info or {}
    rows = []
    def add(hist, url=""):
        for i, h in enumerate(hist or []):
            if not isinstance(h, dict) or "delay" not in h:
                continue
            t = h.get("time") or h.get("timestamp") or h.get("ts") or ""
            rows.append({"time": t, "delay": int(h.get("delay") or 0),
                         "url": url, "_ts": _delay_ts(t), "_ord": len(rows)})
    add(info.get("history"))
    extra = info.get("extra") if isinstance(info.get("extra"), dict) else {}
    for url, v in extra.items():
        add(v.get("history") if isinstance(v, dict) else v, str(url or ""))
    seen, out = {}, []
    for r in rows:  # extra 后加，同键覆盖 history 的无地址记录
        seen[(str(r["time"]), r["delay"])] = r
    out = sorted(seen.values(), key=lambda r: (r["_ts"], r["_ord"]), reverse=True)
    return [{"time": r["time"], "delay": r["delay"], "url": r["url"]}
            for r in out[:max(0, int(limit or 30))]]
def _merge_delay_history(*lists, limit=30):
    seen = {}
    for lst in lists:
        for r in lst or []:
            k = (str(r.get("time") or ""), int(r.get("delay") or 0))
            if k not in seen or (r.get("url") and not seen[k].get("url")):
                seen[k] = {"time": r.get("time") or "", "delay": int(r.get("delay") or 0),
                           "url": r.get("url") or ""}
    out = sorted(seen.values(), key=lambda r: _delay_ts(r["time"]), reverse=True)
    return out[:max(0, int(limit or 30))]

BUILTIN_EXITS = {"DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE"}
def _norm_node_name(name):
    """节点名规范化：去掉旗帜变体选择符/零宽连接符等不可见字符，
    只作匹配兜底，显示仍用原名（与测速 404 重试同一口径）。"""
    return str(name or "").replace("\ufe0f", "").replace("\u200d", "")
def _measured_norm_index():
    index = {}
    for name in _measured_delays:
        index.setdefault(_norm_node_name(name), name)
    return index
def _provider_delay_norm_index(provider_delays):
    index = {}
    for name, prov in (provider_delays or {}).items():
        index.setdefault(_norm_node_name(name), prov)
    return index
def _merged_node_delay(name, info=None, provider_delays=None,
                       provider_delays_norm=None, url=None, measured_norm=None):
    """统一节点延迟取值，节点列表/策略组/供应商/实时动态节点卡共用同一套，
    避免各处数字不一致。顺序：手动测速缓存（60 秒）→ /proxies 最新记录 →
    供应商 healthCheck 最新记录。名字先精确匹配、再规范化名兜底；
    供应商值带其 healthCheck 地址，指定测速地址时同地址才借用。
    直连与内置出口恒为 0，前端显示 --。"""
    if not name or str(name).upper() in BUILTIN_EXITS:
        return 0
    delay = _measured_delay(name, url)
    if not delay and measured_norm:
        alias = measured_norm.get(_norm_node_name(name))
        if alias and alias != name:
            delay = _measured_delay(alias, url)
    if delay:
        return int(delay)
    delay = _delay_of(info, url)
    if delay:
        return int(delay)
    provider_delays = provider_delays or {}
    candidates = [provider_delays.get(name)]
    if provider_delays_norm:
        candidates.append(provider_delays_norm.get(_norm_node_name(name)))
    for prov in candidates:
        prov_d = prov[0] if isinstance(prov, (list, tuple)) else prov
        prov_url = prov[1] if isinstance(prov, (list, tuple)) and len(prov) > 1 else ""
        if url and prov_url and prov_url != url:
            continue
        if prov_d:
            return int(prov_d)
    return 0
# 供应商延迟派生缓存：以 /providers/proxies 缓存条目（时刻+对象）为键，
# 每秒轻量轮询只查表、不反复扫描全部供应商节点，也不新增请求；
# 新一轮供应商数据为空/失败时保留上次成功表，不覆盖成空。
_provider_delay_table_cache = {"ts": None, "raw": None, "delays": {}, "delays_norm": {}}
_provider_delay_table_lock = threading.Lock()
def _build_provider_delay_table(prov_raw):
    delays = {}
    for pinfo in ((prov_raw or {}).get("providers") or {}).values():
        pinfo = pinfo or {}
        hc_url = str((pinfo.get("healthCheck") or {}).get("url") or "") \
            if isinstance(pinfo.get("healthCheck"), dict) else ""
        for x in pinfo.get("proxies") or []:
            x = x or {}
            name = x.get("name")
            if not name or name in delays:
                continue
            d = _delay_of(x, hc_url or None)
            if d:
                delays[name] = (d, hc_url)
    return delays, _provider_delay_norm_index(delays)
def _provider_delay_table():
    """只读现有供应商缓存的派生延迟表（精确名表 + 规范化名表）。"""
    hit = _api_cache.get("/providers/proxies")
    if not hit:
        with _provider_delay_table_lock:
            return (_provider_delay_table_cache["delays"],
                    _provider_delay_table_cache["delays_norm"])
    ts, prov_raw = hit
    with _provider_delay_table_lock:
        cache = _provider_delay_table_cache
        if cache["raw"] is prov_raw and cache["ts"] == ts:
            return cache["delays"], cache["delays_norm"]
        delays, delays_norm = _build_provider_delay_table(prov_raw)
        if delays or not cache["delays"]:
            cache["delays"], cache["delays_norm"] = delays, delays_norm
        cache["ts"], cache["raw"] = ts, prov_raw
        return cache["delays"], cache["delays_norm"]

GROUP_TYPES = ("Selector", "URLTest", "Fallback", "LoadBalance", "Relay", "Smart")
TYPE_LABEL = {"Selector": "select", "URLTest": "url-test", "Fallback": "fallback",
              "LoadBalance": "load-balance", "Relay": "relay", "Smart": "smart"}
NODE_TYPE_LABEL = {"Vless": "VLESS", "VLESS": "VLESS", "Vmess": "VMess",
                   "VMess": "VMess", "Trojan": "Trojan",
                   "Shadowsocks": "Shadowsocks", "Hysteria2": "Hysteria2",
                   "Hysteria": "Hysteria", "Tuic": "TUIC", "TUIC": "TUIC",
                   "WireGuard": "WireGuard", "Direct": "Direct",
                   "Reject": "Reject", "RejectDrop": "RejectDrop", "AnyTLS": "anytls", "Anytls": "anytls"}
def _node_type_label(raw):
    raw = str(raw or "").strip()
    return NODE_TYPE_LABEL.get(raw, TYPE_LABEL.get(raw, raw))
def _transport_label(info, prov=None):
    """节点传输：优先核心 network/transport，其次 udp/xudp/uot/smux 能力位。"""
    info, prov = info or {}, prov or {}
    for src in (info, prov):
        raw = str(src.get("network") or src.get("transport") or "").strip().lower()
        if raw:
            return raw
    for src in (info, prov):
        if src.get("xudp"): return "xudp"
        if src.get("uot"): return "uot"
        if src.get("udp"): return "udp"
        smux = src.get("smux")
        if isinstance(smux, dict) and smux.get("enabled"): return "smux"
        if smux is True: return "smux"
    return "tcp" if (info or prov) else ""
def _dialer_proxy(info, prov=None):
    """链式代理底层拨号代理：mihomo /proxies 的 dialer-proxy 字段，供应商兜底。"""
    for src in (info or {}, prov or {}):
        v=str(src.get("dialer-proxy") or src.get("dialer_proxy") or "").strip()
        if v: return v
    return ""
def _smart_usage(data):
    """Smart 权重 -> 常用/偶尔/很少。兼容 Name/Rank/Weight 等字段变体，
    按排名三等分（无排名时按权重降序）；只给标签，不下发原始权重。"""
    rows = []
    def add(name, rank=None, weight=None):
        name = str(name or "").strip()
        if not name: return
        try: rank = float(rank) if rank is not None else None
        except Exception: rank = None
        try: weight = float(weight) if weight is not None else None
        except Exception: weight = None
        rows.append({"name": name, "rank": rank, "weight": weight})
    def walk(obj, group_hint=""):
        if isinstance(obj, list):
            for x in obj: walk(x, group_hint)
        elif isinstance(obj, dict):
            name = obj.get("Name") or obj.get("name") or obj.get("proxy") or obj.get("node")
            if name and any(k in obj for k in ("Rank", "rank", "Weight", "weight", "score")):
                add(name, obj.get("Rank", obj.get("rank")),
                    obj.get("Weight", obj.get("weight", obj.get("score"))))
                return
            for k, v in obj.items():
                if isinstance(v, (int, float)) and k not in ("Rank", "rank", "Weight", "weight"):
                    add(k, weight=v)
                elif isinstance(v, (dict, list)):
                    walk(v, str(k))
    walk(data)
    # 同名保留排名靠前/权重较大者
    best = {}
    for r in rows:
        old = best.get(r["name"])
        if old is None or (r["rank"] is not None and (old["rank"] is None or r["rank"] < old["rank"])) \
                or (r["rank"] is None and old["rank"] is None and (r["weight"] or 0) > (old["weight"] or 0)):
            best[r["name"]] = r
    rows = list(best.values())
    if not rows: return {}
    if any(r["rank"] is not None for r in rows):
        rows.sort(key=lambda r: (r["rank"] is None, r["rank"] or 0, -(r["weight"] or 0)))
    else:
        rows.sort(key=lambda r: -(r["weight"] or 0))
    out, n = {}, len(rows)
    for i, r in enumerate(rows):
        out[r["name"]] = "常用" if i < (n + 2) // 3 else ("偶尔" if i < (2 * n + 2) // 3 else "很少")
    return out
def fetch_smart_usage(group):
    from urllib.parse import quote
    data = mihomo_api("GET", "/group/%s/weights" % quote(group, safe=""), timeout=3)
    return _smart_usage(data)
def _read_config_group_order():
    import glob as _glob
    paths = []
    env = os.environ.get("BEACON_MIHOMO_CONFIG")
    if env: paths.append(env)
    paths += [os.path.join(DATA, "mihomo.yaml"), os.path.join(DATA, "config.yaml")]
    paths += sorted(_glob.glob("/etc/openclash/config/*.yaml"))
    paths += sorted(_glob.glob("/etc/openclash/*.yaml"))
    order = []
    for path in paths:
        try:
            lines = open(path, encoding="utf-8", errors="ignore").read().splitlines()
        except Exception:
            continue
        ing = False
        for line in lines:
            if re.match(r"^proxy-groups\s*:", line):
                ing = True; continue
            if ing and re.match(r"^[A-Za-z][\w-]*\s*:", line):
                break
            if not ing:
                continue
            m = re.search(r"\{\s*name:\s*([^,}]+)", line) or \
                re.match(r"\s*-\s+name:\s*[\"\']?([^\"\'\n]+?)[\"\']?\s*$", line)
            if m:
                name = m.group(1).strip().strip("\"'")
                if name and name not in order:
                    order.append(name)
        if order:
            break
    return order

def _refresh_config_order():
    try:
        order = _read_config_group_order()
        hit = _api_cache.get("__cfg_order__")
        if not order and hit:
            order = hit[1]
        _api_cache["__cfg_order__"] = (time.time(), order)
        _api_next_try.pop("__cfg_order__", None)
    except Exception:
        _api_next_try["__cfg_order__"] = time.time() + 30
    finally:
        with _api_refresh_lock:
            _api_refreshing.discard("__cfg_order__")

def _config_group_order():
    """配置顺序快照：请求路径不读文件，过期时后台刷新。"""
    hit = _api_cache.get("__cfg_order__")
    if hit and time.time() - hit[0] < 300:
        return hit[1]
    if _api_next_try.get("__cfg_order__", 0) <= time.time():
        with _api_refresh_lock:
            start = "__cfg_order__" not in _api_refreshing
            if start:
                _api_refreshing.add("__cfg_order__")
        if start:
            threading.Thread(target=_refresh_config_order, daemon=True,
                             name="beacon-config-order").start()
    return hit[1] if hit else []

def live_proxies(data, provider_delays=None, order_hint=None, provider_nodes=None):
    proxies = (data or {}).get("proxies") or {}
    provider_delays = provider_delays or {}
    provider_nodes = provider_nodes or {}
    delay_cfg = load_settings().get("delay_test") or {}
    def group_test_url(name, info):
        if delay_cfg.get("independent") and (delay_cfg.get("group_urls") or {}).get(name):
            return delay_cfg["group_urls"][name]
        if delay_cfg.get("mode") == "panel":
            return delay_cfg.get("url") or ""
        return str(info.get("testUrl") or info.get("test_url") or delay_cfg.get("url") or "")
    provider_delays_norm = _provider_delay_norm_index(provider_delays)
    measured_norm = _measured_norm_index()
    proxies_norm = {}
    for _pn, _pi in proxies.items():
        proxies_norm.setdefault(_norm_node_name(_pn), _pi or {})
    def raw_delay(name, info, url=None):
        # 与实时动态节点卡共用 _merged_node_delay：手动测速缓存 →
        # /proxies 最新记录 → 供应商 healthCheck 最新记录
        return _merged_node_delay(name, info, provider_delays,
                                  provider_delays_norm, url=url,
                                  measured_norm=measured_norm)
    def delay_of(name, seen=None, url=None):
        seen = seen or set()
        if not name or name in seen:
            return 0
        seen = seen | {name}
        info = proxies.get(name)
        if info is None:
            info = proxies_norm.get(_norm_node_name(name)) or {}
        else:
            info = info or {}
        is_group = info.get("type") in GROUP_TYPES or bool(info.get("all"))
        if is_group:
            # 策略组延迟必须等于当前出口在该组测速地址下的最新延迟，
            # 不再优先组自己身上的旧 extra。
            now = info.get("now") or ""
            return delay_of(now, seen, group_test_url(name, info)) if now and now != name else 0
        return int(raw_delay(name, info, url) or 0)
    # 可用/总重算：未知成员不默认算可用。叶子以 alive 字段为准，
    # 缺字段时看供应商节点 alive，再缺看是否有延迟；子策略组看其成员
    # 是否有可用者；查不到的成员（不在 /proxies 也不在供应商）算不可用。
    _alive_cache = {}
    def member_alive(name, seen=None):
        if name in _alive_cache:
            return _alive_cache[name]
        seen = seen or set()
        if name in seen:
            return False
        seen = seen | {name}
        if str(name).upper() in ("DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE"):
            _alive_cache[name] = True
            return True
        info = proxies.get(name)
        prov = provider_nodes.get(name) or {}
        if info is None:
            if "alive" in prov:
                out = bool(prov.get("alive"))
            else:
                out = bool(provider_delays.get(name)
                           or provider_delays_norm.get(_norm_node_name(name))
                           or _measured_delay(name))
            _alive_cache[name] = out
            return out
        info = info or {}
        members = info.get("all") or []
        if info.get("type") in GROUP_TYPES or members:
            if info.get("alive") is False and not members:
                out = False
            else:
                out = any(member_alive(n, seen) for n in members) if members \
                    else bool(info.get("alive"))
        elif "alive" in info:
            out = bool(info.get("alive"))
        elif "alive" in prov:
            out = bool(prov.get("alive"))
        else:
            out = bool(raw_delay(name, info))
        _alive_cache[name] = out
        return out
    def now_node_type(name, seen=None):
        """当前选中项的节点类型：子策略组继续追到实际节点，供应商数据兜底。"""
        seen = seen or set()
        if not name or name in seen:
            return ""
        seen = seen | {name}
        info = proxies.get(name) or {}
        members = info.get("all") or []
        if info.get("type") in GROUP_TYPES or members:
            nxt = info.get("now") or ""
            if nxt and nxt != name:
                resolved = now_node_type(nxt, seen)
                if resolved:
                    return resolved
            return _node_type_label(info.get("type"))
        raw = info.get("type") or (provider_nodes.get(name) or {}).get("type") or ""
        if raw:
            return _node_type_label(raw)
        upper = str(name).upper()
        if upper in ("DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE"):
            return _node_type_label(upper.title().replace("-", ""))
        return ""
    def now_dialer_proxy(name, seen=None):
        """当前出口的链式底层代理：子策略组继续追到实际节点。"""
        seen = seen or set()
        if not name or name in seen:
            return ""
        seen = seen | {name}
        info = proxies.get(name) or {}
        members = info.get("all") or []
        if info.get("type") in GROUP_TYPES or members:
            nxt = info.get("now") or ""
            return now_dialer_proxy(nxt, seen) if nxt and nxt != name else _dialer_proxy(info, provider_nodes.get(name))
        return _dialer_proxy(info, provider_nodes.get(name))
    # 固定分类（v0.8.30）：被其他策略组包含（出现在任一策略组 all 成员里）
    # 算二级策略组，没被包含算一级；全部组可分、不依赖流量。
    # GLOBAL 的 all 含全部代理/组，作引用方会把所有组都打成二级，必须排除；
    # GLOBAL 本身没被其他组包含，归一级（且只在 GLOBAL 模式显示）。
    _group_names = {n for n, i in proxies.items()
                    if (i or {}).get("type") in GROUP_TYPES or (i or {}).get("all")}
    _referenced = set()
    for _n, _i in proxies.items():
        if _n not in _group_names or _n == "GLOBAL":
            continue
        for _m in ((_i or {}).get("all") or []):
            if _m in _group_names and _m != _n:
                _referenced.add(_m)
    groups, nodes = [], {}
    for name, info in proxies.items():
        info = info or {}
        nodes[name] = {"name": name, "type": info.get("type") or "",
                       "type_label": _node_type_label(info.get("type")) if info.get("type") not in GROUP_TYPES else TYPE_LABEL.get(info.get("type") or "", (info.get("type") or "").lower()),
                       "transport": _transport_label(info, provider_nodes.get(name)),
                       "dialer_proxy": _dialer_proxy(info, provider_nodes.get(name)),
                       "icon": info.get("icon") or "",
                       "hidden": bool(info.get("hidden")),
                       "delay": delay_of(name),
                       "delay_history": _merge_delay_history(
                           _delay_history(info),
                           _delay_history(provider_nodes.get(name) or {})),
                       "alive": member_alive(name)}
    for name, info in proxies.items():
        info = info or {}
        if info.get("type") in GROUP_TYPES or info.get("all"):
            now = info.get("now") or ""
            groups.append({"name": name, "type": info.get("type") or "",
                           "type_label": TYPE_LABEL.get(info.get("type") or "", (info.get("type") or "").lower()),
                           "now": now, "now_type": now_node_type(now),
                           "dialer_proxy": _dialer_proxy(info, provider_nodes.get(name)),
                           "now_dialer_proxy": now_dialer_proxy(now),
                           "icon": info.get("icon") or "",
                           "now_icon": (proxies.get(now) or {}).get("icon") or "",
                           "hidden": bool(info.get("hidden")),
                           "level": 2 if name in _referenced else 1,
                           "category": "二级策略组" if name in _referenced else "一级策略组",
                           "fixed": bool(info.get("fixed")), "test_url": group_test_url(name, info),
                           "members": len(info.get("all") or []),
                           "alive": sum(1 for n in (info.get("all") or [])
                                        if member_alive(n)),
                           "delay": delay_of(name),
                           "delay_history": _delay_history(info),
                           "all": [nodes.get(n, {"name": n, "type": (provider_nodes.get(n) or {}).get("type") or "",
                                                  "type_label": _node_type_label((provider_nodes.get(n) or {}).get("type")),
                                                  "transport": _transport_label({}, provider_nodes.get(n)),
                                                  "dialer_proxy": _dialer_proxy({}, provider_nodes.get(n)),
                                                  "icon": "", "hidden": False,
                                                  "delay": delay_of(n, url=group_test_url(name, info)),
                                                  "delay_history": _delay_history(provider_nodes.get(n) or {}),
                                                  "alive": member_alive(n)})
                                   for n in (info.get("all") or [])]})
    hint = _config_group_order() or list(order_hint or [])
    if not hint:
        hint = list((proxies.get("GLOBAL") or {}).get("all") or [])
    if hint:
        pos = {n: i for i, n in enumerate(hint)}
        groups.sort(key=lambda g: pos.get(g["name"], len(pos)))
    # 存活节点卡口径：只算真实叶子节点，按节点名去重（/proxies 与
    # 供应商同名只算一次，供应商独有节点补入）；策略组与 DIRECT/
    # REJECT 等内置出口不算节点。存活以 alive 字段为准，缺字段时
    # 沿用 member_alive 的供应商 alive / 延迟兜底。
    _builtins = {"DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE"}
    _leaf_names = []
    for _n, _i in proxies.items():
        _i = _i or {}
        if _n.upper() in _builtins or _n in _group_names:
            continue
        _leaf_names.append(_n)
    for _n, _i in provider_nodes.items():
        _i = _i or {}
        if _n in proxies or _n.upper() in _builtins \
                or _i.get("type") in GROUP_TYPES:
            continue
        _leaf_names.append(_n)
    _alive_n = sum(1 for _n in _leaf_names if member_alive(_n))
    node_summary = {"alive": _alive_n, "total": len(_leaf_names),
                    "down": len(_leaf_names) - _alive_n}
    return {"groups": groups, "nodes": nodes, "node_summary": node_summary}

def live_providers(data):
    out = []
    measured_norm = _measured_norm_index()
    for name, info in sorted(((data or {}).get("providers") or {}).items()):
        info = info or {}
        sub = info.get("subscriptionInfo") or {}
        vehicle = str(info.get("vehicleType") or "")
        # mihomo 会把策略组合成 Compatible provider 一并返回，不是真供应商
        if vehicle.lower() == "compatible":
            continue
        if vehicle and vehicle.lower() not in ("http", "file") and not (
                sub.get("Total") or sub.get("Expire")):
            continue
        plist = info.get("proxies") or []
        out.append({"name": name, "vehicleType": info.get("vehicleType") or "",
                    "updatedAt": info.get("updatedAt") or "",
                    "healthCheckUrl": str((info.get("healthCheck") or {}).get("url") or "")
                    if isinstance(info.get("healthCheck"), dict) else "",
                    "alive": sum(1 for x in plist if (x or {}).get("alive") is True
                             or ("alive" not in (x or {}) and _delay_of(x, str((info.get("healthCheck") or {}).get("url") or "") if isinstance(info.get("healthCheck"), dict) else ""))),
                    "total_nodes": len(plist),
                    "subscription": {"upload": int(sub.get("Upload") or 0),
                                     "download": int(sub.get("Download") or 0),
                                     "total": int(sub.get("Total") or 0),
                                     "expire": int(sub.get("Expire") or 0)},
                    "proxies": [{"name": (x or {}).get("name") or "",
                                 "type": (x or {}).get("type") or "",
                                 "type_label": _node_type_label((x or {}).get("type")),
                                 "transport": _transport_label(x),
                                 "dialer_proxy": _dialer_proxy(x),
                                 "delay": _merged_node_delay((x or {}).get("name") or "", x, url=str((info.get("healthCheck") or {}).get("url") or "") if isinstance(info.get("healthCheck"), dict) else None, measured_norm=measured_norm),
                                 "delay_history": _delay_history(x or {}),
                                 "alive": bool((x or {}).get("alive")) if "alive" in (x or {}) else bool(_delay_of(x, str((info.get("healthCheck") or {}).get("url") or "") if isinstance(info.get("healthCheck"), dict) else None))}
                                for x in plist]})
    return out

def live_rules(rules_data, providers_data):
    rules = (rules_data or {}).get("rules") or []
    provs = []
    for name, info in sorted(((providers_data or {}).get("providers") or {}).items()):
        info = info or {}
        provs.append({"name": name, "behavior": info.get("behavior") or "",
                      "format": info.get("format") or "",
                      "ruleCount": int(info.get("ruleCount") or 0),
                      "updatedAt": info.get("updatedAt") or "",
                      "vehicleType": info.get("vehicleType") or ""})
    def _hit(r):
        extra = r.get("extra") if isinstance(r.get("extra"), dict) else {}
        try:
            return int(extra.get("hitCount") or r.get("hitCount") or 0)
        except Exception:
            return 0
    return {"count": len(rules), "providers": provs,
            "rules": [{"type": r.get("type") or "", "payload": r.get("payload") or "",
                       "proxy": r.get("proxy") or "", "hitCount": _hit(r)}
                      for r in rules]}

def live_payload(full=False):
    """实时快照立即返回：只读采集线程发布的内存快照与 API 缓存。

    configs/version/memory/providers/proxies/rules 缺失或过期时，
    _cached_api 只启动后台单飞刷新，本函数不做任何同步网络/文件 IO，
    因此 mihomo 慢、挂起或采集锁被占用都不会卡住 /api/live。
    """
    snap = _live  # 原子引用；采集线程随后发布新快照也不影响本次响应
    connections = snap.get("connections") or []
    out = {"ok": bool(_status.get("ok")), "ts": snap.get("ts", 0),
           "connections": connections, "rates": snap.get("rates") or {},
           "group_rates": snap.get("group_rates") or {},
           "uploadTotal": snap.get("uploadTotal", 0),
           "downloadTotal": snap.get("downloadTotal", 0),
           "icons": group_icons(), "stale": []}
    # 规则命中：当前连接快照，按连接数降序（同数按流量）；清空时随策略组一起重算
    agg = {}
    for c in connections:
        key = c.get("rulePayload") or c.get("rule") or "未知"
        cur = agg.setdefault(key, {"key": key, "rule": c.get("rule") or "",
                                   "count": 0, "total": 0, "proxy": 0, "direct": 0})
        cur["count"] += 1; cur["total"] += c.get("total", 0)
        cur["proxy" if c.get("route") == "代理" else "direct"] += c.get("total", 0)
    for cur in agg.values():
        cur["route"] = "代理" if cur["proxy"] >= cur["direct"] else "直连"
    out["rule_hits"] = sorted(agg.values(), key=lambda r: (-r["count"], -r["total"]))
    # 策略组命中与规则命中同一口径：只算当前连接，连接关闭马上减少/消失；
    # 累积流量看历史模式，不再用落盘账本。
    gagg = {}
    for c in connections:
        gkey = str(c.get("group") or "")
        if not gkey:
            continue
        gcur = gagg.setdefault(gkey, {"key": gkey, "rule": "", "count": 0,
                                      "total": 0, "proxy": 0, "direct": 0})
        gcur["count"] += 1; gcur["total"] += c.get("total", 0)
        gcur["proxy" if c.get("route") == "代理" else "direct"] += c.get("total", 0)
    for gcur in gagg.values():
        gcur["route"] = "代理" if gcur["proxy"] >= gcur["direct"] else "直连"
    out["group_hits"] = sorted(gagg.values(), key=lambda r: (-r["count"], -r["total"]))
    nagg = {}
    for c in connections:
        nkey = str(c.get("node") or "")
        if not nkey: continue
        ncur = nagg.setdefault(nkey, {"key": nkey, "count": 0, "total": 0,
                                      "proxy": 0, "direct": 0, "delay": 0})
        ncur["count"] += 1; ncur["total"] += c.get("total", 0)
        ncur["proxy" if c.get("route") == "代理" else "direct"] += c.get("total", 0)
    _phit = _api_cache.get("/proxies")
    _proxies = ((_phit[1] or {}).get("proxies") or {}) if _phit else {}
    # 动态节点延迟与节点列表共用 _merged_node_delay：手动测速缓存 →
    # /proxies 最新记录 → 供应商 healthCheck 最新记录。/proxies 的
    # history 常为空、真延迟在供应商里，此前动态卡没查供应商恒显 --。
    # 供应商延迟走派生缓存表，只读现有缓存、不新增请求，轻量轮询不扫描。
    _prov_delays, _prov_delays_norm = _provider_delay_table()
    _measured_norm = _measured_norm_index()
    _proxies_norm = None
    for ncur in nagg.values():
        ncur["route"] = "代理" if ncur["proxy"] >= ncur["direct"] else "直连"
        _info = _proxies.get(ncur["key"])
        if _info is None:
            if _proxies_norm is None:
                _proxies_norm = {}
                for _pn, _pi in _proxies.items():
                    _proxies_norm.setdefault(_norm_node_name(_pn), _pi or {})
            _info = _proxies_norm.get(_norm_node_name(ncur["key"])) or {}
        ncur["delay"] = _merged_node_delay(
            ncur["key"], _info, _prov_delays, _prov_delays_norm,
            measured_norm=_measured_norm)
    out["node_hits"] = sorted(nagg.values(), key=lambda r: (-r["total"], -r["count"]))
    out["hit_since"] = snap.get("ts", 0)
    out["hit_rules"] = len({(c.get("rule") or "", c.get("rulePayload") or "")
                            for c in connections
                            if c.get("rule") and str(c["rule"]).upper() not in ("MATCH", "FINAL")})

    cfg, stale = _cached_api("/configs", 5)
    if stale: out["stale"].append("configs")
    cfg = cfg or {}
    dns = cfg.get("dns") or {}
    raw_dns = (dns.get("enhanced-mode") or dns.get("enhancedMode")
               or dns.get("mode") or cfg.get("enhanced-mode")
               or cfg.get("dns-mode") or cfg.get("dnsMode") or "")
    if not raw_dns:
        # /configs 未到/未带 dns 时按当前连接目标 IP 推断：198.18.0.0/15 是 Fake-IP 段
        for c in connections:
            ip = str(c.get("destinationIP") or "")
            parts = ip.split(".")
            if len(parts) == 4 and parts[0] == "198" and parts[1] in ("18", "19"):
                raw_dns = "fake-ip"; break
            host = str(c.get("host") or "")
            if host and not ip and any(ch.isalpha() for ch in host):
                # 域名连接无目标IP：Fake-IP模式下mihomo只给域名
                raw_dns = "fake-ip"; break
    dns_mode = {"fake-ip": "Fake-IP", "redir-host": "Redir-Host",
                "normal": "Normal"}.get(str(raw_dns).lower(), str(raw_dns))
    out["configs"] = {"mode": (cfg.get("mode") or "").lower(),
                      "dns_mode": dns_mode,
                      "log_level": cfg.get("log-level") or "",
                      "ipv6": bool(cfg.get("ipv6")), "allow_lan": bool(cfg.get("allow-lan")),
                      "uptime_sec": None, "uptime_source": "",
                      "version": "", "memory_inuse": 0, "memory_oslimit": 0}
    ver, stale = _cached_api("/version", 300)
    if stale: out["stale"].append("version")
    out["configs"]["version"] = str((ver or {}).get("version") or "")
    cfg_ts = (_api_cache.get("/configs") or (None,))[0]
    ver_ts = (_api_cache.get("/version") or (None,))[0]
    up_sec, up_source = _core_uptime(cfg, cfg_ts, ver, ver_ts)
    out["configs"]["uptime_sec"] = up_sec
    out["configs"]["uptime_source"] = up_source
    # /connections 帧本身带 memory（当前内存占用），优先用它，零额外请求；
    # 帧里没有时才走 /memory 流接口后台兜底。
    snap_mem = int(snap.get("memory") or 0)
    if snap_mem:
        out["configs"]["memory_inuse"] = snap_mem
    else:
        mem, stale = _cached_api("/memory", 5)
        if stale: out["stale"].append("memory")
        out["configs"]["memory_inuse"] = int((mem or {}).get("inuse") or 0)
        out["configs"]["memory_oslimit"] = int((mem or {}).get("oslimit") or 0)

    if full:
        prov_raw, stale = _cached_api("/providers/proxies", 30)
        if stale: out["stale"].append("providers")
        out["providers"] = _strip_sensitive(live_providers(prov_raw)) if prov_raw else []
        # 供应商节点延迟合并进策略组（/proxies 的 history 常为空，供应商里有）；
        # 延迟表走派生缓存，与动态节点卡同一份，不再全量时另算一遍
        prov_delays, _prov_delays_norm = _provider_delay_table()
        order_hint, prov_nodes = [], {}
        for pname, pinfo in ((prov_raw or {}).get("providers") or {}).items():
            for x in ((pinfo or {}).get("proxies") or []):
                x = x or {}
                if x.get("name"):
                    cur = prov_nodes.setdefault(x["name"], {"type": x.get("type") or "",
                        "udp": x.get("udp"), "xudp": x.get("xudp"), "uot": x.get("uot"),
                        "network": x.get("network") or "", "transport": x.get("transport") or "",
                        "dialer-proxy": _dialer_proxy(x),
                        "smux": x.get("smux"), "history": [], "extra": {}})
                    if not cur.get("dialer-proxy") and _dialer_proxy(x):
                        cur["dialer-proxy"] = _dialer_proxy(x)
                    cur["history"] = (cur.get("history") or []) + list(x.get("history") or [])
                    for _u, _v in (x.get("extra") or {}).items() if isinstance(x.get("extra"), dict) else []:
                        _h = _v.get("history") if isinstance(_v, dict) else _v
                        cur["extra"].setdefault(_u, {"history": []})["history"] += list(_h or [])
                    if "alive" in x:
                        cur["alive"] = bool(cur.get("alive")) or bool(x.get("alive"))
                if str((pinfo or {}).get("vehicleType") or "").lower() == "compatible" \
                        and x.get("name") and x["name"] not in order_hint:
                    order_hint.append(x["name"])
        pdata, stale = _cached_api("/proxies", 5)
        if stale: out["stale"].append("proxies")
        out["proxies"] = _strip_sensitive(
            live_proxies(pdata, provider_delays=prov_delays, order_hint=order_hint,
                             provider_nodes=prov_nodes)) if pdata else {}
        rd, st1 = _cached_api("/rules", 30)
        pd, st2 = _cached_api("/providers/rules", 30)
        if st1 or st2: out["stale"].append("rules")
        out["rules"] = _strip_sensitive(live_rules(rd, pd)) if (rd or pd) else \
            {"count": 0, "providers": [], "rules": []}
        out["rules_count"] = out["rules"].get("count")
    else:
        # 轻量轮询也带规则数（缓存快照），供左三卡；未到时为 None，前端保留旧值/--
        rd, stale = _cached_api("/rules", 30)
        if stale: out["stale"].append("rules")
        out["rules_count"] = len((rd or {}).get("rules") or []) if rd else None
    return out


def _delay_one(name, url="", group=""):
    """按测速设置测速：核心控制用组 testUrl/供应商 healthCheck，
    面板控制用自定义地址；独立测试时组链接优先。不再一路换地址试到成功。"""
    from urllib.parse import quote
    cfg = load_settings().get("delay_test") or {}
    timeout_ms = _timeout_ms(cfg.get("timeout"))
    norm = _norm_node_name
    def cached_proxies():
        hit = _api_cache.get("/proxies")
        return ((hit[1] or {}).get("proxies") or {}) if hit else {}
    def target_url(nm):
        if cfg.get("independent") and group and (cfg.get("group_urls") or {}).get(group):
            return cfg["group_urls"][group]
        if cfg.get("mode") == "panel":
            return cfg.get("url") or DEFAULT_DELAY_TEST_URL
        if url:
            return url
        info = cached_proxies().get(group or nm) or {}
        return str(info.get("testUrl") or info.get("test_url")
                   or cfg.get("url") or DEFAULT_DELAY_TEST_URL)
    def parse(data, nm=""):
        if isinstance(data, (int, float)) and data:
            return int(data)
        if isinstance(data, dict):
            d = data.get("delay")
            if isinstance(d, (int, float)) and d:
                return int(d)
            vals = {k: int(v) for k, v in data.items()
                    if isinstance(v, (int, float)) and v}
            if nm and nm in vals:
                return vals[nm]
            by_norm = {norm(k): v for k, v in vals.items()}
            if nm and norm(nm) in by_norm:
                return by_norm[norm(nm)]
            # 找不到目标就无结果，绝不拿全组最小值顶替
        return 0
    names, last = [name], None
    tried = set()
    def provider_for(nm):
        hit = _api_cache.get("/providers/proxies")
        providers = ((hit[1] or {}).get("providers") or {}) if hit else {}
        for pname, info in providers.items():
            for x in (info or {}).get("proxies") or []:
                xn = str((x or {}).get("name") or "")
                if xn == nm or norm(xn) == norm(nm):
                    return pname, xn
        return "", nm
    while names:
        nm = names.pop(0)
        if nm in tried:
            continue
        tried.add(nm)
        tu = target_url(nm)
        suffixes = ("&expected=204", "") if "generate_204" in tu else ("",)
        pname, exact = provider_for(nm)
        bases = ["/proxies/%s/delay"]
        if pname:
            bases.append("/providers/proxies/%s/%s/healthcheck" % (quote(pname, safe=""), "%s"))
            nm = exact
        if nm in cached_proxies() and (cached_proxies().get(nm) or {}).get("all"):
            bases.append("/group/%s/delay")
        for base in bases:
            not_found = False
            for suffix in suffixes:
                path = (base % quote(nm, safe="")) + \
                    "?timeout=%d&url=%s%s" % (timeout_ms, quote(tu, safe=""), suffix)
                try:
                    data = mihomo_api("GET", path, timeout=timeout_ms / 1000 + 3)
                except Exception as e:
                    last = e
                    if "404" in str(e):
                        not_found = True
                    elif suffix:
                        # expected=204 校验失败（400/503/超时等）不等于节点不可用：
                        # 同地址去掉 expected 再试一次，避免测速地址返回码不符就误报失败
                        continue
                    break
                delay = parse(data, nm)
                if delay:
                    _remember_measured_delay(name, delay, tu)
                    _remember_measured_delay(nm, delay, tu)
                    _invalidate_api("/proxies")
                    return delay
                last = ValueError("测速无结果")
                if suffix:
                    continue
                break
            if not_found and base.startswith("/proxies"):
                # 404 多为特殊字符/旗帜小字名字与核心不一致：现查核心名单再按规范化名重试，
                # 并刷新供应商名单供下一轮走供应商专属 healthcheck 接口。
                proxies = {}
                for path in ("/proxies", "/providers/proxies"):
                    try:
                        data = mihomo_api("GET", path)
                        _api_cache[path] = (time.time(), data)
                        if path == "/proxies": proxies = (data or {}).get("proxies") or {}
                    except Exception:
                        pass
                hit = [k for k in proxies if norm(k) == norm(nm) and k not in tried]
                if hit:
                    names.append(hit[0])
                    break
                pname2, exact2 = provider_for(nm)
                if pname2 and exact2 not in tried:
                    names.append(exact2)
                    break
            if not not_found:
                break
    raise last if last else ValueError("测速失败")

def _safe_delay(name, url="", group=""):
    try:
        return _delay_one(name, url, group)
    except Exception:
        return 0

def _clear_fixed_after_delay(group):
    """测速后清手动固定，恢复 url-test/fallback/smart 等自身选择机制。
    select 本身就是手动选择、无自动机制可恢复，不清；类型未知时尝试清，
    核心拒绝（400 等）不算测速失败。"""
    if not group:
        return False
    from urllib.parse import quote
    hit = _api_cache.get("/proxies")
    info = (((hit[1] or {}).get("proxies") or {}).get(group) or {}) if hit else {}
    if info.get("type") == "Selector":
        return False
    try:
        mihomo_api("DELETE", "/proxies/" + quote(group, safe=""), timeout=5)
        _invalidate_api("/proxies")
        return True
    except Exception:
        return False

def _close_group_connections(group):
    """切换策略组后只关闭链路含该组的现有连接，迫使应用重连走新出口。
    优先现查 /connections；查不到时退回最近快照。单个关闭失败不影响其余。"""
    from urllib.parse import quote
    ids = []
    try:
        data = mihomo_api("GET", "/connections", timeout=5) or {}
        for conn in data.get("connections") or []:
            chains = conn.get("chains") or []
            # mihomo chains[0] 是出口节点，其后才是策略组链
            if group in chains[1:] and conn.get("id"):
                ids.append(str(conn["id"]))
    except Exception:
        for conn in (_live or {}).get("connections") or []:
            chain = conn.get("chain") or []
            groups = chain[:-1] if len(chain) > 1 else []
            if group in groups and conn.get("id"):
                ids.append(str(conn["id"]))
    return _close_connection_ids(ids)

def _close_connection_ids(ids):
    from urllib.parse import quote
    closed = failed = 0
    for cid in dict.fromkeys(ids):
        try:
            mihomo_api("DELETE", "/connections/" + quote(cid, safe=""), timeout=5)
            closed += 1
        except Exception:
            failed += 1
    return closed, failed

def _close_all_connections():
    """代理模式切换后断全部现有连接，迫使按新模式重连。"""
    ids = []
    try:
        data = mihomo_api("GET", "/connections", timeout=5) or {}
        ids = [str(c["id"]) for c in data.get("connections") or [] if c.get("id")]
    except Exception:
        ids = [str(c["id"]) for c in (_live or {}).get("connections") or [] if c.get("id")]
    return _close_connection_ids(ids)

def live_action(body):
    """实时写操作。用户要求不弹确认、直接执行。"""
    from urllib.parse import quote
    action = str(body.get("action") or "")
    if action == "switch_mode":
        mode = str(body.get("mode") or "").lower()
        if mode not in ("rule", "global", "direct"):
            raise ValueError("模式无效")
        mihomo_api("PATCH", "/configs", {"mode": mode})
        _invalidate_api("/configs")
        # 模式切换基本要求：断全部旧连接，按新模式重连
        closed, close_failed = _close_all_connections()
        return {"ok": True, "mode": mode, "closed_connections": closed,
                "close_failed": close_failed}
    if action == "switch_proxy":
        group, name = str(body.get("group") or ""), str(body.get("name") or "")
        if not group or not name:
            raise ValueError("策略组或节点为空")
        # 手动选择即固定使用该节点（自动组 fixed，select 本身即手动固定）
        mihomo_api("PUT", "/proxies/" + quote(group, safe=""), {"name": name})
        _invalidate_api("/proxies")
        # 基本要求：所有入口共用后端 switch_proxy，切换成功马上断相关旧连接重连；
        # 只关链路含该组的连接，不全关。
        closed, close_failed = _close_group_connections(group)
        return {"ok": True, "group": group, "name": name, "fixed": True,
                "closed_connections": closed, "close_failed": close_failed}
    if action in ("delay", "delay_all"):
        names = [str(body.get("name") or "")] if action == "delay" else \
            [str(x) for x in (body.get("names") or []) if str(x)][:200]
        if not names or not names[0]:
            raise ValueError("节点为空")
        def one(name):
            return _delay_one(name, str(body.get("url") or ""), str(body.get("group") or ""))
        if action == "delay":
            delay = one(names[0])
            group = str(body.get("group") or "")
            cleared = _clear_fixed_after_delay(group)
            # Smart 等测速清固定后核心重新选节点：断相关旧连接走新选择
            closed, close_failed = _close_group_connections(group) if cleared else (0, 0)
            return {"ok": True, "name": names[0], "delay": delay,
                    "fixed_cleared": cleared, "closed_connections": closed,
                    "close_failed": close_failed}
        results = {}
        group = str(body.get("group") or "")
        if group:
            # 整组测速走官方 /group/:name/delay 一次拿全组结果，快且准
            from urllib.parse import quote as _q
            cfg = load_settings().get("delay_test") or {}
            tu = (cfg.get("group_urls") or {}).get(group) if cfg.get("independent") else ""
            tu = tu or (cfg.get("url") if cfg.get("mode") == "panel" else str(body.get("url") or "")) or cfg.get("url") or DEFAULT_DELAY_TEST_URL
            try:
                # 整组接口失败（Smart 组常 404/参数 400）不算全盘失败，
                # 下面 missing 逐个补测；先带 expected，400 去掉重试
                data = None
                for suffix in (("&expected=204", "") if "generate_204" in tu else ("",)):
                    try:
                        data = mihomo_api(
                            "GET", "/group/%s/delay?timeout=%d&url=%s%s"
                            % (_q(group, safe=""), _timeout_ms(cfg.get("timeout")), _q(tu, safe=""), suffix),
                            timeout=12)
                        break
                    except Exception as e:
                        if not suffix:
                            raise
                if isinstance(data, dict):
                    by_norm = {_norm_node_name(k): v for k, v in data.items()}
                    for n in names:
                        v = data.get(n, by_norm.get(_norm_node_name(n)))
                        if isinstance(v, (int, float)) and v:
                            results[n] = int(v)
                            _remember_measured_delay(n, int(v), tu)
            except Exception:
                pass
        missing = [n for n in names if not results.get(n)]
        if missing:
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=8) as ex:
                for name, delay in zip(missing, ex.map(
                        lambda n: _safe_delay(n, str(body.get("url") or ""), group), missing)):
                    results[name] = delay
        # 测速后恢复策略组自身选择机制：整组 delay 接口本身会清 fixed，
        # 逐个补测路径再 DELETE 一次兜底（select 无自动机制，不清）
        cleared = _clear_fixed_after_delay(group)
        _invalidate_api("/proxies")
        closed, close_failed = _close_group_connections(group) if cleared else (0, 0)
        return {"ok": True, "results": results, "fixed_cleared": cleared,
                "closed_connections": closed, "close_failed": close_failed}
    if action == "smart_demote":
        group = str(body.get("group") or "").strip()
        node = str(body.get("node") or "").strip()
        # 1. 参数校验：为空直接拒绝，不发任何请求
        if not group or not node:
            return {"ok": False, "group": group, "node": node, "matched": 0,
                    "demoted": 0, "failed": 0, "errors": [],
                    "error": "策略组或节点为空"}
        # 2. 查询活动连接：查询失败与单条降权失败区分，查询失败不误报成功
        try:
            data = mihomo_api("GET", "/connections", timeout=5)
            if not isinstance(data, dict):
                raise ValueError("连接列表响应格式不正确")
            connections = data.get("connections") or []
            if not isinstance(connections, list):
                raise ValueError("连接列表格式不正确")
        except Exception as e:
            return {"ok": False, "group": group, "node": node, "matched": 0,
                    "demoted": 0, "failed": 0, "errors": [],
                    "error": "查询连接失败：" + str(e)}
        # 3. 精确筛选：出口 chains[0] 为该节点、且该 Smart 组在链路中，
        #    不信任前端传来的连接 id，避免误伤其他策略组/已变化的连接
        ids = []
        for conn in connections:
            if not isinstance(conn, dict):
                continue
            chains = conn.get("chains") or []
            cid = conn.get("id")
            if (isinstance(chains, list) and len(chains) >= 2
                    and chains[0] == node and group in chains[1:] and cid):
                ids.append(str(cid))
        # 4. 连接 ID 去重
        ids = list(dict.fromkeys(ids))
        # 5. 逐条降权，URL 编码防特殊字符破坏路径
        done = failed = 0
        errors = []
        for cid in ids:
            try:
                mihomo_api("DELETE", "/connections/smart/" + quote(cid, safe=""), timeout=5)
                done += 1
            except Exception as e:
                failed += 1
                errors.append({"id": cid, "error": str(e)})
        # 6. 结果反馈：匹配/成功/失败数量与失败明细（最多 10 条）
        return {"ok": failed == 0, "group": group, "node": node,
                "matched": len(ids), "demoted": done, "failed": failed,
                "errors": errors[:10],
                "error": "" if failed == 0 else "部分连接降权失败"}
    if action == "close_conn":
        cid = str(body.get("id") or "")
        if not cid:
            raise ValueError("连接为空")
        mihomo_api("DELETE", "/connections/" + quote(cid, safe=""))
        return {"ok": True, "id": cid}
    if action == "update_provider":
        name = str(body.get("name") or "")
        if not name:
            raise ValueError("供应商为空")
        mihomo_api("PUT", "/providers/proxies/" + quote(name, safe=""), timeout=30)
        _invalidate_api("/providers/proxies"); _invalidate_api("/proxies")
        return {"ok": True, "name": name}
    if action == "update_all_providers":
        try:
            data = mihomo_api("GET", "/providers/proxies", timeout=LIVE_API_TIMEOUT)
            _api_cache["/providers/proxies"] = (time.time(), data)
        except Exception:
            data, _ = _cached_api("/providers/proxies", 10**9)
        names = [n for n, info in ((data or {}).get("providers") or {}).items()
                 if str((info or {}).get("vehicleType") or "").lower() != "compatible"]
        done, failed = [], []
        for n in names:
            try:
                mihomo_api("PUT", "/providers/proxies/" + quote(n, safe=""), timeout=30)
                done.append(n)
            except Exception:
                failed.append(n)
        _invalidate_api("/providers/proxies"); _invalidate_api("/proxies")
        return {"ok": not failed, "updated": done, "failed": failed}
    if action == "update_rule_provider":
        name = str(body.get("name") or "")
        if not name:
            raise ValueError("规则集为空")
        mihomo_api("PUT", "/providers/rules/" + quote(name, safe=""), timeout=30)
        _invalidate_api("/providers/rules"); _invalidate_api("/rules")
        return {"ok": True, "name": name}
    if action == "update_all_rules":
        try:
            data = mihomo_api("GET", "/providers/rules", timeout=LIVE_API_TIMEOUT)
            _api_cache["/providers/rules"] = (time.time(), data)
        except Exception:
            data, _ = _cached_api("/providers/rules", 10**9)
        names = list(((data or {}).get("providers") or {}).keys())
        done, failed = [], []
        for name in names:
            try:
                mihomo_api("PUT", "/providers/rules/" + quote(name, safe=""), timeout=30)
                done.append(name)
            except Exception:
                failed.append(name)
        _invalidate_api("/providers/rules"); _invalidate_api("/rules")
        return {"ok": not failed, "updated": done, "failed": failed}
    raise ValueError("操作不存在")


def collector():
    """优先 WebSocket 推送；断线指数退避，退避期间回退轮询，增量/墓碑逻辑不变。"""
    flush_state = [time.time()]
    failures, next_ws_at = 0, 0.0
    while True:
        s = load_settings()
        key = (s["mihomo_url"], s["secret"])
        if WS_ENABLED and time.time() >= next_ws_at:
            ws = None
            try:
                ws = ws_connect(s)
                got_frame = False
                while True:
                    cur = load_settings()
                    if (cur["mihomo_url"], cur["secret"]) != key:
                        break            # 设置变更，主动重连，不算失败
                    msg = ws.recv_message()
                    if msg is None:
                        _maybe_flush(flush_state); continue
                    _handle_data(json.loads(msg.decode("utf-8")), "WebSocket")
                    if not got_frame:
                        got_frame = True; failures = 0
                        _status.update(ws_failures=0, ws_backoff_sec=0)
                    _maybe_flush(flush_state)
                continue
            except Exception as e:
                failures += 1
                wait = ws_backoff(failures)
                next_ws_at = time.time() + wait
                _status.update(ok=False, mode="轮询回退", ws_failures=failures,
                               ws_backoff_sec=wait,
                               msg="WebSocket 断开，轮询回退（%g 秒后重试）：" % wait + str(e)[:100])
            finally:
                if ws: ws.close()
        # 轮询路径：WS 关闭、退避中、或刚断线时走这里，保证数据不断档
        try:
            _handle_data(fetch_connections(s), "轮询回退" if WS_ENABLED else "轮询")
            if not WS_ENABLED:
                _status.update(ws_failures=0, ws_backoff_sec=0)
        except Exception as e:
            _status.update(ok=False, last_poll=int(time.time()),
                           msg="连接失败：" + str(e)[:120])
        _maybe_flush(flush_state)
        time.sleep(POLL_SEC)

def resolve_range(rng, start=None, end=None, now=None):
    """统一时间范围，返回 [start,end) 小时对齐。today=最近24小时。"""
    now = now or time.time(); cur = int(now // 3600) * 3600
    if rng == "custom" and start is not None and end is not None:
        a, b = int(start) // 3600 * 3600, int(end) // 3600 * 3600
        if b <= a: b = a + 3600
        return a, min(b, a + 366 * 86400)
    if rng in ("3h", "6h", "12h"):
        n = int(rng[:-1]); return cur - (n - 1) * 3600, cur + 3600
    if rng == "7d": return cur - 167 * 3600, cur + 3600
    if rng == "30d": return cur - 719 * 3600, cur + 3600
    return cur - 23 * 3600, cur + 3600


def query_rank(dim, rng, route="all", start=None, end=None):
    a, b = resolve_range(rng, start, end)
    route_sql = " AND route=?" if dim in ROUTE_SPLIT_DIMS and route in ("代理", "直连") else ""
    route_args = [route] if route_sql else []
    if dim in ("domain", "group"):
        # 旧数据读原 dim；新数据从交叉账汇总。两段不重叠，不会重复计。
        part = ("substr(key,1,instr(key,char(31))-1)" if dim == "domain"
                else "substr(key,instr(key,char(31))+1)")
        sql = f"""SELECT key, SUM(up), SUM(down),
            SUM(CASE WHEN route='代理' THEN up+down ELSE 0 END),
            SUM(CASE WHEN route='直连' THEN up+down ELSE 0 END)
            FROM (
              SELECT key, route, up, down FROM hourly
               WHERE dim=? AND hour_ts>=? AND hour_ts<?{route_sql}
              UNION ALL
              SELECT {part} AS key, route, up, down FROM hourly
               WHERE dim=? AND hour_ts>=? AND hour_ts<?{route_sql}
            ) GROUP BY key ORDER BY SUM(up)+SUM(down) DESC"""
        args = [dim, a, b] + route_args + [CROSS_DIM, a, b] + route_args
    else:
        sql = f"""SELECT key, SUM(up), SUM(down),
            SUM(CASE WHEN route='代理' THEN up+down ELSE 0 END),
            SUM(CASE WHEN route='直连' THEN up+down ELSE 0 END)
            FROM hourly WHERE dim=? AND hour_ts>=? AND hour_ts<?{route_sql}
            GROUP BY key ORDER BY SUM(up)+SUM(down) DESC"""
        args = [dim, a, b] + route_args
    c = db()
    try:
        rows = c.execute(sql, args).fetchall()
        top_groups = {}
        if dim == "domain":
            # 域名前图标：该域名流量最大的策略组（只查交叉账）。
            gsql = """SELECT substr(key,1,instr(key,char(31))-1),
                             substr(key,instr(key,char(31))+1),
                             SUM(up)+SUM(down),
                             SUM(CASE WHEN route='代理' THEN up+down ELSE 0 END),
                             SUM(CASE WHEN route='直连' THEN up+down ELSE 0 END)
                      FROM hourly WHERE dim=? AND hour_ts>=? AND hour_ts<?"""
            gargs = [CROSS_DIM, a, b]
            if route in ("代理", "直连"):
                gsql += " AND route=?"; gargs.append(route)
            gsql += " GROUP BY 1,2"
            for dom, grp, total, proxy, direct in c.execute(gsql, gargs):
                cur = top_groups.setdefault(dom, {"top_group": grp, "top_group_total": total or 0,
                                                  "top_group_proxy": proxy or 0,
                                                  "top_group_direct": direct or 0, "group_count": 0})
                cur["group_count"] += 1
                if (total or 0) > cur["top_group_total"]:
                    cur.update(top_group=grp, top_group_total=total or 0,
                               top_group_proxy=proxy or 0, top_group_direct=direct or 0)
    finally: c.close()
    if dim == "region":
        # 旧数据直连未知归中国大陆：按 route 分开查才能拆开合并
        alias = {"中国": "中国大陆", "香港": "中国香港", "台湾": "中国台湾", "澳门": "中国澳门"}
        c = db()
        try:
            rsql = ("SELECT key, route, SUM(up), SUM(down) FROM hourly "
                    "WHERE dim='region' AND hour_ts>=? AND hour_ts<?" + route_sql +
                    " GROUP BY key, route")
            rrows = c.execute(rsql, [a, b] + route_args).fetchall()
        finally: c.close()
        merged = {}
        for k, rt, u, d in rrows:
            k = alias.get(k, k)
            if k == "未知" and rt == "直连":
                k = "中国大陆"
            cur = merged.setdefault(k, [0, 0, 0, 0])
            cur[0] += u or 0; cur[1] += d or 0
            if rt == "代理": cur[2] += (u or 0) + (d or 0)
            elif rt == "直连": cur[3] += (u or 0) + (d or 0)
            else: cur[2] += (u or 0) + (d or 0)
        rows = [(k, *v) for k, v in merged.items()]
        rows.sort(key=lambda r: -(r[1] + r[2]))
    if dim == "device":
        merged = {}
        for k, u, d, p, q in rows:
            k = device_label(k)
            cur = merged.setdefault(k, [0, 0, 0, 0])
            cur[0] += u or 0; cur[1] += d or 0; cur[2] += p or 0; cur[3] += q or 0
        rows = [(k, *v) for k, v in merged.items()]
        rows.sort(key=lambda r: -(r[1] + r[2]))
    out = []
    for k, u, d, p, q in rows:
        row = {"key": k, "up": u or 0, "down": d or 0, "total": (u or 0) + (d or 0),
               "proxy": p or 0, "direct": q or 0}
        if dim == "domain":
            row.update(top_groups.get(k, {"top_group": "", "top_group_total": 0,
                                          "top_group_proxy": 0, "top_group_direct": 0,
                                          "group_count": 0}))
        out.append(row)
    return out

def _provider_node_map(prov_raw=None):
    """供应商 -> 节点名单（只按 /providers/proxies 列表匹配，绝不按节点名前缀）。
    返回 (精确名表, 规范化名表, {供应商: 名单节点数})；同名节点在多个供应商
    名单里时只归第一个（按供应商名排序），避免同一份历史流量重复计。"""
    if prov_raw is None:
        prov_raw, _stale = _cached_api("/providers/proxies", 30)
    exact, norm, totals = {}, {}, {}
    for name, info in sorted(((prov_raw or {}).get("providers") or {}).items()):
        info = info or {}
        sub = info.get("subscriptionInfo") or {}
        vehicle = str(info.get("vehicleType") or "")
        if vehicle.lower() == "compatible":
            continue
        if vehicle and vehicle.lower() not in ("http", "file") and not (
                sub.get("Total") or sub.get("Expire")):
            continue
        plist = info.get("proxies") or []
        totals[name] = len(plist)
        for x in plist:
            node = str((x or {}).get("name") or "")
            if not node:
                continue
            exact.setdefault(node, name)
            norm.setdefault(_norm_node_name(node), name)
    return exact, norm, totals

PROVIDER_USED_NODE_MIN_BYTES = 1024 * 1024  # 用了几个节点：单节点所选时段总量达到 1MB 才计

def query_provider_rank(rng, route="all", start=None, end=None, prov_raw=None):
    """历史供应商排行：拿已有节点历史（dim=node 小时汇总）按当前供应商
    节点列表回算汇总，以前的历史也能找回；不新增采集、不落新账。
    名单里找不到的节点（直连/已下架/手动节点）归「未匹配供应商」置底，
    总量与节点排行对得上；供应商名单取不到时全部归「供应商列表未获取」。
    零用量供应商也列出（total=0）。node_count 是用了几个节点：单节点在
    所选时段总量（上传+下载）达到 1MB 才计，1MB 以下小流量不计个数，
    但其流量仍计入供应商总量。"""
    exact, norm, totals = _provider_node_map(prov_raw)
    agg = {name: {"key": name, "up": 0, "down": 0, "total": 0,
                  "proxy": 0, "direct": 0, "node_count": 0,
                  "provider_nodes": totals[name]} for name in totals}
    unmatched_label = "未匹配供应商" if totals else "供应商列表未获取"
    for r in query_rank("node", rng, route, start, end):
        name = exact.get(r["key"]) or norm.get(_norm_node_name(r["key"]))
        if not name:
            name = unmatched_label
            agg.setdefault(name, {"key": name, "up": 0, "down": 0, "total": 0,
                                  "proxy": 0, "direct": 0, "node_count": 0,
                                  "provider_nodes": 0})
        cur = agg[name]
        cur["up"] += r["up"]; cur["down"] += r["down"]
        cur["total"] += r["total"]; cur["proxy"] += r["proxy"]
        cur["direct"] += r["direct"]
        if r["total"] >= PROVIDER_USED_NODE_MIN_BYTES:
            cur["node_count"] += 1
    rows = sorted(agg.values(),
                  key=lambda r: (r["key"] in ("未匹配供应商", "供应商列表未获取"),
                                 -r["total"], r["key"]))
    return rows


def query_report(period="yesterday", route="all", tz_offset=None, now=None, prov_raw=None):
    """历史报告：默认昨天（完整自然日），可选前天/最近7个完整日/最近30个完整日。
    环比只在报告里：本期与紧邻上一等长完整周期比，上期数据不足标 insufficient。
    最高速率用现有30分钟账（route10）算30分钟平均速率，不新增采集/落账；
    直连（DIRECT）不算节点，节点排行与节点数都排除。"""
    now = now or time.time()
    off = int(tz_offset or 0) * 60
    local_now = now - off
    midnight = int(local_now // 86400) * 86400 + off
    days = {"yesterday": 1, "daybefore": 1, "7d": 7, "30d": 30}.get(period, 1)
    end = midnight - (86400 if period == "daybefore" else 0)
    start = end - days * 86400
    span = end - start
    p_start, p_end = start - span, start
    route_cn = {"proxy": "代理", "direct": "直连"}.get(route, route)
    if route_cn not in ("代理", "直连"):
        route_cn = "all"
    def route_totals(a, b):
        rows = {r["key"]: r for r in query_rank("route", "custom", "all", a, b)}
        pr, qr = rows.get("代理") or {}, rows.get("直连") or {}
        out = {"proxy": pr.get("total", 0), "direct": qr.get("total", 0),
               "proxy_up": pr.get("up", 0), "proxy_down": pr.get("down", 0),
               "direct_up": qr.get("up", 0), "direct_down": qr.get("down", 0)}
        out["total"] = out["proxy"] + out["direct"]
        out["up"] = out["proxy_up"] + out["direct_up"]
        out["down"] = out["proxy_down"] + out["direct_down"]
        if route_cn == "代理":
            out["sel"], out["sel_up"], out["sel_down"] = out["proxy"], out["proxy_up"], out["proxy_down"]
        elif route_cn == "直连":
            out["sel"], out["sel_up"], out["sel_down"] = out["direct"], out["direct_up"], out["direct_down"]
        else:
            out["sel"], out["sel_up"], out["sel_down"] = out["total"], out["up"], out["down"]
        return out
    cur, prev = route_totals(start, end), route_totals(p_start, p_end)
    c = db()
    try:
        earliest = c.execute("SELECT MIN(hour_ts) FROM hourly WHERE dim='route'").fetchone()[0]
        step = 3600 if days <= 1 else 86400
        buckets = [{"ts": start + i * step, "proxy": 0, "direct": 0, "total": 0}
                   for i in range(max(1, span // step))]
        for h, k, u, d in c.execute(
                "SELECT hour_ts,key,SUM(up),SUM(down) FROM hourly "
                "WHERE dim='route' AND hour_ts>=? AND hour_ts<? GROUP BY hour_ts,key",
                (start, end)):
            idx = int((h - start) // step)
            if 0 <= idx < len(buckets) and k in ("代理", "直连"):
                buckets[idx]["proxy" if k == "代理" else "direct"] += (u or 0) + (d or 0)
        for bk in buckets:
            bk["total"] = (bk["proxy"] if route_cn == "代理" else
                           bk["direct"] if route_cn == "直连" else bk["proxy"] + bk["direct"])
        # 上期峰值桶（同粒度），供峰值卡环比
        prev_peak = 0
        p_buckets = [0] * max(1, span // step)
        for h, k, u, d in c.execute(
                "SELECT hour_ts,key,SUM(up),SUM(down) FROM hourly "
                "WHERE dim='route' AND hour_ts>=? AND hour_ts<? GROUP BY hour_ts,key",
                (p_start, p_end)):
            if route_cn != "all" and k != route_cn:
                continue
            idx = int((h - p_start) // step)
            if 0 <= idx < len(p_buckets):
                p_buckets[idx] += (u or 0) + (d or 0)
        prev_peak = max(p_buckets) if p_buckets else 0
        # 最高速率：30分钟账平均速率（字节/秒）
        rate_rows = c.execute(
            "SELECT hour_ts,key,SUM(up),SUM(down) FROM hourly "
            "WHERE dim='route10' AND hour_ts>=? AND hour_ts<? GROUP BY hour_ts,key",
            (start, end)).fetchall()
    finally:
        c.close()
    peak = max(buckets, key=lambda x: x["total"]) if buckets else {"ts": start, "total": 0}
    avg = (sum(b["total"] for b in buckets) / len(buckets)) if buckets else 0
    by_ts = {}
    for h, k, u, d in rate_rows:
        if route_cn != "all" and k != route_cn:
            continue
        cur_r = by_ts.setdefault(h, [0, 0]); cur_r[0] += u or 0; cur_r[1] += d or 0
    peak_up = peak_down = {"rate": 0, "ts": None}
    for h, (u, d) in by_ts.items():
        if u / 1800 > peak_up["rate"]:
            peak_up = {"rate": u / 1800, "ts": h}
        if d / 1800 > peak_down["rate"]:
            peak_down = {"rate": d / 1800, "ts": h}
    insufficient = (not earliest or p_start < earliest or
                    p_start < now - load_settings()["retention_days"] * 86400)
    def rank(dim, limit=6):
        return query_rank(dim, "custom", route_cn, start, end)[:limit]
    def all_rows(dim, a, b):
        rows = query_rank(dim, "custom", route_cn, a, b)
        if dim == "node":
            rows = [r for r in rows if str(r["key"]).upper() not in ("DIRECT", "直连")]
        return rows
    nodes_all = all_rows("node", start, end)
    domains_all = all_rows("domain", start, end)
    devices_all = all_rows("device", start, end)
    groups_all = all_rows("group", start, end)
    regions_all = all_rows("region", start, end)
    providers_all = query_provider_rank("custom", route_cn, start, end, prov_raw)
    # 环比：前天同一项按名称匹配（供应商按当前名单回算前天），只在打开报告时多查
    prev_maps = {}
    for dim in ("node", "group", "domain", "device", "region"):
        prev_maps[dim] = {r["key"]: r["total"] for r in all_rows(dim, p_start, p_end)}
    prev_maps["provider"] = {r["key"]: r["total"] for r in
                             query_provider_rank("custom", route_cn, p_start, p_end, prov_raw)}
    def with_prev(rows, dim):
        pm = prev_maps[dim]
        return [dict(r, prev_total=pm.get(r["key"], 0)) for r in rows]
    def counts_of(nodes, domains, devices, groups):
        return {
            "domains": len([r for r in domains if r["total"] > 0]),
            "domains_proxy": len([r for r in domains if r.get("proxy", 0) > 0]),
            "domains_direct": len([r for r in domains if r.get("direct", 0) > 0]),
            "nodes": len([r for r in nodes if r["total"] >= PROVIDER_USED_NODE_MIN_BYTES]),
            "groups": len([r for r in groups if r["total"] > 0]),
            "devices": len([r for r in devices if r["total"] >= PROVIDER_USED_NODE_MIN_BYTES]),
            "devices_all": len([r for r in devices if r["total"] > 0]),
        }
    prev_counts = counts_of(all_rows("node", p_start, p_end), all_rows("domain", p_start, p_end),
                            all_rows("device", p_start, p_end), all_rows("group", p_start, p_end))
    return {
        "period": period if period in ("yesterday", "daybefore", "7d", "30d") else "yesterday",
        "route": route_cn, "start": start, "end": end,
        "prev_start": p_start, "prev_end": p_end,
        "insufficient": bool(insufficient), "cur": cur, "prev": prev,
        "buckets": buckets, "bucket_step": step, "avg": avg,
        "peak": {"ts": peak["ts"], "total": peak["total"], "prev_total": prev_peak,
                 "share": (peak["total"] / cur["sel"] * 100) if cur["sel"] else 0},
        "peak_rate": {"up": peak_up, "down": peak_down},
        "providers": with_prev(providers_all[:8], "provider"),
        "nodes": with_prev(nodes_all[:6], "node"),
        "groups": with_prev(groups_all[:6], "group"),
        "domains": with_prev(domains_all[:6], "domain"),
        "devices": with_prev(devices_all[:6], "device"),
        "regions": with_prev(regions_all[:6], "region"),
        "counts": counts_of(nodes_all, domains_all, devices_all, groups_all),
        "prev_counts": prev_counts,
    }




def query_chain(path, rng, route="all", start=None, end=None):
    """代理链下一层分布：path 为从最外层组开始的路径列表。
    返回下一层各组/节点流量；只含链记录启用后的数据。"""
    a, b = resolve_range(rng, start, end)
    prefix = CROSS_SEP.join(path)
    sql = """SELECT key, SUM(up), SUM(down),
        SUM(CASE WHEN route='代理' THEN up+down ELSE 0 END),
        SUM(CASE WHEN route='直连' THEN up+down ELSE 0 END)
        FROM hourly WHERE dim='chain' AND hour_ts>=? AND hour_ts<?
          AND (key=? OR substr(key,1,?)=?)"""
    args = [a, b, prefix, len(prefix) + 1, prefix + CROSS_SEP]
    if route in ("代理", "直连"):
        sql += " AND route=?"; args.append(route)
    sql += " GROUP BY key"
    c = db()
    try: rows = c.execute(sql, args).fetchall()
    finally: c.close()
    agg = {}
    for k, u, d, px, qx in rows:
        parts = k.split(CROSS_SEP)
        if len(parts) <= len(path):
            child = None  # 链到此为止（path 本身就是节点）
        else:
            child = parts[len(path)]
        if child is None:
            continue
        cur = agg.setdefault(child, {"key": child, "up": 0, "down": 0, "proxy": 0, "direct": 0,
                                     "leaf": len(parts) == len(path) + 1})
        cur["up"] += u or 0; cur["down"] += d or 0
        cur["proxy"] += px or 0; cur["direct"] += qx or 0
        cur["leaf"] = cur["leaf"] and len(parts) == len(path) + 1
    out = [{**r, "total": r["up"] + r["down"]} for r in agg.values()]
    out.sort(key=lambda r: -r["total"])
    return out

def query_chain_tree(root, rng, route="all", start=None, end=None):
    """整棵代理链树：默认展开全部层级，叶子带域名分布。"""
    a, b = resolve_range(rng, start, end)
    c = db()
    try:
        sql = """SELECT key, SUM(up), SUM(down), SUM(CASE WHEN route='代理' THEN up+down ELSE 0 END), SUM(CASE WHEN route='直连' THEN up+down ELSE 0 END) FROM hourly
            WHERE dim='chain' AND hour_ts>=? AND hour_ts<?
              AND (key=? OR substr(key,1,?)=?)"""
        args = [a, b, root, len(root) + 1, root + CROSS_SEP]
        if route in ("代理", "直连"):
            sql += " AND route=?"; args.append(route)
        sql += " GROUP BY key"
        rows = c.execute(sql, args).fetchall()
        sql2 = """SELECT key, SUM(up), SUM(down) FROM hourly
            WHERE dim='domain_chain' AND hour_ts>=? AND hour_ts<?"""
        args2 = [a, b]
        if route in ("代理", "直连"):
            sql2 += " AND route=?"; args2.append(route)
        sql2 += " GROUP BY key"
        drows = c.execute(sql2, args2).fetchall()
    finally:
        c.close()
    # 域名按完整链路径归到叶子
    dom_by_path = {}
    for k, u, d in drows:
        parts = k.split(CROSS_SEP)
        if len(parts) < 2 or parts[1] != root:
            continue
        dom_by_path.setdefault(CROSS_SEP.join(parts[1:]), []).append(
            {"key": parts[0], "up": u or 0, "down": d or 0, "total": (u or 0) + (d or 0)})
    for v in dom_by_path.values():
        v.sort(key=lambda r: -r["total"])
    root_node = {"key": root, "total": 0, "up": 0, "down": 0, "children": {}, "domains": []}
    traced = 0
    for k, u, d, px, dr in rows:
        parts = k.split(CROSS_SEP)
        total = (u or 0) + (d or 0)
        if len(parts) > 1:
            traced += total
        node = root_node
        for i, name in enumerate(parts[1:], 1):
            node = node["children"].setdefault(
                name, {"key": name, "total": 0, "up": 0, "down": 0, "proxy": 0, "direct": 0, "children": {}, "domains": []})
            node["total"] += total; node["up"] += u or 0; node["down"] += d or 0
            node["proxy"] += px or 0; node["direct"] += dr or 0
            if i == len(parts) - 1:
                node["domains"] = dom_by_path.get(k, [])
    def conv(node):
        kids = [conv(v) for v in node["children"].values()]
        kids.sort(key=lambda r: -r["total"])
        return {"key": node["key"], "total": node["total"], "up": node.get("up", 0), "down": node.get("down", 0),
                "proxy": node.get("proxy", 0), "direct": node.get("direct", 0),
                "leaf": not kids, "children": kids, "domains": node["domains"]}
    tree = conv(root_node)
    return {"tree": tree, "traced": traced}


def query_node_tree(node_name, rng, route="all", start=None, end=None):
    """节点反向详情：节点 -> 经过它的策略组链（反向）-> 域名。"""
    a, b = resolve_range(rng, start, end)
    c = db()
    try:
        sql = """SELECT key, SUM(up), SUM(down), SUM(CASE WHEN route='代理' THEN up+down ELSE 0 END), SUM(CASE WHEN route='直连' THEN up+down ELSE 0 END) FROM hourly
            WHERE dim='chain' AND hour_ts>=? AND hour_ts<?"""
        args = [a, b]
        if route in ("代理", "直连"):
            sql += " AND route=?"; args.append(route)
        sql += " GROUP BY key"
        rows = c.execute(sql, args).fetchall()
        sql2 = """SELECT key, SUM(up), SUM(down) FROM hourly
            WHERE dim='domain_chain' AND hour_ts>=? AND hour_ts<?"""
        args2 = [a, b]
        if route in ("代理", "直连"):
            sql2 += " AND route=?"; args2.append(route)
        sql2 += " GROUP BY key"
        drows = c.execute(sql2, args2).fetchall()
    finally:
        c.close()
    dom_by_path = {}
    for k, u, d in drows:
        parts = k.split(CROSS_SEP)
        if len(parts) < 2 or parts[-1] != node_name:
            continue
        dom_by_path.setdefault(CROSS_SEP.join(parts[1:]), []).append(
            {"key": parts[0], "up": u or 0, "down": d or 0, "total": (u or 0) + (d or 0)})
    for v in dom_by_path.values():
        v.sort(key=lambda r: -r["total"])
    root_node = {"key": node_name, "total": 0, "up": 0, "down": 0, "children": {}, "domains": []}
    traced = 0
    for k, u, d, px, dr in rows:
        parts = k.split(CROSS_SEP)
        if not parts or parts[-1] != node_name:
            continue
        total = (u or 0) + (d or 0)
        traced += total
        rev = list(reversed(parts[:-1]))  # 节点之后的组链反向
        node = root_node
        for i, name in enumerate(rev):
            node = node["children"].setdefault(
                name, {"key": name, "total": 0, "up": 0, "down": 0, "proxy": 0, "direct": 0, "children": {}, "domains": []})
            node["total"] += total; node["up"] += u or 0; node["down"] += d or 0
            node["proxy"] += px or 0; node["direct"] += dr or 0
            if i == len(rev) - 1:
                node["domains"] = dom_by_path.get(k, [])
        if not rev:
            root_node["domains"] = dom_by_path.get(k, [])
    def conv(node):
        kids = [conv(v) for v in node["children"].values()]
        kids.sort(key=lambda r: -r["total"])
        return {"key": node["key"], "total": node["total"], "up": node.get("up", 0), "down": node.get("down", 0),
                "proxy": node.get("proxy", 0), "direct": node.get("direct", 0),
                "leaf": not kids, "children": kids, "domains": node["domains"]}
    return {"tree": conv(root_node), "traced": traced}


def _build_tree(root_name, path_rows, dom_by_path):
    root_node = {"key": root_name, "total": 0, "up": 0, "down": 0, "children": {}, "domains": []}
    traced = 0
    for parts, total, full_key, px, dr, up, down in path_rows:
        traced += total
        node = root_node
        for i, name in enumerate(parts):
            node = node["children"].setdefault(
                name, {"key": name, "total": 0, "up": 0, "down": 0, "proxy": 0, "direct": 0, "children": {}, "domains": []})
            node["total"] += total; node["up"] += up or 0; node["down"] += down or 0
            node["proxy"] += px or 0; node["direct"] += dr or 0
            if i == len(parts) - 1:
                node["domains"] = dom_by_path.get(full_key, [])
    def conv(node):
        kids = [conv(v) for v in node["children"].values()]
        kids.sort(key=lambda r: -r["total"])
        return {"key": node["key"], "total": node["total"], "up": node.get("up", 0), "down": node.get("down", 0),
                "proxy": node.get("proxy", 0), "direct": node.get("direct", 0),
                "leaf": not kids, "children": kids, "domains": node["domains"]}
    return {"tree": conv(root_node), "traced": traced}

def _domains_by_path(a, b, route):
    c = db()
    try:
        sql = """SELECT key, SUM(up), SUM(down) FROM hourly
            WHERE dim='domain_chain' AND hour_ts>=? AND hour_ts<?"""
        args = [a, b]
        if route in ("代理", "直连"):
            sql += " AND route=?"; args.append(route)
        sql += " GROUP BY key"
        rows = c.execute(sql, args).fetchall()
    finally:
        c.close()
    out = {}
    for k, u, d in rows:
        parts = k.split(CROSS_SEP)
        if len(parts) < 2:
            continue
        out.setdefault(CROSS_SEP.join(parts[1:]), []).append(
            {"key": parts[0], "up": u or 0, "down": d or 0, "total": (u or 0) + (d or 0)})
    for v in out.values():
        v.sort(key=lambda r: -r["total"])
    return out

def query_region_tree(region, rng, route="all", start=None, end=None):
    """地区详情：地区 -> 策略组链 -> 节点 -> 域名。"""
    a, b = resolve_range(rng, start, end)
    c = db()
    try:
        sql = """SELECT key, route, SUM(up), SUM(down) FROM hourly
            WHERE dim='region_chain' AND hour_ts>=? AND hour_ts<?"""
        args = [a, b]
        if route in ("代理", "直连"):
            sql += " AND route=?"; args.append(route)
        sql += " GROUP BY key, route"
        rows = c.execute(sql, args).fetchall()
    finally:
        c.close()
    path_rows = []
    for k, rt, u, d in rows:
        parts = k.split(CROSS_SEP)
        alias = {"中国": "中国大陆", "香港": "中国香港", "台湾": "中国台湾", "澳门": "中国澳门"}
        eff = alias.get(parts[0], parts[0]) if parts else ""
        if eff == "未知" and rt == "直连":
            eff = "中国大陆"  # 旧数据直连未知归中国大陆
        if len(parts) < 2 or eff != region:
            continue
        total = (u or 0) + (d or 0)
        path_rows.append((parts[1:], total, CROSS_SEP.join(parts[1:]),
                          total if rt == "代理" else 0,
                          total if rt == "直连" else 0, u or 0, d or 0))
    # 域名按地区限定，避免同一链在其他地区的域名混入
    c = db()
    try:
        sql = """SELECT key, route, SUM(up), SUM(down) FROM hourly
            WHERE dim='region_domain_chain' AND hour_ts>=? AND hour_ts<?"""
        args = [a, b]
        if route in ("代理", "直连"):
            sql += " AND route=?"; args.append(route)
        sql += " GROUP BY key, route"
        drows = c.execute(sql, args).fetchall()
    finally:
        c.close()
    alias = {"中国": "中国大陆", "香港": "中国香港", "台湾": "中国台湾", "澳门": "中国澳门"}
    dom_by_path = {}
    for k, rt, u, d in drows:
        parts = k.split(CROSS_SEP)
        eff = alias.get(parts[0], parts[0]) if parts else ""
        if eff == "未知" and rt == "直连":
            eff = "中国大陆"
        if len(parts) < 3 or eff != region:
            continue
        dom_by_path.setdefault(CROSS_SEP.join(parts[2:]), []).append(
            {"key": parts[1], "up": u or 0, "down": d or 0, "total": (u or 0) + (d or 0)})
    for v in dom_by_path.values():
        v.sort(key=lambda r: -r["total"])
    return _build_tree(region, path_rows, dom_by_path)

def query_time_tree(start_ts, end_ts, route="all", label="时段"):
    """时段详情（热力格/柱子）：时段 -> 策略组链 -> 节点 -> 域名。"""
    a, b = int(start_ts), int(end_ts)
    c = db()
    try:
        sql = """SELECT key, SUM(up), SUM(down), SUM(CASE WHEN route='代理' THEN up+down ELSE 0 END), SUM(CASE WHEN route='直连' THEN up+down ELSE 0 END) FROM hourly
            WHERE dim='chain' AND hour_ts>=? AND hour_ts<?"""
        args = [a, b]
        if route in ("代理", "直连"):
            sql += " AND route=?"; args.append(route)
        sql += " GROUP BY key"
        rows = c.execute(sql, args).fetchall()
    finally:
        c.close()
    path_rows = [(k.split(CROSS_SEP), (u or 0) + (d or 0), k, px or 0, dr or 0, u or 0, d or 0) for k, u, d, px, dr in rows]
    return _build_tree(label, path_rows, _domains_by_path(a, b, route))


def query_domain_tree(domain, rng, route="all", start=None, end=None):
    """主域名详情：域名 -> 策略组链 -> 节点。"""
    a, b = resolve_range(rng, start, end)
    c = db()
    try:
        sql = """SELECT key, SUM(up), SUM(down),
            SUM(CASE WHEN route='代理' THEN up+down ELSE 0 END),
            SUM(CASE WHEN route='直连' THEN up+down ELSE 0 END) FROM hourly
            WHERE dim='domain_chain' AND hour_ts>=? AND hour_ts<?"""
        args = [a, b]
        if route in ("代理", "直连"):
            sql += " AND route=?"; args.append(route)
        sql += " GROUP BY key"
        rows = c.execute(sql, args).fetchall()
    finally:
        c.close()
    path_rows = []
    for k, u, d, px, dr in rows:
        parts = k.split(CROSS_SEP)
        if len(parts) < 2 or parts[0] != domain:
            continue
        path_rows.append((parts[1:], (u or 0) + (d or 0), CROSS_SEP.join(parts[1:]), px or 0, dr or 0, u or 0, d or 0))
    return _build_tree(domain, path_rows, {})


def query_device_tree(device, rng, route="all", start=None, end=None):
    """设备详情：设备 -> 代理/直连 -> 策略组（末级），不要域名。
    数据来自 device_group 交叉账，启用后开始统计。"""
    a, b = resolve_range(rng, start, end)
    c = db()
    try:
        sql = """SELECT key, SUM(up), SUM(down),
            SUM(CASE WHEN route='代理' THEN up+down ELSE 0 END),
            SUM(CASE WHEN route='直连' THEN up+down ELSE 0 END)
            FROM hourly WHERE dim='device_group' AND hour_ts>=? AND hour_ts<?"""
        args = [a, b]
        if route in ("代理", "直连"):
            sql += " AND route=?"; args.append(route)
        sql += " GROUP BY key"
        rows = c.execute(sql, args).fetchall()
    finally:
        c.close()
    path_rows = []
    for k, u, d, px, dr in rows:
        parts = k.split(CROSS_SEP)
        if len(parts) < 3 or device_label(parts[0]) != device:
            continue
        path_rows.append((parts[1:3], (u or 0) + (d or 0), k, px or 0, dr or 0, u or 0, d or 0))
    return _build_tree(device, path_rows, {})



# ---- 超级导图：复用已有交叉账拼多维关系图，打开时一次查询、播放本地完成 ----
SUPER_NODE_CAPS = {"device": 12, "domain": 30, "rule": 20, "group": 26,
                   "subgroup": 22, "node": 26, "region": 16}
SUPER_EDGE_CAP = 340

def _super_range(range_name, now=None):
    """昨天=本地自然日 00:00-24:00；today=最近24小时；7d=最近7天。"""
    now = now or time.time()
    if range_name == "yesterday":
        local = datetime.fromtimestamp(now).replace(hour=0, minute=0, second=0, microsecond=0)
        end = int(local.timestamp()); return end - 86400, end
    cur = int(now // 3600) * 3600
    if range_name == "7d":
        return cur - 167 * 3600, cur + 3600
    return cur - 23 * 3600, cur + 3600

_SUPER_CACHE = {}
def query_super_map(range_name="yesterday", now=None):
    # 历史结果缓存：昨天数据不变缓存1小时，今天/7天缓存5分钟，切换不等重算
    import time as _t
    ttl = 3600 if range_name == "yesterday" else 300
    hit = _SUPER_CACHE.get(range_name)
    if hit and now is None and _t.time() - hit[0] < ttl:
        return hit[1]
    result = _query_super_map_uncached(range_name, now=now)
    if now is None:
        _SUPER_CACHE[range_name] = (_t.time(), result)
    return result

def _query_super_map_uncached(range_name="yesterday", now=None):
    """历史超级导图数据：节点/航线/逐时帧一次返回，前端播放不反复查路由器。

    完整路径账 full_path（v0.8.21 起记录）一条含设备/域名/规则/地区/完整策略链，
    可生成七维度全部21组直接关联；旧时段继续用已有交叉账保留原11组：
    region_domain_chain、device_group、device_domain、rule_group（v0.8.14 起）。
    更旧数据缺 region_domain_chain 时退回 domain_chain，再缺退回 chain。
    节点按类型限量、航线限量，避免浏览器渲染几千域名卡死。
    """
    if range_name not in ("yesterday", "today", "7d"):
        range_name = "yesterday"
    a, b = _super_range(range_name, now)
    bucket = 3600 if b - a <= 48 * 3600 else 6 * 3600
    frame_count = max(1, (b - a) // bucket)
    dims = ("region_domain_chain", "domain_chain", "chain", "device_group", "device_domain", "rule_group", "full_path")
    c = db()
    try:
        rows = c.execute(
            """SELECT hour_ts, dim, key, route, SUM(up), SUM(down) FROM hourly
               WHERE dim IN (?,?,?,?,?,?,?) AND hour_ts>=? AND hour_ts<?
               GROUP BY hour_ts, dim, key, route""",
            (*dims, a, b)).fetchall()
        device_domain_since = c.execute(
            "SELECT MIN(hour_ts) FROM hourly WHERE dim='device_domain'").fetchone()[0]
        full_path_since = c.execute(
            "SELECT MIN(hour_ts) FROM hourly WHERE dim='full_path'").fetchone()[0]
    finally:
        c.close()
    present = {r[1] for r in rows}
    path_dim = "region_domain_chain" if "region_domain_chain" in present else \
        "domain_chain" if "domain_chain" in present else "chain"
    # 整体流量只取一本主路径账（无主账时取完整路径账），在节点限量前统计，避免七维度重复计数。
    overall_dim = path_dim if path_dim in present else "full_path" if "full_path" in present else None
    frame_totals = [0] * frame_count
    total_traffic = 0
    for hour, dim, key, route, up, down in rows:
        if dim != overall_dim:
            continue
        total = (up or 0) + (down or 0)
        if not total:
            continue
        frame = min(frame_count - 1, max(0, int((hour - a) // bucket)))
        frame_totals[frame] += total
        total_traffic += total
    nodes, edges = {}, {}

    def node_id(kind, name):
        return kind + ":" + str(name)

    def add_node(kind, name, total, route, frame, count_total=True):
        name = str(name or "未知")
        nid = node_id(kind, name)
        cur = nodes.setdefault(nid, {"id": nid, "type": kind, "name": name,
                                     "total": 0, "proxy": 0, "direct": 0, "frames": {}})
        if count_total and total:
            cur["total"] += total
            if route in ("代理", "直连"):
                cur["proxy" if route == "代理" else "direct"] += total
            cur["frames"][frame] = cur["frames"].get(frame, 0) + total
        return nid

    def add_edge(left, right, total, route, frame):
        if not left or not right or left == right or not total:
            return
        key = tuple(sorted((left, right)))
        cur = edges.setdefault(key, {"a": key[0], "b": key[1], "total": 0,
                                     "proxy": 0, "direct": 0, "frames": {}})
        cur["total"] += total
        if route in ("代理", "直连"):
            cur["proxy" if route == "代理" else "direct"] += total
        cur["frames"][frame] = cur["frames"].get(frame, 0) + total

    def chain_ids(chain, total, route, frame):
        ids = []
        for i, name in enumerate(chain):
            if i == len(chain) - 1 and len(chain) > 1:
                kind = "node"
            elif i == 0:
                kind = "group"
            elif i == len(chain) - 1:
                kind = "node"
            else:
                kind = "subgroup"
            ids.append(add_node(kind, name, total, route, frame))
        return ids

    # 先处理主路径账，节点总量以此为准，避免多本账重复计。
    for hour, dim, key, route, up, down in rows:
        if dim != path_dim:
            continue
        total = (up or 0) + (down or 0)
        if not total:
            continue
        frame = min(frame_count - 1, max(0, int((hour - a) // bucket)))
        parts = key.split(CROSS_SEP)
        region_id = domain_id = None
        if dim == "region_domain_chain":
            if len(parts) < 3:
                continue
            alias = {"中国": "中国大陆", "香港": "中国香港", "台湾": "中国台湾", "澳门": "中国澳门"}
            region = alias.get(parts[0], parts[0])
            if region == "未知" and route == "直连":
                region = "中国大陆"
            region_id = add_node("region", region, total, route, frame)
            domain_id = add_node("domain", parts[1], total, route, frame)
            chain = parts[2:]
        elif dim == "domain_chain":
            if len(parts) < 2:
                continue
            domain_id = add_node("domain", parts[0], total, route, frame)
            chain = parts[1:]
        else:
            chain = parts
        ids = chain_ids(chain, total, route, frame)
        if not ids:
            continue
        pairs = []
        if region_id and domain_id:
            pairs.append((region_id, domain_id))
        if domain_id:
            pairs += [(domain_id, ids[0]), (domain_id, ids[-1])]
        if region_id:
            pairs += [(region_id, ids[0]), (region_id, ids[-1])]
        pairs += list(zip(ids, ids[1:]))
        pairs += [(gid, ids[-1]) for gid in ids[:-1]]
        # 同一连接路径里顺序边与组->叶子边可能重合，只计一次。
        for left, right in {tuple(sorted(x)) for x in pairs}:
            add_edge(left, right, total, route, frame)

    # 设备/规则只补自身总量与到一级策略组的边；组总量已有主账时不重复加。
    for hour, dim, key, route, up, down in rows:
        if dim not in ("device_group", "rule_group"):
            continue
        total = (up or 0) + (down or 0)
        if not total:
            continue
        frame = min(frame_count - 1, max(0, int((hour - a) // bucket)))
        parts = key.split(CROSS_SEP)
        if dim == "device_group":
            if len(parts) < 3:
                continue
            left = add_node("device", device_label(parts[0]), total, route, frame)
            group = parts[2]
        else:
            if len(parts) < 2:
                continue
            left = add_node("rule", parts[0], total, route, frame)
            group = parts[1]
        gid = node_id("group", group)
        group_is_new = gid not in nodes
        gid = add_node("group", group, total if group_is_new else 0,
                       route, frame, count_total=group_is_new)
        add_edge(left, gid, total, route, frame)

    # 设备×主域名只补直接边；设备/域名总量已由主账与 device_group 计入，避免重复加。
    for hour, dim, key, route, up, down in rows:
        if dim != "device_domain":
            continue
        total = (up or 0) + (down or 0)
        if not total:
            continue
        frame = min(frame_count - 1, max(0, int((hour - a) // bucket)))
        parts = key.split(CROSS_SEP)
        if len(parts) < 2:
            continue
        device_id = node_id("device", device_label(parts[0]))
        domain_id = node_id("domain", parts[1])
        device_is_new = device_id not in nodes
        domain_is_new = domain_id not in nodes
        device_id = add_node("device", device_label(parts[0]), total if device_is_new else 0,
                             route, frame, count_total=device_is_new)
        domain_id = add_node("domain", parts[1], total if domain_is_new else 0,
                             route, frame, count_total=domain_is_new)
        add_edge(device_id, domain_id, total, route, frame)

    # 完整路径账补齐全部21组。旧账已有的11组不重复加；只合并缺失类型对，
    # 混合时段因此旧关联覆盖全时段、新关联从部署后积累。无旧账时节点总量取完整账。
    full_nodes, full_edges = {}, {}
    def full_node(kind, name, total, route, frame):
        nid = node_id(kind, str(name or "未知"))
        cur = full_nodes.setdefault(nid, {"id": nid, "type": kind, "name": str(name or "未知"),
                                          "total": 0, "proxy": 0, "direct": 0, "frames": {}})
        cur["total"] += total
        if route in ("代理", "直连"):
            cur["proxy" if route == "代理" else "direct"] += total
        cur["frames"][frame] = cur["frames"].get(frame, 0) + total
        return nid
    for hour, dim, key, route, up, down in rows:
        if dim != "full_path":
            continue
        total = (up or 0) + (down or 0)
        if not total:
            continue
        frame = min(frame_count - 1, max(0, int((hour - a) // bucket)))
        parts = key.split(CROSS_SEP)
        if len(parts) < 5:
            continue
        device, domain, rule, region, chain = parts[0], parts[1], parts[2], parts[3], parts[4:]
        alias = {"中国": "中国大陆", "香港": "中国香港", "台湾": "中国台湾", "澳门": "中国澳门"}
        region = alias.get(region, region)
        if region == "未知" and route == "直连":
            region = "中国大陆"
        entities = [("device", device_label(device)), ("domain", domain), ("rule", rule), ("region", region)]
        for i, name in enumerate(chain):
            kind = "node" if i == len(chain) - 1 else "group" if i == 0 else "subgroup"
            entities.append((kind, name))
        ids = [(kind, full_node(kind, name, total, route, frame)) for kind, name in entities]
        seen_pairs = set()
        for i in range(len(ids)):
            for j in range(i + 1, len(ids)):
                if ids[i][0] == ids[j][0]:
                    continue
                pair = tuple(sorted((ids[i][1], ids[j][1])))
                if pair in seen_pairs:
                    continue
                seen_pairs.add(pair)
                cur = full_edges.setdefault(pair, {"a": pair[0], "b": pair[1], "total": 0,
                                                   "proxy": 0, "direct": 0, "frames": {}})
                cur["total"] += total
                if route in ("代理", "直连"):
                    cur["proxy" if route == "代理" else "direct"] += total
                cur["frames"][frame] = cur["frames"].get(frame, 0) + total
    for nid, fn in full_nodes.items():
        if nid not in nodes:
            nodes[nid] = fn
    existing_type_pairs = {frozenset((nodes[e["a"]]["type"], nodes[e["b"]]["type"]))
                           for e in edges.values() if e["a"] in nodes and e["b"] in nodes}
    for pair, fe in full_edges.items():
        type_pair = frozenset((full_nodes[pair[0]]["type"], full_nodes[pair[1]]["type"]))
        if type_pair not in existing_type_pairs and pair not in edges:
            edges[pair] = fe

    kept = {}
    truncated = {}
    by_type = {}
    for n in nodes.values():
        by_type.setdefault(n["type"], []).append(n)
    for kind, arr in by_type.items():
        arr.sort(key=lambda x: -x["total"])
        cap = SUPER_NODE_CAPS.get(kind, 20)
        truncated[kind] = max(0, len(arr) - cap)
        for n in arr[:cap]:
            kept[n["id"]] = n
    edge_rows = [e for e in edges.values() if e["a"] in kept and e["b"] in kept]
    edge_rows.sort(key=lambda x: -x["total"])
    truncated_edges = max(0, len(edge_rows) - SUPER_EDGE_CAP)
    edge_rows = edge_rows[:SUPER_EDGE_CAP]
    # 只保留仍有航线或本身流量靠前的孤立节点，避免满屏无关联卡片。
    linked = set()
    for e in edge_rows:
        linked.add(e["a"]); linked.add(e["b"])
    node_rows = [n for n in kept.values() if n["id"] in linked or n["total"] > 0]
    node_rows.sort(key=lambda x: (x["type"], -x["total"]))
    for n in node_rows:
        n["frames"] = {str(k): v for k, v in sorted(n["frames"].items())}
    for e in edge_rows:
        e["frames"] = {str(k): v for k, v in sorted(e["frames"].items())}
    return {"range": range_name, "start": a, "end": b, "bucket": bucket,
            "frames": [{"ts": a + i * bucket} for i in range(frame_count)],
            "nodes": node_rows, "edges": edge_rows, "icons": group_icons(),
            "meta": {"path_dim": path_dim, "rule_history": "rule_group" in present,
                     "device_domain_history": device_domain_since is not None and device_domain_since <= a,
                     "device_domain_since": device_domain_since,
                     "full_path_history": full_path_since is not None and full_path_since <= a,
                     "full_path_since": full_path_since,
                     "total_traffic": total_traffic, "frame_totals": frame_totals,
                     "truncated": truncated, "truncated_edges": truncated_edges,
                     "node_cap": sum(SUPER_NODE_CAPS.values()), "edge_cap": SUPER_EDGE_CAP}}

def query_trend(rng, now=None, start=None, end=None, hourly=False, tz_offset=None):
    """24h/自定义<=48h 按小时；7d/30d 按天。hourly=True 供热力图（24/168/180格）。"""
    a, b = resolve_range(rng, start, end, now)
    if tz_offset is not None and rng in ("7d", "30d"):
        # 趋势/热力图对齐自然日：7天=最近7个自然日，30天=最近30个自然日
        off = int(tz_offset) * 60
        local_now = (now or time.time()) - off
        midnight = int(local_now // 86400) * 86400 + off
        days = 7 if rng == "7d" else 30
        a, b = midnight - (days - 1) * 86400, midnight + 86400
    span = b - a
    if not hourly and rng in ("3h", "6h", "12h"):
        step = 1800
        count = max(1, span // step)
        c = db()
        try:
            rows = c.execute("""SELECT hour_ts, key, SUM(up), SUM(down) FROM hourly
                WHERE dim='route10' AND hour_ts>=? AND hour_ts<? GROUP BY hour_ts, key""", (a, b)).fetchall()
        finally: c.close()
        buckets = [{"ts": a + i * step, "span": 0, "代理": 0, "直连": 0} for i in range(count)]
        for h, k, u, d in rows:
            idx = int((h - a) // step)
            if 0 <= idx < count and k in ("代理", "直连"):
                buckets[idx][k] += (u or 0) + (d or 0)
        return buckets
    if hourly:
        # 热力图：24h=24格、7天=168格(1h/格)、30天=180格(4h/格)，格数相近不拥挤
        step = 3600 if span <= 168 * 3600 else 4 * 3600 if span <= 720 * 3600 else 12 * 3600 if span <= 2160 * 3600 else 86400
    else:
        step = 3600 if span <= 48 * 3600 else 86400
    count = max(1, span // step)
    c = db()
    try:
        rows = c.execute("""SELECT hour_ts, key, SUM(up), SUM(down) FROM hourly
            WHERE dim='route' AND hour_ts>=? AND hour_ts<? GROUP BY hour_ts, key""", (a, b)).fetchall()
    finally: c.close()
    buckets = [{"ts": a + i * step, "span": step // 3600, "代理": 0, "直连": 0} for i in range(count)]
    for h, k, u, d in rows:
        idx = int((h - a) // step)
        if 0 <= idx < count and k in ("代理", "直连"):
            buckets[idx][k] += (u or 0) + (d or 0)
    return buckets

def query_heatmap(rng, start=None, end=None, now=None, tz_offset=None):
    if rng in ("3h", "6h", "12h"):
        rng = "today"  # 小于24小时时热力图仍显示24小时
    return query_trend(rng, now=now, start=start, end=end, hourly=True, tz_offset=tz_offset)

# ---- 策略组图标：读 mihomo /proxies 的 icon 字段，缓存 5 分钟 ----
_icons_cache = (0, {})
def group_icons():
    """图标快照：只从已缓存的 /proxies 派生，请求路径不做网络 IO。

    缓存缺失/过期时启动后台单飞刷新并立即返回旧图标（或空），
    下一轮轮询即可拿到新图标，不会拖住 /api/live 或历史接口。
    """
    global _icons_cache
    if time.time() - _icons_cache[0] < 300 and _icons_cache[1]:
        return _icons_cache[1]
    data, stale = _cached_api("/proxies", 300)
    if data:
        icons = {}
        for name, info in ((data or {}).get("proxies") or {}).items():
            icon = (info or {}).get("icon") or ""
            if icon:
                icons[name] = icon
        if icons or not _icons_cache[1]:
            _icons_cache = (time.time(), icons)
    return _icons_cache[1]

_icon_bytes_cache = {}
_ICON_MAX_BYTES = 4 * 1024 * 1024  # 图标完整读取上限；超限宁可不显示，绝不截断成半截

def _icon_url_blocked(url):
    """图标抓取防内网探测：解析主机全部地址，任一为回环/私有/链路本地/
    保留/组播/未指定即拒绝；解析失败也拒绝。重定向逐跳同样校验。"""
    try:
        u = urlparse(url)
        if u.scheme not in ("http", "https") or not u.hostname:
            return True
        port = u.port or (443 if u.scheme == "https" else 80)
        infos = socket.getaddrinfo(u.hostname, port, proto=socket.IPPROTO_TCP)
    except Exception:
        return True
    if not infos:
        return True
    for info in infos:
        try:
            ip = ipaddress.ip_address(info[4][0])
        except Exception:
            return True
        if (ip.is_loopback or ip.is_private or ip.is_link_local
                or ip.is_reserved or ip.is_multicast or ip.is_unspecified):
            return True
    return False

class _IconRedirectHandler(urllib.request.HTTPRedirectHandler):
    """重定向逐跳校验目标，跳到内网地址直接拒绝。"""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if _icon_url_blocked(newurl):
            raise urllib.error.HTTPError(newurl, code, "图标重定向到内网地址已拒绝", headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, newurl)
def icon_bytes(name):
    url = group_icons().get(name, "")
    if not url: return None, None
    if url in _icon_bytes_cache: return _icon_bytes_cache[url]
    try:
        if url.startswith("data:image/"):
            head, b64 = url.split(",", 1)
            import base64 as _b64
            data, ct = _b64.b64decode(b64), head[5:].split(";")[0]
            if not ct.startswith("image/") or len(data) > _ICON_MAX_BYTES:
                return None, None
        elif url.startswith(("http://", "https://")):
            if _icon_url_blocked(url):
                return None, None
            req = urllib.request.Request(url, headers={"User-Agent": "Beacon/" + VERSION})
            opener = urllib.request.build_opener(_IconRedirectHandler)
            with opener.open(req, timeout=6) as r:
                ct = (r.headers.get_content_type() or "")
                if not ct.startswith("image/"): return None, None
                try:
                    declared = int(r.headers.get("Content-Length") or -1)
                except (TypeError, ValueError):
                    declared = -1
                if declared > _ICON_MAX_BYTES: return None, None
                chunks, total = [], 0
                while True:
                    chunk = r.read(64 * 1024)
                    if not chunk: break
                    total += len(chunk)
                    if total > _ICON_MAX_BYTES: return None, None
                    chunks.append(chunk)
                data = b"".join(chunks)
                if declared >= 0 and len(data) != declared: return None, None
        else:
            return None, None
    except Exception:
        return None, None
    if not data: return None, None
    if len(_icon_bytes_cache) > 200: _icon_bytes_cache.clear()
    _icon_bytes_cache[url] = (data, ct)  # 只缓存完整图
    return data, ct

_HTML_RAW = open(os.path.join(os.path.dirname(__file__), "index.html"), encoding="utf-8").read() \
    if os.path.exists(os.path.join(os.path.dirname(__file__), "index.html")) else "<h1>Beacon</h1>"
HTML = _HTML_RAW.replace("__BEACON_VERSION__", VERSION)
HTML_ETAG = '"' + hashlib.sha256((VERSION + "\0" + HTML).encode()).hexdigest() + '"'
WORLD_ETAG = '"' + hashlib.sha256((VERSION + "\0world").encode()).hexdigest() + '"'

def _db_rows_cached():
    """状态行数缓存10秒：页面定时刷新状态不每次全表 COUNT。"""
    now = time.time()
    with _status_rows_lock:
        if now - _status_rows_cache[0] < 10:
            return _status_rows_cache[1]
    c = db()
    try:
        rows_n = c.execute("SELECT COUNT(*) FROM hourly").fetchone()[0]
    finally:
        c.close()
    with _status_rows_lock:
        _status_rows_cache[0] = now; _status_rows_cache[1] = rows_n
    return rows_n

def _content_length(raw):
    """解析 Content-Length：缺失为0，负数/非数字返回 None（拒绝）。"""
    if raw is None or str(raw).strip() == "":
        return 0
    try:
        n = int(str(raw).strip())
    except Exception:
        return None
    return n if n >= 0 else None

_HTTP_SEMAPHORE = threading.BoundedSemaphore(16)  # 同时最多16个请求线程，超限503
class BeaconHTTPServer(ThreadingHTTPServer):
    """线程上限：信号量满时直接回503不建线程，防慢请求占满路由器。"""
    daemon_threads = True
    request_queue_size = 128
    def process_request(self, request, client_address):
        if not _HTTP_SEMAPHORE.acquire(blocking=False):
            try:
                body = b'{"error":"busy"}'
                request.sendall(b"HTTP/1.1 503 Service Unavailable\r\n"
                                b"Content-Type: application/json\r\n"
                                b"Content-Length: " + str(len(body)).encode() + b"\r\n"
                                b"Connection: close\r\n\r\n" + body)
            except Exception:
                pass
            try:
                request.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                request.close()
            except Exception:
                pass
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            _HTTP_SEMAPHORE.release()
            raise
    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            _HTTP_SEMAPHORE.release()

class H(BaseHTTPRequestHandler):
    timeout = 15  # socket 超时保护，慢/半开连接不无限占线程
    def log_message(self, *a): pass
    def send_json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers(); self.wfile.write(body)
    def do_HEAD(self):
        u = urlparse(self.path); q = parse_qs(u.query)
        if u.path in ("/", "/index.html"):
            code = 304 if self.headers.get("If-None-Match") == HTML_ETAG else 200
            self.send_response(code)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, must-revalidate")
            self.send_header("ETag", HTML_ETAG); self.send_header("X-Beacon-Version", VERSION)
            if code == 200: self.send_header("Content-Length", str(len(HTML.encode())))
            self.end_headers(); return
        if u.path == "/world.js":
            self.send_response(200)
            self.send_header("Content-Type", "application/javascript; charset=utf-8")
            self.send_header("Cache-Control", "public, max-age=31536000, immutable" if q.get("v", [""])[0] == VERSION else "no-cache, must-revalidate")
            self.send_header("ETag", WORLD_ETAG); self.send_header("X-Beacon-Version", VERSION)
            self.end_headers(); return
        if u.path == "/manifest.webmanifest":
            self.send_response(200); self.send_header("Content-Type", "application/manifest+json")
            self.send_header("Cache-Control", "no-cache, must-revalidate")
            self.send_header("X-Beacon-Version", VERSION); self.end_headers(); return
        self.send_response(404); self.send_header("Cache-Control", "no-store"); self.end_headers()
    def do_GET(self):
        u = urlparse(self.path); q = parse_qs(u.query)
        if u.path in ("/", "/index.html"):
            if self.headers.get("If-None-Match") == HTML_ETAG:
                self.send_response(304)
                self.send_header("ETag", HTML_ETAG)
                self.send_header("Cache-Control", "no-cache, must-revalidate")
                self.send_header("X-Beacon-Version", VERSION)
                self.end_headers(); return
            body = HTML.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, must-revalidate")
            self.send_header("ETag", HTML_ETAG)
            self.send_header("X-Beacon-Version", VERSION)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers(); self.wfile.write(body)
        elif u.path == "/favicon.svg":
            body = FAVICON.encode()
            self.send_response(200); self.send_header("Content-Type", "image/svg+xml")
            self.send_header("Cache-Control", "max-age=86400")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers(); self.wfile.write(body)
        elif u.path == "/manifest.webmanifest":
            body = json.dumps({"name": "Beacon 流量历史", "short_name": "Beacon",
                "start_url": "/?v=" + VERSION, "display": "standalone", "background_color": "#ffffff",
                "theme_color": "#f97316",
                "icons": [{"src": "/icon-192.png", "sizes": "192x192", "type": "image/png"},
                          {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png"}]}).encode()
            self.send_response(200); self.send_header("Content-Type", "application/manifest+json")
            self.send_header("Cache-Control", "no-cache, must-revalidate")
            self.send_header("X-Beacon-Version", VERSION)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers(); self.wfile.write(body)
        elif u.path in ("/icon-180.png", "/icon-192.png", "/icon-512.png"):
            fp = os.path.join(os.path.dirname(__file__), u.path[1:])
            if not os.path.exists(fp): return self.send_json({"error": "图标不存在"}, 404)
            body = open(fp, "rb").read()
            self.send_response(200); self.send_header("Content-Type", "image/png")
            self.send_header("Cache-Control", "max-age=86400")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers(); self.wfile.write(body)
        elif u.path == "/world.js":
            fp = os.path.join(os.path.dirname(__file__), "world.js")
            body = open(fp, "rb").read() if os.path.exists(fp) else b"window.WORLD={};"
            self.send_response(200)
            self.send_header("Content-Type", "application/javascript; charset=utf-8")
            self.send_header("Cache-Control", "public, max-age=31536000, immutable" if q.get("v", [""])[0] == VERSION else "no-cache, must-revalidate")
            self.send_header("ETag", WORLD_ETAG)
            self.send_header("X-Beacon-Version", VERSION)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers(); self.wfile.write(body)
        elif u.path == "/api/status":
            s = load_settings()
            size = os.path.getsize(DB) if os.path.exists(DB) else 0
            rows_n = _db_rows_cached()
            self.send_json({**_status, "version": VERSION, "uptime_sec": max(0, int(time.time() - _PROCESS_START)),
                            "mihomo_url": s["mihomo_url"], "has_secret": bool(s["secret"]), "configured": connection_configured(), "data_path": os.path.abspath(DATA), "db_path": os.path.abspath(DB),
                            "db_bytes": size, "db_rows": rows_n,
                            "retention_days": s["retention_days"],
                            "auto_refresh": s["auto_refresh"], "refresh_sec": s["refresh_sec"],
                            "max_rows": MAX_ROWS, "max_db_bytes": MAX_DB_BYTES, "geoip": _geo_status,
                            "region_keywords": s.get("region_keywords", ""),
                            "region_keywords_default": region_keywords_text(),
                            "bg_mode": s["bg_mode"], "bg_history": s["bg_history"], "bg_realtime": s["bg_realtime"],
                            "custom_bg": custom_bg_info(), "custom_bg_version": s["custom_bg_version"], "card_opacity": s["card_opacity"],
                            "layout": s["layout"],
                            "group_categories": s["group_categories"], "group_category_tab": s["group_category_tab"],
                            "delay_thresholds": s["delay_thresholds"], "language": s["language"],
                            "mobile_default_mode": s["mobile_default_mode"],
                            "node_display": s["node_display"], "delay_test": s["delay_test"]})
        elif u.path == "/api/custom-bg":
            fp = custom_bg_path()
            if not fp:
                return self.send_json({"error": "未上传自定义背景"}, 404)
            with open(fp, "rb") as f:
                body = f.read()
            self.send_response(200)
            self.send_header("Content-Type", _CUSTOM_BG_TYPES[os.path.splitext(fp)[1]])
            self.send_header("X-Content-Type-Options", "nosniff")
            # 带版本参数才长缓存，换图版本变、旧图不串
            self.send_header("Cache-Control", "private, max-age=31536000, immutable" if q.get("v") else "private, no-cache")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers(); self.wfile.write(body)
        elif u.path == "/api/data/export":
            body = export_data_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "application/zip")
            self.send_header("Content-Disposition", "attachment; filename=beacon-data.zip")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers(); self.wfile.write(body)
        elif u.path == "/api/rank":
            dim = q.get("dim", ["route"])[0]
            if dim not in DIMS and dim != "provider":
                return self.send_json({"error": "维度不存在"}, 400)
            _rng, _st, _en = (q.get("range", ["today"])[0],
                              int(q["start"][0]) if q.get("start") else None,
                              int(q["end"][0]) if q.get("end") else None)
            _wa, _wb = resolve_range(_rng, _st, _en)
            _c = db()
            try: _earliest = _c.execute(
                "SELECT MIN(hour_ts) FROM hourly WHERE dim='route'").fetchone()[0]
            finally: _c.close()
            resp = {"dim": dim, "label": "供应商" if dim == "provider" else DIM_LABEL[dim],
                    "window": {"start": _wa, "end": _wb},
                    "data_earliest": _earliest,
                    "retention_days": load_settings()["retention_days"],
                    "rows": (query_provider_rank(_rng, q.get("route", ["all"])[0], _st, _en)
                             if dim == "provider" else
                             query_rank(dim, _rng, q.get("route", ["all"])[0], _st, _en))}
            if dim == "group":
                resp["icons"] = group_icons()
            self.send_json(resp)
        elif u.path == "/api/icon":
            data, ct = icon_bytes(q.get("name", [""])[0])
            if not data: return self.send_json({"error": "图标不存在"}, 404)
            self.send_response(200); self.send_header("Content-Type", ct)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "max-age=86400")
            self.end_headers(); self.wfile.write(data)
        elif u.path == "/api/chain-tree":
            root = q.get("group", [""])[0]
            if not root:
                return self.send_json({"error": "策略组不存在"}, 400)
            out = query_chain_tree(root, q.get("range", ["today"])[0],
                                   q.get("route", ["all"])[0],
                                   int(q["start"][0]) if q.get("start") else None,
                                   int(q["end"][0]) if q.get("end") else None)
            out["icons"] = group_icons()
            self.send_json(out)
        elif u.path == "/api/node-tree":
            node_name = q.get("node", [""])[0]
            if not node_name:
                return self.send_json({"error": "节点不存在"}, 400)
            out = query_node_tree(node_name, q.get("range", ["today"])[0],
                                  q.get("route", ["all"])[0],
                                  int(q["start"][0]) if q.get("start") else None,
                                  int(q["end"][0]) if q.get("end") else None)
            out["icons"] = group_icons()
            self.send_json(out)
        elif u.path == "/api/region-tree":
            region = q.get("region", [""])[0]
            if not region:
                return self.send_json({"error": "地区不存在"}, 400)
            out = query_region_tree(region, q.get("range", ["today"])[0],
                                    q.get("route", ["all"])[0],
                                    int(q["start"][0]) if q.get("start") else None,
                                    int(q["end"][0]) if q.get("end") else None)
            out["icons"] = group_icons()
            self.send_json(out)
        elif u.path == "/api/domain-tree":
            domain = q.get("domain", [""])[0]
            if not domain:
                return self.send_json({"error": "域名不存在"}, 400)
            out = query_domain_tree(domain, q.get("range", ["today"])[0],
                                    q.get("route", ["all"])[0],
                                    int(q["start"][0]) if q.get("start") else None,
                                    int(q["end"][0]) if q.get("end") else None)
            out["icons"] = group_icons()
            self.send_json(out)
        elif u.path == "/api/device-tree":
            device = q.get("device", [""])[0]
            if not device:
                return self.send_json({"error": "设备不存在"}, 400)
            out = query_device_tree(device, q.get("range", ["today"])[0],
                                    q.get("route", ["all"])[0],
                                    int(q["start"][0]) if q.get("start") else None,
                                    int(q["end"][0]) if q.get("end") else None)
            out["icons"] = group_icons()
            self.send_json(out)
        elif u.path == "/api/time-tree":
            try:
                st_ts, en_ts = int(q["start"][0]), int(q["end"][0])
            except Exception:
                return self.send_json({"error": "时段不存在"}, 400)
            out = query_time_tree(st_ts, en_ts, q.get("route", ["all"])[0],
                                  q.get("label", ["时段"])[0])
            out["icons"] = group_icons()
            self.send_json(out)
        elif u.path == "/api/chain":
            try: path = json.loads(q.get("path", ["[]"])[0])
            except Exception: path = []
            if not isinstance(path, list) or not path:
                return self.send_json({"error": "路径不存在"}, 400)
            rows = query_chain([str(x) for x in path], q.get("range", ["today"])[0],
                               q.get("route", ["all"])[0],
                               int(q["start"][0]) if q.get("start") else None,
                               int(q["end"][0]) if q.get("end") else None)
            self.send_json({"path": path, "rows": rows,
                            "total": sum(r["total"] for r in rows), "icons": group_icons()})
        elif u.path == "/api/live":
            self.send_json(live_payload(full=q.get("full", ["0"])[0] == "1"))
        elif u.path == "/api/live/weights":
            group = q.get("group", [""])[0]
            if not group:
                return self.send_json({"usage": {}})
            try:
                self.send_json({"group": group, "usage": fetch_smart_usage(group)})
            except Exception as e:
                self.send_json({"group": group, "usage": {}, "error": str(e)[:120]})
        elif u.path == "/api/live/logs/stream":
            self.stream_logs(q.get("level", ["info"])[0])
        elif u.path == "/api/report":
            self.send_json(query_report(q.get("period", ["yesterday"])[0],
                                        q.get("route", ["all"])[0],
                                        int(q["tz"][0]) if q.get("tz") else None))
        elif u.path == "/api/super-map":
            self.send_json(query_super_map(q.get("range", ["yesterday"])[0]))
        elif u.path in ("/api/trend", "/api/heatmap"):
            st = int(q["start"][0]) if q.get("start") else None
            en = int(q["end"][0]) if q.get("end") else None
            fn = query_heatmap if u.path == "/api/heatmap" else query_trend
            self.send_json({"points": fn(q.get("range", ["today"])[0], start=st, end=en, tz_offset=int(q["tz"][0]) if q.get("tz") else None)})
        else:
            self.send_json({"error": "未找到"}, 404)
    def stream_logs(self, level):
        """真流式日志：长连接转发 mihomo /logs 结构化流为 SSE，不采样不漏。"""
        level = level if level in ("debug", "info", "warning", "error") else "info"
        st = load_settings()
        url = st["mihomo_url"].rstrip("/") + "/logs?level=" + level + "&format=structured"
        req = urllib.request.Request(url, headers={"Authorization": "Bearer " + st["secret"]} if st["secret"] else {})
        try:
            upstream = urllib.request.urlopen(req, timeout=10)
        except Exception as e:
            return self.send_json({"rows": [], "error": str(e)[:120]}, 502)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        try:
            while True:
                line = upstream.readline(65536)
                if not line:
                    break
                try:
                    item = json.loads(line.decode("utf-8", "ignore"))
                except Exception:
                    continue
                payload = str(item.get("message") or item.get("payload") or "")
                fields = item.get("fields") or []
                if fields:
                    payload = (payload + " " + " ".join(
                        str(f) if not isinstance(f, (dict, list))
                        else json.dumps(f, ensure_ascii=False) for f in fields)).strip()
                row = {"type": item.get("level") or item.get("type") or level,
                       "payload": payload, "time": str(item.get("time") or "")}
                self.wfile.write(("data: " + json.dumps(row, ensure_ascii=False) + "\n\n").encode())
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            try:
                upstream.close()
            except Exception:
                pass
    def do_POST(self):
        u = urlparse(self.path)
        length = _content_length(self.headers.get("Content-Length"))
        if length is None:
            return self.send_json({"error": "Content-Length 无效"}, 400)
        if u.path == "/api/data/restore":
            if length > 250 * 1024 * 1024:
                return self.send_json({"ok": False, "error": "恢复包超过 250MB"}, 400)
            try:
                return self.send_json(restore_data_bytes(self.rfile.read(length)))
            except Exception as e:
                return self.send_json({"ok": False, "error": str(e)[:160]}, 400)
        if u.path == "/api/custom-bg":
            if length > CUSTOM_BG_MAX_BYTES:
                # 先排空请求体再拒绝，否则客户端写一半被断管、看不到错误提示
                remain = min(length, 64 * 1024 * 1024)
                while remain > 0:
                    chunk = self.rfile.read(min(remain, 65536))
                    if not chunk:
                        break
                    remain -= len(chunk)
                return self.send_json({"ok": False, "error": "图片超过 8MB"}, 400)
            try:
                info = save_custom_bg(self.rfile.read(length))
                return self.send_json({"ok": True, "msg": "自定义背景已上传", "custom_bg": info,
                                       "custom_bg_version": info["version"]})
            except ValueError as e:
                return self.send_json({"ok": False, "error": str(e)}, 400)
        if u.path == "/api/custom-bg/delete":
            if length > 1024 * 1024:
                return self.send_json({"error": "请求过大"}, 413)
            if length:
                self.rfile.read(min(length, 65536))
            info = delete_custom_bg()
            return self.send_json({"ok": True, "msg": "自定义背景已删除", "custom_bg": info,
                                   "custom_bg_version": info["version"]})
        if length > 1024 * 1024:  # 普通 JSON 接口上限1MB
            return self.send_json({"error": "请求过大"}, 413)
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            return self.send_json({"error": "请求格式错误"}, 400)
        if u.path == "/api/settings":
          with _settings_lock:
            s = load_settings()
            conn_changed = "mihomo_url" in body or bool(body.get("secret")) or bool(body.get("clear_secret"))
            if "mihomo_url" in body:
                url = str(body.get("mihomo_url", "")).strip()
                if not re.match(r"^https?://", url):
                    return self.send_json({"error": "地址须以 http:// 或 https:// 开头"}, 400)
                s["mihomo_url"] = url.rstrip("/")
            if body.get("secret"):
                s["secret"] = str(body["secret"])
            if body.get("clear_secret"):
                s["secret"] = ""
            if "retention_days" in body:
                s["retention_days"] = max(1, min(365, int(body["retention_days"])))
            if "auto_refresh" in body:
                s["auto_refresh"] = bool(body["auto_refresh"])
            if "refresh_sec" in body:
                s["refresh_sec"] = max(5, min(600, int(body["refresh_sec"])))
            if "region_keywords" in body:
                raw = str(body["region_keywords"] or "").strip()
                s["region_keywords"] = region_keywords_text(parse_region_keywords(raw)) if raw else ""
            if body.get("bg_mode") in ("default", "heat", "custom"):
                s["bg_mode"] = body["bg_mode"]; s["bg_history"] = body["bg_mode"]
            if body.get("bg_history") in ("default", "heat", "custom"):
                s["bg_history"] = body["bg_history"]; s["bg_mode"] = body["bg_history"]
            if body.get("bg_realtime") in ("default", "blue", "custom"):
                s["bg_realtime"] = body["bg_realtime"]
            if "layout" in body:
                s["layout"] = normalize_layout(body["layout"])
            if "card_opacity" in body:
                s["card_opacity"] = max(40, min(100, int(body["card_opacity"])))
            if "group_categories" in body:
                incoming = normalize_group_categories(body["group_categories"]) or {"members": {}, "keep_empty": [], "version": 0, "updated_at": 0}
                current = s.get("group_categories") or {"members": {}, "keep_empty": [], "version": 0, "updated_at": 0}
                # 版本防覆盖：旧设备/旧请求不能盖掉更新的分类；同版本以本次字段合并为准
                if incoming.get("version", 0) >= current.get("version", 0):
                    incoming["version"] = max(incoming.get("version", 0), current.get("version", 0) + (1 if incoming.get("members") != current.get("members") or incoming.get("keep_empty") != current.get("keep_empty") else 0))
                    incoming["updated_at"] = int(time.time())
                    s["group_categories"] = incoming
            if "group_category_tab" in body:
                s["group_category_tab"] = normalize_group_category_tab(body["group_category_tab"])
            if body.get("language") in ("zh", "en"):
                s["language"] = body["language"]
            if body.get("mobile_default_mode") in ("history", "live"):
                s["mobile_default_mode"] = body["mobile_default_mode"]
            if "delay_thresholds" in body:
                s["delay_thresholds"] = normalize_delay_thresholds(body["delay_thresholds"])
            if "delay_test" in body:
                s["delay_test"] = normalize_delay_test(body["delay_test"])
            if "node_display" in body:
                s["node_display"] = normalize_node_display(body["node_display"]) or {"sort": "delay", "hide_unavailable": False}
            save_settings(s)
            if not conn_changed:
                return self.send_json({"ok": True, "msg": "已保存", "group_categories": s["group_categories"], "group_category_tab": s["group_category_tab"], "language": s["language"], "mobile_default_mode": s["mobile_default_mode"], "node_display": s["node_display"], "delay_test": s["delay_test"]})
            try:
                data = fetch_connections(s)
                self.send_json({"ok": True, "msg": "连接成功，当前连接 %d 条连接" % len(data.get("connections") or []), "group_categories": s["group_categories"], "group_category_tab": s["group_category_tab"], "language": s["language"], "mobile_default_mode": s["mobile_default_mode"], "node_display": s["node_display"], "delay_test": s["delay_test"]})
            except Exception as e:
                  self.send_json({"ok": False, "msg": "已保存，但连接失败：" + str(e)[:120]})
        elif u.path == "/api/live/action":
            try:
                self.send_json(live_action(body))
            except ValueError as e:
                self.send_json({"ok": False, "error": str(e)}, 400)
            except Exception as e:
                self.send_json({"ok": False, "error": str(e)[:160]}, 502)
        else:
            self.send_json({"error": "未找到"}, 404)

_init_started = False
_init_lock = threading.Lock()

def _background_init():
    """耗时初始化放后台：GeoIP 解析、建表、cleanup 全表扫描、采集。
    HTTP 已先监听，初始化期间 _geo 为空（地区未知兜底）、db() 按需建表，请求不崩。
    采集逻辑与保留策略不变，只是启动时机移到监听之后。"""
    global _geo
    try:
        _geo = load_geo()
    except Exception:
        pass
    threading.Thread(target=geo_loop, daemon=True, name="beacon-geo").start()
    try:
        db().close()
        cleanup()
    except Exception:
        pass
    threading.Thread(target=collector, daemon=True, name="beacon-collector").start()

def _start_background_init():
    global _init_started
    with _init_lock:
        if _init_started:
            return False
        _init_started = True
    threading.Thread(target=_background_init, daemon=True, name="beacon-init").start()
    return True

def main():
    port = int(os.environ.get("BEACON_PORT", "3031"))
    # 先绑定监听再初始化：装完新版立刻能打开页面，不等 GeoIP/cleanup
    server = BeaconHTTPServer(("0.0.0.0", port), H)
    print("Beacon http://0.0.0.0:%d  数据目录 %s" % (port, DATA), flush=True)
    _start_background_init()
    server.serve_forever()

if __name__ == "__main__":
    main()
