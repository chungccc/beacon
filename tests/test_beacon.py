import os, sys, tempfile, time
os.environ["BEACON_DATA"] = tempfile.mkdtemp()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
import beacon

def conn(cid, up, down, host="www.youtube.com", chains=("PROV1-HKG-01", "默认代理"), src="192.168.2.50", dst="142.250.1.1"):
    return {"id": cid, "upload": up, "download": down, "chains": list(chains),
            "metadata": {"host": host, "sourceIP": src, "destinationIP": dst}}

def test_main_domain():
    assert beacon.main_domain("www.youtube.com") == "youtube.com"
    assert beacon.main_domain("a.b.example.com.cn") == "example.com.cn"
    assert beacon.main_domain("1.2.3.4") == "1.2.3.4"
    assert beacon.main_domain("") == "未知"

def test_increment_and_flush():
    beacon._seen.clear(); beacon._pending.clear()
    beacon.process_snapshot([conn("a", 100, 1000), conn("b", 50, 500, host="api.github.com", chains=("DIRECT",))])
    beacon.process_snapshot([conn("a", 300, 2500), conn("b", 50, 500, host="api.github.com", chains=("DIRECT",))])
    beacon.flush()
    route = {r["key"]: r for r in beacon.query_rank("route", "30d")}
    assert route["代理"]["up"] == 300 and route["代理"]["down"] == 2500
    assert route["直连"]["down"] == 500
    dom = {r["key"]: r for r in beacon.query_rank("domain", "30d")}
    assert dom["youtube.com"]["total"] == 2800 and dom["github.com"]["total"] == 550
    assert beacon.query_trend("30d")

def test_no_double_count_reconnect():
    beacon._seen.clear(); beacon._pending.clear()
    beacon.process_snapshot([conn("x", 10, 100)])
    beacon.process_snapshot([])                      # 消失，墓碑保留
    beacon.process_snapshot([conn("x", 10, 100)])    # 同累计重现，不重复计
    beacon.flush()
    node = {r["key"]: r for r in beacon.query_rank("node", "30d")}
    assert node["PROV1-HKG-01"]["down"] == 2600  # 2500 + 100

def test_cleanup_retention_and_cap():
    c = beacon.db()
    old = int(time.time()) - 40 * 86400
    c.execute("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)", (old // 3600 * 3600, "node", "旧节点", "", 1, 1))
    c.commit(); c.close()
    beacon.cleanup()
    keys = [r["key"] for r in beacon.query_rank("node", "30d")]
    assert "旧节点" not in keys
    # 行数硬上限
    beacon.MAX_ROWS = 5
    c = beacon.db()
    base = int(time.time() // 3600) * 3600
    for i in range(10):
        c.execute("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)", (base - i * 3600, "domain", f"d{i}.com", "", 1, 1))
    c.commit(); c.close()
    beacon.cleanup()
    c = beacon.db()
    assert c.execute("SELECT COUNT(*) FROM hourly").fetchone()[0] <= 5
    c.close()
    beacon.MAX_ROWS = 500000
    c = beacon.db(); c.execute("DELETE FROM hourly"); c.commit(); c.close()

def test_region_private():
    assert beacon.region_of("192.168.2.1") == "局域网"
    assert beacon.region_of("8.8.8.8") == "未知"  # 无 GeoIP 数据时不编造


def test_geoip_parse_and_lookup():
    rows = beacon._parse_geo_lines(["1.0.0.0,1.0.0.255,AU", "8.8.8.0,8.8.8.255,US", "bad,line,x"])
    beacon._geo = rows
    assert beacon.region_of("1.0.0.9") == "澳大利亚"
    assert beacon.region_of("8.8.8.8") == "美国"
    assert beacon.region_of("9.9.9.9") == "未知"
    beacon._geo = []

def test_geoip_urls_fallback_month():
    urls = beacon.geo_urls(1767225600)  # 2026-01-01 UTC 附近
    assert "dbip-country-lite-" in urls[0] and urls[0] != urls[1]


# ---- WebSocket 模拟 ----
import base64, hashlib, json, socket, struct, threading

def _server_frame(opcode, payload, fin=True):
    head = bytearray([(0x80 if fin else 0) | opcode])
    ln = len(payload)
    if ln < 126: head.append(ln)
    elif ln < 65536: head.append(126); head += struct.pack(">H", ln)
    else: head.append(127); head += struct.pack(">Q", ln)
    return bytes(head) + payload

def _fake_ws_server(frames, captured):
    srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0)); srv.listen(1)
    port = srv.getsockname()[1]
    def run():
        c, _ = srv.accept(); c.settimeout(5)
        req = b""
        while b"\r\n\r\n" not in req:
            req += c.recv(4096)
        captured["req"] = req.decode("latin1")
        key = [l.split(":", 1)[1].strip() for l in captured["req"].split("\r\n")
               if l.lower().startswith("sec-websocket-key")][0]
        accept = base64.b64encode(hashlib.sha1(
            (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
        c.sendall(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                   "Connection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n" % accept).encode())
        for f in frames:
            c.sendall(f)
        try:
            captured["from_client"] = c.recv(4096)  # 期望 pong（掩码帧）
        except Exception:
            captured["from_client"] = b""
        c.close(); srv.close()
    threading.Thread(target=run, daemon=True).start()
    return port

def test_ws_push_fragment_ping():
    payload = json.dumps({"connections": [conn("w1", 10, 100)],
                          "uploadTotal": 10, "downloadTotal": 100}).encode()
    half = len(payload) // 2
    frames = [_server_frame(0x9, b"hi"),                       # ping
              _server_frame(0x1, payload[:half], fin=False),   # 分片
              _server_frame(0x0, payload[half:])]
    cap = {}
    port = _fake_ws_server(frames, cap)
    ws = beacon.ws_connect({"mihomo_url": "http://127.0.0.1:%d" % port, "secret": "s3cret"})
    msg = ws.recv_message()
    assert json.loads(msg.decode())["downloadTotal"] == 100
    assert "Authorization: Bearer s3cret" in cap["req"]
    assert "GET /connections HTTP/1.1" in cap["req"]
    ws.close()
    time.sleep(0.2)
    # 客户端回了 pong（opcode 0xA，掩码位 1）
    assert cap.get("from_client") and cap["from_client"][0] & 0x0F == 0xA
    assert cap["from_client"][1] & 0x80

def test_ws_close_and_backoff():
    cap = {}
    port = _fake_ws_server([_server_frame(0x8, b"")], cap)
    ws = beacon.ws_connect({"mihomo_url": "http://127.0.0.1:%d" % port, "secret": ""})
    try:
        ws.recv_message(); assert False, "应抛断线异常"
    except ConnectionError:
        pass
    ws.close()
    assert [beacon.ws_backoff(i) for i in (1, 2, 3, 4, 10)] == [1, 2, 4, 8, 60]

def test_ws_handshake_reject():
    # 普通 HTTP 服务回 401，握手应失败 -> collector 走轮询回退
    srv = socket.socket(); srv.bind(("127.0.0.1", 0)); srv.listen(1)
    port = srv.getsockname()[1]
    def run():
        c, _ = srv.accept(); c.recv(4096)
        c.sendall(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
        c.close(); srv.close()
    threading.Thread(target=run, daemon=True).start()
    try:
        beacon.ws_connect({"mihomo_url": "http://127.0.0.1:%d" % port, "secret": ""})
        assert False
    except ConnectionError:
        pass


def test_route_filter_and_trend_buckets():
    beacon._seen.clear(); beacon._pending.clear()
    c = beacon.db(); c.execute("DELETE FROM hourly"); c.commit(); c.close()
    beacon.process_snapshot([conn("r1", 100, 1000),
                             conn("r2", 50, 500, host="api.github.com", chains=("DIRECT",))])
    beacon.flush()
    dom_all = {r["key"]: r for r in beacon.query_rank("domain", "today", "all")}
    dom_proxy = {r["key"]: r for r in beacon.query_rank("domain", "today", "代理")}
    dom_direct = {r["key"]: r for r in beacon.query_rank("domain", "today", "直连")}
    assert dom_all["youtube.com"]["total"] == 1100
    assert dom_proxy["youtube.com"]["total"] == 1100 and "github.com" not in dom_proxy
    assert dom_direct["github.com"]["total"] == 550 and "youtube.com" not in dom_direct
    assert len(beacon.query_trend("today")) == 24
    assert len(beacon.query_trend("7d")) == 7
    assert len(beacon.query_trend("30d")) == 30
    pts = beacon.query_trend("today")
    assert sum(p["代理"] for p in pts) == 1100 and sum(p["直连"] for p in pts) == 550

def test_device_hostname_from_leases(tmp_path=None):
    import tempfile
    lease = os.path.join(tempfile.mkdtemp(), "dhcp.leases")
    with open(lease, "w") as f:
        f.write("1893456000 aa:bb:cc:dd:ee:ff 192.168.2.50 MyPhone 01:aa:bb\n")
    os.environ["BEACON_DHCP_LEASES"] = lease
    beacon._arp_cache = (0, {})
    assert beacon.device_of("192.168.2.50") == "MyPhone"
    del os.environ["BEACON_DHCP_LEASES"]; beacon._arp_cache = (0, {})

def test_settings_extended():
    beacon.save_settings({"mihomo_url": "http://127.0.0.1:9090", "secret": "",
                          "retention_days": 45, "auto_refresh": False, "refresh_sec": 60})
    s = beacon.load_settings()
    assert s["retention_days"] == 45 and s["auto_refresh"] is False and s["refresh_sec"] == 60



def test_region_node_fallback_and_geo_priority():
    # GeoIP 查不到（Fake-IP 私有段）-> 节点关键字兜底
    assert beacon.classify(conn("f1",1,1,chains=("PROV2-🇯🇵JPN-02-MAIN","组"),dst="198.18.0.5"))["region"]=="日本"
    assert beacon.classify(conn("f2",1,1,chains=("PROV1-HKG-02","组"),dst=""))["region"]=="中国香港"
    assert beacon.classify(conn("f3",1,1,chains=("X-USA-04","组"),dst="198.18.0.9"))["region"]=="美国"
    # GeoIP 优先于节点地区
    beacon._geo=beacon._parse_geo_lines(["8.8.8.0,8.8.8.255,US"])
    assert beacon.classify(conn("f4",1,1,chains=("PROV1-HKG-03","组"),dst="8.8.8.8"))["region"]=="美国"
    beacon._geo=[]
    # 直连局域网不兜底；识别不了未知
    assert beacon.classify(conn("f5",1,1,chains=("DIRECT",),dst="192.168.2.9"))["region"]=="局域网"
    assert beacon.node_region("SOME-NODE-01")=="未知"
    assert beacon.node_region("BUSINESS-01")=="未知"  # US 不误伤单词内部

def test_region_keywords_custom_and_settings():
    m=beacon.parse_region_keywords("香港: HKG, 港线\n日本: JPN")
    assert beacon.node_region("X-港线-01",m)=="中国香港"
    assert beacon.parse_region_keywords("")==beacon.DEFAULT_REGION_KEYWORDS
    assert len(beacon.DEFAULT_REGION_KEYWORDS)==20
    beacon.save_settings({"mihomo_url":"http://127.0.0.1:9090","secret":"","retention_days":30,
                          "auto_refresh":True,"refresh_sec":30,"region_keywords":"香港: HKG"})
    assert beacon.load_settings()["region_keywords"]=="香港: HKG"
    assert beacon.node_region("A-HKG-1")=="中国香港" and beacon.node_region("A-JPN-1")=="未知"
    beacon.save_settings({"mihomo_url":"http://127.0.0.1:9090","secret":"","retention_days":30,
                          "auto_refresh":True,"refresh_sec":30,"region_keywords":""})
    assert beacon.node_region("A-JPN-1")=="日本"  # 清空恢复默认

if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn(); print("通过", name)
    print("全部模拟测试通过")

def test_appearance_settings():
    beacon.save_settings({"mihomo_url":"http://127.0.0.1:9090","secret":"","bg_mode":"heat","card_opacity":70})
    s=beacon.load_settings(); assert s["bg_mode"]=="heat" and s["card_opacity"]==70
    assert "favicon" in beacon.FAVICON or "<svg" in beacon.FAVICON

def test_global_range_heatmap_layout():
    assert len(beacon.query_heatmap("today")) == 24
    assert len(beacon.query_heatmap("7d")) == 168
    assert len(beacon.query_heatmap("30d")) == 180  # 4小时/格
    now = int(time.time() // 3600) * 3600
    assert len(beacon.query_heatmap("custom", now - 5 * 3600, now + 3600)) == 6
    assert len(beacon.query_trend("custom", start=now - 5 * 3600, end=now + 3600)) == 6
    lay = beacon.normalize_layout({"rows": ["map", "top", "bogus"],
                                   "pairs": {"pair1": ["node", "group"]}})
    assert lay["rows"] == ["map", "top", "pair1", "pair2"]
    assert lay["pairs"]["pair1"] == ["node", "group"]
    beacon.save_settings({"mihomo_url": "http://127.0.0.1:9090", "secret": "", "layout": lay})
    assert beacon.load_settings()["layout"] == lay
    # 策略组/节点也按 route 分开存，全局筛选可用
    beacon._seen.clear(); beacon._pending.clear()
    c = beacon.db(); c.execute("DELETE FROM hourly"); c.commit(); c.close()
    beacon.process_snapshot([conn("g1", 10, 100), conn("g2", 5, 50, chains=("DIRECT",))])
    beacon.flush()
    assert beacon.query_rank("group", "today", "代理")
    assert all(r["key"] != "DIRECT" for r in beacon.query_rank("node", "today", "代理"))
    reg = beacon.query_rank("region", "today", "all")
    assert reg and "proxy" in reg[0] and "direct" in reg[0]

def test_domain_group_cross_ledger():
    beacon._seen.clear(); beacon._pending.clear()
    c = beacon.db(); c.execute("DELETE FROM hourly"); c.commit(); c.close()
    # 旧账：只有 domain/group 分开记，无交叉
    c = beacon.db(); now = int(time.time() // 3600) * 3600
    c.execute("INSERT INTO hourly VALUES(?,?,?,?,?,?)", (now, "domain", "youtube.com", "代理", 10, 100))
    c.execute("INSERT INTO hourly VALUES(?,?,?,?,?,?)", (now, "group", "Media HKG", "代理", 10, 100))
    c.commit(); c.close()
    # 新数据：同一域名走两个策略组 + 直连
    beacon.process_snapshot([
        conn("d1", 20, 200, chains=("PROV1-HKG-01", "Media HKG")),
        conn("d2", 5, 50, chains=("PROV1-SGP-01", "SMART")),
        conn("d3", 1, 10, chains=("DIRECT", "直连")),
    ])
    beacon.flush()
    # 不再写 domain/group 两本账，只写交叉账
    c = beacon.db()
    dims = {r[0] for r in c.execute("SELECT DISTINCT dim FROM hourly")}
    c.close()
    assert "domain_group" in dims
    # 排行 = 旧账 + 交叉汇总，不重复
    dom = {r["key"]: r for r in beacon.query_rank("domain", "today", "all")}
    assert dom["youtube.com"]["total"] == 110 + 220 + 55 + 11
    grp = {r["key"]: r for r in beacon.query_rank("group", "today", "all")}
    assert grp["Media HKG"]["total"] == 110 + 220
    assert grp["SMART"]["total"] == 55 and grp["直连"]["total"] == 11
    # 筛选：代理不含直连组，直连只有直连
    assert all(r["key"] != "直连" for r in beacon.query_rank("group", "today", "代理"))
    assert [r["key"] for r in beacon.query_rank("domain", "today", "直连")] == ["youtube.com"]
    # 域名前图标数据：主要策略组
    row = {r["key"]: r for r in beacon.query_rank("domain", "today", "all")}["youtube.com"]
    assert row["top_group"] == "Media HKG" and row["group_count"] == 3
    # 热力图对齐自然日（tz=-480 上海）：7天168格起于6天前本地午夜，30天180格
    import datetime as _dt
    _now = _dt.datetime(2026, 12, 26, 21, 42, tzinfo=_dt.timezone(_dt.timedelta(hours=8))).timestamp()
    _h7 = beacon.query_heatmap("7d", now=_now, tz_offset=-480)
    assert len(_h7) == 168
    assert _dt.datetime.fromtimestamp(_h7[0]["ts"], _dt.timezone(_dt.timedelta(hours=8))).hour == 0
    assert _dt.datetime.fromtimestamp(_h7[0]["ts"], _dt.timezone(_dt.timedelta(hours=8))).day == 20
    _h30 = beacon.query_heatmap("30d", now=_now, tz_offset=-480)
    assert len(_h30) == 180 and _h30[0]["span"] == 4
    # 代理链：Google -> HKG/JPN -> 节点
    beacon.add_delta({"route": "代理", "group": "Google", "node": "node-a",
                      "chain": ["Google", "HKG", "node-a"],
                      "domain": "google.com", "device": "d1", "region": "香港"}, 100, 900)
    beacon.add_delta({"route": "代理", "group": "Google", "node": "node-b",
                      "chain": ["Google", "JPN", "node-b"],
                      "domain": "google.com", "device": "d1", "region": "日本"}, 50, 450)
    beacon.flush()
    _ch = beacon.query_chain(["Google"], "today")
    assert [r["key"] for r in _ch] == ["HKG", "JPN"], _ch
    assert _ch[0]["total"] == 1000 and not _ch[0]["leaf"]
    _ch2 = beacon.query_chain(["Google", "HKG"], "today")
    assert _ch2[0]["key"] == "node-a" and _ch2[0]["leaf"]
    # 整棵链树 + 节点域名
    _tree = beacon.query_chain_tree("Google", "today")
    assert _tree["traced"] == 1500, _tree
    _kids = _tree["tree"]["children"]
    assert [k["key"] for k in _kids] == ["HKG", "JPN"]
    _leaf = _kids[0]["children"][0]
    assert _leaf["key"] == "node-a" and _leaf["leaf"]
    assert _leaf["domains"] == [{"key": "google.com", "up": 100, "down": 900, "total": 1000}], _leaf  # v0.8.9 链路带上传/下载

def test_live_snapshot_rates_and_sanitize():
    beacon._live_prev.clear(); beacon._live_prev_ts[0] = 0
    c1 = conn("l1", 100, 1000); c1["rule"] = "DomainSuffix"; c1["rulePayload"] = "youtube.com"
    beacon._update_live([c1], {"uploadTotal": 100, "downloadTotal": 1000}, ts=1000)
    c2 = conn("l1", 300, 3000); c2["rule"] = "DomainSuffix"; c2["rulePayload"] = "youtube.com"
    live = beacon._update_live([c2], {"uploadTotal": 300, "downloadTotal": 3000}, ts=1002)
    assert live["rates"]["代理"] == 1100 and live["rates"]["total"] == 1100
    assert live["connections"][0]["domain"] == "youtube.com"
    assert live["connections"][0]["rulePayload"] == "youtube.com"
    clean = beacon._strip_sensitive({"url": "https://x/sub?token=1", "name": "ProviderA",
                                     "nested": {"secret": "s", "ok": 1}})
    assert clean == {"name": "ProviderA", "nested": {"ok": 1}}

def test_live_providers_rules_proxies_parse():
    provs = beacon.live_providers({"providers": {"ProviderA": {
        "vehicleType": "HTTP", "updatedAt": "2026-12-27T00:00:00Z",
        "subscriptionInfo": {"Upload": 10, "Download": 20, "Total": 100, "Expire": 1893456000},
        "proxies": [{"name": "PROV1-HKG-03", "type": "Vless", "alive": True,
                     "history": [{"delay": 42}]}]}}})
    assert provs[0]["alive"] == 1 and provs[0]["proxies"][0]["delay"] == 42
    assert provs[0]["subscription"]["total"] == 100
    rules = beacon.live_rules({"rules": [{"type": "MATCH", "payload": "", "proxy": "默认"}]},
        {"providers": {"ads": {"behavior": "domain", "format": "mrs", "ruleCount": 99,
                               "updatedAt": "2026-12-27T00:00:00Z"}}})
    assert rules["count"] == 1 and rules["providers"][0]["ruleCount"] == 99
    px = beacon.live_proxies({"proxies": {
        "Google": {"type": "Selector", "now": "HKG", "all": ["HKG", "PROV1-HKG-03"]},
        "HKG": {"type": "URLTest", "now": "PROV1-HKG-03", "all": ["PROV1-HKG-03"]},
        "PROV1-HKG-03": {"type": "Vless", "alive": True, "history": [{"delay": 33}]}}})
    assert px["groups"][0]["now"] == "HKG" and px["nodes"]["PROV1-HKG-03"]["delay"] == 33

def test_live_action_direct_no_confirm():
    # v0.8.5：不弹确认直接执行；未知操作仍报错
    calls = []
    orig = beacon.mihomo_api
    beacon.mihomo_api = lambda m, path, b=None, timeout=6: calls.append((m, path, b)) or {}
    try:
        assert beacon.live_action({"action": "switch_mode", "mode": "global"})["ok"]
        assert beacon.live_action({"action": "update_provider", "name": "ProviderA"})["ok"]
        for body in ({"action": "close_all"},
                     {"action": "switch_mode", "mode": "bogus"}):
            try:
                beacon.live_action(body); assert False
            except ValueError:
                pass
    finally:
        beacon.mihomo_api = orig
    assert calls[0][1] == "/configs"

def test_bg_history_realtime_settings():
    beacon.save_settings({"mihomo_url": "http://127.0.0.1:9090", "secret": "",
                          "bg_history": "heat", "bg_realtime": "blue"})
    s = beacon.load_settings()
    assert s["bg_history"] == "heat" and s["bg_realtime"] == "blue"

def test_v081_provider_filter_dns_and_log_timeout():
    provs = beacon.live_providers({"providers": {
        "ProviderA": {"vehicleType": "HTTP", "subscriptionInfo": {"Total": 100, "Expire": 1},
                "proxies": [{"name": "n1", "alive": True}]},
        "Google": {"vehicleType": "Compatible",
                   "proxies": [{"name": "n1", "alive": True}]},
        "AdsBlock": {"vehicleType": "Compatible", "proxies": []}}})
    assert [p["name"] for p in provs] == ["ProviderA"]
    # DNS: configs 无 dns 字段时按 Fake-IP 段推断
    beacon._live["connections"] = [{"destinationIP": "198.18.0.5", "rule": "RuleSet",
                                    "rulePayload": "x", "route": "代理", "total": 1}]
    beacon._api_cache.clear(); beacon._api_next_try.clear()
    orig = beacon.mihomo_api
    beacon.mihomo_api = lambda m, p, b=None, timeout=6: (
        {"mode": "rule"} if p == "/configs" else {"rules": []})
    try:
        out = beacon.live_payload()
    finally:
        beacon.mihomo_api = orig
    assert out["configs"]["dns_mode"] == "Fake-IP", out["configs"]
    assert "superLiveSync" in html and "位置冻住" in html
    assert beacon.VERSION == "0.8.67"

def test_v082_delay_extra_device_tree_and_dns_host():
    # 延迟在 extra[url].history
    px = beacon.live_proxies({"proxies": {
        "PROV2-JPN-01": {"type": "Vless", "alive": True, "history": [],
                       "extra": {"https://www.gstatic.com/generate_204":
                                 {"alive": True, "history": [{"delay": 88}]}}}}})
    assert px["nodes"]["PROV2-JPN-01"]["delay"] == 88
    # 设备导图：设备 -> 代理/直连 -> 策略组，无域名
    beacon._pending.clear()
    beacon.add_delta({"route": "代理", "group": "Google", "node": "n1",
                      "chain": ["Google", "n1"], "domain": "google.com",
                      "device": "MyPhone", "region": "日本"}, 10, 90)
    beacon.add_delta({"route": "直连", "group": "直连", "node": "DIRECT",
                      "chain": ["直连"], "domain": "qq.com",
                      "device": "MyPhone", "region": "中国大陆"}, 5, 45)
    beacon.flush()
    tree = beacon.query_device_tree("MyPhone", "today")
    kids = {k["key"]: k for k in tree["tree"]["children"]}
    assert set(kids) == {"代理", "直连"}, kids
    assert kids["代理"]["children"][0]["key"] == "Google"
    assert kids["代理"]["children"][0]["domains"] == []
    assert tree["traced"] == 150
    # DNS：域名连接无目标IP推断 Fake-IP（本地已改保留）
    beacon._live["connections"] = [{"destinationIP": "", "host": "example.com",
                                    "rule": "RuleSet", "rulePayload": "x",
                                    "route": "代理", "total": 1}]
    beacon._api_cache.clear()
    orig = beacon.mihomo_api
    beacon.mihomo_api = lambda m, p, b=None, timeout=6: (
        {"mode": "rule"} if p == "/configs" else {"rules": []})
    try:
        out = beacon.live_payload()
    finally:
        beacon.mihomo_api = orig
    assert out["configs"]["dns_mode"] == "Fake-IP"
    assert beacon.VERSION == "0.8.67"

def test_v083_group_rates_and_hit_rules():
    beacon._live_prev.clear(); beacon._live_prev_ts[0] = 0
    beacon._update_live([conn("g1", 0, 0)], {}, ts=1000)
    beacon._update_live([conn("g1", 100, 900)], {}, ts=1001)
    assert beacon._live["group_rates"]["默认代理"] == 1000
    payload = beacon.live_payload()
    assert payload["group_rates"]["默认代理"] == 1000
    assert payload["hit_rules"] == 0  # 无 rule 字段不算命中

def test_v083_delay_all_and_group_delay(monkeypatch=None):
    calls = []
    orig = beacon.mihomo_api
    def fake(method, path, body=None, timeout=6):
        calls.append(path)
        if "/group/" in path:
            return {"某组": 88, "节点A": 88, "节点B": 120}
        raise Exception("404 not found")
    beacon.mihomo_api = fake
    try:
        assert beacon._delay_one("某组") == 88
        r = beacon.live_action({"action": "delay_all", "names": ["某组"]})
        assert r["results"]["某组"] == 88
    finally:
        beacon.mihomo_api = orig

def test_v083_live_proxies_group_delay_from_now():
    data = {"proxies": {
        "组A": {"type": "Selector", "now": "节点A", "all": ["节点A"]},
        "节点A": {"type": "Vless", "history": [{"delay": 66}]}}}
    out = beacon.live_proxies(data)
    assert out["groups"][0]["delay"] == 66


def test_v084_measured_delay_returned_and_cached():
    beacon._measured_delays.clear()
    orig = beacon.mihomo_api
    calls = []
    def fake(method, path, body=None, timeout=6):
        calls.append(path)
        if len(calls) == 1:
            raise Exception("400 expected not supported")  # 同地址去掉 expected 重试
        return {"delay": 123}
    beacon.mihomo_api = fake
    try:
        assert beacon._delay_one("节点X") == 123
        assert beacon._measured_delays["节点X"] == 123
        px = beacon.live_proxies({"proxies": {
            "组X": {"type": "Selector", "now": "节点X", "all": ["节点X"]},
            "节点X": {"type": "Vless", "history": []}}})
        assert px["nodes"]["节点X"]["delay"] == 123
        assert px["groups"][0]["delay"] == 123
        # close_all 已移除
        try:
            beacon.live_action({"action": "close_all"})
            raise AssertionError("close_all should be removed")
        except ValueError:
            pass
    finally:
        beacon.mihomo_api = orig
        beacon._measured_delays.clear()

def test_v084_groups_keep_config_order():
    data = {"proxies": {
        "Z组": {"type": "Selector", "now": "n1", "all": ["n1"]},
        "A组": {"type": "Smart", "now": "n1", "all": ["n1"]},
        "n1": {"type": "Vless"}}}
    assert [g["name"] for g in beacon.live_proxies(data)["groups"]] == ["Z组", "A组"]


def test_v085_provider_delay_hidden_type_order():
    beacon._measured_delays.clear()
    data = {"proxies": {
        "B组": {"type": "URLTest", "now": "节点B", "all": ["节点B", "节点A"],
                "history": []},
        "A组": {"type": "Selector", "now": "节点A", "all": ["节点A"],
                "hidden": True, "history": []},
        "节点A": {"type": "Vless", "history": []},
        "节点B": {"type": "Vless", "history": []}}}
    out = beacon.live_proxies(data, provider_delays={"节点B": 42, "节点A": 17},
                              order_hint=["A组", "B组"])
    assert [g["name"] for g in out["groups"]] == ["A组", "B组"]
    assert out["groups"][0]["hidden"] is True
    assert out["groups"][0]["type_label"] == "select"
    assert out["groups"][1]["type_label"] == "url-test"
    assert out["groups"][1]["delay"] == 42  # 供应商延迟接上
    assert out["groups"][1]["all"][0]["delay"] == 42
    assert out["groups"][1]["members"] == 2

def test_v085_delay_all_group_endpoint_and_rule_route():
    beacon._measured_delays.clear()
    orig = beacon.mihomo_api
    def fake(method, path, body=None, timeout=6):
        if path.startswith("/group/"):
            return {"节点A": 55, "节点B": 66}
        raise Exception("should not test one by one")
    beacon.mihomo_api = fake
    try:
        r = beacon.live_action({"action": "delay_all", "group": "某组",
                                "names": ["节点A", "节点B"]})
        assert r["results"] == {"节点A": 55, "节点B": 66}
        assert beacon._measured_delays["节点A"] == 55
    finally:
        beacon.mihomo_api = orig
        beacon._measured_delays.clear()
    beacon._update_live([
        {**conn("cn1", 0, 100, chains=("DIRECT",)), "rule": "RuleSet", "rulePayload": "cn"},
        {**conn("ai1", 0, 200), "rule": "RuleSet", "rulePayload": "ai"}], {}, ts=3000)
    beacon._api_cache.clear()
    orig = beacon.mihomo_api
    beacon.mihomo_api = lambda m, p, b=None, timeout=6: (
        {"mode": "rule"} if p == "/configs" else
        {"version": "alpha-test"} if p == "/version" else {"rules": []})
    orig_mem = beacon._fetch_memory
    beacon._fetch_memory = lambda timeout=3.5: {"inuse": 12345678, "oslimit": 0}
    beacon._live = {**beacon._live, "memory": 0}
    beacon._api_cache.pop("/memory", None); beacon._api_next_try.pop("/memory", None)
    try:
        out = beacon.live_payload()
        # v0.8.6：先返回快照，后台刷新补齐 version/memory 后再读
        for _ in range(100):
            if out["configs"]["version"] == "alpha-test" and out["configs"]["memory_inuse"] == 12345678:
                break
            time.sleep(0.02); out = beacon.live_payload()
    finally:
        beacon.mihomo_api = orig
        beacon._fetch_memory = orig_mem
    routes = {h["key"]: h["route"] for h in out["rule_hits"]}
    assert routes == {"cn": "直连", "ai": "代理"}
    assert out["configs"]["version"] == "alpha-test"
    assert out["configs"]["memory_inuse"] == 12345678
    assert out["configs"]["uptime_sec"] is None or out["configs"]["uptime_sec"] >= 0
    assert beacon.VERSION == "0.8.67"


def test_v086_live_payload_snapshot_never_blocks():
    # 慢 mihomo + 采集锁被占用时，/api/live 仍立即返回内存快照
    beacon._api_cache.clear(); beacon._api_next_try.clear()
    beacon._icons_cache = (0, {})
    beacon._live_prev.clear(); beacon._live_prev_ts[0] = 0
    old_snap = beacon._update_live([conn("s1", 10, 100)], {}, ts=2000)
    calls = []
    orig = beacon.mihomo_api
    def slow(method, path, body=None, timeout=6):
        calls.append(path)
        time.sleep(1.2)  # 模拟 mihomo 接口挂起/极慢
        return {"mode": "rule", "version": "slow-test", "inuse": 1,
                "rules": [], "providers": {}, "proxies": {}}
    beacon.mihomo_api = slow
    try:
        assert beacon._lock.acquire(blocking=False)
        try:
            t0 = time.time(); out = beacon.live_payload(full=True)
            elapsed = time.time() - t0
        finally:
            beacon._lock.release()
        assert elapsed < 0.5, elapsed
        assert out["connections"] and out["connections"][0]["id"] == "s1"
        assert "configs" in out["stale"] and "proxies" in out["stale"]
        assert out["providers"] == [] and out["proxies"] == {}
        n_calls = len(calls)
        beacon.live_payload(full=True)  # 单飞：刷新中不重复启动
        assert len(calls) == n_calls, calls
        # 后台刷新完成后下一轮补齐，不再标 configs 过期
        for _ in range(200):
            out = beacon.live_payload(full=True)
            if out["configs"]["version"] == "slow-test":
                break
            time.sleep(0.02)
        assert out["configs"]["version"] == "slow-test"
        assert "configs" not in out["stale"]
    finally:
        beacon.mihomo_api = orig
        beacon._api_cache.clear(); beacon._api_next_try.clear()
    # 快照原子替换：旧快照不被新一帧改写
    beacon._update_live([conn("s2", 1, 2)], {}, ts=2001)
    assert beacon._live is not old_snap
    assert [c["id"] for c in old_snap["connections"]] == ["s1"]
    # 前端：左三卡实时标题先行 + 轮询超时/防重叠
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    assert "renderOverviewTitles" in html
    assert 'setHtml("labProxy","DNS 模式")' in html
    assert 'setHtml("labDirect","当前连接数")' in html
    assert 'setHtml("labTotal","存活节点")' in html
    assert "AbortController" in html and "livePolling" in html
    assert beacon.VERSION == "0.8.67"


def test_v087_auto_cats_purged_batch_edit_memory_uptime():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # v0.8.30 起固定一级/二级分类：旧自定义分类键只清理不读取，设置只留说明不展示组卡
    assert '"beacon_groupCats","beacon_groupCat","beacon_cats","groupCatMembers","keepEmptyCats"' in html
    assert "function renderGroupCatSettings()" in html
    assert "data-catcheck" not in html and 'id="newCat"' not in html
    # 运行时间最小单位分、不显示秒（v0.8.32 起）
    assert 'm+"分"+ss+"秒"' not in html and "最小单位分，不显示秒" in html and "_recv" in html
    # 内存：connections 帧带 memory 进快照，live_payload 直接显示
    beacon._live_prev.clear(); beacon._live_prev_ts[0] = 0
    snap = beacon._update_live([conn("m1", 10, 100)],
                               {"memory": 45678901, "uploadTotal": 10,
                                "downloadTotal": 100}, ts=3000)
    assert snap["memory"] == 45678901
    beacon._api_cache.clear(); beacon._api_next_try.clear()
    orig = beacon.mihomo_api
    beacon.mihomo_api = lambda m, p, b=None, timeout=6: (
        {"mode": "rule"} if p == "/configs" else
        {"version": "alpha-test"} if p == "/version" else {"rules": []})
    try:
        out = beacon.live_payload()
        assert out["configs"]["memory_inuse"] == 45678901
        assert "memory" not in out["stale"]  # 帧内有值不打 /memory
        assert out["configs"]["uptime_sec"] is None or out["configs"]["uptime_sec"] >= 0
    finally:
        beacon.mihomo_api = orig
        beacon._api_cache.clear(); beacon._api_next_try.clear()
    # /memory 流接口逐行读，跳过首行 inuse=0
    import io
    class FakeResp(io.BytesIO):
        def __enter__(self): return self
        def __exit__(self, *a): return False
    orig_urlopen = beacon.urllib.request.urlopen
    beacon.urllib.request.urlopen = lambda req, timeout=None: FakeResp(
        b'{"inuse":0,"oslimit":0}\n{"inuse":12345678,"oslimit":0}\n')
    try:
        assert beacon._fetch_memory(timeout=2)["inuse"] == 12345678
    finally:
        beacon.urllib.request.urlopen = orig_urlopen
    assert beacon.VERSION == "0.8.67"

def test_v087_rule_mindmap_card_layout_delay_params():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 规则命中点击导图：规则->策略组->节点，无域名列
    assert "data-rule-key" in html and 'openLiveDetail("rule"' in html
    assert 'st.dim==="rule"?c.chain.slice()' in html
    assert 'st.dim!=="device"&&st.dim!=="rule"' in html
    # 策略组卡：图标上下居中、组名不截断、可用/总无「成员」
    assert ".sel-item{align-items:center" in html
    assert ".sel-line1 .sn{flex:1 1 auto;white-space:normal;overflow:visible" in html
    assert "成员 ${g.members" not in html and "成员 ${info.members" not in html
    assert "${g.alive??" in html and 'title="可用/总"' in html
    # 旧分类清除/内存/运行时间保留
    assert "GROUP_CATS" in html and 'm+"分"+ss+"秒"' in html
    # 可用数后端统计
    out = beacon.live_proxies({"proxies": {
        "组A": {"type": "Selector", "now": "节点A", "all": ["节点A", "节点B", "节点C"]},
        "节点A": {"type": "Vless", "alive": True},
        "节点B": {"type": "Vless", "alive": False},
        "节点C": {"type": "Vless", "alive": True}}})
    assert out["groups"][0]["alive"] == 2 and out["groups"][0]["members"] == 3
    # 测速一点马上失败：默认 gstatic 地址，400 去 expected 重试
    beacon._measured_delays.clear()
    orig = beacon.mihomo_api
    calls = []
    def fake(method, path, body=None, timeout=6):
        calls.append(path)
        if "expected=204" in path:
            raise ValueError("mihomo HTTP 400 bad expected")
        return {"delay": 77}
    beacon.mihomo_api = fake
    try:
        assert beacon._delay_one("节点Y") == 77
        assert "https%3A%2F%2Fwww.gstatic.com%2Fgenerate_204" in calls[0]
        assert beacon._measured_delays["节点Y"] == 77
        # 整组接口 404（Smart 组）时逐个补测，不全盘失败
        def fake2(method, path, body=None, timeout=6):
            if path.startswith("/group/"):
                raise ValueError("mihomo HTTP 404 not found")
            return {"delay": 55}
        beacon.mihomo_api = fake2
        r = beacon.live_action({"action": "delay_all", "group": "SMART",
                                "names": ["节点A", "节点B"]})
        assert r["results"] == {"节点A": 55, "节点B": 55}
    finally:
        beacon.mihomo_api = orig
        beacon._measured_delays.clear()
    assert beacon.VERSION == "0.8.67"

def test_v087_pop_back_global_category_order_provider_bar():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 二级页返回按钮 + 点外空白返回上一级（全部策略组/导图），一级页点外关闭
    assert 'id="popBack"' in html and "‹ 返回" in html
    assert "function goPopBack()" in html
    assert 'if(e.target.id==="popOverlay")goPopBack()' in html
    assert "openGroupSelector(el.dataset.allgroup,()=>openAllGroups(false))" in html
    assert "openGroupSelector(st.group,()=>closePop())" in html
    # 成员可用/总全处：选择页标题与全部策略组右侧，无「成员」字样
    assert "成员" not in html
    assert html.count('title="可用/总"') >= 2
    assert "${info.alive??" in html and "${g.alive??" in html
    # 节点页无图标不占位（有图标才渲染图标位，空位隐藏）
    assert '${iconHtml(n.name)?`<span class="sel-icon">' in html
    assert ".sel-icon:empty{display:none}" in html
    # GLOBAL 按模式：RULE/DIRECT 隐藏，GLOBAL 模式才显示
    assert 'g.name!=="GLOBAL"||proxyMode==="global"' in html
    assert "liveData.configs.mode" in html
    # 固定分类类内保持配置顺序
    assert "const list=allCat===\"全部\"?groups:cats[allCat]" in html
    # 供应商更新按钮右上角，进度条 <70绿 70-80黄 >80红
    assert ".prov-upd{position:absolute;top:11px;right:12px" in html
    assert 'pct<70?"#1f9d55":pct<=80?"#f59e0b":"#d92d20"' in html
    assert "background:${barColor}" in html
    # 此前修复保留
    assert "GROUP_CATS" in html and "data-rule-key" in html
    assert beacon.VERSION == "0.8.67"

def test_v087_provider_state_rate_heat_dot_direct_region():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 供应商选中叠加+外框：流量/到期任一触发取最严重
    assert "expDays<3?2:expDays<=7?1:0" in html
    assert "pct>80?2:pct>=70?1:0" in html
    assert '["#1f9d55","#f59e0b","#d92d20"][sev]' in html
    # 左供应商单列、右节点两列
    assert ".prov-list{grid-template-columns:1fr;" in html
    assert ".prov-nodes{display:grid;grid-template-columns:1fr 1fr" in html
    # 节点测速带供应商健康检查地址
    assert "sel.healthCheckUrl" in html and "data-delay-url" in html
    prov = beacon.live_providers({"providers": {"ProviderA": {
        "vehicleType": "HTTP", "healthCheck": {"url": "http://example.com/generate_204"},
        "subscriptionInfo": {"Upload": 1, "Download": 2, "Total": 100, "Expire": 9999999999},
        "proxies": [{"name": "节点A", "type": "Vless", "alive": True}]}}})
    assert prov[0]["healthCheckUrl"] == "http://example.com/generate_204"
    # 速率热力格四排，左侧简化箭头+速率
    assert 'id="rateHeat"' in html and "rate-cells" in html
    for k in ("proxyDown", "proxyUp", "directDown", "directUp"):
        assert k in html
    assert "drawRateCurve" in html and "getContext" not in html.split("function drawRateCurve")[1].split("let rulesHeatSig")[0]
    # 卡片状态小圆点可点击切换实时/历史（旧版 pointer-events:none 点不了）
    assert ".mode-badge{pointer-events:auto;cursor:pointer" in html
    assert ".mode-badge-static{pointer-events:none" in html
    assert 'el.title="点击切换历史/实时"' in html
    # 直连未知地区归中国大陆，代理仍节点名兜底
    assert beacon.classify(conn("d1", 1, 1, chains=("DIRECT",), dst="198.18.0.9"))["region"] == "中国大陆"
    assert beacon.classify(conn("d2", 1, 1, chains=("直连",), dst=""))["region"] == "中国大陆"
    assert beacon.classify(conn("p1", 1, 1, chains=("PROV2-JPN-02", "组"), dst="198.18.0.5"))["region"] == "日本"
    # 设置说明写清地区排行统计机制
    assert "地区排行统计机制" in html and "直连查不到真实 IP 时归中国大陆" in html
    assert "GeoIP 查目标 IP" in html and "节点名关键字兜底" in html
    assert "运作机制：先按 GeoIP" in html and "直连归中国大陆，真局域网保留局域网" in html
    # 速率上下行拆分
    beacon._live_prev.clear(); beacon._live_prev_ts[0] = 0
    beacon._update_live([conn("r1", 0, 0), conn("r2", 0, 0, chains=("DIRECT",))], {}, ts=4000)
    snap = beacon._update_live([conn("r1", 100, 300), conn("r2", 50, 150, chains=("DIRECT",))], {}, ts=4001)
    assert snap["rates"]["proxy_up"] == 100 and snap["rates"]["proxy_down"] == 300
    assert snap["rates"]["direct_up"] == 50 and snap["rates"]["direct_down"] == 150
    assert beacon.VERSION == "0.8.67"


def test_v087_mobile_overflow_search_rate_icons_top_theme():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 手机横向溢出收进屏幕、按钮换行
    assert "overflow-x:clip" in html
    assert ".card-head{flex-wrap:wrap!important" in html
    assert ".head-actions,.rank-head-actions,.map-head-actions{flex:1 1 100%;flex-wrap:wrap!important" in html
    assert ".rules-grid{grid-template-columns:repeat(3,minmax(0,1fr))}" in html
    # 手机所有搜索框放大镜（收起圆形、展开保留图标），且不再被 flex 撑开
    assert "input[type=search],.rank-search{flex:0 0 34px!important" in html
    assert "input[type=search]:focus,.rank-search:focus" in html
    assert "%3Ccircle cx='11' cy='11' r='7'/%3E" in html
    # 速率图标英文首字母、清空圆形刷新箭头
    assert 'id="rulesBtn" data-micon="R"' in html
    assert 'id="providerBtn" data-micon="P"' in html
    assert 'id="logBtn" data-micon="L"' in html
    assert html.count('class="clear-btn" data-micon="↻"') == 3
    assert 'data-micon="✕"' not in html
    # 顶部安全区主题色桌面历史橙、实时蓝；手机白天白、夜间黑（v0.8.8 补）
    assert '<meta name="theme-color" id="themeColor" content="#f3d9bd">' in html
    assert 'mobilePrefs.theme==="night"?"#000000":"#ffffff"' in html
    assert 'tc.setAttribute("content",topColor)' in html
    assert "html.live-top{background:#8fb8e8}" in html
    assert beacon.VERSION == "0.8.67"

def test_v088_mobile_expand_region_swipe_pull_offline():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 顶层同色卡点开展开、再点收起、只开一个，实时历史共用
    assert ".list-row.m-top{background:#eef4fb" in html
    assert "function toggleMobileExpand(dim,key)" in html
    assert "mobileExpand=null;renderRows(dim);anchor();return" in html
    assert "const prev=mobileExpand" in html
    for dim in ("group", "node", "domain", "device", "region"):
        assert f'toggleMobileExpand("{dim}"' in html
    assert "function mobileLiveTree(st)" in html and "function loadMobileTree()" in html
    assert "/api/chain-tree?group=" in html and "/api/region-tree?region=" in html
    # 展开动画
    assert ".m-expand{display:grid;grid-template-rows:0fr" in html
    assert ".m-expand.open{grid-template-rows:1fr" in html
    assert 'el.classList.add("open");st.animated=true' in html
    # 底部加地区、概览去地区
    assert 'data-mpage="7" title="地区" aria-label="地区"' in html
    assert 'body[data-mpage="1"] section[data-row="map"]{display:none!important}' in html
    assert 'body[data-mpage="7"] section[data-row="map"]{display:block!important}' in html
    # 左右滑动切栏目、记住滚动、顶部标题跟随、底部导航震动
    assert 'const MOBILE_PAGES=["1","2","3","4","6","8","7","5"]' in html
    assert "mobileScroll[mobilePage]=window.scrollY" in html
    assert "window.scrollTo(0,mobileScroll[page]||0)" in html
    assert '$("pageTitle").textContent=isMobile()?MOBILE_TITLES[page]:"Beacon"' in html
    assert "navigator.vibrate(10)" in html
    assert "Math.abs(dx)<84" in html
    # 概览三卡长条左右布局，速率/规则卡保留
    assert ".main-card{background:#f7f9fc" in html
    assert "flex-direction:row;align-items:center;justify-content:space-between" in html
    assert ".main-card .meta{text-align:right}" in html
    assert 'id="rateHeat"' in html and 'id="rulesHeat"' in html
    # 设置同风格内容不变、背景全白含顶部、底部导航保留颜色
    assert "html,body{background:#fff!important}" in html
    assert 'mobilePrefs.theme==="night"?"#000000":"#ffffff"' in html
    assert ".pane .row,.pane .collect-note" in html
    assert '#mobileNav button.on{background:rgba(249,115,22,.18)' in html
    # 历史模式隐藏代理模式选择
    assert 'pmPicker.style.display=globalMode==="live"?"":"none"' in html
    # 下拉刷新（取消手机刷新按钮）、离线提示
    assert "#refreshBtn{display:none!important}" in html
    assert 'id="pullRefresh"' in html and "松开刷新" in html and "刷新中…" in html
    assert 'id="offlineBar"' in html and "已离线，显示上次数据" in html
    assert 'window.addEventListener("offline",updateOffline)' in html
    assert beacon.VERSION == "0.8.67"


def test_v088_mobile_settings_only_mobile_day_night():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 手机设置只手机相关：隐藏桌面分类与桌面 pane，只显示手机 pane；桌面默认隐藏手机 pane
    assert "#pane-mobile{display:none}" in html
    assert ".side button{display:none!important}" in html
    assert "#pane-conn,#pane-data,#pane-collect,#pane-layout,#pane-look,#pane-help{display:none!important}" in html
    assert "#pane-mobile{display:block!important}" in html
    assert '$("paneTitle").textContent="手机设置"' in html
    # 白天白、夜间黑含顶部安全区
    assert 'data-mtheme="day">白天' in html and 'data-mtheme="night">夜间' in html
    assert "body.m-night{background:#000!important" in html
    assert 'mobilePrefs.theme==="night"?"#000000":"#ffffff"' in html
    assert 'tc.setAttribute("content",top)' in html
    # 震动/下拉/展开动画开关真实生效
    for cid in ("mVibrate", "mPull", "mAnim"):
        assert f'id="{cid}"' in html
    assert "if(!mobilePrefs.vibrate)return" in html
    assert "pullState=mobilePrefs.pull&&" in html
    assert "body.m-no-anim .m-expand" in html
    assert 'document.body.classList.toggle("m-no-anim",!mobilePrefs.anim)' in html
    # 默认栏目/默认实时历史选择并保存到本机
    assert 'id="mDefaultPage"' in html and 'id="mDefaultMode"' in html
    assert 'store.set("mobilePrefs",JSON.stringify(mobilePrefs))' in html
    assert 'let mobilePage=isMobile()?mobilePrefs.defaultPage:"1"' in html
    assert "if(isMobile()){globalMode=mobilePrefs.defaultMode" in html
    assert 'id="mSave"' in html and "已保存到本机" in html
    # 手机默认模式存路由器并回读；其余手机偏好仍存本机
    assert "readMobileControls();saveMobilePrefs();applyMobilePrefs();applyLook();" in html
    assert "await saveMobileDefaultMode()" in html
    assert beacon.VERSION == "0.8.67"


def test_v088_mobile_top_dot_no_search_time_usable():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 每页标题右呼吸圆点：实时绿、历史灰，点击切换；手机页眉每页都显示
    assert 'id="mobileModeDot"' in html
    assert "#mobileModeDot.live::before{background:#1f9d55}" in html
    assert "#mobileModeDot.hist::before{background:#7d8fa3}" in html
    assert "animation:livePulse 1.6s ease-in-out infinite" in html
    assert "header{display:flex!important}" in html
    assert '$("mobileModeDot").onclick=()=>setGlobalMode(globalMode==="live"?"history":"live")' in html
    assert "function syncMobileTop()" in html
    # 去手机搜索（桌面保留），残留搜索值清掉
    assert ".rank-search,#logKeyword{display:none!important}" in html
    assert 'document.querySelectorAll(".rank-search").forEach(inp=>inp.value="")' in html
    # 历史顶部时间选择、实时隐藏，按当前栏目选对应时间
    assert 'id="mobileTime"' in html and 'id="mobileTimeSel"' in html
    assert 'body[data-global-mode="live"] #mobileTime{display:none!important}' in html
    assert '"8":null' in html
    assert 'globalMode==="live"||!routeKey' in html
    # 展开不跳动：锚定被点卡片 + 关滚动锚定
    assert "function mobileRowEl(dim,key)" in html
    assert "window.scrollBy(0,diff)" in html
    assert "body,main,.list-row{overflow-anchor:none}" in html
    # 滑动不误触：阈值收紧、横向主导、滑后抑制点击
    assert "Math.abs(dx)<84" in html and "Math.abs(dx)<Math.abs(dy)*1.8" in html
    assert "suppressClickUntil=Date.now()+400" in html
    # 夜间可读、底部不遮挡
    assert "body.m-night .lab,body.m-night .meta" in html
    assert "body.m-night #mobileTime select" in html
    assert "body{padding-bottom:calc(88px + env(safe-area-inset-bottom))}" in html
    assert "main{padding-bottom:18px}" in html
    assert beacon.VERSION == "0.8.67"


def test_v088_mobile_cards_region_no_map_group_cats_sync():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 手机概览三卡左右对齐不换行
    assert ".main-card{flex-wrap:nowrap!important}" in html
    assert ".main-card .lab,.main-card .big,.main-card .meta,.main-card .meta span{" in html
    assert "white-space:nowrap!important" in html
    assert ".main-card>div:first-of-type{flex:1 1 auto;min-width:0;text-align:left}" in html
    assert ".main-card>div:last-of-type{flex:0 1 auto;min-width:0;text-align:right;margin-left:auto}" in html
    # 手机地区两模式取消地图（CSS 隐藏 + 不渲染），桌面保留
    assert "#mapWrap{display:none!important}" in html
    assert 'function drawMap(rows){if(isMobile())' in html
    # v0.8.30 固定分类不存路由器、不再同步旧自定义分类
    assert "syncGroupCats" not in html and "adoptServerGroupCats" not in html
    assert 'const GROUP_CATS=["一级策略组","二级策略组"]' in html
    # 后端规范化：自动分类删、空分类只留标记保留的、未设置过为 None 供迁移
    assert beacon.normalize_group_categories(None) is None
    out = beacon.normalize_group_categories(
        {"members": {"常用": ["Google", "Google", "HKG"], "策略组": ["X"],
                     "空类": [], "没标记空": []},
         "keep_empty": ["空类"]})
    assert out["members"] == {"常用": ["Google", "HKG"], "空类": []}
    assert out["keep_empty"] == ["空类"] and out["version"] == 0
    assert beacon.VERSION == "0.8.67"


def test_v088_mobile_live_groups_setting():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    assert "实时策略组显示" in html
    assert 'data-mlivegroups="traffic">活动' in html
    assert 'data-mlivegroups="all">全部策略组' in html
    assert 'liveGroups:"traffic"' in html
    assert 'if(!["traffic","all"].includes(mobilePrefs.liveGroups))mobilePrefs.liveGroups="traffic";' in html
    assert 'mobilePrefs.liveGroups=b.dataset.mlivegroups' in html
    assert 'if(dim==="group"&&isMobile()&&route!=="active")' in html
    assert 'rows=rows.filter(r=>r.total>0)' in html  # 排行只留有流量，全部走独立画面
    assert beacon.VERSION == "0.8.67"


def test_v088_web_bar_nowrap_alive_category_settings():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 条形图蓝紫占比：总计卡紫底蓝段，排行全部时蓝紫分段
    assert ".ratio{height:7px;border-radius:999px;background:var(--direct)" in html
    assert '$("ovRatio").parentElement.style.background="var(--direct)"' in html
    assert '<i class="purple" style="width:${((r.direct||0)/max*100)' in html
    # 卡片文字不换行，节点选择页可换行
    assert ".main-card .lab,.main-card .big,.main-card .meta" in html
    assert ".sel-item.node-card .sn{white-space:normal" in html
    assert 'class="sel-item node-card' in html
    # 策略组卡固定布局：图标/主体/右侧定宽，类型徽章右对齐定宽
    assert ".sel-item.group-card{display:grid;grid-template-columns:30px minmax(0,1fr) 58px" in html
    assert ".sel-item.group-card .type-tag{justify-self:end;min-width:62px" in html
    assert ".sel-item.group-card .sel-line1{display:grid;grid-template-columns:minmax(0,1fr) auto" in html
    # 选中节点不关闭
    assert "选中后原地更新，不重开选择页" in html
    assert "if(r&&r.ok){closePop()" not in html
    # 延迟橙改黄
    assert ".delay.mid{color:#c99700!important}" in html
    # 全部策略组设置按钮，分类操作在设置里
    assert "data-allgroups-settings" in html and 'title="策略组设置"' in html
    assert 'data-p="groups">策略组</button>' in html
    assert 'id="pane-groups"' in html and 'id="groupCatSettings"' in html
    assert "function renderGroupCatSettings()" in html
    assert "async function openGroupCatSettings(fromPop)" in html
    assert 'id="catEdit"' not in html  # 编辑入口已移出弹窗
    # 固定分类：弹窗内切分类/返回本地重渲染，打开时拉路由器记住的页签
    assert "async function openAllGroups(refresh=true)" in html
    assert "adoptGroupCategoryTab(st.group_category_tab)" in html
    assert "openAllGroups(false)" in html
    # 可用/总重算：未知成员不算可用，子组看成员，供应商 alive 兜底
    beacon._measured_delays.clear()
    out = beacon.live_proxies({"proxies": {
        "G": {"type": "Selector", "now": "A", "all": ["A", "B", "C", "SUB", "未知成员"]},
        "A": {"type": "Vless", "alive": True},
        "B": {"type": "Vless", "alive": False},
        "C": {"type": "Vless"},
        "SUB": {"type": "Selector", "now": "D", "all": ["D", "E"]},
        "D": {"type": "Vless", "alive": False},
        "E": {"type": "Vless", "alive": True}}},
        provider_nodes={"C": {"type": "Vless", "alive": False}})
    g = [x for x in out["groups"] if x["name"] == "G"][0]
    assert g["members"] == 5 and g["alive"] == 2  # A + SUB(E可用)；B/C/未知不算
    assert [n["alive"] for n in g["all"]] == [True, False, False, True, False]
    assert beacon.VERSION == "0.8.67"


def test_v088_delay_thresholds_setting_sync():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 设置里改数值分档（不是改颜色）：绿/黄阈值输入，桌面策略组设置与手机设置都有
    assert html.count("延迟数值分档") >= 2
    assert 'data-delay-kind="green"' in html and 'data-delay-kind="yellow"' in html
    assert "delayThresholds={green:150,yellow:400}" in html
    assert 'function delayCls(d){return d<=delayThresholds.green?"good":d<=delayThresholds.yellow?"mid":"bad"}' in html
    assert "d<=150" not in html and "d<=400" not in html
    # 保存到路由器同步，状态接口回读，改完已有延迟立即变色
    assert "body:JSON.stringify({delay_thresholds:delayThresholds})" in html
    assert "adoptDelayThresholds(s.delay_thresholds)" in html
    assert "function refreshDelayColors()" in html
    # 后端规范化：默认 150/400，黄必须大于绿，越界收紧，坏值回默认
    assert beacon.normalize_delay_thresholds(None) == {"green": 150, "yellow": 400}
    assert beacon.normalize_delay_thresholds({"green": 100, "yellow": 250}) == {"green": 100, "yellow": 250}
    assert beacon.normalize_delay_thresholds({"green": 500, "yellow": 400}) == {"green": 500, "yellow": 501}
    assert beacon.normalize_delay_thresholds({"green": "x", "yellow": -1}) == {"green": 150, "yellow": 151}
    assert beacon.VERSION == "0.8.67"


def test_v088_all_group_card_now_node_type():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 全部策略组卡片：当前节点名下方二级小字左对齐显示节点类型，不加徽章
    assert 'function nowTypeHtml(g)' not in html
    assert html.count('${nowTypeHtml(g)}') == 0  # v0.8.11 只显示第一/二级
    assert '.sel-item.group-card .sel-line3{display:block;text-align:left;font-size:11px' in html
    assert '.sel-item.group-card .sel-line3{display:block;text-align:left;font-size:11px;line-height:1.35;color:#9aa7b4;margin-top:2px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}' in html
    # 后端：当前是子策略组时追到实际节点类型；不在 /proxies 的节点用供应商类型兜底
    out = beacon.live_proxies({"proxies": {
        "Netflix": {"type": "Selector", "now": "HKG", "all": ["HKG"]},
        "HKG": {"type": "URLTest", "now": "PROV1-HKG-03", "all": ["PROV1-HKG-03"]},
        "PROV1-HKG-03": {"type": "Vless", "alive": True},
        "备用": {"type": "Selector", "now": "供应商节点", "all": ["供应商节点"]},
        "直连组": {"type": "Selector", "now": "DIRECT", "all": ["DIRECT"]}}},
        provider_nodes={"供应商节点": {"type": "Trojan", "alive": True}})
    by_name = {g["name"]: g for g in out["groups"]}
    assert by_name["Netflix"]["now"] == "HKG"
    assert by_name["Netflix"]["now_type"] == "VLESS"
    assert by_name["备用"]["now_type"] == "Trojan"
    assert by_name["备用"]["all"][0]["type_label"] == "Trojan"
    assert by_name["直连组"]["now_type"] == "Direct"
    assert beacon.VERSION == "0.8.67"


def test_v088_smart_node_meta_and_fixed_restore():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 节点卡布局参考：名称下小字 类型 / 传输 / 常用·偶尔·很少，延迟在右
    assert "function nodeMetaHtml(n)" in html
    assert 'n.transport' not in html.split('function nodeMetaHtml')[1].split('function weightBadgeHtml')[0]
    assert ".sel-item.node-card .node-meta{display:block;text-align:left" in html
    assert ".sel-item.node-card .delay{margin-left:auto" in html
    assert 'fetch("/api/live/weights?group="' in html
    assert '(info.type||"").toLowerCase()!=="smart"' in html  # 非 Smart 不查权重
    # 后端：类型/传输（udp 能力位、network 优先、供应商兜底）
    out = beacon.live_proxies({"proxies": {
        "Residential": {"type": "Smart", "now": "A", "all": ["A", "B", "C"]},
        "A": {"type": "AnyTLS", "alive": True, "udp": True},
        "B": {"type": "Vless", "alive": True, "network": "ws"},
        "C": {"type": "Trojan", "alive": True}}},
        provider_nodes={"C": {"type": "Trojan", "udp": True}})
    g = [x for x in out["groups"] if x["name"] == "Residential"][0]
    assert [(n["type_label"], n["transport"]) for n in g["all"]] == [
        ("anytls", "udp"), ("VLESS", "ws"), ("Trojan", "udp")]
    # Smart 权重三等分标签，兼容 Name/Rank/Weight
    usage = beacon._smart_usage([{"Name": "A", "Rank": 1, "Weight": 9},
                                 {"Name": "B", "Rank": 2, "Weight": 5},
                                 {"Name": "C", "Rank": 3, "Weight": 1}])
    assert usage == {"A": "常用", "B": "偶尔", "C": "很少"}
    assert beacon._smart_usage({"weights": {"A": 3, "B": 2, "C": 1}}) == usage
    # 手动选择固定；测速后清 fixed 恢复策略机制（select 不清）
    calls = []
    orig_api, orig_delay = beacon.mihomo_api, beacon._delay_one
    beacon.mihomo_api = lambda m, p, body=None, timeout=5: calls.append((m, p, body)) or {}
    beacon._delay_one = lambda name, url="", group="": 15
    try:
        r = beacon.live_action({"action": "switch_proxy", "group": "Residential", "name": "A"})
        assert r["fixed"] is True and ("PUT", "/proxies/Residential", {"name": "A"}) in calls
        beacon._api_cache["/proxies"] = (0, {"proxies": {"Residential": {"type": "Smart"}}})
        r = beacon.live_action({"action": "delay_all", "names": ["A"], "group": "Residential"})
        assert r["fixed_cleared"] is True
        assert ("DELETE", "/proxies/Residential", None) in calls
        beacon._api_cache["/proxies"] = (0, {"proxies": {"手动组": {"type": "Selector"}}})
        r = beacon.live_action({"action": "delay", "name": "A", "group": "手动组"})
        assert r["fixed_cleared"] is False
        assert ("DELETE", "/proxies/手动组", None) not in calls
    finally:
        beacon.mihomo_api, beacon._delay_one = orig_api, orig_delay
        beacon._api_cache.pop("/proxies", None)
    assert "fixed_cleared" in html and "测速后恢复" in open(
        os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"),
        encoding="utf-8").read()
    assert beacon.VERSION == "0.8.67"


def test_v089_mobile_top_controls_total_and_dim():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 下拉不跑屏：菜单限宽 + 打开时按实际位置钳制平移（流量类型/时间/代理模式）
    assert "function clampMenu(menu)" in html
    assert html.count("clampMenu(menu)") >= 2 and "clampMenu(mm)" in html
    assert ".route-menu,.time-menu,.mode-menu{max-width:calc(100vw - 16px)}" in html
    # 去重复标题：保留顶部，卡内标题隐藏（排行卡 + 地区卡）
    assert '.rank-card .card-title-wrap,section[data-row="map"] .card-title-wrap{display:none!important}' in html
    # 代理类型与时间并到顶部：顶部两个选择器，卡内按钮隐藏（日历菜单仍可开）
    assert '<span id="mobileRoute"></span><span id="mobileTime"></span>' in html
    assert 'id="mobileRouteSel"' in html and 'aria-label="选择代理类型"' in html
    assert "[data-routeseg] .route-picker>.time-btn" in html
    # 未展开只显示总流量，表头名称/总流量；下载上传只在展开链路
    assert '<span class="lh-total">总流量</span>' in html
    assert ".rank-card .list-row .num-down,.rank-card .list-row .num-up" in html
    assert 'class="num num-total"' in html
    assert "const ioTxt=(down,up)=>" in html and "下载 ${fmt(down||0)} · 上传 ${fmt(up||0)}" in html
    # 展开一张其他卡变淡（排行 + 地区）
    assert ".list-row.m-top.m-dim{opacity:.35}" in html
    assert html.count('mDim?"m-dim":""') == 2
    # 后端链路树带 up/down（策略组链/域名/设备/地区/节点共用构建）
    tree = beacon._build_tree("根", [(["组", "节点"], 300, "组\x1f节点", 300, 0, 100, 200)],
                              {"组\x1f节点": [{"key": "example.com", "up": 40, "down": 60, "total": 100}]})
    node = tree["tree"]["children"][0]["children"][0]
    assert (node["up"], node["down"], node["total"]) == (100, 200, 300)
    assert node["domains"][0]["up"] == 40 and node["domains"][0]["down"] == 60
    assert beacon.VERSION == "0.8.67"


def test_v089_mobile_chain_sibling_select_hides_others_and_domains():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 手机链路同级卡可点：带完整路径、选中态、键盘可达
    assert 'data-mchain-path="${esc(JSON.stringify(it.paths))}"' in html
    assert 'aria-pressed="${!!isSel}"' in html
    assert ".m-chain-node[data-mchain-path]{cursor:pointer" in html
    assert ".m-chain-node.sel{box-shadow:" in html
    # 选中只留祖先/选中/下级，其他同级隐藏并显示 +N
    assert "const items=allItems.filter(it=>inSel(it.paths))" in html
    assert "const hiddenN=allItems.length-items.length" in html
    assert "+${hiddenN} 已隐藏，再点选中项恢复" in html
    # 域名只收集选中分支（findNode 定位），未选中才收集全部
    assert "if(selPaths)selPaths.forEach(sp=>{const n=findNode(tree,sp);if(n)collect(n)})" in html
    assert "else collect(tree);" in html
    # 再点同一项恢复；切换/测速/关连接按钮不触发点选
    assert "st.chainSel=same?null:paths;" in html
    assert 'e.target.closest("[data-mswitch]")' in html
    assert 'e.target.closest("[data-delay]")' in html
    # 展开新卡默认无选中；实时重渲染签名带选中态，选中分支消失时自动恢复全部
    assert "animated:false,chainSel:null" in html
    assert "JSON.stringify(mobileExpand.chainSel||null)" in html
    assert "st.chainSel=null;selPaths=null" in html
    assert beacon.VERSION == "0.8.67"


def test_v089_mobile_all_groups_nav_two_per_row_expanded_full_width():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 设置全部 + 实时 + 导航策略组页 = 直接进全部策略组画面（内嵌同其他栏目，非弹窗）
    assert "function mobileAllGroupsActive()" in html
    assert 'document.body.dataset.mpage==="2"' in html
    assert '(mobileGroupViewOverride||mobilePrefs.liveGroups)==="all"&&cardMode("group")==="live"' in html
    assert '<div id="mobileAllGroups"></div>' in html
    assert "syncMobileAllGroups(page===\"2\")" in html
    assert '$("pageTitle").textContent=active?"全部策略组":"策略组"' in html
    assert "body.m-all-groups #mobileAllGroups{display:block}" in html
    assert 'body.m-all-groups #rows-group' in html  # 排行隐藏，不再把零流量组塞进排行
    # 一排两个，展开占满宽度，只开一个，其他变淡
    assert ".all-groups-grid{grid-template-columns:repeat(2,minmax(0,1fr))!important;" in html
    assert ".all-groups-grid .sel-item.m-group-card.expanded{grid-column:1/-1;" in html
    assert 'mobileAllExpanded=mobileAllExpanded===el.dataset.allgroup?"":el.dataset.allgroup' in html
    assert ".all-groups-grid .sel-item.m-group-card.m-dim{opacity:.62}" in html
    # 展开卡不能把其他行撑成空白大块：手机网格行高自动、卡片顶部对齐
    assert "grid-auto-rows:auto!important;align-items:start!important;" in html
    assert "align-self:start;height:auto;gap:5px;min-height:104px" in html
    # 完整名称：组名与当前节点名换行显示，不截断
    assert ".m-group-name{font-weight:700;color:#2b3644;line-height:1.35;white-space:normal;" in html
    assert ".m-group-now{display:flex;align-items:flex-start;gap:5px;" in html
    assert 'class="m-group-name">${esc(g.name)}</span>' in html
    # 展开内选节点/测速全部/收起，选中不关闭；分类与设置入口保留
    assert "function mobileGroupExpandHtml(g)" in html
    assert 'data-msel="${esc(n.name)}"' in html
    assert 'data-mdelay-all' not in html and 'data-mcollapse' not in html
    assert "data-allgroups-settings" in html
    assert 'action:"switch_proxy",group,name' in html
    # 弹窗打开全部策略组时同为两列展开整行（all-groups-grid 共用）
    assert html.count('class="sel-grid all-groups-grid"') == 2
    assert beacon.VERSION == "0.8.67"


def test_v089_mobile_settings_close_restores_page_and_nav_selection():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 进入设置前记住原栏目：底部导航点设置、齿轮、全部策略组设置入口都记录
    assert 'if(page==="5"&&mobilePage!=="5")settingsReturnPage=mobilePage;' in html
    assert "function captureSettingsReturn()" in html
    assert "function openSettings(){captureSettingsReturn();" in html
    assert "async function openGroupCatSettings(fromPop){\n captureSettingsReturn();" in html
    # 保存并关闭（及点遮罩关闭）统一走 afterSettingsClose，恢复原栏目，
    # setMobilePage 同步 body 栏目、顶部标题与底部导航选中，不再停留在设置
    assert "const page=settingsReturnPage||(mobilePage!==\"5\"?mobilePage:mobilePrefs.defaultPage);" in html
    assert "settingsReturnPage=null;setMobilePage(page,false)" in html
    assert 'x.className=x.dataset.mpage===page?"on":""' in html
    assert beacon.VERSION == "0.8.67"


def test_v089_group_category_add_actually_saves():
    # v0.8.30 起手动分类已停用：无新建/删除/勾选入口，旧数据安全忽略
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    assert 'id="newCat"' not in html and "data-catcheck" not in html
    assert "pushGroupCats" not in html and "saveGroupCatMembers" not in html
    assert "await ensureFull(); // 任何入口都补齐策略组数据，固定分类按配置现算" in html
    assert beacon.VERSION == "0.8.67"

def test_v0810_ten_items_local():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 1 模式选择仅手机移入 DNS 卡；桌面保留趋势/速率卡原位置，同一控件搬移不重复
    assert html.index('id="cardProxy"') < html.index('id="proxyModeMobileSlot"') < html.index('id="trendCard"')
    assert html.index('id="trendCard"') < html.index('id="proxyModeDesktopSlot"') < html.index('id="proxyModeBtn"')
    assert html.count('id="proxyModeBtn"') == 1 and html.count('id="proxyModePicker"') == 1
    assert 'slot=$(isMobile()?"proxyModeMobileSlot":"proxyModeDesktopSlot")' in html
    assert 'placeProxyModePicker();' in html
    assert '#proxyModeMobileSlot{display:none}' in html
    assert '#proxyModeDesktopSlot{display:none}' in html
    assert 'pmPicker.style.display=globalMode==="live"?"":"none"' in html
    # 2/4/8/9 手机顶部控制排 + 卡内控制排隐藏
    assert '<span id="mobileActions"></span>' in html
    assert 'id="mobileClear"' in html and 'id="mobileGroupAlt"' in html
    assert '.rank-card .card-head,section[data-row="map"] .card-head{display:none!important}' in html
    assert 'mobileGroupViewOverride=mobileAllGroupsActive()?"traffic":"all"' in html
    assert 'if(page==="2")resetMobileLiveGroupPage()' in html  # v0.8.22 切入策略组默认活动页
    # 3 手机全部策略组标题下整宽分段三按钮（全部/一级策略/二级策略）
    assert '${catTabsHtml(true)}' in html and '${catTabsHtml(isMobile())}' in html
    assert '按配置顺序 · 未命中的组也能点开选节点 · 一排两个' not in html
    # 5 分类分段三选一、状态刷新不覆盖、展开收起动画
    assert 'setAllCat(b.dataset.cat)' in html
    assert "data-gcat" not in html  # 设置里不再手动编辑分类
    assert 'st.closing=true' in html and 'mobileAllClosing' in html
    # 6 节点字号/延迟徽章缩小、无重复说明
    assert '.sel-item.node-card .sn{font-size:13px}' in html
    assert '.sel-item.node-card .delay{font-size:11px;padding:2px 7px' in html
    assert '点节点切换，点延迟测速' not in html
    # 7 当前出口省略不换行
    assert '.m-group-now{flex-wrap:nowrap;white-space:nowrap;overflow:hidden;text-overflow:ellipsis' in html
    # 10 图标去黑边
    assert 'class="brand-icon"' in html
    assert 'stroke="#e2e8f0"' not in beacon.FAVICON
    assert 'fill="#ffffff"' not in beacon.FAVICON
    assert beacon.VERSION == "0.8.67"


def test_v0811_bilingual_node_group_mobile_and_category_fix():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    assert beacon.VERSION == "0.8.67"
    # 双语两端、英文简洁不溢出、原有英文词保留
    assert 'id="langBtn"' not in html and 'id="mLangSeg"' in html and 'id="langSeg"' in html
    assert 'function applyLanguage' in html and 'body.lang-en' in html
    assert '"全部策略组":"All Groups"' in html and 'RULE' in html and 'GLOBAL' in html and 'DIRECT' in html
    # 节点权重徽章/排序/隐藏不可用/只显示类型
    assert '.weight-badge.frequent' in html and '.weight-badge.sometimes' in html and '.weight-badge.rare' in html
    assert 'data-node-picker' in html and '"sort"' in html and '"visibility"' in html
    assert 'liveGroupInfo(n.name)||n.alive!==false' in html
    assert 'const t=n.type_label||n.type||""' in html
    assert 'n.transport' not in html.split('function nodeMetaHtml')[1].split('function weightBadgeHtml')[0]
    # 策略组只第一/二级、类型徽章右上、展开无测速全部/收起/小字
    assert 'm-group-type' not in html.split('function allGroupCardHtml')[1].split('function bindAllGroups')[0]
    assert 'data-mdelay-all' not in html and 'data-mcollapse' not in html
    assert 'sel-item.group-card .sel-side' in html
    # 手机设置导航/速率同行/下拉震动/策略组设置标题行
    assert '#mobileNav{z-index:90!important;height:48px' in html
    assert '#trendCard .card-head{flex-wrap:nowrap!important' in html
    assert 'function vibratePull' in html and 'pullState.buzzed' in html
    assert 'id="mobileGroupSettings"' in html and '策略组显示' in html
    # 旧分类后端字段保留兼容但前端忽略；固定分类按配置现算
    assert '_settings_lock' in src
    assert "fixedGroupCats" in html and "serverGroupCatVersion" not in html
    # 后端分类版本规范化
    cats = beacon.normalize_group_categories({"members": {"A": ["G"]}, "keep_empty": [], "version": 3})
    assert cats["version"] == 3 and cats["members"] == {"A": ["G"]}


def test_v0812_desktop_group_card_delay_inside():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    assert beacon.VERSION == "0.8.67"
    assert "@media(min-width:701px)" in html
    assert ".all-groups-grid{grid-auto-rows:1fr;align-items:stretch}" in html
    assert ".sel-item.group-card{height:100%;min-height:94px;box-sizing:border-box;overflow:hidden" in html
    assert ".sel-item.group-card .sel-side{align-self:stretch;min-width:64px;height:100%" in html
    assert "justify-content:space-between" in html
    assert ".sel-item.group-card .sel-side .delay{display:inline-flex" in html
    assert ".sel-item.node-card{box-sizing:border-box;overflow:hidden}" in html


def test_v0812_node_head_dropdown_close_and_categories():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    assert beacon.VERSION == "0.8.67"
    # 返回与标题/右侧按钮垂直对齐
    assert ".chain-head{min-height:36px;align-items:center}" in html
    assert ".pop-back{height:32px;display:inline-flex;align-items:center" in html
    # 自定义下拉替代原生 select：箭头内距、菜单圆角、选项不溢出
    assert "node-picker-btn" in html and "data-node-picker" in html
    assert "padding:0 32px 0 13px" in html and ".node-picker-btn .chev{position:absolute;right:12px" in html
    assert ".node-picker-menu{position:absolute" in html and "border-radius:16px" in html
    assert ".node-picker-menu button{display:flex;width:100%" in html
    assert "<select data-node-sort" not in html and "<select data-hide-unavailable" not in html
    # 关闭/返回事件委托 + 异步重渲染不把已关闭弹窗重新打开
    assert 'e.target.closest("#popClose")' in html and 'e.target.closest("#popBack")' in html
    assert "firstLoad&&nodeSort===\"weight\"" in html
    assert '$("popOverlay").classList.contains("open")' in html
    # 手动分类已停用，无版本保存逻辑；页签选择存路由器
    assert "serverGroupCatVersion" not in html and "group_category_tab" in html
    # 分类设置先打开再同步，入口不像没反应
    assert "先打开设置再同步" in html

def test_v0812_header_buttons_unified_cn():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # 桌面页眉恢复固定 CN；手机每个页面顶部不显示，只在手机设置页，桌面/手机设置内保留 CN/English
    assert '<button type="button" id="langBtn" title="语言 / Language" aria-label="语言 / Language">CN</button>' in html
    assert '$("langBtn").onclick=()=>applyLanguage(lang==="en"?"zh":"en")' in html
    assert '.head-right #langBtn,.head-right #superBtn{display:none!important}' in html
    assert '.head-right #badge,.head-right .gear{height:34px' in html
    # v0.8.13 最终覆盖：实时/历史、CN、刷新、设置及手机图标按钮锁定同高，旧 badge padding 不得撑高
    assert '.head-right #badge,.head-right #langBtn,.head-right #superBtn,.head-right .gear,#mobileActions .gear' in html
    assert 'height:34px!important;min-height:34px!important;max-height:34px!important' in html
    assert '.head-right #badge{display:inline-flex!important;align-items:center!important;padding:0 14px!important}' in html
    assert html.count('data-lang="zh">CN</button>')==2
    assert html.count('data-lang="en">English</button>')==2


def test_v0812_core_uptime_not_beacon_start():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    assert "_mihomo_since" not in src and "_START_TS" not in src
    assert 'cfg.uptime_sec==null?null' in html and 'upSec==null?"":`<span class="meta-line">运行' in html
    assert "data.cgi" not in src and "BEACON_CORE_UPTIME" not in src and "Nightwatch" not in src
    # 官方/兼容 API 字段
    assert beacon._parse_core_start({"uptime": 3600}, fetched_ts=10000) == 6400
    assert beacon._parse_core_start({"startTime": 1700000000000}, fetched_ts=1700003600) == 1700000000
    assert beacon._parse_core_start({"version": "x"}, fetched_ts=10000) is None
    # 首次看到大累计不猜；累计清零才认定核心重启，并持久化跨 Beacon 重启
    beacon._core_uptime_state.update(loaded=True, known_start=None, source="",
                                     last_up=None, last_down=None, last_seen=0,
                                     last_saved=0, proc_checked=0, proc_start=None)
    beacon._observe_core_totals(10_000_000, 20_000_000, now=20000)
    assert beacon._core_uptime_state["known_start"] is None
    beacon._observe_core_totals(1000, 2000, now=20100)
    assert beacon._core_uptime_state["known_start"] == 20100
    assert beacon._core_uptime_state["source"] == "totals-reset"
    beacon._core_uptime_state.update(loaded=False, known_start=None, source="")
    beacon._load_core_state()
    assert beacon._core_uptime_state["known_start"] == 20100
    # mihomo API 给出 uptime 时直接显示
    beacon._core_uptime_state.update(loaded=True, known_start=None, source="",
                                     proc_checked=time.time(), proc_start=None)
    assert beacon._core_uptime({"uptime": 3600}, 30000, {}, None, now=30000) == (3600, "mihomo-api")
    # 无可靠数据返回 None，前端不显示运行时间
    beacon._core_uptime_state.update(loaded=True, known_start=None, source="",
                                     proc_checked=time.time(), proc_start=None)
    assert beacon._core_uptime({}, None, {}, None, now=30000) == (None, "")


def test_v0812_mobile_nav_fixed_height_bottom_safe_area():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    assert "--mobile-nav-h:42px" in html
    assert "--mobile-nav-bottom:max(var(--mobile-nav-gap),calc(env(safe-area-inset-bottom) - 22px))" in html
    assert "top:calc(100dvh - var(--mobile-nav-h) - var(--mobile-nav-bottom))!important" in html
    assert "bottom:auto!important;height:var(--mobile-nav-h)!important" in html
    assert "min-height:var(--mobile-nav-h)!important;max-height:var(--mobile-nav-h)!important" in html
    assert "body{padding-bottom:var(--mobile-nav-reserve)!important}" in html
    assert ".pane{padding-bottom:var(--mobile-nav-reserve)!important}" in html
    assert ".overlay{height:100vh;height:100dvh}" in html


def test_v0812_mobile_live_top_buttons_no_overflow():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 仅全部策略组页防溢出，不扩大到其他手机栏目
    assert "手机全部策略组页顶部：仅此页按钮组左移防溢出" in html
    assert "body.m-all-groups header{padding-left:14px!important;padding-right:14px!important;gap:6px!important;flex-wrap:nowrap!important;overflow:hidden}" in html
    assert "body.m-all-groups .head-right{margin-left:auto!important;margin-right:2px;gap:5px!important" in html
    assert "body.m-all-groups #pageTitle{font-size:19px;max-width:34vw}" in html
    assert "\n header{padding-left:14px!important" not in html


def test_v0812_node_display_only_in_group_settings_global_synced():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    # 排序/隐藏不可用只在策略组设置出现：桌面节点页标题右侧、手机展开区都不出现
    assert html.count("${nodeControlsHtml()}") == 1
    selector = html.split("function openGroupSelector")[1].split("let allCat=")[0]
    expand = html.split("function mobileGroupExpandHtml")[1].split("function allGroupCardHtml")[0]
    settings = html.split("function renderGroupCatSettings")[1].split("/* 外观")[0]
    assert "nodeControlsHtml" not in selector and "nodeControlsHtml" not in expand
    assert "${nodeControlsHtml()}" in settings and "bindNodeControls(box" in settings
    assert "m-group-expand-head" not in html
    # 全局：所有策略组共用同一 nodeSort/hideUnavailable，不按组保存
    assert "nodeSortByGroup" not in html and "hideUnavailableByGroup" not in html
    assert "对所有策略组生效，同步桌面与手机" in html
    # 存路由器同步两端：后端字段、status 下发、POST 保存回读、旧本机迁移
    assert "def normalize_node_display" in src and '"node_display": s["node_display"]' in src
    assert 'body:JSON.stringify({node_display:{sort:nodeSort,hide_unavailable:hideUnavailable}})' in html
    assert "adoptNodeDisplay(s.node_display)" in html and "迁移旧本机选择" in html
    assert beacon.normalize_node_display(None) is None
    assert beacon.normalize_node_display({"sort": "provider", "hide_unavailable": 1}) == {"sort": "provider", "hide_unavailable": True}
    assert beacon.normalize_node_display({"sort": "bad"}) == {"sort": "delay", "hide_unavailable": False}


def test_v0812_subgroup_direct_open_desktop_mobile():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 卡内当前二级组（Google -> HKG）是独立按钮，桌面/手机未展开都能直达
    assert "function subgroupNowHtml(g,mobile)" in html
    assert 'class="subgroup-link" data-subgroup="${esc(g.now)}"' in html
    assert "${subgroupNowHtml(g,true)}" in html and "${subgroupNowHtml(g,false)}" in html
    # 点击二级不误触一级展开/收起：按钮 stopPropagation，卡片与键盘都排除 data-subgroup
    assert 'root.querySelectorAll(".subgroup-link[data-subgroup]")' in html
    assert "e.preventDefault();e.stopPropagation();" in html
    assert 'closest("[data-delay],[data-msel],[data-subgroup],.m-group-expand")' in html
    assert 'closest("[data-msel],[data-subgroup]")' in html
    # 已展开一级后，手机列表/桌面选择页内部二级行只切换一级出口，不展开下级
    assert html.count('data-subgroup="${esc(n.name)}"') == 2
    assert "openSubgroup(name,()=>openGroupSelector(group,parentBack))" not in html
    assert "mobileSubToggle(group,name,0)" not in html
    assert "内部二级行是切换一级出口" in html
    assert "内部二级行只切换一级出口" in html
    assert html.count('title="切换到 ${esc(n.name)}"') == 2
    # 桌面返回全部策略组；手机不打开弹窗页，父卡内展开
    assert "openSubgroup(b.dataset.subgroup,()=>openAllGroups(false))" in html
    assert "mobileAllExpanded=b.dataset.subgroupParent" in html
    # 真实节点仍走原切换逻辑
    assert 'liveAction({action:"switch_proxy",group,name},null,false,true)' in html
    assert html.count('liveAction({action:"switch_proxy",group,name},null,false,true)') >= 2


def test_v0813_mobile_subgroup_inline_expand():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 手机一级卡点当前二级组：一级位置换成二级的全部策略组展开卡，
    # 与直接点开该二级组共用同一渲染函数，结构样式完全一致，不另做子卡
    assert "let mobileSubPath=[]" in html
    assert "function mobileSubToggle(parent,group,depth=0)" in html
    assert "function mobileGroupCardHtml(g,expanded,dim,closing)" in html
    assert "return mobileGroupCardHtml(info,true,false,mobileAllClosing===g.name)" in html
    assert "return mobileGroupCardHtml(g,expanded,dim,mobileAllClosing===g.name)" in html
    assert "mobileSubExpandHtml" not in html and "m-sub-expand" not in html
    assert "data-msubsel" not in html
    # 二级组原位置重复卡隐藏；经一级进入的二级卡点顶部整张收起
    assert 'if(viaParent&&g.name===subCtx.group&&g.name!==subCtx.parent)return""' in html
    assert "经一级进入的二级展开卡点顶部：整张收起" in html
    # 未展开点当前二级组记录父级上下文；手机不整页/弹窗，桌面仍直达二级页
    assert "mobileAllExpanded=b.dataset.subgroupParent" in html
    bind = html.split("function bindAllGroups")[1].split("async function openAllGroups")[0]
    assert "if(isMobile()){ // 手机：一级位置换成二级的全部策略组展开卡" in bind
    assert "openSubgroup(b.dataset.subgroup,()=>openAllGroups(false))" in bind
    assert "closePop();renderMobileAllGroups" not in bind
    # 二级展开卡内行走同一 data-msel 切换逻辑，切换后保持展开
    assert "在二级展开卡内切换二级出口时保持展开" in bind
    assert 'liveAction({action:"switch_proxy",group,name},null,false,true)' in bind
    # 展开状态进渲染签名，刷新不丢；分类/收起清理路径
    assert "mobileAllClosing,mobileSubPath" in html
    assert html.count("mobileSubPath=[]") >= 3


def test_v0814_expanded_subgroup_row_switches_not_expands():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    bind = html.split("function bindAllGroups")[1].split("async function openAllGroups")[0]
    # 只有卡面当前二级图标/名称（subgroup-link）负责展开/打开二级
    assert bind.count("mobileSubToggle(") == 1
    assert "mobileSubToggle(b.dataset.subgroupParent,b.dataset.subgroup,0)" in bind
    assert "openSubgroup(b.dataset.subgroup,()=>openAllGroups(false))" in bind
    # 手机一级/二级展开列表内部行共用同一 data-msel 切换，桌面选择页内部行也走 switch_proxy
    assert bind.count('liveAction({action:"switch_proxy",group,name},null,false,true)') == 1
    selector = html.split("function openGroupSelector")[1].split("let allCat=")[0]
    assert 'liveAction({action:"switch_proxy",group,name},null,false,true)' in selector
    assert "openSubgroup(name" not in selector
    # 手机切换一级后清掉旧二级上下文；二级卡内切换保持展开
    assert "切换一级出口才清掉旧二级上下文" in bind
    assert "if(!(subCtx&&mobileAllExpanded===subCtx.parent&&group===subCtx.group))mobileSubPath=[]" in bind


def test_v0812_rule_group_hits_and_rate_summary():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    assert "规则与策略命中" in html and 'id="groupHitsGrid"' in html
    assert ".slice(0,12)" in html and ".slice(0,6)" in html
    assert "repeat(6,minmax(0,1fr))" in html
    assert 'data-group-hit' in html and 'openLiveDetail("group",name)' in html
    assert "hit-link-on" in html and "data-allgroup" in html
    assert "rate-summary" in html and "代理<span" in html and "直连<span" in html
    rate_js = html.split("function drawRateCurve()")[1].split("let rulesHeatSig")[0]
    assert "颜色越深速率越快" not in rate_js
    assert '<div class="rate-foot"><span>2分钟前</span><div class="rate-summary">' in rate_js
    assert '</div><span>现在</span></div>' in rate_js
    assert ".rate-foot{display:grid;grid-template-columns:1fr auto 1fr" in html
    assert "grid-template-columns:repeat(2,242px)" in html
    assert ".rate-summary .rval{display:inline-block;width:76px;min-width:76px" in html
    assert "rate-lab" not in rate_js



def test_v0813_rule_group_hits_cumulative():
    # v0.8.25 起规则与策略命中统一当前连接口径：关闭马上消失，累积看历史。
    def tt(cid, up, down):
        return {**conn(cid, up, down, host="www.tiktok.com", chains=("PROV1-HKG-01", "TikTok")),
                "rule": "RuleSet", "rulePayload": "TikTok-Domain"}
    beacon._update_live([tt("t1", 100, 1000)], {}, ts=10000)          # 策略组播种 1100
    beacon._update_live([tt("t1", 150, 1500)], {}, ts=10001)          # +550
    out = beacon.live_payload()
    assert out["rule_hits"][0]["key"] == "TikTok-Domain" and out["rule_hits"][0]["count"] == 1
    assert out["rule_hits"][0]["total"] == 1650                     # 快照当前总量
    assert out["group_hits"][0]["key"] == "TikTok" and out["group_hits"][0]["total"] == 1650
    beacon._update_live([], {}, ts=10002)                              # 关闭：规则与策略都消失
    out = beacon.live_payload()
    assert out["rule_hits"] == [] and out["group_hits"] == []
    beacon._update_live([tt("t1", 150, 1500)], {}, ts=10003)          # 同 id 重现不重复计策略组
    beacon._update_live([tt("t2", 10, 500), tt("t2b", 0, 100),
                         {**conn("g1", 0, 99999), "rule": "RuleSet", "rulePayload": "ai"}],
                        {}, ts=10004)                                  # 新短连接全量 +510+100
    out = beacon.live_payload()
    # 规则按连接数降序：TikTok 2 条在 ai 1 条前，哪怕 ai 流量更大
    assert [h["key"] for h in out["rule_hits"]] == ["TikTok-Domain", "ai"]
    assert out["rule_hits"][0]["count"] == 2
    groups = {g["key"]: g for g in out["group_hits"]}
    assert groups["TikTok"]["total"] == 610  # 当前快照只剩 t2+t2b，t1 已关闭不计
    beacon._update_live([], {}, ts=10005)
    assert beacon.live_payload()["group_hits"] == []
    beacon._update_live([tt("t3", 1000, 9000)], {}, ts=10006)
    out = beacon.live_payload()
    assert out["group_hits"][0]["total"] == 10000 and out["group_hits"][0]["count"] == 1
    assert out["rule_hits"][0]["key"] == "TikTok-Domain" and out["rule_hits"][0]["count"] == 1
    beacon._update_live([tt("t3", 1100, 9500)], {}, ts=10008)
    out = beacon.live_payload()
    assert out["group_hits"][0]["total"] == 10600
    assert out["rule_hits"][0]["total"] == 10600
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    assert "liveData.group_hits" in html and "/api/live/clear-hits" not in html
    assert "规则与策略命中" in html and "${h.count} conns</div>" in html
    # 策略命中卡只图标+名称，不显示「N 条 · 流量」小字；规则命中小字保留
    assert "${h.count} 条 · ${fmt(h.total)}" not in html
    assert '<span class="group-hit-main"><span class="rn">${esc(h.key)}</span></span>' in html
    assert beacon.VERSION == "0.8.67"


def test_v0813_mobile_nav_icon_only():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    nav = html.split('<nav id="mobileNav"', 1)[1].split("</nav>", 1)[0]
    # 只图标不要文字：七个按钮各一个线条 SVG，名称只留 title/aria-label
    assert nav.count("<button ") == 8 and nav.count("<svg ") == 8
    for page, label in [("1","概览"),("2","策略组"),("3","节点"),("4","域名"),("6","设备"),("7","地区"),("5","设置")]:
        assert f'data-mpage="{page}"' in nav and f'aria-label="{label}"' in nav
        assert f'>{label}</button>' not in nav
    # 设置是扳手（与 GEAR_SVG 同路径），不是齿轮
    assert 'M14.7 6.3a1 1 0 0 0 0 1.4l1.6 1.6' in nav
    # 统一线条、选中浅橙底橙色（含实时模式不改蓝）、夜间适配
    assert '#mobileNav button svg{width:23px;height:23px;fill:none;stroke:currentColor;stroke-width:1.9' in html
    assert '#mobileNav button.on,body.live-bg #mobileNav button.on{background:#fff0e4!important;color:#f59e0b!important' in html
    assert 'body.m-night #mobileNav button.on' in html
    # 固定高度/底部/安全区不变
    assert '--mobile-nav-h:42px' in html and 'env(safe-area-inset-bottom)' in html
    assert '#mobileNav button{height:34px!important' in html
    assert beacon.VERSION == "0.8.67"


def test_v0813_mobile_group_outside_tap_collapse_and_lower_nav():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 点外部收起：全部策略组卡与策略组排行展开都处理，顶部原收起逻辑保留
    assert 'function closeMobileAllExpandedOutside()' in html
    assert 'function closeMobileGroupExpandOutside()' in html
    assert 'mobileAllExpanded=mobileAllExpanded===el.dataset.allgroup?"":el.dataset.allgroup' in html
    # 卡内节点/二级组在 expanded 卡内，其他策略组与交互控件不误收
    assert '.m-group-card.expanded,[data-allgroup],.list-row.group-row.open' in html
    assert 'button,input,select,textarea,a,[role=\\"button\\"],header,#mobileNav,.overlay' in html
    assert 'closeMobileAllExpandedOutside();' in html and 'closeMobileGroupExpandOutside()});' in html
    # 导航改矮：42px 容器、34px 图标点击区、6px 底部间距，仍固定安全区
    assert '--mobile-nav-h:42px;--mobile-nav-gap:6px' in html
    assert '#mobileNav button{height:34px!important;min-height:34px!important;max-height:34px!important' in html
    assert 'top:calc(100dvh - var(--mobile-nav-h) - var(--mobile-nav-bottom))!important' in html
    assert 'env(safe-area-inset-bottom)' in html
    assert beacon.VERSION == "0.8.67"


def test_v0813_mobile_default_mode_router_sync_and_cache_version():
    # 后端：未设置返回 None 供迁移；合法值规范化，非法值不保存
    assert beacon.normalize_mobile_default_mode(None) is None
    assert beacon.normalize_mobile_default_mode("live") == "live"
    assert beacon.normalize_mobile_default_mode("history") == "history"
    assert beacon.normalize_mobile_default_mode("bad") is None
    old = beacon.load_settings()
    try:
        beacon.save_settings({**old, "mobile_default_mode": "live"})
        assert beacon.load_settings()["mobile_default_mode"] == "live"
        beacon.save_settings({**old, "mobile_default_mode": "history"})
        assert beacon.load_settings()["mobile_default_mode"] == "history"
    finally:
        beacon.save_settings(old)
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    assert '"mobile_default_mode": s["mobile_default_mode"]' in src
    assert 'body.get("mobile_default_mode") in ("history", "live")' in src
    # 首页/manifest 每次向路由器校验，world.js 带版本；旧手机缓存不能继续冒充新版
    assert 'Cache-Control", "no-cache, must-revalidate"' in src
    assert 'HTML_ETAG' in src and 'X-Beacon-Version' in src
    assert '"start_url": "/?v=" + VERSION' in src
    assert 'q.get("v", [""])[0] == VERSION' in src
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    assert 'content="__BEACON_VERSION__"' in html
    assert '/world.js?v=__BEACON_VERSION__' in html
    assert '/manifest.webmanifest?v=__BEACON_VERSION__' in html
    assert "__BEACON_VERSION__" not in beacon.HTML and beacon.VERSION in beacon.HTML
    # 前端：保存回读、首次 status 应用、手动切换不被后续 status 覆盖、BFCache 恢复重应用
    assert "async function saveMobileDefaultMode()" in html
    assert 'body:JSON.stringify({mobile_default_mode:want})' in html
    assert 'fetch("/api/status",{cache:"no-store"})' in html
    assert "默认模式已保存到路由器并回读确认" in html
    assert "function adoptMobileDefaultMode(v)" in html
    assert "adoptMobileDefaultMode(s.mobile_default_mode)" in html
    assert "mobileDefaultModeStartupChecked" in html and "mobileModeTouched" in html
    assert "setGlobalMode(v,true)" in html
    assert 'window.addEventListener("pageshow"' in html and "e.persisted" in html
    assert "readMobileControls()" in html
    # 导航新代码明确 42px，缓存版本随首页一起校验
    assert "--mobile-nav-h:38px;--mobile-nav-gap:6px" in html
    assert beacon.VERSION == "0.8.67"


def test_v0813_rate_summary_no_jitter():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    assert 'grid-template-columns:repeat(2,242px)' in html
    assert 'font-variant-numeric:tabular-nums' in html and 'class="rval"' in html and 'min-width:76px' in html


def test_v0814_super_map_history_yesterday_frames_and_caps():
    # 昨天自然日 24 帧；已有交叉账拼设备/域名/规则/组/二级/节点/地区
    start, end = beacon._super_range("yesterday")
    assert end - start == 86400
    c = beacon.db(); sep = beacon.CROSS_SEP
    # 用远未来昨天相对时间不可控，改直接验证 query 的范围与帧结构：
    # 在昨天范围内写入唯一名称，查完清理，避免污染其它顺序测试。
    rows = [
        (start, "region_domain_chain", sep.join(["中国香港", "super-google.example", "SuperGoogle", "SuperHKG", "SuperNode"]), "代理", 100, 900),
        (start + 3600, "region_domain_chain", sep.join(["新加坡", "super-tiktok.example", "SuperTikTok", "SuperNode2"]), "代理", 50, 450),
        (start, "device_group", sep.join(["SuperMacBook", "代理", "SuperGoogle"]), "代理", 100, 900),
        (start, "rule_group", sep.join(["super-google.example", "SuperGoogle"]), "代理", 100, 900),
    ]
    c.executemany("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)", rows)
    c.commit(); c.close()
    try:
        d = beacon.query_super_map("yesterday")
        assert d["start"] == start and d["end"] == end and len(d["frames"]) == 24
        nodes = {(n["type"], n["name"]): n for n in d["nodes"]}
        for key in [("device", "SuperMacBook"), ("domain", "super-google.example"),
                    ("rule", "super-google.example"), ("group", "SuperGoogle"),
                    ("subgroup", "SuperHKG"), ("node", "SuperNode"), ("region", "中国香港")]:
            assert key in nodes, key
        assert nodes[("group", "SuperGoogle")]["total"] == 1000
        assert nodes[("domain", "super-google.example")]["frames"] == {"0": 1000}
        assert nodes[("domain", "super-tiktok.example")]["frames"] == {"1": 500}
        edges = {(e["a"], e["b"]): e for e in d["edges"]}
        # 顺序边与组->叶子边重合只计一次，不把 500 算成 1000
        pair = tuple(sorted(("group:SuperTikTok", "node:SuperNode2")))
        assert edges[pair]["total"] == 500
        assert d["meta"]["rule_history"] is True
        # 整体流量取主路径账未截断总量/逐帧总量，供背景呼吸频率使用（不重复计设备/规则账）
        assert len(d["meta"]["frame_totals"]) == 24
        assert d["meta"]["total_traffic"] == sum(d["meta"]["frame_totals"])
        assert d["meta"]["frame_totals"][0] >= 1000 and d["meta"]["frame_totals"][1] >= 500
        assert d["meta"]["total_traffic"] >= 1500
        assert len(d["nodes"]) <= d["meta"]["node_cap"]
        assert len(d["edges"]) <= d["meta"]["edge_cap"] == 340
    finally:
        c = beacon.db()
        for hour, dim, key, route, up, down in rows:
            c.execute("DELETE FROM hourly WHERE hour_ts=? AND dim=? AND key=? AND route=?",
                      (hour, dim, key, route))
        c.commit(); c.close()


def test_v0814_super_map_rule_ledger_and_frontend_desktop_only():
    # 规则账低基数：classify 带 rule，add_delta 记 rule_group
    dims = beacon.classify({**conn("super-rule", 10, 90), "rule": "DomainSuffix",
                            "rulePayload": "super-rule.example"})
    assert dims["rule"] == "super-rule.example"
    beacon._pending.clear()
    beacon.add_delta(dims, 10, 90, ts=1700000000)
    assert any(k[1] == "rule_group" and k[2].startswith("super-rule.example")
               for k in beacon._pending)
    beacon._pending.clear()
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    assert 'id="superBtn"' in html and "超级导图" in html
    assert ".head-right #superBtn{display:none!important}" in html  # 手机不加
    assert 'if(isMobile())return;' in html.split("function openSuperMap()")[1].split("function closeSuperMap")[0]
    assert 'id="superOverlay"' in html and "super-route" in html and "animateMotion" in html  # v0.8.18 小光点
    assert "function superCollageEvents" in html and "super-repeat" in html
    assert "function superAdjacency" in html and "direct" in html and "second" in html
    assert "function superRoutePath" in html and "不压任何卡片" in html
    assert 'data-super-range="yesterday"' in html and "function superTogglePlay" in html
    assert "function superBuildLive" in html and "连接断开随下一帧消失" in html and "真实全部断开约晚一帧" in html and "马上消失" not in html and "age>8" not in html
    assert '"/api/super-map"' in src and "def query_super_map" in src
    # 手机概览第一页保留模式徽章，其他页不显示；历史概览移除流量类型，只留时间与徽章
    assert '.head-right #badge,#modeNote{display:none!important}' in html
    assert 'body[data-mpage="1"] .head-right #badge{display:inline-flex!important' in html
    assert 'const hideOverviewRoute=mobilePage==="1"&&globalMode!=="live"' in html
    assert 'if(!isMobile()||!routeKey||hideOverviewRoute)' in html
    # 清空只图标无文字

    assert '#mobileActions .clear-btn,.card-head .clear-btn{font-size:0!important' in html
    assert 'id="mobileClear" title="清空" aria-label="清空"></button>' in html
    assert beacon.VERSION == "0.8.67"


def test_v0815_super_routes_language_rules_mobile_blank_uptime():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    # 超级导图：v0.8.18 实线小光点，实时流动、历史静止
    assert "animateMotion" in html and "super-dot" in html
    assert "stroke-dasharray" not in html.split(".super-route{")[1].split("}")[0]
    assert 'superState.mode==="live"' in html and "fade" not in html
    assert "速率越快光点流动越快" not in html and "faster rate, faster dots" not in html
    # 选中只留关联导线；v0.8.18 起隐藏无关联与重复卡
    assert 'path.style.display=related?"":"none"' in html
    assert 'el.classList.toggle("hidden",!!sel&&(!related||repeat))' in html
    assert "直接关联：" in html and "间接关联：" not in html
    assert "已省略" not in html and "低流量卡" not in html and "已限量显示" not in html
    # 按钮灰字、语言 CN/EN、规则单位 rules
    assert '#superBtn{' in html and 'color:#5b6a78!important;cursor:pointer!important;white-space:nowrap!important}' in html
    assert 'langBtn.textContent=lang==="en"?"EN":"CN"' in html
    assert "${h.count} conns</div>" in html
    # 手机选择原地更新并抑制整页重渲染，不闪空白
    assert "function markMobileGroupSelection(root,group,name)" in html
    assert "mobileSelectionSuppressUntil=Date.now()+1500" in html
    assert "if(isMobile()&&Date.now()<mobileSelectionSuppressUntil&&box.innerHTML)return" in html
    assert 'liveAction({action:"switch_proxy",group,name},null,false,true)' in html
    # 运行时间不再读外部监控：无 data.cgi、无专用环境变量
    assert 'data.cgi' not in src and 'BEACON_CORE_UPTIME' not in src
    assert beacon.VERSION == "0.8.67"


def test_v0816_super_collage_fill_repeat_gradient_and_routes():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    # 无维度标题、全图标拼贴铺满整个网页，含顶部/底部文字区下方
    assert "无维度标题、拼贴布满网页" in html
    assert ".super-world{position:absolute;inset:0}" in html
    assert "super-kind" not in html and 'class="super-icon"' in html
    assert "function superIconHtml(node)" in html
    assert 'node.type==="group"||node.type==="subgroup"' in html and "iconHtml(node.name)" in html
    assert '"icons": group_icons()' in src
    # 卡片不足重复填充，重复卡点选原卡；标题/说明/图例叠加且渐变过渡无硬边
    assert "primaryAt" in html and "repeat:!primary" in html
    assert "super-repeat" in html and "重复卡点选对应原卡" in html
    assert ".super-overlay::after" in html and ".super-bottom::before" in html
    assert "linear-gradient(to bottom,rgba(255,250,243,.82)" in html
    assert "linear-gradient(to top,rgba(245,249,255,.84)" in html
    assert "顶部/底部文字叠加处渐变过渡，不用硬边遮罩" in html
    # 背景历史橙、实时蓝
    assert "background:linear-gradient(160deg,#fff7ed" in html
    assert ".super-overlay.live{--super-card-bg:#f5f9ff;background:linear-gradient(160deg,#eff6ff" in html
    assert '$("superOverlay").classList.toggle("live",mode==="live")' in html
    # v0.8.19 长条卡纯色不渐变；实时速率/流量仍可选作卡片数值
    assert "function superFill" not in html and "function superCardStyle(node,selected,centered)" in html
    assert "background:var(--card-bg,var(--dim-color))" in html
    assert 'id="superMetricSeg"' in html and 'data-super-metric="rate"' in html
    assert 'data-super-metric="traffic"' in html and "superState.metric" in html
    assert "proxyRate" in html and "directRate" in html
    # v0.8.20 七维度颜色拉开：策略组蓝、二级玫红、节点靛蓝、设备青、域名淡橙、规则天蓝、地区橙
    for color in ["#1677ff", "#06b6d4", "#fff7ed", "#38bdf8", "#e11d48", "#6366f1", "#f59e0b"]:
        assert color in html
    assert "border:2px solid transparent" in html  # 卡片无彩色外边框
    assert "box-shadow:0 0 16px var(--dim-color)" not in html  # v0.8.17 取消外发光
    # v0.8.18 选中隐藏无关联与重复卡；只关联线，中心出发、卡下、圆角转弯
    assert ".super-node.hidden{display:none!important}" in html
    assert 'el.classList.toggle("hidden",!!sel&&(!related||repeat))' in html
    assert 'path.style.display=related?"":"none"' in html
    assert 'const related=!!sel&&(edge.a===sel||edge.b===sel)' in html  # 没选中不出现导线
    assert ".super-routes{position:absolute;inset:0;width:100%;height:100%;z-index:1" in html
    assert "#superNodes{position:absolute;inset:0;z-index:2}" in html
    assert "function superRoutePath(a,b)" in html and "Q${mx} ${a.y}" in html
    assert "stroke-linejoin:round" in html
    # 实时小光点流动、历史静止
    assert 'superState.mode==="live"' in html and "fade" not in html and "animateMotion" in html
    # 策略组/二级策略有原图标才显示；没有不补默认、不留图标占位
    assert 'return icons[node.name]?iconHtml(node.name):""' in html
    assert '${icon?`<span class="super-icon">${icon}</span>`:""}' in html
    assert beacon.VERSION == "0.8.67"


def test_v0817_super_no_glow_no_invented_icons_routes_and_contrast():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 取消卡片与图例外发光；悬停不位移、不抬层，避免卡片叠加
    assert "box-shadow:0 0 16px var(--dim-color)" not in html
    assert "box-shadow:0 0 24px var(--dim-color)" not in html
    assert "box-shadow:0 0 30px var(--dim-color)" not in html
    assert ".super-card{" in html and "box-shadow:none" in html
    assert ".super-legend i{" in html and "box-shadow:none" in html
    assert ".super-node:hover .super-card{transform:translateY" not in html
    # 卡片严格占自己的格子，不用大于格子的最小尺寸
    assert "cardW=Math.max(1,cellW-gapX),cardH=Math.max(1,cellH-gapY)" in html and "width:cardW,height:cardH" in html
    assert "width:Math.max(54,cellW-gap)" not in html
    # 只显示策略组/二级策略原图标；设备/域名/规则/节点/地区不自加图标、不占位
    icon_fn = html.split("function superIconHtml(node){")[1].split("function superCardStyle")[0]
    assert 'icons[node.name]?iconHtml(node.name):""' in icon_fn
    for invented in ["📱", "📺", "📡", "💻", "🇨🇳", "📍", "🌐", "🧭", "🛰️"]:
        assert invented not in icon_fn
    assert '${icon?`<span class="super-icon">${icon}</span>`:""}' in html
    # 没选中不出现导线；选中只留直接关联，线在不透明卡片下方、圆角转弯
    assert 'const related=!!sel&&(edge.a===sel||edge.b===sel)' in html
    assert 'path.style.display=related?"":"none"' in html
    assert 'path.style.opacity=String(related?0.98:0)' in html
    assert ".super-routes{position:absolute;inset:0;width:100%;height:100%;z-index:1" in html
    assert "#superNodes{position:absolute;inset:0;z-index:2}" in html
    assert "background:var(--card-bg,var(--dim-color))" in html
    assert "function superRoutePath(a,b)" in html and "Q${mx} ${a.y}" in html
    assert "stroke-linejoin:round" in html
    # v0.8.19 长条纯色、文字居中，选中灰黑，副文字跟随
    assert "function superFill" not in html
    assert 'if(selected||centered)return{background:"#26313f",color:"#fff",border:"transparent"}' in html
    assert "card.style.color=style.color" in html and "card.style.borderColor=style.border" in html
    assert ".super-sub{display:block;min-width:0;max-width:100%;color:inherit;opacity:.88" in html
    assert beacon.VERSION == "0.8.67"


def test_v0818_super_outline_hide_solid_dot_legend_brand_and_active_route():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 超级导图：长条纯色不渐变、文字居中、淡背景不灰蒙蒙
    assert "function superFill" not in html and "function superCardStyle(node,selected,centered)" in html
    assert "border:2px solid transparent" in html  # 卡片无彩色外边框
    assert "background:var(--card-bg,var(--dim-color))" in html
    assert "background:linear-gradient(160deg,#fff7ed" in html
    assert "background:linear-gradient(160deg,#eff6ff" in html
    assert "filter:grayscale(1)" not in html.split(".super-node.hidden")[1].split(".super-icon")[0]
    # 选中隐藏无关联与重复卡，点空白取消
    assert ".super-node.hidden{display:none!important}" in html
    assert 'const repeat=el.classList.contains("super-repeat")' in html
    assert 'el.classList.toggle("hidden",!!sel&&(!related||repeat))' in html
    assert 'if(superState.open&&!e.target.closest(".super-node"))' in html
    assert "function superClearSelection()" in html and "superClearSelection()});" in html
    # 实线小光点：实时流动速率越快越快，历史静止；说明文案
    assert ".super-dot{pointer-events:none}" in html and "animateMotion" in html
    assert 'dot.setAttribute("r","2.6")' in html
    assert 'motion.setAttribute("repeatCount","indefinite")' in html
    assert "Math.log10(1+rate)" in html and 'motion.setAttribute("dur","indefinite")' in html
    assert "速率越快光点流动越快" not in html  # 实时连接数改放标题后，见 v0830 专项
    assert '$("superNote").textContent="";superSetLiveNote(conns.length);' in html  # 连接数放标题后更新
    assert "实时加载失败，保留旧数据：" in html and "正在加载历史关联…" in html
    assert "速率越快导线移动越快" not in html
    # 图例右上角；左上 Beacon 图标 + Beacon + 超级导图小字
    assert ".super-legend{display:flex;align-items:center;flex:0 1 auto;height:var(--super-control-h)" in html  # v0.8.20 图例进顶部一排
    assert html.index('id="superLegend"') < html.index('class="super-bottom"')
    assert '<span>超级导图</span><span class="super-live-note" id="superLiveNote"></span>' in html
    assert ".super-brand span{font-size:13px" in html
    # 活动只属于实时排行卡：绿色圆点、网页手机都有、实时每卡默认活动、趋势不加
    assert '["active","活动","#22c55e"]' in html
    assert 'const RANK_ROUTE_KEYS=["group","node","domain","device","map"]' in html
    assert 'function routeOptsFor(key){return RANK_ROUTE_KEYS.includes(key)&&cardMode(key)==="live"?ROUTE_OPTS:ROUTE_OPTS.slice(0,3)}' in html
    # 历史与实时流量类型分开保存：历史只认全部/代理/直连并保留原选择，实时排行默认活动
    assert 'store.get("routesHistory","{}")' in html and 'store.get("routesLive","{}")' in html
    assert 'if(!["all","代理","直连"].includes(routesHistory[k]))' in html
    assert 'routesLive[k]=RANK_ROUTE_KEYS.includes(k)?"active":routesHistory[k]' in html
    assert "const routeState={history:routesHistory,live:routesLive}" in html
    assert "function routeFor(key){return routeState[cardMode(key)][key]}" in html
    assert "function setRoute(key,value){routeState[cardMode(key)][key]=value;saveRoutes()}" in html
    assert "routesActiveDefault" not in html
    assert "function activeKeys(dim)" in html and "function activeFilteredRows(dim,rows)" in html
    assert 'if(cardMode(routeKey)!=="live"||routeFor(routeKey)!=="active")return rows||[]' in html
    assert 'if(route==="active")rows=activeFilteredRows(dim,rows)' in html
    assert "const all=activeFilteredRows(dim,rowsByDim[dim]||[])" in html
    assert "routeOptsFor(routeKey)" in html  # 手机下拉选项
    assert 'f==="active"?"● "' not in html  # v0.8.19 手机活动不显示圆点
    assert "renderActiveHistoryRanks" not in html  # 历史不再按活动过滤，也不为此轮询实时
    assert "const needsLive=()=>anyLive();" in html
    assert 'function routeQuery(key){return routeFor(key)==="active"?"all":routeFor(key)}' in html
    assert "mountRouteSegs(document);\n updateBadge();applyLook()}" in html  # 切模式刷新选项
    assert beacon.VERSION == "0.8.67"


def test_v0818_super_center_dimension_legend():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 图例策略组第一、默认选中居中
    types = html.split("const SUPER_TYPES={")[1].split("};")[0]
    assert types.index('group:{label:"策略组"') < types.index('device:{label:"设备"')
    assert 'centerDim:"group"' in html
    # 图例可点切换居中维度，选中态样式，历史/实时共用同一布局状态
    assert 'data-super-dim="${key}"' in html
    assert 'key===superState.centerDim?"on":""' in html
    assert ".super-legend button.on{" in html and "pointer-events:auto" in html.split(".super-legend{")[1].split("}")[0]
    assert "function superSetCenterDim(dim)" in html
    assert "superSetCenterDim(b.dataset.superDim)" in html
    set_mode = html.split("function superSetMode(mode){")[1].split("async function superLoadHistory")[0]
    assert "centerDim" not in set_mode  # 切历史/实时不重置居中维度
    # 居中维度主卡集中中心不重复，空白用其他维度填充
    layout = html.split("function superLayout(nodes){")[1].split("function superRenderGraph")[0]
    assert "n.type===superState.centerDim" in layout
    assert "n.type!==superState.centerDim" in layout
    assert "centerCells" in layout and "dist(a)-dist(b)" in layout
    assert "otherNodes[repeatIdx++%otherNodes.length]" in layout
    assert "ordered[repeatIdx++%count]" not in layout  # 重复填充不再含居中维度
    assert beacon.VERSION == "0.8.67"


def test_v0818_super_click_card_centers_and_legend_follows():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    layout = html.split("function superLayout(nodes){")[1].split("function superRenderGraph")[0]
    # 点任意卡：选中卡占距画面中心最近的格，直接关联按距离围绕中心
    assert "const selectedNode=ordered.find(n=>n.id===superState.selected)" in layout
    assert "primaryAt.set(byDist[0],selectedNode)" in layout
    assert "relatedNodes.forEach((n,i)=>{if(byDist[i+1]!=null)primaryAt.set(byDist[i+1],n)})" in layout
    assert "directIds.add(e.b)" in layout and "directIds.add(e.a)" in layout
    # 无关联与重复卡隐藏逻辑保留
    assert 'el.classList.toggle("hidden",!!sel&&(!related||repeat))' in html
    # 图例自动切选中卡维度，链路点其他维度同样切换，并整图重排
    select = html.split("function superSelect(id){")[1].split("function superClearSelection")[0]
    assert "superState.centerDim=node.type" in select
    assert "superRenderGraph()" in select
    assert 'key===superState.centerDim?"on":""' in html
    # 点空白/重置/再点选中卡取消，恢复当前维度居中
    clear = html.split("function superClearSelection(){")[1].split("function superSetCenterDim")[0]
    assert 'superState.selected=""' in clear and "superRenderGraph()" in clear
    assert '$("superReset").onclick=()=>superClearSelection();' in html
    assert 'if(superState.open&&!e.target.closest(".super-node"))superClearSelection()' in html
    assert "if(superState.selected===id){superClearSelection();return}" in select
    # 未选中恢复维度居中且居中维度不重复
    assert "n.type===superState.centerDim" in layout
    assert "otherNodes[repeatIdx++%otherNodes.length]" in layout
    # 搜索命中也走同一居中选择逻辑
    assert "if(hit)superSelect(hit.id)" in html
    assert beacon.VERSION == "0.8.67"


def test_v0819_super_badge_selected_gap_and_mobile_active_no_dot():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 长条卡：横向更宽、纵向更矮，纯色不渐变，颜色跟导图模式
    assert "Math.round(W/230)" in html and "Math.round(H/88)" in html
    assert "Math.sqrt(W*count/(H*2.6))" in html
    card_css = html.split(".super-card{")[1].split("}")[0]
    assert "background:var(--card-bg,var(--dim-color))" in card_css
    assert "linear-gradient" not in card_css
    assert 'group:{label:"策略组",color:"#1677ff",bg:"#1677ff"' in html
    assert 'subgroup:{label:"二级策略",color:"#e11d48",bg:"#e11d48"' in html  # v0.8.20 二级玫红
    assert 'domain:{label:"域名",color:"#fdba74",bg:"#fff7ed",fg:"#172033",border:"transparent",light:true' in html
    # 文字居中；图标与名称同一行居中；徽章在第二行与数值同行
    assert "align-items:center;justify-content:center" in card_css
    assert "text-align:center" in card_css
    assert ".super-title-row{display:flex;align-items:center;justify-content:center" in html
    assert ".super-second-row{display:flex;align-items:center;justify-content:center" in html
    assert '<span class="super-title-row">${icon?`<span class="super-icon">${icon}</span>`:""}<span class="super-name">${esc(n.name)}</span></span>' in html
    assert '<span class="super-second-row"><span class="super-badge">${meta.label}</span><span class="super-sub"></span></span>' in html
    badge_css = html.split(".super-badge{")[1].split("}")[0]
    assert "position:absolute" not in badge_css
    assert "background:rgba(255,255,255,.25)" in badge_css
    assert '${icon?`<span class="super-icon">${icon}</span>`:""}' in html
    # 选中灰黑
    assert ".super-node.selected .super-card,.super-node.centered .super-card{background:#26313f;border:0;color:#fff;outline:none;box-shadow:none}" in html
    assert 'if(selected||centered)return{background:"#26313f",color:"#fff",border:"transparent"}' in html
    assert "const style=superCardStyle(node,node.id===sel,centered)" in html
    # 选中后关联卡间隔加大但卡片不缩小（v0.8.20 改为中心向外拉开）
    layout = html.split("function superLayout(nodes){")[1].split("function superRenderGraph")[0]
    assert "const gapX=10,gapY=10,cardW=Math.max(1,cellW-gapX),cardH=Math.max(1,cellH-gapY)" in layout
    assert "left:cx-cardW/2,top:cy-cardH/2,width:cardW,height:cardH" in layout
    # 手机活动不显示圆点、和其他选项一样；网页绿点保留（ROUTE_OPTS 绿色）
    assert 'f==="active"?"● "' not in html
    assert '"● 活动"' not in html
    assert '["active","活动","#22c55e"]' in html
    assert beacon.VERSION == "0.8.67"


def test_v0820_super_center_black_colors_halo_toolbar_one_row():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 七维度颜色拉开：策略组蓝、二级玫红、节点靛蓝、设备青、域名淡橙、规则天蓝、地区橙
    for frag in [
        'group:{label:"策略组",color:"#1677ff",bg:"#1677ff"',
        'subgroup:{label:"二级策略",color:"#e11d48",bg:"#e11d48"',
        'node:{label:"节点",color:"#6366f1",bg:"#6366f1"',
        'device:{label:"设备",color:"#06b6d4",bg:"#06b6d4"',
        'domain:{label:"域名",color:"#fdba74",bg:"#fff7ed"',
        'rule:{label:"规则",color:"#38bdf8",bg:"#38bdf8"',
        'region:{label:"地区",color:"#f59e0b",bg:"#f59e0b"',
    ]:
        assert frag in html
    # 未选中居中维度卡黑；选中后恢复维度色，选中卡灰黑
    assert 'const centered=!sel&&!repeat&&node.type===superState.centerDim' in html
    assert 'el.classList.toggle("centered",centered)' in html
    assert ".super-node.selected .super-card,.super-node.centered .super-card{background:#26313f" in html
    assert "function superCardStyle(node,selected,centered)" in html
    # 选中卡不缩小：卡宽高固定，只把中心向外拉开加大间隔，并按可见范围收敛不溢出
    layout = html.split("function superLayout(nodes){")[1].split("function superRenderGraph")[0]
    assert "const gapX=10,gapY=10,cardW=Math.max(1,cellW-gapX),cardH=Math.max(1,cellH-gapY)" in layout
    assert "let spreadX=1,spreadY=1" in layout
    assert "cx=W/2+(cx-W/2)*spreadX;cy=H/2+(cy-H/2)*spreadY" in layout
    assert "width:cardW,height:cardH" in layout
    assert "superState.selected?34:10" not in layout
    # 选中卡黑底呼吸光泽无描边；页面背景呼吸光晕保留，颜色跟随选中/居中维度
    assert ".super-node.selected .super-card::before" in html
    assert "color-mix(in srgb,var(--dim-color) 88%,transparent)" not in html
    assert "@keyframes superHaloBreathingStrong" in html and "Heartbeat" not in html
    assert "color-mix(in srgb,var(--super-halo) 54%,transparent)" in html
    assert "animation:superHaloBreathingStrong var(--super-breath-period,5s) ease-in-out infinite" in html
    assert '$("superOverlay").style.setProperty("--super-halo",haloMeta.color)' in html
    assert "haloNode?haloNode.type:superState.centerDim" in html
    # 顶部一排：标题、搜索、模式、时间/指标、重置、图例（右侧）、关闭（最右）；高度统一
    toolbar = html.split('<div class="super-toolbar">')[1].split('<div class="super-bottom">')[0]
    order = ['super-title', 'id="superSearch"', 'id="superHistBtn"', 'id="superRangeSeg"',
             'id="superMetricSeg"', 'id="superReset"', 'id="superLegend"', 'id="superClose"']
    positions = [toolbar.index(x) for x in order]
    assert positions == sorted(positions)
    assert ".super-toolbar{position:absolute;z-index:8;left:14px;right:14px;top:14px;display:flex;align-items:center" in html
    assert "flex-wrap:nowrap" in html.split(".super-toolbar{")[1].split("}")[0]
    assert "--super-control-h:40px" in html
    for frag in [
        ".super-search{flex:0 0 132px;width:132px;max-width:132px;height:var(--super-control-h)",
        ".super-seg{display:flex;align-items:center;flex:0 0 auto;height:var(--super-control-h)",
        ".super-tool{flex:0 0 auto;height:var(--super-control-h)",
        ".super-legend{display:flex;align-items:center;flex:0 1 auto;height:var(--super-control-h)",
    ]:
        assert frag in html
    assert ".super-legend{position:absolute" not in html
    assert beacon.VERSION == "0.8.67"


def test_v0821_device_domain_ledger_super_map_cleanup_and_live():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    # 采集已升级为一条完整路径账，不再单独记 device_domain
    dims = beacon.classify(conn("super-device-domain", 10, 90))
    beacon._pending.clear()
    beacon.add_delta(dims, 10, 90, ts=1700000000)
    assert any(k[1] == "full_path" and k[3] == dims["route"] for k in beacon._pending)
    assert not any(k[1] == "device_domain" for k in beacon._pending)
    beacon._pending.clear()
    # 历史超级导图：设备—域名直接边，流量与逐时帧来自 device_domain；旧时段 meta 标记未齐
    start, end = beacon._super_range("yesterday")
    sep = beacon.CROSS_SEP
    rows = [
        (start, "region_domain_chain", sep.join(["中国香港", "dd.example", "DDGroup", "DDNode"]), "代理", 100, 900),
        (start, "device_group", sep.join(["MyMac", "代理", "DDGroup"]), "代理", 100, 900),
        (start + 3600, "device_domain", sep.join(["MyMac", "dd.example"]), "代理", 25, 475),
    ]
    c = beacon.db()
    c.executemany("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)", rows)
    c.commit(); c.close()
    try:
        d = beacon.query_super_map("yesterday")
        pair = tuple(sorted(("device:MyMac", "domain:dd.example")))
        edges = {(e["a"], e["b"]): e for e in d["edges"]}
        assert edges[pair]["total"] == 500
        assert edges[pair]["proxy"] == 500 and edges[pair]["direct"] == 0
        assert edges[pair]["frames"] == {"1": 500}
        assert d["meta"]["device_domain_history"] is False  # 昨天开始时尚无此账，属部署后积累
        assert d["meta"]["device_domain_since"] == start + 3600
    finally:
        c = beacon.db()
        for hour, dim, key, route, up, down in rows:
            c.execute("DELETE FROM hourly WHERE hour_ts=? AND dim=? AND key=? AND route=?",
                      (hour, dim, key, route))
        c.commit(); c.close()
    # 清理：独立30天保留与行数硬上限；全局上限仍保留
    assert beacon.DEVICE_DOMAIN_RETENTION_DAYS == 30
    assert beacon.DEVICE_DOMAIN_MAX_ROWS == 150000
    assert "dim='device_domain' AND hour_ts < ?" in src
    assert "DEVICE_DOMAIN_MAX_ROWS" in src and "MAX_ROWS" in src and "MAX_DB_BYTES" in src
    # 行为验证：全局保留期即使调到365天，device_domain 仍只留30天且不超过独立行数上限
    now = int(time.time() // 3600) * 3600
    c = beacon.db(); c.execute("DELETE FROM hourly WHERE dim='device_domain'")
    for age_days, name in [(31, "old.example"), (29, "keep29.example"),
                           (28, "keep28.example"), (27, "keep27.example")]:
        c.execute("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)",
                  (now - age_days * 86400, "device_domain", sep.join(["MyMac", name]), "代理", 1, 1))
    c.commit(); c.close()
    old_load_settings, old_cap = beacon.load_settings, beacon.DEVICE_DOMAIN_MAX_ROWS
    try:
        beacon.load_settings = lambda: {"retention_days": 365}
        beacon.DEVICE_DOMAIN_MAX_ROWS = 2
        beacon.cleanup(now=now)
    finally:
        beacon.load_settings, beacon.DEVICE_DOMAIN_MAX_ROWS = old_load_settings, old_cap
    c = beacon.db()
    kept = [r[0] for r in c.execute(
        "SELECT key FROM hourly WHERE dim='device_domain' ORDER BY hour_ts")]
    c.close()
    assert kept == [sep.join(["MyMac", "keep28.example"]),
                    sep.join(["MyMac", "keep27.example"])]
    # 前端：超级导图历史说明句已移除、实时当前连接补设备—域名直接边且原有关联保留
    assert "完整21组关联从 v0.8.21 起记录" not in html
    assert "图标拼贴 · 点卡片看直接关联" not in html
    assert "Icon collage" not in html
    assert "实时完整路径：七维度任意两类直接连线，共21组" in html
    assert beacon.VERSION == "0.8.67"


def test_v0821_full_path_all_21_pairs_old_11_and_cleanup():
    import itertools
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    # 采集一条完整路径：设备/域名/规则/地区/策略组/二级/节点 + route
    dims = beacon.classify({**conn("full-path", 10, 90, host="www.full.example",
                                   chains=("FPNode", "FPHKG", "FPGroup")),
                            "rule": "DomainSuffix", "rulePayload": "full.example"})
    beacon._pending.clear(); beacon.add_delta(dims, 10, 90, ts=1700000000)
    full_keys = [k for k in beacon._pending if k[1] == "full_path"]
    assert len(full_keys) == 1 and full_keys[0][3] == "代理"
    assert full_keys[0][2].split(beacon.CROSS_SEP)[:4] == [dims["device"], "full.example", "full.example", dims["region"]]
    assert full_keys[0][2].split(beacon.CROSS_SEP)[4:] == ["FPGroup", "FPHKG", "FPNode"]
    beacon._pending.clear()
    start, end = beacon._super_range("yesterday"); sep = beacon.CROSS_SEP
    # 旧账11组 + 完整账同流量：历史应21组全有，旧边不因完整账重复计
    rows = [
        (start, "region_domain_chain", sep.join(["中国香港", "fp.example", "FPGroup", "FPHKG", "FPNode"]), "代理", 100, 900),
        (start, "device_group", sep.join(["FPMacBook", "代理", "FPGroup"]), "代理", 100, 900),
        (start, "device_domain", sep.join(["FPMacBook", "fp.example"]), "代理", 100, 900),
        (start, "rule_group", sep.join(["fp.example", "FPGroup"]), "代理", 100, 900),
        (start, "full_path", sep.join(["FPMacBook", "fp.example", "fp.example", "中国香港", "FPGroup", "FPHKG", "FPNode"]), "代理", 100, 900),
    ]
    c = beacon.db(); c.executemany("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)", rows); c.commit(); c.close()
    try:
        d = beacon.query_super_map("yesterday")
        types = {n["id"]: n["type"] for n in d["nodes"]}
        wanted = {"device:FPMacBook", "domain:fp.example", "rule:fp.example", "group:FPGroup",
                  "subgroup:FPHKG", "node:FPNode", "region:中国香港"}
        pairs = {frozenset((types[e["a"]], types[e["b"]])) for e in d["edges"]
                 if e["a"] in wanted and e["b"] in wanted}
        assert pairs == {frozenset(x) for x in itertools.combinations(
            ["device", "domain", "rule", "group", "subgroup", "node", "region"], 2)}
        assert len(pairs) == 21
        edges = {(e["a"], e["b"]): e for e in d["edges"]}
        old_pair = tuple(sorted(("device:FPMacBook", "domain:fp.example")))
        assert edges[old_pair]["total"] == 1000  # 旧账计一次，完整账不叠加
        assert d["meta"]["full_path_since"] == start
        assert d["meta"]["edge_cap"] == 340 and len(d["edges"]) <= 340
    finally:
        c = beacon.db()
        for hour, dim, key, route, up, down in rows:
            c.execute("DELETE FROM hourly WHERE hour_ts=? AND dim=? AND key=? AND route=?", (hour, dim, key, route))
        c.commit(); c.close()
    # 只有完整账时也能生成节点总量与21组
    row = (start, "full_path", sep.join(["OnlyMac", "only.example", "only-rule", "日本", "OnlyGroup", "OnlySub", "OnlyNode"]), "直连", 20, 80)
    c = beacon.db(); c.execute("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)", row); c.commit(); c.close()
    try:
        d = beacon.query_super_map("yesterday")
        node = [n for n in d["nodes"] if n["id"] == "device:OnlyMac"][0]
        assert node["total"] == 100 and node["direct"] == 100
    finally:
        c = beacon.db(); c.execute("DELETE FROM hourly WHERE hour_ts=? AND dim=? AND key=? AND route=?", (row[0], row[1], row[2], row[3])); c.commit(); c.close()
    # 清理：30天独立保留 + 独立行数硬上限
    assert beacon.FULL_PATH_RETENTION_DAYS == 30 and beacon.FULL_PATH_MAX_ROWS == 250000
    assert "dim='full_path' AND hour_ts < ?" in src and "FULL_PATH_MAX_ROWS" in src
    now = int(time.time() // 3600) * 3600
    c = beacon.db(); c.execute("DELETE FROM hourly WHERE dim='full_path'")
    for age_days, name in [(31, "old"), (29, "keep29"), (28, "keep28"), (27, "keep27")]:
        c.execute("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)",
                  (now - age_days * 86400, "full_path", sep.join([name, "x.example", "r", "日本", "G", "N"]), "代理", 1, 1))
    c.commit(); c.close()
    old_load, old_cap = beacon.load_settings, beacon.FULL_PATH_MAX_ROWS
    try:
        beacon.load_settings = lambda: {"retention_days": 365}; beacon.FULL_PATH_MAX_ROWS = 2
        beacon.cleanup(now=now)
    finally:
        beacon.load_settings, beacon.FULL_PATH_MAX_ROWS = old_load, old_cap
    c = beacon.db(); kept = [r[0].split(sep)[0] for r in c.execute(
        "SELECT key FROM hourly WHERE dim='full_path' ORDER BY hour_ts")]; c.close()
    assert kept == ["keep28", "keep27"]
    assert "entities[i][0]===entities[j][0]" in html and "slice(0,340)" in html
    assert beacon.VERSION == "0.8.67"


def test_v0822_active_disappears_mobile_group_click_and_default_active_page():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 五卡活动：当前连接集合进入渲染签名，连接停且累计不变也马上重绘消失
    assert 'routeFor(_liveDim)==="active"?[...(activeKeys(dim)||[])].sort().join(",")' in html
    assert 'if(route==="active")rows=activeFilteredRows(dim,rows)' in html
    # 超级导图取消8秒淡出：不保留旧节点/导线
    assert "连接断开随下一帧消失：不做淡出；偶发空帧由后端保留上一帧防闪现，真实全部断开约晚一帧" in html
    assert "liveSeenNode" not in html and "liveSeenEdge" not in html
    assert "age>8" not in html and "fade" not in html
    assert 'if(superState.selected&&!next.nodes.some(n=>n.id===superState.selected))superState.selected=""' in html
    # 手机展开（v0.8.24 起改为 Switch 原地选择，见 v0824 测试）；节点卡无切换
    assert 'data-mchain-group="${esc(it.key)}"' in html
    assert 'const switchTarget=live&&dim==="group"&&isGroup?it.key:""' in html
    assert 'data-mchain-node="1"' in html
    # 手机实时策略组默认活动页：切入栏目重置临时全部视图并选活动
    assert "function resetMobileLiveGroupPage()" in html
    assert 'mobileGroupViewOverride=null;routesLive.group="active";saveRoutes()' in html
    assert 'if(page==="2")resetMobileLiveGroupPage()' in html
    assert 'if(mobilePage==="2")resetMobileLiveGroupPage()' in html
    assert beacon.VERSION == "0.8.67"


def test_v0823_switch_proxy_closes_only_related_connections():
    calls=[]
    def fake(method,path,body=None,timeout=None):
        calls.append((method,path,body))
        if method=="GET" and path=="/connections":
            return {"connections":[
                {"id":"a","chains":["NodeA","SGP","Telegram"]},
                {"id":"b","chains":["NodeB","HKG","Google"]},
                {"id":"c","chains":["NodeC","Telegram"]},
                {"id":"d","chains":["Telegram","Other"]},
            ]}
        return {}
    old=beacon.mihomo_api
    try:
        beacon.mihomo_api=fake
        r=beacon.live_action({"action":"switch_proxy","group":"Telegram","name":"HKG"})
    finally:
        beacon.mihomo_api=old
    assert r["closed_connections"]==2 and r["close_failed"]==0
    assert [c[1] for c in calls if c[0]=="DELETE"]==["/connections/a","/connections/c"]
    # v0.8.25 模式切换断全部连接
    calls.clear()
    try:
        beacon.mihomo_api=fake
        r=beacon.live_action({"action":"switch_mode","mode":"rule"})
    finally:
        beacon.mihomo_api=old
    assert r["closed_connections"]==4
    assert [c[1] for c in calls if c[0]=="DELETE"]==["/connections/a","/connections/b","/connections/c","/connections/d"]
    assert beacon.VERSION == "0.8.67"


def test_v0824_mobile_group_inline_switch_frozen_order():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 展开去掉重复一级卡，根信息合并外层且仅展开显示，外层黑
    assert 'let inner="";' in html and 'm-chain-node root' not in html
    assert "data-mroot-group" not in html
    assert 'm-group-open' in html and 'background:#2b3644' in html
    assert 'class="m-root-detail"' in html and 'conns.length+" conns · "' in html
    # 每级 Switch 切自己成员，选择留在组内，不跳弹窗页
    assert 'function mobileInlineSelectorHtml(group)' in html
    assert 'st.switchFor=st.switchFor===target?"":target' in html
    assert 'data-minline-sel="${esc(n.name)}" data-minline-group="${esc(group)}"' in html
    assert 'liveAction({action:"switch_proxy",group,name},null,false,true)' in html
    assert 'openGroupSelector(el.dataset.mchainGroup' not in html
    assert 'openGroupSelector(b.dataset.mswitch' not in html
    # 节点一排两个、压缩高度、风格与策略组卡一致
    assert '.m-inline-sel{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px' in html
    assert '.m-sel-item{min-height:56px' in html and 'border-radius:16px' in html
    # 展开冻结排序：外层、链路、域名顺序不变，新项追加、消失仍移除
    assert 'frozenOrder:activeFilteredRows(dim,rowsByDim[dim]||[]).map(r=>r.key)' in html
    assert '展开冻结排序：已有顺序不变，新组追加，消失组仍移除' in html
    assert 'st.chainOrder[depth]' in html and 'st.domainOrder' in html
    assert beacon.VERSION == "0.8.67"


def test_v0824_mobile_all_dims_history_dedupe_merge_freeze():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    # 节点/域名/设备/地区与策略组一致：展开去重复根卡，流量合并外层仅展开显示，外层黑
    assert 'function mobileRootDetailHtml(dim,r)' in html
    assert 'const grpDetail=mOpen?mobileRootDetailHtml(dim,r):"";' in html
    assert 'mobileRootDetailHtml("region",r)' in html
    assert '.list-row.m-top.m-root-open{display:block;background:#2b3644' in html
    assert '${mOpen?"m-root-open":""}' in html and '${mOpen?"open m-root-open":""}' in html
    # 历史同样：根详情用展开时行上下行，实时才显示连接数；Switch 只策略组实时
    assert 'const live=st.mode==="live",conns=live?liveConnsFor(dim,r.key):[];' in html
    assert 'live&&dim==="group"' in html
    # 五栏目展开冻结外层、链路、域名顺序，历史同样；网页不走手机展开
    assert 'mobileExpand.dim===dim&&mobileExpand.frozenOrder' in html
    assert '各栏目展开冻结排序，历史同样' in html
    assert 'st.chainOrder[depth]' in html and 'st.domainOrder' in html
    assert beacon.VERSION == "0.8.67"


def test_v0825_unified_live_panel_basics():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # 测速清固定后断相关旧连接（单个+整组），Selector 不清不关
    calls=[]
    def fake(method,path,body=None,timeout=None):
        calls.append((method,path,body))
        if method=="GET" and path=="/connections":
            return {"connections":[{"id":"a","chains":["N1","HKG","Google"]},
                                   {"id":"b","chains":["N2","SGP","Telegram"]}]}
        return {}
    old=beacon.mihomo_api; old_clear=beacon._clear_fixed_after_delay; old_delay=beacon._delay_one
    try:
        beacon.mihomo_api=fake; beacon._delay_one=lambda n,u="",g="": 88
        beacon._clear_fixed_after_delay=lambda g: True
        r=beacon.live_action({"action":"delay","name":"N1","group":"Google"})
        assert r["fixed_cleared"] and r["closed_connections"]==1
        assert [c[1] for c in calls if c[0]=="DELETE"]==["/connections/a"]
        calls.clear(); beacon._clear_fixed_after_delay=lambda g: False
        r=beacon.live_action({"action":"delay","name":"N1","group":"Google"})
        assert r["closed_connections"]==0 and not [c for c in calls if c[0]=="DELETE"]
    finally:
        beacon.mihomo_api=old; beacon._clear_fixed_after_delay=old_clear; beacon._delay_one=old_delay
    # 策略切换顶部小胶囊2秒，成功失败都提示
    assert 'class="switch-toast"' not in html  # 动态创建
    assert "function showSwitchToast(msg,err)" in html
    assert "setTimeout(()=>el.classList.remove(\"show\"),2000)" in html
    assert "已切换到 " in html and "切换失败：" in html
    assert ".switch-toast{position:fixed;top:calc(14px + env(safe-area-inset-top))" in html
    # 网页全部策略组弹窗跟随刷新保留滚动，手机嵌入页不走此路
    assert "function refreshAllGroupsPop()" in html
    assert 'if(typeof refreshAllGroupsPop==="function")refreshAllGroupsPop()' in html
    assert "if(isMobile()||!allGroupsOpen" in html and "p2.scrollTop=scroll" in html
    # 手机活动零流量与桌面统一；地区 map 同款活动按钮
    assert 'dim==="group"&&isMobile()&&route!=="active"' in html
    assert 'const RANK_ROUTE_KEYS=["group","node","domain","device","map"]' in html
    assert 'data-routeseg="map"' in html
    assert beacon.VERSION == "0.8.67"


def test_v0826_mobile_root_open_black_card_overrides():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # 最终手机 CSS 必须在旧浅色 .m-top.open 之后覆盖五栏目外层卡
    assert html.index('v0.8.26 手机展开外层卡') > html.index('.list-row.m-top.open{border-color:#93c5fd')
    assert '.rank-card .list-row.m-top.m-root-open,#rows-region .list-row.m-top.m-root-open' in html
    assert 'display:flex!important;flex-direction:column!important;align-items:center!important' in html
    assert 'background:#2b3644!important;color:#fff!important;border:2px solid #2b3644!important' in html
    assert '.list-row.m-top.m-root-open .m-root-detail{display:block!important' in html
    assert '.list-row.m-top.m-root-open .m-root-switch{display:block!important;margin:8px auto 0!important' in html
    assert '.list-row.m-top.m-root-open .num-total,.list-row.m-top.m-root-open .barwrap{display:none!important}' in html
    # 五栏目与历史共用 m-root-open，网页宽度不套用
    assert '@media(max-width:700px){\n .rank-card .list-row.m-top.m-root-open' in html
    assert beacon.VERSION == "0.8.67"


def test_v0827_device_hostname_merge_and_history_label():
    import tempfile
    d = tempfile.mkdtemp()
    empty = os.path.join(d, "empty.leases"); open(empty, "w").close()
    real = os.path.join(d, "dhcp.leases")
    with open(real, "w") as f:
        f.write("1893456000 aa:bb:cc:dd:ee:01 192.168.2.51 MyPC 01:aa\n")
        f.write("1893456000 aa:bb:cc:dd:ee:02 192.168.2.52 * 01:aa\n")
    # env 指向空文件（单文件挂载失效形态）时仍应合并其它候选路径
    os.environ["BEACON_DHCP_LEASES"] = empty
    old_data = beacon.DATA
    beacon.DATA = d
    beacon._arp_cache = (0, {}); beacon._device_names.update(loaded=True, mac={}, ip={})
    try:
        assert beacon.device_of("192.168.2.51") == "MyPC"
        assert beacon.device_label("AA:BB:CC:DD:EE:01") == "MyPC"
        assert beacon.device_label("192.168.2.51") == "MyPC"
        assert beacon.VERSION == "0.8.67"
    finally:
        beacon.DATA = old_data
        del os.environ["BEACON_DHCP_LEASES"]
        beacon._arp_cache = (0, {}); beacon._device_names.update(loaded=False, mac={}, ip={})


def test_v0828_history_top_and_mom():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # v0.8.30 起历史最高整宽卡已移除：UI/布局登记/加载函数/样式残留全清
    for gone in ['data-row="top8"','id="historyTopCard"','id="historyTopRows"',
                 "loadHistoryTop","历史最高",'.hist-top-domain{','.hist-top-device{']:
        assert gone not in html, gone
    # 旧布局含 top8 时被 rowNames 过滤安全忽略，不再自动补回
    assert 'layout.rows=(layout.rows||[]).filter(r=>rowNames[r])' in html
    assert 'includes("top8")' not in html
    assert 'layout={rows:["top","map","pair1","pair2"]' in html
    # 趋势卡热门两排保留
    assert 'id="trendHot"' in html and 'data-trend-hot="${dim}"' in html
    assert 'function momWindow(key)' in html and 'prevStart:a-(b-a)' in html  # v0.8.31 环比窗口改已走完整小时
    for el in ["ovProxyMom","ovDirectMom","ovTotalMom"]:
        assert f'id="{el}"' in html and f'$("{el}").innerHTML=htmls[' in html
    assert beacon.VERSION == "0.8.67"

def test_v0829_delay_latest_url_group_now_and_settings():
    beacon._measured_delays.clear(); beacon._measured_delay_at.clear()
    info = {"history": [{"delay": 999, "time": "2026-12-29T00:00:00Z"}],
            "extra": {"https://a/generate_204": {"history": [
                          {"delay": 50, "time": "2026-12-29T01:00:00Z"},
                          {"delay": 0, "time": "2026-12-29T02:00:00Z"}]},
                      "https://b/generate_204": {"history": [
                          {"delay": 20, "time": "2026-12-29T03:00:00Z"}]}}}
    assert beacon._delay_of(info, "https://a/generate_204") == 0  # 最新失败不拿旧值
    assert beacon._delay_of(info, "https://b/generate_204") == 20
    data = {"proxies": {
        "G": {"type": "Selector", "now": "N", "all": ["N"],
              "testUrl": "https://b/generate_204",
              "extra": {"https://a/generate_204": {"history": [{"delay": 5}]}}},
        "N": {"type": "Vless", **info}}}
    out = beacon.live_proxies(data)
    assert out["groups"][0]["delay"] == 20  # 组跟当前出口+组地址
    assert beacon.normalize_delay_test(None)["mode"] == "core"
    assert beacon.normalize_delay_test({"mode": "panel", "url": "bad", "timeout": 1})["timeout"] == 500
    beacon._remember_measured_delay("N", 33, "https://b/generate_204")
    assert beacon._measured_delay("N", "https://b/generate_204") == 33
    assert beacon._measured_delay("N", "https://a/generate_204") == 0
    beacon._measured_delay_at["N"] -= 61
    assert beacon._measured_delay("N") == 0
    beacon._measured_delays.clear(); beacon._measured_delay_at.clear()

def test_v0829_mobile_live_nav_provider_overview_hits():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    assert 'data-mpage="8" title="供应商"' in html
    assert 'globalMode==="live"?["1","2","3","8","5"]' in html
    assert 'data-provider-bulk="test">测速</button>' in html
    assert 'data-provider-bulk="update">更新</button>' in html
    assert "renderMobileProviders" in html and "data-mobile-prov" in html
    assert 'body[data-global-mode="live"] .top-row #trendCard{order:1}' in html
    assert 'body[data-global-mode="live"] .top-row .main-cards{order:2}' in html
    assert "dt-mode" in html and "核心控制" in html and "面板控制" in html
    assert "独立延迟测试" in html and "组测试链接" in html
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"),
               encoding="utf-8").read()
    assert 'sorted(gagg.values(), key=lambda r: (-r["count"], -r["total"]))' in src
    assert 'action == "update_all_providers"' in src


def test_v0830_live_clears_mom_and_history_mom_top_right():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # v0.8.32 环比槽位在标题行内靠右、与左边小字同一基线，不再绝对定位右上角
    for lab,el in [("labProxy","ovProxyMom"),("labDirect","ovDirectMom"),("labTotal","ovTotalMom")]:
        assert f'id="{lab}"' in html and f'<span class="ov-mom" id="{el}"></span></div>' in html
        assert f'$("{el}").innerHTML=htmls[' in html  # 历史模式环比正常写入保留
    assert '.main-card .lab{align-items:baseline}' in html
    assert '.ov-mom{margin-left:auto;flex:none;' in html
    assert '.ov-mom{position:absolute' not in html
    assert 'body[data-global-mode="live"] .ov-mom{display:none!important}' in html
    # 清除函数清三处
    assert 'function clearOverviewMom(){["ovProxyMom","ovDirectMom","ovTotalMom"]' in html
    # 实时每轮渲染无条件清（在 early return 之前）
    live=html[html.index("function renderLiveAll(){"):]
    assert live.index('if(globalMode==="live")clearOverviewMom();') < live.index('if(!liveData')
    # 切到实时无条件清：setGlobalMode 与 renderOverviewTitles 都不看 liveData
    assert 'if(m==="live")clearOverviewMom();' in html
    titles=html[html.index("function renderOverviewTitles(){"):html.index("function refreshModeSegs(){")]
    assert titles.index("clearOverviewMom();") < titles.index("if(!liveData)")
    # 历史异步晚返回守卫：概览看 globalMode，趋势/地图/排行看单卡模式
    for fn,guard in [("loadOverview",'if(globalMode==="live")return; // 历史请求晚返回'),
                     ("loadTrendHeat",'if(cardMode("trend")==="live")return;'),
                     ("loadMap",'if(cardMode("map")==="live")return;'),
                     ("loadRank",'if(cardMode(dim)==="live")return;')]:
        seg=html[html.index(f"async function {fn}"):]
        seg=seg[:seg.index("\nasync function",10) if "\nasync function" in seg[10:] else len(seg)]
        assert guard in seg, fn
        assert seg.index("await") < seg.index(guard), fn  # 守卫在 await 返回之后
    assert 'cardMode("domain")!=="live")renderRows("domain")' in html
    assert 'cardMode("group")!=="live")renderRows("group")' in html
    assert ".main-card>div:first-child" not in html
    assert ".main-card>div:first-of-type" in html and ".main-card>div:last-of-type" in html
    assert beacon.VERSION == "0.8.67"

def test_v0830_trend_hot_groups_nodes_replace_heatmap():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 大于24小时恢复原热力图：UI 与绘制保留
    for kept in ('id="heatHead"','id="heatWrap"','id="heatX"','id="heatmap"','function drawHeat','/api/heatmap'):
        assert kept in html, kept
    assert hasattr(beacon,"query_heatmap")
    # 上下两排：策略组在上、节点在下，每排 6 个
    assert 'id="trendHot"' in html and '热门策略组与节点' in html
    assert 'const dims=[["group","策略组"],["node","节点"]]' in html
    assert 'data-trend-hot="${dim}"' in html and ".slice(0,6)" in html
    assert "sort((a,b)=>(b.total||0)-(a.total||0))" in html  # 按流量排序
    # 策略组带配置图标、无图标不占位（iconHtml 无图标返回空）
    assert 'dim==="group"?iconHtml(r.key):""' in html
    # 不超过24小时按所选周期显示热门（3/6/12/24小时各自流量），大于24小时显示原热力图；自定义按跨度
    assert 'const trendShowHot=()=>isMobile()||trendSpanSec()<=86400' in html  # 手机始终热门
    assert 't.range==="custom"?Math.max(0,t.end-t.start)' in html
    assert '"7d":604800,"30d":2592000' in html
    # 热门口径跟随所选周期：请求参数直接用趋势 timeQS，标题显示所选周期
    assert 'function trendHotPeriod(){return isMobile()&&trendSpanSec()>86400?{qs:"range=today",label:"24小时"}:{qs:timeQS("trend"),label:periodText("trend")}}' in html
    for per in ('"3h":"3小时"','"6h":"6小时"','"12h":"12小时"','today:"24小时"'):
        assert per in html, per
    assert '$("trendHotPeriod").textContent=per.label+" · 按流量排序"' in html
    assert 'if(!showHot)jobs.push(fetch(`/api/heatmap?' in html
    assert 'function syncTrendBelow()' in html
    assert '$("trendHot").style.display=hot?"":"none"' in html
    assert '["heatHead","heatWrap","heatX"].forEach' in html
    # 点卡打开历史导图/详情
    assert 'openChainPanel(el.dataset.hotKey)' in html
    assert 'openNodePanel(el.dataset.hotKey)' in html
    # 手机历史也显示热门（每排3个）；实时隐藏，实时速率热力格保留
    assert '@media(max-width:700px){#trendHot{display:none!important}}' not in html
    assert '#trendHot .hist-top-grid{grid-template-columns:repeat(3,minmax(0,1fr))' in html
    assert "syncTrendBelow();" in html
    assert 'id="rateHeat"' in html and "drawRateCurve" in html
    # 历史异步晚返回守卫
    seg=html[html.index("async function loadTrendHot"):]
    seg=seg[:seg.index("\nasync function",10)]
    assert seg.index("await") < seg.index('if(globalMode==="live"||cardMode("trend")==="live"||!trendShowHot()||trendHotPeriod().qs!==per.qs)return;')  # 切周期后旧周期晚返回丢弃
    # 流量决定颜色深浅，文字自动黑/白
    assert 'rgb=dim==="group"?"22,119,255":"99,102,241"' in html
    assert 'const a=.12+Math.pow((r.total||0)/max,.5)*.88' in html
    assert 'fg=a>.55?"#fff":"#172033"' in html
    assert 'background:rgba(${rgb},${a.toFixed(3)})' in html
    assert beacon.VERSION == "0.8.67"

def test_v0830_hot_six_per_row_and_no_colored_card_borders():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 热门两排每排 6 个：网格、截取、占位同步
    assert ".hist-top-grid{display:grid;grid-template-columns:repeat(6,minmax(0,1fr))" in html
    seg=html[html.index("async function loadTrendHot"):]
    seg=seg[:seg.index("\nasync function",10)]
    assert ".slice(0,6)" in seg and "length:6-rows.length" in seg
    assert "每排 6 个" in html
    # 只有三处无外框：热门策略组卡、热门节点卡、超级导图卡
    for gone in (".hist-top-group{background:#1677ff;border-color:",
                 ".hist-top-node{background:#6366f1;border-color:",
                 "border-color:rgba(${rgb}",
                 "border:2px solid var(--card-border",
                 'border:"#fdba74"','border:"#1677ff"','border:"#6366f1"'):
        assert gone not in html, gone
    assert ".hist-top-cell{border-radius:13px;padding:9px 11px;min-height:56px;overflow:hidden;border:2px solid transparent}" in html
    assert ".super-card{" in html and "border:0;border-radius:18px" in html
    assert html.count('border:"transparent"')>=8  # 超级导图七维度+选中
    # 底色/选中灰黑/光晕/导线/图例保留
    assert 'domain:{label:"域名",color:"#fdba74",bg:"#fff7ed"' in html
    assert "--super-halo" in html and "superRoutes" in html and "superLegend" in html
    # 其他卡片外框保留原样：选中/展开描边、导图域名叶卡淡橙框、排行行边框
    assert ".sel-item.on{border-color:#1677ff" in html
    assert ".prov-item.sel{opacity:1;border-color:#f59e0b" in html
    assert ".chain-node.dom{background:#fff7ed;color:#2b3644;border-color:#fed7aa" in html
    assert ".m-chain-node.dom{background:#fff7ed;color:#2b3644;border-color:#fed7aa" in html
    assert ".domain-row:hover,.group-row:hover{border-color:#93c5fd" in html
    assert beacon.VERSION == "0.8.67"

def test_v0830_custom_calendar_centered():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 趋势/地图卡内展开式自定义日历：整体居中，不再靠右留左侧大空白
    assert ".cal-panel .cal{border-top:0;margin:0 auto;padding-top:0;width:min(430px,100%)}" in html
    assert ".cal-panel .cal{border-top:0;margin-top:0;padding-top:0;max-width:430px;margin-left:auto}" not in html
    assert 'data-calpanel="trend"' in html and 'data-calpanel="map"' in html
    # 开始/结束、月份头、日历网格、小时滑杆随 .cal 整块居中；取消/查询居中
    assert ".cal-ends{display:grid;grid-template-columns:1fr 1fr" in html
    assert ".cal-head{display:flex;align-items:center;justify-content:space-between" in html
    assert ".cal-week,.cal-days{display:grid;grid-template-columns:repeat(7,1fr)" in html
    assert ".cal-hour{display:flex;align-items:center" in html
    assert ".cal-actions{display:flex;justify-content:center" in html
    # 其他卡片下拉式时间选择器：菜单内日历满宽，同一套居中按钮
    assert ".time-menu{position:absolute" in html and "width:min(292px,calc(100vw - 28px))" in html
    assert beacon.VERSION == "0.8.67"

def test_v0830_header_controls_unified_fg():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 只统一透明度（历史模式文字不透明为基准），不整排改色：无统一色变量/实时整排变绿规则
    assert '--head-fg' not in html
    assert 'body[data-global-mode="live"]{--head-fg:#1f9d55}' not in html
    # 各自颜色保留：历史灰蓝、实时只有模式文字绿、CN/超级导图灰、图标灰、清空橙
    assert '.badge.hist{color:#7d8fa3' in html and '.badge.live{color:#1f9d55' in html
    assert '.head-right #langBtn{display:inline-flex!important;align-items:center!important;justify-content:center!important;padding:0 12px!important;color:#5b6a78!important' in html
    assert '#superBtn{display:inline-flex!important;align-items:center!important;justify-content:center!important;padding:0 13px!important;color:#5b6a78!important' in html
    assert '.gear{width:32px' in html and 'color:#8a919c' in html
    assert '#mobileActions .clear-btn::before{content:"↻";font-size:19px;font-weight:600;color:#ea580c' in html
    # 同排全部按钮（模式/超级导图/CN/刷新/设置）+ 手机页眉同类只统一 opacity
    assert '.head-right #badge,.head-right #langBtn,.head-right #superBtn,.head-right .gear,#mobileActions .gear,#mobileActions .mobile-alt-btn,#mobileActions .all-groups-btn,#mobileActions .clear-btn{opacity:1!important}' in html
    # 图标 svg 不再单独半透明；hover 只统一透明度不改色
    assert '.head-right .gear svg,#mobileActions .gear svg{opacity:1!important}' in html
    assert '.head-right .gear:hover,#mobileActions .gear:hover{opacity:1!important}' in html
    assert '#mobileActions .clear-btn::before{opacity:1!important}' in html
    # 断开态仍红色警示，不被统一色覆盖
    assert '.badge.down{color:#d92d20' in html
    assert beacon.VERSION == "0.8.67"

def test_v0830_rate_heat_follows_route_selection():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 跟随趋势卡流量类型选择
    assert 'const sel=routeFor("trend");' in html
    # 代理：上两排代理下载、下两排代理上传，全代理蓝
    assert 'sel==="代理"' in html
    assert '[["proxyDown","22,119,255","↓"],["proxyDown","22,119,255","↓"],' in html
    assert '["proxyUp","22,119,255","↑"],["proxyUp","22,119,255","↑"]]' in html
    # 直连：上两排直连下载、下两排直连上传，全直连紫
    assert 'sel==="直连"' in html
    assert '[["directDown","124,58,237","↓"],["directDown","124,58,237","↓"],' in html
    assert '["directUp","124,58,237","↑"],["directUp","124,58,237","↑"]]' in html
    # 全部：代理下载/代理上传/直连下载/直连上传照常
    assert ':[["proxyDown","22,119,255","↓"],["proxyUp","22,119,255","↑"],' in html
    assert '["directDown","124,58,237","↓"],["directUp","124,58,237","↑"]];' in html
    # 底部速率只显示所选类型，另一组占位隐藏保持布局不抖
    assert 'sel==="直连"\'?\' style="visibility:hidden" aria-hidden="true"\':""' in html or "visibility:hidden" in html
    assert html.count("visibility:hidden")>=2
    assert beacon.VERSION == "0.8.67"


def test_v0830_super_toolbar_unified_height_close_rightmost():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 图例在右侧（重置后）、关闭在最右端（历史/实时同一工具栏）
    toolbar=html.split('<div class="super-toolbar">')[1].split('<div class="super-bottom">')[0]
    order=['super-title','id="superSearch"','id="superHistBtn"','id="superLiveBtn"','id="superRangeSeg"',
           'data-super-range="yesterday"','data-super-range="today"','data-super-range="7d"',
           'id="superMetricSeg"','data-super-metric="rate"','data-super-metric="traffic"',
           'id="superReset"','id="superLegend"','id="superClose"']
    positions=[toolbar.index(x) for x in order]
    assert positions==sorted(positions)
    # 外框高度最终统一 40px（搜索框基准）：搜索/分段/重置/关闭/图例/标题同高同上下限
    assert ".super-toolbar .super-title,.super-toolbar .super-search,.super-toolbar .super-seg,.super-toolbar .super-tool,.super-toolbar .super-legend{height:40px!important;min-height:40px!important;max-height:40px!important;box-sizing:border-box!important;align-self:center!important}" in html
    # 内按钮统一 32px、文字图标垂直居中
    assert ".super-toolbar .super-seg button,.super-toolbar .super-legend button{height:32px!important;min-height:32px!important;max-height:32px!important" in html
    assert "display:inline-flex!important;align-items:center!important;justify-content:center!important;line-height:1!important" in html
    assert ".super-toolbar .super-tool{display:inline-flex!important;align-items:center!important;justify-content:center!important" in html
    assert ".super-toolbar .super-legend i{flex:none!important;align-self:center!important}" in html
    assert "--super-control-h:40px" in html
    assert beacon.VERSION == "0.8.67"


def test_v0830_super_live_note_after_title():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 标题后位置：Beacon 超级导图 实时连接 · N 条连接
    assert '<b>Beacon</b><span>超级导图</span><span class="super-live-note" id="superLiveNote"></span>' in html
    assert ".super-brand .super-live-note{" in html
    # 只实时显示、连接数随轮询更新；速率光点句仍不显示
    assert 'el.textContent=superState.mode==="live"&&count!=null?`实时连接 · ${count} conns`:""' in html
    assert "superSetLiveNote(conns.length)" in html
    assert "速率越快光点流动越快" not in html and "faster rate, faster dots" not in html
    # 历史不显示：切模式与加载历史都清空
    assert "superStopPlay();superStopLive();superSetLiveNote(null);" in html
    hist=html.split("async function superLoadHistory()")[1].split("function superUpdateTimeLabel")[0]
    assert "superSetLiveNote(null)" in hist
    # 中英文同步：动态翻译词条
    assert '"实时连接":"Live"' in html and '"条连接":"conns"' in html
    assert beacon.VERSION == "0.8.67"


def test_v0830_mobile_batch_live_settings_history():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 1 手机实时流量类型可点可选：input+change 双绑、选择中不重建、热力图立即跟随
    assert 'rsel.onchange=onRoutePick;rsel.oninput=onRoutePick' in html
    assert 'rbox.contains(document.activeElement)' in html
    assert 'if(routeKey==="trend"&&cardMode("trend")==="live"&&liveData)drawRateCurve()' in html
    assert '#mobileRoute select{pointer-events:auto' in html
    assert 'id="mobileRouteSel" aria-label="选择代理类型"' in html
    # 2 手机速率卡移除供应商按钮，桌面保留
    assert '#providerBtn{display:none!important}' in html
    assert 'id="providerBtn"' in html and '$("providerBtn").onclick' in html
    # 3 供应商展开节点每排两个、只名称/类型/延迟，名称可换行，类型左下延迟右下
    assert '.provider-mobile-nodes{gap:10px}' in html
    assert 'grid-template-columns:repeat(2,minmax(0,1fr))' in html
    assert 'class="prov-node-card"' in html and 'class="prov-node-name"' in html
    assert 'class="prov-node-foot"><span class="prov-node-type"' in html and '${esc(n.type_label||n.type||"")}${chainHtml(n.dialer_proxy)}</span>' in html
    assert '.prov-node-name{font-size:13px;font-weight:600;line-height:1.45;white-space:normal' in html
    assert 'word-break:break-word}' in html
    assert '.prov-node-foot{margin-top:auto;display:flex;align-items:flex-end;justify-content:space-between' in html
    assert '.prov-node-type{font-size:11.5px' in html and 'text-align:left' in html
    assert '.prov-node-foot .delay{flex:none;text-align:right' in html
    seg=html[html.index("function providerCardHtml"):html.index("function renderMobileProviders")]
    assert "node-line" not in seg and "nodeMetaHtml" not in seg  # 手机展开不再用拥挤旧行
    # 4 策略组页顶部「有流量」改「活动」
    assert 'id="mobileGroupAlt">活动</button>' in html
    assert '>有流量</button>' not in html
    # 5 设置名称左、控件右同一排，说明在下面，下拉靠右
    assert '#pane-mobile .row{display:grid;grid-template-columns:minmax(0,1fr) auto' in html
    assert '#pane-mobile .row>div:first-child{display:contents}' in html
    assert '#pane-mobile .row .lab{grid-column:1;grid-row:1;text-align:left' in html
    assert '#pane-mobile .row .hint{grid-column:1/-1;grid-row:2' in html
    assert '#pane-mobile .row>:nth-child(2){grid-column:2;grid-row:1;justify-self:end}' in html
    assert 'id="mDefaultPage"' in html and '#pane-mobile select{height:38px;min-width:0' in html
    # 6 实时策略组显示按钮改「活动」，与名称同排不换行
    assert 'data-mlivegroups="traffic">活动</button>' in html
    assert 'data-glive="traffic"' in html and '>活动</button><button type="button" data-glive="all"' in html
    assert '#pane-mobile .btnrow{flex-wrap:nowrap;overflow:visible' in html
    assert '#pane-mobile .btnrow button{height:34px;padding:0 11px;font-size:12.5px;white-space:nowrap;flex:none}' in html
    # 7 主测试链接小输入框不换行（只手机设置）
    assert '#pane-mobile .dt-url{width:min(200px,54vw);height:36px' in html
    assert 'white-space:nowrap;overflow:hidden;text-overflow:ellipsis}' in html
    # 8 手机历史环比与标题同排同一基线（v0.8.32 用户截图定版）
    assert 'body[data-global-mode="history"] .main-card .lab{align-items:baseline!important;min-height:18px;overflow:visible!important}' in html
    assert 'isMobile()?Promise.resolve({rows:[]})' not in html
    # 9 手机概览趋势默认全部、不提供流量类型选择（v0.8.31 起历史与实时都固定全部）
    assert 'hideOverviewRoute=mobilePage==="1"' in html
    assert 'routesHistory.trend="all";routesLive.trend="all";saveRoutes()' in html
    assert 'route=encodeURIComponent(isMobile()?"all":routeQuery("trend"))' in html
    # 10 手机热门：>24保留24小时热门不热力图，<=24跟随周期，颜色/黑白/导图一致
    assert 'const trendShowHot=()=>isMobile()||trendSpanSec()<=86400' in html
    assert 'isMobile()&&trendSpanSec()>86400?{qs:"range=today",label:"24小时"}' in html
    assert '#trendHot .hist-top-grid{grid-template-columns:repeat(3,minmax(0,1fr))' in html
    assert 'openChainPanel(el.dataset.hotKey)' in html and 'openNodePanel(el.dataset.hotKey)' in html
    assert 'fg=a>.55?"#fff":"#172033"' in html
    assert beacon.VERSION == "0.8.67"


def test_v0830_mobile_rate_foot_no_overflow():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 手机实时速率卡底部小字：中间列弹性收缩，不再固定宽撑出卡片
    assert ".rate-foot{grid-template-columns:auto minmax(0,1fr) auto;gap:6px;max-width:100%;min-width:0;overflow:hidden}" in html
    assert ".rate-summary{grid-template-columns:minmax(0,1fr);width:100%;max-width:100%;min-width:0;justify-items:center;font-size:11px;gap:2px}" in html
    assert ".rate-summary .rgroup{display:flex;align-items:center;justify-content:center;gap:3px;width:100%;max-width:100%;min-width:0;white-space:nowrap;overflow:hidden}" in html
    # 长数值在固定槽内省略、槽可收缩，布局不抖；两端「2分钟前/现在」不换行
    assert ".rate-summary .rval{width:58px;min-width:0;flex:0 1 58px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}" in html
    assert ".rate-foot>span{white-space:nowrap}" in html
    assert "#rateHeat{max-width:100%;min-width:0;overflow:hidden}" in html
    # 防溢出规则只在手机媒体查询内（桌面固定槽不变）
    mobile=html.split("手机实时速率卡底部小字防溢出")[0]
    assert mobile.rfind("@media(max-width:700px)")>mobile.rfind("@media(min-width:701px)")
    assert beacon.VERSION == "0.8.67"


def test_v0830_empty_frame_grace_no_activity_flash():
    # 活动闪现：一帧宽限。重置实时/统计基线，避免顺序污染。
    beacon._seen.clear(); beacon._pending.clear(); beacon._live_prev.clear()
    beacon._live_prev_ts[0] = 0.0; beacon._empty_streak[0] = 0
    beacon._live = {"ts": 0, "connections": [], "rates": {}}
    frame = lambda conns: {"connections": conns, "uploadTotal": 0, "downloadTotal": 0}
    beacon._handle_data(frame([conn("flash1", 100, 1000)]), "测试")
    assert len(beacon._live["connections"]) == 1
    pending_after_first = sum(v[0] + v[1] for v in beacon._pending.values())
    # 单帧空：保留上一快照，不闪空、不重复计
    beacon._handle_data(frame([]), "测试")
    assert len(beacon._live["connections"]) == 1
    assert sum(v[0] + v[1] for v in beacon._pending.values()) == pending_after_first
    # 缺失/null 字段：无效帧保留，且不计入连续空帧
    beacon._handle_data({"uploadTotal": 0, "downloadTotal": 0}, "测试")
    beacon._handle_data({"connections": None}, "测试")
    assert len(beacon._live["connections"]) == 1
    # 恢复帧：差值正确（只加增量 50/500，不全量重复计）
    beacon._handle_data(frame([conn("flash1", 150, 1500)]), "测试")
    assert len(beacon._live["connections"]) == 1
    route_pending = [v for k, v in beacon._pending.items() if k[1] == "route"]
    assert sum(v[0] for v in route_pending) == 150
    assert sum(v[1] for v in route_pending) == 1500
    # 连续两帧空：第二帧确认全部关闭并清空
    beacon._handle_data(frame([]), "测试")
    assert len(beacon._live["connections"]) == 1
    beacon._handle_data(frame([]), "测试")
    assert beacon._live["connections"] == []
    # 清空后恢复正常
    beacon._handle_data(frame([conn("flash2", 10, 100)]), "测试")
    assert len(beacon._live["connections"]) == 1
    assert beacon.VERSION == "0.8.67"


def test_v0830_fixed_group_categories_by_config():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"),
               encoding="utf-8").read()
    # 后端包含关系判定：被其他组包含=二级，没被包含=一级；GLOBAL 引用方排除
    data = {"proxies": {
        "GLOBAL": {"type": "Selector", "now": "一级A", "all": ["一级A", "二级B", "节点1"]},
        "一级A": {"type": "Selector", "now": "二级B", "all": ["二级B", "节点1"]},
        "一级C": {"type": "URLTest", "now": "节点1", "all": ["节点1"]},
        "二级B": {"type": "Selector", "now": "节点1", "all": ["节点1", "二级D"]},
        "二级D": {"type": "Fallback", "now": "节点1", "all": ["节点1"]},
        "自引用组": {"type": "Selector", "now": "节点1", "all": ["自引用组", "节点1"]},
        "节点1": {"type": "Trojan", "alive": True},
    }}
    groups = beacon.live_proxies(data)["groups"]
    by_name = {g["name"]: g for g in groups}
    assert by_name["一级A"]["category"] == "一级策略组" and by_name["一级A"]["level"] == 1
    assert by_name["一级C"]["category"] == "一级策略组"  # 只被 GLOBAL 包含不算二级
    assert by_name["二级B"]["category"] == "二级策略组" and by_name["二级B"]["level"] == 2
    assert by_name["二级D"]["category"] == "二级策略组"  # 三级链中间组同样二级
    assert by_name["GLOBAL"]["category"] == "一级策略组"  # GLOBAL 本身归一级
    assert by_name["自引用组"]["category"] == "一级策略组"  # 自引用不算被包含
    # 配置顺序保持（GLOBAL all 顺序提示下类内仍按组列表顺序过滤）
    assert [g["name"] for g in groups][:2] == ["一级A", "二级B"]  # 配置顺序提示优先
    # 前端两端共用固定两类：桌面全部/一级/二级，手机一级/二级页签
    assert 'const GROUP_CATS=["一级策略组","二级策略组"]' in html
    assert "function fixedGroupCats(groups)" in html
    assert 'if(g.name==="GLOBAL")return' in html
    assert "function catTabsHtml(mobile)" in html
    assert 'tabs:["全部",...custom]' in html
    assert "const list=allCat===\"全部\"?groups:cats[allCat]" in html
    # 手动入口移除、旧数据忽略不报错
    assert 'id="newCat"' not in html and "data-catcheck" not in html and "delCat" not in html
    assert "groupCatMembers()" not in html and "syncGroupCats" not in html
    assert '"groupCatMembers","keepEmptyCats"' in html  # 旧本机键只清理
    # 设置只读展示两类与计数
    assert "${cat}（${cats[cat].length}）" in html
    assert "不再手动新建/勾选分类" in html
    assert "_referenced" in src and '"category": "二级策略组" if name in _referenced else "一级策略组"' in src
    # 分类选择持久化：存路由器同步两端，本机兜底，全部/一级/二级都记
    assert beacon.normalize_group_category_tab("一级策略组") == "一级策略组"
    assert beacon.normalize_group_category_tab("二级策略组") == "二级策略组"
    assert beacon.normalize_group_category_tab("全部") == "全部"
    assert beacon.normalize_group_category_tab("旧自定义") == "全部"
    assert beacon.normalize_group_category_tab(None) == "全部"
    assert 'body:JSON.stringify({group_category_tab:v})' in html
    assert "function setAllCat(v)" in html and "function adoptGroupCategoryTab(v)" in html
    assert 'store.get("allCat","全部")' in html
    assert "adoptGroupCategoryTab(st.group_category_tab)" in html
    assert "adoptGroupCategoryTab(s.group_category_tab)" in html
    assert beacon.VERSION == "0.8.67"


def test_v0830_mobile_group_setting_priority_over_category_tab():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 设置决定导航进活动还是全部：每次点底部导航策略组先清临时切换，再按设置判定
    assert 'if(page==="2")resetMobileLiveGroupPage();' in html
    assert 'mobileGroupViewOverride=null;routesLive.group="active";saveRoutes();' in html
    assert '(mobileGroupViewOverride||mobilePrefs.liveGroups)==="all"' in html
    # 分类页签只筛全部页内全部/一级/二级，恢复时不改设置、不设临时切换
    adopt = html.split("function adoptGroupCategoryTab(v){")[1].split("}")[0]
    assert "liveGroups" not in adopt and "mobileGroupViewOverride" not in adopt
    assert 'const list=allCat==="全部"?groups:cats[allCat]' in html
    # 两处改设置（手机设置/策略组设置）都清临时切换，设置立即生效不被旧临时状态压过
    assert html.count("mobileGroupViewOverride=null") >= 3
    assert "mobilePrefs.liveGroups=b.dataset.mlivegroups;mobileGroupViewOverride=null;" in html
    assert "mobilePrefs.liveGroups=b.dataset.glive;\n  mobileGroupViewOverride=null;" in html

def test_v0830_mobile_all_groups_segmented_three_tabs_remembered():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 三按钮：全部/一级策略/二级策略（手机短标签，值仍为一级/二级策略组）
    assert 'const tabs=["全部","一级策略组","二级策略组"]' in html
    assert 't.replace("策略组","策略")' in html
    assert '${catTabsHtml(true)}' in html  # 手机嵌入页标题下
    assert '${catTabsHtml(isMobile())}' in html  # 手机弹窗同版式
    assert 'class="cat-tabs${mobile?" m-cat-seg":""}"' in html
    assert 'aria-pressed="${t===allCat}"' in html
    # 整宽分段、高度统一不溢出：外框40内按钮32、三等分、单行省略
    assert ".cat-tabs.m-cat-seg{display:flex;flex-wrap:nowrap;width:100%" in html
    assert "height:40px;padding:3px" in html
    assert ".cat-tabs.m-cat-seg button{flex:1 1 0;min-width:0;height:32px" in html
    assert ".cat-tabs.m-cat-seg button.on{background:#1677ff" in html
    # 记住上次选择复用 group_category_tab；底部导航仍按设置
    assert 'body:JSON.stringify({group_category_tab:v})' in html
    assert "adoptGroupCategoryTab(st.group_category_tab)" in html
    assert '(mobileGroupViewOverride||mobilePrefs.liveGroups)==="all"' in html
    assert 'setAllCat(b.dataset.cat)' in html



def test_v0830_only_three_card_types_frameless_others_kept():
    from pathlib import Path
    html=(Path(beacon.__file__).parent/"index.html").read_text(encoding="utf-8")
    # 三处无外框：热门策略组/节点、超级导图卡
    assert ".hist-top-cell{border-radius:13px;padding:9px 11px;min-height:56px;overflow:hidden;border:2px solid transparent}" in html
    assert "border-color:rgba(${rgb}" not in html
    assert ".super-card{" in html and "border:0;border-radius:18px" in html
    assert html.count('border:"transparent"')>=8
    # 其他保留：选中/展开描边
    for kept in (".prov-item.sel{opacity:1;border-color:#f59e0b",
                 ".sel-item.on{border-color:#1677ff",
                 ".m-sel-item.on{border-color:#1677ff",
                 ".list-row.m-top.open{border-color:#93c5fd",
                 "body.m-night .list-row.m-top.open{border-color:#3b82f6",
                 ".m-group-card.expanded{grid-column:1/-1;border-color:#93c5fd",
                 ".chain-node.sel{outline:3px solid rgba(22,119,255,.35)}",
                 ".m-chain-node.sel{box-shadow:0 0 0 3px rgba(22,119,255,.35)}",
                 ".hit-link-on{background:#fff7ed!important;outline:none!important}",
                 "border-color:${selColor}"):
        assert kept in html, kept
    # 其他保留：导图详情域名淡橙框、节点叶淡蓝框、排行/分布/警告边框
    assert ".chain-node.dom{background:#fff7ed;color:#2b3644;border-color:#fed7aa" in html
    assert ".m-chain-node.dom{background:#fff7ed;color:#2b3644;border-color:#fed7aa" in html
    assert ".chain-node.leaf{background:#eff6ff;color:#2b3644;border-color:#bfdbfe" in html
    assert ".domain-row:hover,.group-row:hover{border-color:#93c5fd" in html
    assert ".domain-row.open,.group-row.open{border-color:#93c5fd" in html
    assert ".group-dist{margin:-2px 0 10px;padding:13px 16px 9px;border:1px solid #dbeafe" in html
    assert "background:#fff7ed;border:1px solid #fed7aa;color:#9a3412" in html
    assert beacon.VERSION == "0.8.67"

def test_v0831_super_toolbar_no_overlap():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 标题→搜索→模式→范围/速率→重置→图例（右侧）→关闭（最右）
    bar = html.split('<div class="super-toolbar">')[1].split('</div>\n<div class="super-bottom">')[0]
    assert bar.index('super-title') < bar.index('id="superSearch"') < bar.index('id="superHistBtn"') < bar.index('id="superReset"') < bar.index('id="superLegend"') < bar.index('id="superClose"')
    # 防重叠：整排与子项可收缩、图例/标题溢出隐藏省略、搜索弹性收缩
    assert '.super-toolbar>*{min-width:0!important}' in html
    assert '.super-toolbar .super-legend{flex:0 1 auto!important;overflow:hidden!important}' in html
    assert '.super-toolbar .super-title{flex:0 1 auto!important;margin-right:0!important;overflow:hidden!important}' in html
    assert '.super-toolbar .super-search{flex:0 0 132px!important;width:132px!important;min-width:132px!important;max-width:132px!important}' in html
    assert '.super-toolbar .super-live-note{max-width:190px!important}' in html
    assert 'text-overflow:ellipsis!important;white-space:nowrap!important' in html
    # 窄宽收紧与高度40统一保持
    assert '@media(max-width:1500px)' in html and '@media(max-width:1250px)' in html
    assert 'height:40px!important;min-height:40px!important;max-height:40px!important' in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_super_selected_no_outline():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 超级导图卡真正无边框；选中/居中无 border/outline/阴影，靠灰黑底区分
    assert ".super-card{position:relative;height:100%;box-sizing:border-box;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:4px;overflow:hidden;border:0;" in html
    assert ".super-node.selected .super-card,.super-node.centered .super-card{background:#26313f;border:0;color:#fff;outline:none;box-shadow:none}" in html
    assert ".super-node{position:absolute;z-index:2;border:0;outline:none;" in html
    # 选中卡黑底叠加原色呼吸光泽（无边线），页面背景呼吸光晕保留
    assert ".super-node.selected .super-card::before{content:" in html
    assert ".super-overlay::before{" in html and "var(--super-halo)" in html
    # 其他页面选中描边保留
    assert ".sel-item.on{border-color:#1677ff" in html
    assert ".prov-item.sel{opacity:1;border-color:#f59e0b" in html
    assert ".chain-node.sel{outline:3px solid rgba(22,119,255,.35)}" in html
    assert beacon.VERSION == "0.8.67"

def test_v0831_super_live_hides_time_range():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 实时隐藏时间选项（昨天/最近24小时/7天），历史恢复；速率/流量只在实时
    assert '$("superRangeSeg").hidden=mode!=="history";' in html
    assert '$("superMetricSeg").hidden=mode!=="live";' in html
    assert '<div class="super-seg" id="superMetricSeg" hidden>' in html
    # hidden 必须压过工具栏统一高度的 display:flex!important，否则两分段同时出现
    assert '.super-toolbar .super-seg[hidden]{display:none!important}' in html
    assert '.super-toolbar .super-seg,.super-toolbar .super-legend{display:flex!important' in html
    # 工具栏其余控件与高度40保持
    bar = html.split('<div class="super-toolbar">')[1].split('</div>\n<div class="super-bottom">')[0]
    for keep in ('id="superHistBtn"','id="superLiveBtn"','id="superReset"','id="superLegend"','id="superClose"'):
        assert keep in bar, keep
    assert 'height:40px!important;min-height:40px!important;max-height:40px!important' in html
    assert beacon.VERSION == "0.8.67"


def test_v0832_super_all_breathing_no_heartbeat():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 选中与未选中统一呼吸：背景光晕、选中卡底、选中光泽共用同一呼吸周期，无心跳区别
    assert "Heartbeat" not in html and "heartbeat" not in html and "心跳区别" in html
    assert ".super-overlay.has-selected::before" not in html
    assert "animation:superHaloBreathingStrong var(--super-breath-period,5s) ease-in-out infinite" in html
    assert "@keyframes superHaloBreathingStrong{0%,100%{opacity:.45;transform:scale(.94)}50%{opacity:.82;transform:scale(1.05)}}" in html
    assert ".super-node.selected .super-card{animation:superSelectedBreathing var(--super-breath-period,5s) ease-in-out infinite}" in html
    assert "@keyframes superSelectedBreathing{0%,100%{background-color:#26313f}50%{background-color:#303e50}}" in html
    assert "animation:superSelectedBreathingGloss var(--super-breath-period,5s) ease-in-out infinite" in html
    assert "@keyframes superSelectedBreathingGloss{0%,100%{opacity:.18}50%{opacity:.55}}" in html
    assert html.count("var(--super-breath-period,5s)") == 3  # 背景光晕+选中卡底+选中光泽
    assert "--super-breath-period:5s" in html
    # 历史流动背景与选中流动光泽全部移除，实时/历史背景都是静态底色+呼吸光晕
    assert "superHistoryFlow" not in html and "superSelectedFlow" not in html
    assert "--super-flow" not in html and "flowPeriod" not in html
    assert ".super-overlay:not(.live){background:linear-gradient(160deg,#fff7ed 0%,#fffaf3 48%,#ffedd5 100%)}" in html
    assert ".super-overlay.live{--super-card-bg:#f5f9ff;background:linear-gradient(160deg,#eff6ff 0%,#f8fbff 48%,#dbeafe 100%)}" in html
    assert ".super-node.selected .super-card,.super-node.centered .super-card{background:#26313f;border:0;color:#fff;outline:none;box-shadow:none}" in html
    assert beacon.VERSION == "0.8.67"


def test_v0832_super_breath_frequency_mapping_and_sources():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    readme = open(os.path.join(os.path.dirname(__file__), "..", "README.md"),
                  encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"),
               encoding="utf-8").read()
    import math
    # 实时映射锚点：0速率5秒、10KB/s约3.4秒、1MB/s约2秒、最快1.6秒
    assert "function superBreathPeriod(rate){" in html
    assert "return Math.max(1.6,Math.min(5,5-.7*Math.log10(1+r/50)))" in html
    live = lambda r: max(1.6, min(5, 5 - .7 * math.log10(1 + r / 50)))
    assert live(0) == 5 and abs(live(10 * 1024) - 3.4) < .05
    assert abs(live(1024 * 1024) - 2) < .05 and live(100 * 1024 * 1024) == 1.6
    assert live(0) > live(1024) > live(10 * 1024) > live(1024 * 1024)
    # 历史映射锚点（流量/小时）：小流量5秒、1GB约3.4秒、100GB约2秒、最快1.6秒
    assert "function superHistoryBreathPeriod(bytesPerHour){" in html
    assert "return Math.max(1.6,Math.min(5,5.5-.7*Math.log10(Math.max(1,mb))))" in html
    hist = lambda b: max(1.6, min(5, 5.5 - .7 * math.log10(max(1, b / 1e6))))
    assert hist(0) == 5 and hist(1e6) == 5 and abs(hist(1e9) - 3.4) < .05
    assert abs(hist(100e9) - 2) < .05 and hist(10e12) == 1.6
    assert hist(10e6) > hist(1e9) > hist(100e9)
    # 频率来源：未选中实时整体速率/历史整体流量，选中实时选中速率/历史选中流量
    assert "return superBreathPeriod(selectedNode?selectedNode.rate:superLiveOverallRate());" in html
    assert "superHistorySelectedTrafficPerHour(selectedNode):superHistoryOverallTrafficPerHour()" in html
    assert "meta.total_rate" in html and "totalRate+=rate" in html
    assert "meta:{live:true,total_rate:totalRate,total_traffic:totalTraffic}" in html
    assert "meta.total_traffic" in html and "meta.frame_totals" in html
    assert '"total_traffic": total_traffic, "frame_totals": frame_totals' in src
    assert "overall_dim = path_dim if path_dim in present" in src
    # 缓慢平滑趋近（18%步进）、变化<0.01不重设；说明与README同步锚点
    assert "const next=cur+(target-cur)*.18;" in html and ">=.01" in html
    assert "superUpdateBackgroundBreathing(haloNode);" in html
    for frag in ("实时无流量5秒一轮、10KB/s约3.4秒、1MB/s约2秒、最快1.6秒",
                 "历史小流量5秒一轮、1GB/小时约3.4秒、100GB/小时约2秒、最快1.6秒",
                 "呼吸整体放慢柔和、幅度减小不干扰阅读"):
        assert frag in html
    for frag in ("实时无流量 5 秒一轮、10KB/s 约 3.4 秒、1MB/s 约 2 秒、最快 1.6 秒",
                 "历史小流量 5 秒一轮、1GB/小时约 3.4 秒、100GB/小时约 2 秒、最快 1.6 秒",
                 "背景光晕透明度 .45–.82、缩放 .94–1.05，选中光泽透明度 .18–.55"):
        assert frag in readme
    assert "超级导图背景全改呼吸，取消选中/未选中心跳区别" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0831_mobile_history_mom_aligned():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # 三卡环比同一规则：标题行内靠右、与左边小字同一基线（网页手机一致）
    assert ".main-card .lab{align-items:baseline}" in html
    assert ".ov-mom{margin-left:auto;flex:none;" in html and "line-height:18px" in html
    assert 'body[data-global-mode="history"] .main-card .lab{align-items:baseline!important;min-height:18px;overflow:visible!important}' in html
    assert ".ov-mom{position:absolute" not in html
    # 手机不再隐藏/清空环比，实时仍隐藏
    assert ".ov-mom{display:none!important}" not in html.replace('body[data-global-mode="live"] .ov-mom{display:none!important}',"")
    assert 'body[data-global-mode="live"] .ov-mom{display:none!important}' in html
    for el in ("ovProxyMom","ovDirectMom","ovTotalMom"):
        assert f'$("{el}").innerHTML=htmls[' in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_mom_no_label_word():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    import re
    m=re.search(r"function momHtml\(cur,prev,meta\)\{.*?\n return `.*?`\}",html,re.S)
    assert m, "momHtml not found"
    body=m.group(0)
    assert "环比" not in body and "vs prev" not in body
    assert "${arrow} ${shown}%" in body and "Math.abs(pct)>999" in body
    # 对齐：标题行内同一基线
    assert ".main-card .lab{align-items:baseline}" in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_hot_icon_no_white_background():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # 基础图标容器透明底
    assert ".gicon{width:22px;height:22px;border-radius:6px;object-fit:contain;flex:none;background:transparent}" in html
    # 热门卡图标原色显示，不叠加卡片颜色
    assert "#trendHot .gicon{width:30px;height:30px;border-radius:8px;object-fit:contain;flex:none;background:transparent;mix-blend-mode:normal}" in html
    assert "#trendHot .gicon" in html and "rgba(255,255,255,.92)" not in [l for l in html.splitlines() if "#trendHot .gicon" in l][0]
    # 同类彩色卡图标同样处理
    assert ".group-hit-cell .gicon{background:transparent;mix-blend-mode:normal}" in html
    assert ".super-node .super-icon .gicon{background:transparent;mix-blend-mode:normal}" in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_hot_card_icon_left_text_aligned():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # 图标放大在左：卡片横排，图标 30px（手机 26px），原色显示
    assert "#trendHot .hist-top-cell{display:flex;align-items:center;gap:9px}" in html
    assert "#trendHot .gicon{width:30px;height:30px;border-radius:8px;object-fit:contain;flex:none;background:transparent;mix-blend-mode:normal}" in html
    assert "#trendHot .gicon{width:26px;height:26px;border-radius:7px}" in html
    assert "#trendHot .gemoji{flex:none;width:30px;font-size:24px" in html
    # 右侧名称第一排、流量第二排同列左对齐，流量不再贴卡左缘
    assert "#trendHot .hot-text{display:flex;flex-direction:column;justify-content:center;flex:1;min-width:0;text-align:left}" in html
    assert '<span class="hot-text"><span class="rn">${esc(r.key)}</span><span class="rv">${fmt(r.total)}</span></span>' in html
    assert 'iconHtml(r.key):""}<span class="hot-text">' in html
    assert "hot-name" not in html
    # 文字不溢出：名称/流量省略号规则保留
    assert ".hist-top-cell .rn{display:block;font-size:12px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}" in html
    assert ".hist-top-cell .rv{display:block;font-size:10px;opacity:.85;margin-top:2px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}" in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_hot_traffic_small_text():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # 流量小字：网页 10px 小于组名 12px，手机 9.5px 小于组名 11.5px
    assert ".hist-top-cell .rn{display:block;font-size:12px" in html
    assert ".hist-top-cell .rv{display:block;font-size:10px;opacity:.85" in html
    assert "#trendHot .hist-top-cell .rn{font-size:11.5px}" in html
    assert "#trendHot .hist-top-cell .rv{font-size:9.5px}" in html
    # 对齐与大图标左版式不变
    assert "#trendHot .hist-top-cell{display:flex;align-items:center;gap:9px}" in html
    assert "#trendHot .hot-text{display:flex;flex-direction:column;justify-content:center;flex:1;min-width:0;text-align:left}" in html
    assert "#trendHot .gicon{width:30px;height:30px" in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_rank_row_no_orange_outline_flash():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    # 根因：策略命中卡 hover/focus 给排行行加 hit-link-on，原为橙色 outline，刷新重建时闪现
    assert ".hit-link-on{background:#fff7ed!important;outline:none!important}" in html
    assert "outline:3px solid rgba(249,115,22" not in html
    # 点击打开详情先清除联动高亮，不残留
    assert 'const go=()=>{link(false);openLiveDetail("group",name)};' in html
    assert ".rule-cell{outline:none}" in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_live_third_card_alive_nodes():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 第三张存活节点：大字存活率百分比黑色、小字一行 N/M、进度条按可用率变色
    assert 'setHtml("labTotal","存活节点")' in html
    assert 'setHtml("labTotal","当前连接数")' not in html
    assert 'setHtml("labTotal","规则数")' not in html
    assert "const ns=(liveData.proxies||{}).node_summary" in html
    assert 'setText("ovTotal",avail.toFixed(1)+"%")' in html
    assert "${aliveN}/${totalN}" in html and "可用率:${avail" not in html
    assert "可用节点 ${aliveN}" not in html and "总节点 ${totalN}" not in html
    assert "不可用 ${downN}" not in html
    assert "存活率大字黑色" in html
    assert "aliveN/totalN*100" in html
    # 外观不变只换内容：小字纯文本复用 .meta，进度条浅灰底、填充按可用率变色
    assert "node-down" not in html
    assert "#fee2e2" not in html
    # 阈值：可用率>=90%绿、70-90%黄、<70%红
    assert 'function availBarColor(a){return a>=90?"#1f9d55":a>=70?"#eab308":"#d92d20"}' in html
    assert "ratio.style.background=availBarColor(avail)" in html
    assert 'ratio.parentElement.style.background="#e5eaf0"' in html
    # 手机同步：与网页共用同一 cardTotal/ovTotal 渲染（无手机专用第三卡），
    # 手机媒体查询内实时第三张进度条显示（其余卡仍隐藏），历史总计不变
    assert html.count('id="cardTotal"') == 1 and html.count('id="labTotal"') == 1
    mobile_css = html.split("@media(max-width:700px){", 1)[1]
    assert 'body[data-global-mode="live"] #cardTotal .ratio{display:block}' in mobile_css
    assert 'body[data-global-mode="live"] .main-card .ratio{display:none}' in mobile_css
    # 第二张当前连接数保留；历史第三张仍为周期总计；共用同一 ovTotal 卡
    assert 'setHtml("labDirect","当前连接数")' in html
    assert "总计" in html and html.count('id="ovTotal"') == 1
    assert beacon.VERSION == "0.8.67"


def test_v0831_node_summary_alive_dedup():
    # 口径：叶子节点按名去重，组与内置不算，供应商独有补入，alive 字段为准
    data = {"proxies": {
        "组A": {"type": "Selector", "now": "节点1", "all": ["节点1", "节点2"]},
        "节点1": {"type": "Trojan", "alive": True},
        "节点2": {"type": "Trojan", "alive": False},
        "节点3": {"type": "Vless"},  # 缺 alive 且无延迟 -> 不可用
        "DIRECT": {"type": "Direct", "alive": True},
        "REJECT": {"type": "Reject", "alive": True},
    }}
    prov = {"节点1": {"type": "Trojan", "alive": False},   # 同名去重，不重复计
            "供应商节点": {"type": "Trojan", "alive": True},  # 独有补入
            "组A": {"type": "Selector", "alive": True}}     # 组不算
    out = beacon.live_proxies(data, provider_nodes=prov)
    assert out["node_summary"] == {"alive": 2, "total": 4, "down": 2}


def test_v0831_conn_split_text_colors():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 拆分文字对应颜色：代理蓝、直连紫；进度条蓝紫保持
    assert ".conn-proxy{color:var(--proxy);font-weight:600}" in html
    assert ".conn-direct{color:var(--direct);font-weight:600}" in html
    assert "--proxy:#1677ff;--direct:#7c3aed" in html
    assert '<span class="conn-proxy">代理 ${nProxy}</span>' in html
    assert '<span class="conn-direct">直连 ${nDirect}</span>' in html
    # 第二卡拆分用上色 helper；第三张已改存活节点不再重复连接拆分
    assert 'setHtml("ovDirectPct",connSplitHtml(nProxy,liveData.connections.length-nProxy))' in html
    assert 'setHtml("ovMeta",connSplitHtml' not in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_settings_no_group_category_cards():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    settings = html.split("function renderGroupCatSettings")[1].split("/* 外观")[0]
    # 设置页移除一级/二级节点/策略组展示区块，只保留分类说明与必要设置项
    assert "group-cat-grid" not in html
    assert "GROUP_CATS.map" not in settings and "cats[cat]" not in settings
    assert "这一类暂无策略组" not in settings and "暂无策略组数据（先切实时模式）" not in settings
    assert "分类按配置固定为一级/二级两类" in settings
    assert "策略组显示" in settings and "延迟数值分档" in settings
    assert "${nodeControlsHtml()}" in settings and "bindNodeControls(box" in settings
    # 全部策略组页分类筛选保留：固定分类计算、三页签、记住上次选择
    assert "function fixedGroupCats(groups)" in html
    assert 'const tabs=["全部","一级策略组","二级策略组"];' in html
    assert "group_category_tab" in html and "adoptGroupCategoryTab" in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_selector_back_stack_returns_previous_page():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 返回栈：进节点选择页压入来源页，返回只退一层，关闭才退出并清栈
    assert "let popBackStack=[];" in html
    assert "function goPopBack(){const f=popBackStack.pop();if(f)f();else closePop()}" in html
    assert "if(backFn)popBackStack.push(backFn);" in html
    assert "popBackStack.length?'<button" in html and 'id="popBack">‹ 返回</button>' in html
    assert "function closePop(){logOpen=false;popBackStack=[];" in html
    # 来源页：全部策略组卡/二级链接返回全部页，导图返回导图页（关选择层露出导图）
    assert "openGroupSelector(el.dataset.allgroup,()=>openAllGroups(false))" in html
    assert "openSubgroup(b.dataset.subgroup,()=>openAllGroups(false))" in html
    assert "openGroupSelector(st.group,()=>closePop())" in html
    # 根因修复：返回只走事件委托一处，不再与按钮直绑重复触发（旧版第二次触发把弹窗关掉）
    assert 'pb.onclick=goPopBack' not in html
    assert html.count('e.target.closest("#popBack")') == 1
    # 同页重渲染（权重/测速后）不传来源，不重复入栈
    assert "openGroupSelector(group);" in html
    assert "openGroupSelector(el.dataset.delayGroup);" in html
    assert "openGroupSelector(group,popBack)" not in html
    # 一级页（供应商/规则/日志/全部策略组）重置栈，无返回按钮
    assert html.count("popBackStack=[];") >= 5
    assert beacon.VERSION == "0.8.67"


def test_v0831_desktop_delay_url_small_like_mobile():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 桌面测速地址跟手机一样小输入框不换行，不再 420px 宽
    assert ".delay-test-url{width:min(200px,100%);height:36px;font-size:12.5px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}" in html
    assert "width:min(420px,100%)" not in html
    assert "#pane-mobile .dt-url{width:min(200px,54vw);height:36px" in html
    # 组测试链接多行框按手机口径：整宽放名称说明下面，高度收紧
    assert "#pane-delay .row:has(>.dt-group-urls){flex-wrap:wrap}" in html
    assert "#pane-delay .dt-group-urls{flex:1 1 100%;width:100%;min-height:96px}" in html
    assert "#pane-mobile .row>.dt-group-urls{grid-column:1/-1;grid-row:3" in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_default_delay_test_url_gstatic_custom_preserved():
    default = "https://www.gstatic.com/generate_204"
    assert beacon.DEFAULT_DELAY_TEST_URL == default
    # 新装/未自定义/地址无效时用新默认
    assert beacon.normalize_delay_test(None)["url"] == default
    assert beacon.normalize_delay_test({})["url"] == default
    assert beacon.normalize_delay_test({"url": "bad"})["url"] == default
    # 已自定义不覆盖，包括旧 Cloudflare 地址与组测试链接
    custom = beacon.normalize_delay_test({
        "mode": "panel",
        "url": "https://cp.cloudflare.com/generate_204",
        "group_urls": {"Google": "https://example.com/generate_204"},
    })
    assert custom["url"] == "https://cp.cloudflare.com/generate_204"
    assert custom["group_urls"] == {"Google": "https://example.com/generate_204"}
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"),
               encoding="utf-8").read()
    readme = open(os.path.join(os.path.dirname(__file__), "..", "README.md"),
                  encoding="utf-8").read()
    # 桌面/手机测速地址占位与组测试链接示例同步，初始值与无效兜底同步
    assert html.count(f'placeholder="{default}"') == 2
    assert html.count(f'placeholder="Google={default}"') == 2
    assert f'delayTest={{mode:"core",url:"{default}"' in html
    assert f'v.url:"{default}"' in html
    assert "cp.cloudflare.com" not in html
    assert f'DEFAULT_DELAY_TEST_URL = "{default}"' in src
    assert "cp.cloudflare.com" not in src
    assert f"测速默认地址改为 {default}" in readme
    assert "已保存的自定义地址不覆盖" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0831_log_level_badges_and_filter_colors():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    # 每行级别为小徽章：胶囊底、居中、固定最小宽，网页手机共用同一 log-list
    assert ".log-list .lt{display:inline-block;min-width:52px;margin-right:8px;padding:1px 7px;border-radius:999px;text-align:center" in html
    for level, bg, fg in [
        ("info", "#e8f1ff", "#1677ff"),
        ("warning", "#fff1e6", "#ea580c"),
        ("error", "#ffe9e7", "#d92d20"),
        ("debug", "#eef2f5", "#64748b"),
    ]:
        # 徽章底色+字色
        assert f".log-list .lt.{level}{{background:{bg};color:{fg}}}" in html
        # 筛选按钮未选中字色对应、选中实底同色白字
        assert f"#logLevels button.{level}{{color:{fg};" in html
        assert f"#logLevels button.{level}.on-live{{background:{fg};border-color:{fg};color:#fff}}" in html
    # 筛选按钮带级别类，行徽章带级别类
    assert 'class="${l} ${l===logLevel?"on-live":""}"' in html
    assert '<span class="lt ${esc(r.type)}">${esc(r.type)}</span>' in html
    # 旧纯文字着色不再存在
    assert ".log-list .warning{color:#ea580c}" not in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_log_pop_fixed_size_internal_scroll():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    readme = open(os.path.join(os.path.dirname(__file__), "..", "README.md"),
                  encoding="utf-8").read()
    # 桌面固定宽高，不随内容/级别筛选变化
    assert ".pop-panel.log-pop{width:min(1080px,100%);height:min(760px,calc(100vh - 44px));display:flex;flex-direction:column;overflow:hidden}" in html
    # 头部固定、日志区占满剩余高度内部滚动
    assert ".pop-panel.log-pop .chain-head{flex:none}" in html
    assert ".pop-panel.log-pop .log-list{flex:1 1 auto;min-height:0;max-height:none;margin-top:14px;overflow-y:auto;overscroll-behavior:contain}" in html
    # 手机接近全屏固定
    assert "@media(max-width:700px){.pop-panel.log-pop{width:100vw;height:100vh;height:100dvh;max-height:100dvh}}" in html
    # 旧的内联 max-height 上限移除，筛选切换只换内容不改尺寸
    assert 'id="logList" style="max-height:62vh' not in html
    assert '<div class="log-list" id="logList">' in html
    # log-pop 只属于日志弹窗：打开加、关闭与其他弹窗渲染移除，不串到其他弹窗
    assert 'logOpen=true;$("popPanel").classList.add("log-pop")' in html
    assert html.count('$("popPanel").classList.remove("log-pop")') == 5
    assert "日志弹窗固定尺寸" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0831_log_structured_time_old_format_fallback():
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"),
                encoding="utf-8").read()
    readme = open(os.path.join(os.path.dirname(__file__), "..", "README.md"),
                  encoding="utf-8").read()
    py = open(os.path.join(os.path.dirname(__file__), "..", "app", "beacon.py"), encoding="utf-8").read()
    assert "/logs?level=" in py and "format=structured" in py  # 流式接口结构化格式
    assert "def fetch_logs" not in py  # 旧采样接口已删
    # 前端每行时间+级别徽章+内容，无时间不渲染时间列；网页手机共用 log-list
    assert '.log-list .log-time{display:inline-block;min-width:64px' in html
    assert '${r.time?`<span class="log-time">${esc(r.time)}</span>`:""}<span class="lt ${esc(r.type)}">' in html
    assert "日志结构化时间" in readme and "format=structured" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0831_mom_audit_fixes():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    py=open(os.path.join(os.path.dirname(__file__),"..","app","beacon.py"),encoding="utf-8").read()
    # 1 数据不足：上期起点早于最早数据/保留期外不显示百分比，30天同理
    assert "数据不足" in html and "win.prevStart<earliest" in html
    assert "retDays*86400" in html and '"30d":720' in html
    assert '"data_earliest": _earliest' in py and '"retention_days": load_settings()["retention_days"]' in py
    assert '"window": {"start": _wa, "end": _wb}' in py
    # 2 本期排除未走完小时桶
    assert "b=curHour;a=b-hours*3600" in html
    assert "momQS(win.curStart,win.curEnd)" in html and "momQS(win.prevStart,win.prevEnd)" in html
    assert "previousTimeQS" not in html
    # 3 上期失败保留上次/--，不伪装新增
    assert "if(momFailed&&lastMomHtml)" in html and "meta.failed" in html
    assert ".catch(()=>({rows:[]}))" not in html.split("async function loadOverview")[1].split("async function")[0]
    # 4 百分比上限
    assert 'Math.abs(pct)>999?">999"' in html
    # 5 范围切换序号防旧覆盖
    assert "const seq=++overviewSeq" in html and "if(seq!==overviewSeq)return" in html
    # 6 悬停/点击显示上期数值与对比窗口
    assert "上期 ${fmt(prev||0)}" in html and "momWinText(meta.prevStart,meta.prevEnd)" in html
    assert 'closest(".ov-mom")' in html and "pointer-events:auto;cursor:help" in html
    assert beacon.VERSION == "0.8.67"


def test_v0831_node_delay_history_hover():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 数据源字段：/proxies history + extra[测速URL].history，合并去重最新在前
    info={"history":[{"time":"2026-12-29T10:00:00+08:00","delay":100},
                     {"time":"2026-12-29T11:00:00+08:00","delay":80}],
          "extra":{"https://www.gstatic.com/generate_204":{"history":[
                     {"time":"2026-12-29T11:00:00+08:00","delay":80},
                     {"time":"2026-12-29T12:00:00+08:00","delay":0}]}}}
    rows=beacon._delay_history(info)
    assert [r["delay"] for r in rows]==[0,80,100]  # 最新在前，重复 80 去重
    assert rows[1]["url"]=="https://www.gstatic.com/generate_204"
    assert beacon._delay_history({})==[] and beacon._delay_history(None)==[]
    # live_proxies 节点/组成员与供应商节点都下发 delay_history，供应商兜底合并
    data={"proxies":{"组":{"type":"Selector","now":"节点A","all":["节点A","节点B"]},
                     "节点A":dict(info,type="Trojan")}}
    prov={"节点A":{"history":[{"time":"2026-12-29T09:00:00+08:00","delay":120}],"extra":{}},
          "节点B":{"type":"Trojan","history":[{"time":"2026-12-29T08:00:00+08:00","delay":60}],"extra":{}}}
    out=beacon.live_proxies(data,provider_nodes=prov)
    assert [r["delay"] for r in out["nodes"]["节点A"]["delay_history"]]==[0,80,100,120]
    member={n["name"]:n for n in out["groups"][0]["all"]}
    assert [r["delay"] for r in member["节点B"]["delay_history"]]==[60]
    provs=beacon.live_providers({"providers":{"供应商":{"vehicleType":"http","proxies":[
        dict(info,name="节点A",type="Trojan",alive=True)]}}})
    assert [r["delay"] for r in provs[0]["proxies"][0]["delay_history"]]==[0,80,100]
    # 前端：悬停显示、手机点击先显示再测速、无历史暂无、时间+ms、最新在前
    assert 'document.addEventListener("mouseover"' in html and "showDelayHistory(el)" in html
    assert 'matchMedia("(hover:none)")' in html and "再点一次才测速" in html
    assert "暂无历史延迟" in html and "历史延迟（最新在前）" in html
    assert 'r.delay?r.delay+"ms":"失败"' in html and "delayHistTime(r.time)" in html
    assert '"悬停看历史延迟，点击测速"' in html and 'title="悬停看历史延迟' not in html
    # 最多显示最新 10 条，总条数注明保持
    assert "rows.slice(0,10)" in html and "rows.slice(0,12)" not in html
    assert "共 ${rows.length} 条，只显示最近 ${shown.length} 条" in html
    assert "最多显示最近 10 条" in readme
    assert "节点历史延迟" in readme and beacon.VERSION == "0.8.50"


def test_v0831_dialer_proxy_chain_info():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 数据源：/proxies dialer-proxy，供应商兜底；无则空不显示
    assert beacon._dialer_proxy({"dialer-proxy":"底层A"})=="底层A"
    assert beacon._dialer_proxy({},{"dialer-proxy":"底层B"})=="底层B"
    assert beacon._dialer_proxy({})=="" and beacon._dialer_proxy(None)==""
    data={"proxies":{
        "HKG-RLY":{"type":"Selector","now":"hk节点","all":["hk节点","普通节点","子组"]},
        "hk节点":{"type":"Vless","dialer-proxy":"底层A"},
        "普通节点":{"type":"Trojan"},
        "子组":{"type":"Selector","now":"供应商节点","all":["供应商节点"]}}}
    prov={"供应商节点":{"type":"Trojan","dialer-proxy":"底层B"}}
    out=beacon.live_proxies(data,provider_nodes=prov)
    groups={g["name"]:g for g in out["groups"]}
    assert groups["HKG-RLY"]["now_dialer_proxy"]=="底层A"
    assert groups["子组"]["now_dialer_proxy"]=="底层B"  # 供应商节点兜底
    members={n["name"]:n for n in groups["HKG-RLY"]["all"]}
    assert members["hk节点"]["dialer_proxy"]=="底层A"
    assert members["普通节点"]["dialer_proxy"]==""
    assert out["nodes"]["hk节点"]["dialer_proxy"]=="底层A"
    provs=beacon.live_providers({"providers":{"供应商":{"vehicleType":"http","proxies":[
        {"name":"供应商节点","type":"Trojan","alive":True,"dialer-proxy":"底层B"}]}}})
    assert provs[0]["proxies"][0]["dialer_proxy"]=="底层B"
    # 前端：标题区当前出口后、节点卡类型后、手机内联与供应商卡；无则 chainHtml 为空
    assert 'function chainHtml(dialer){return dialer?` · 链式 经 ${esc(dialer)}`:""}' in html
    assert html.count("chainHtml(info.now_dialer_proxy)")>=3
    assert "chainHtml(n.dialer_proxy)" in html
    assert "底层拨号代理" in html and "now_dialer_proxy=dialerOfName(name)" in html
    assert "链式代理信息" in readme and beacon.VERSION == "0.8.50"


def test_v0831_mobile_provider_top_two_buttons_no_dropdown():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 供应商页顶部直接两个按钮，不用下拉菜单（原生 select 与自定义下拉都不要）
    assert "mobileProviderAction" not in html
    assert 'data-provider-bulk="test">测速</button>' in html
    assert 'data-provider-bulk="update">更新</button>' in html
    assert 'act.querySelectorAll("[data-provider-bulk]")' in html
    assert "mobileProviderBulk(b.dataset.providerBulk)" in html
    assert ".mobile-provider-btn{height:34px" in html
    assert "顶部直接放测速/更新两个按钮" in html
    assert "顶部直接放测速/更新两个按钮" in readme


def test_v0831_provider_expanded_test_button_below_update():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 手机：展开才有测速按钮（更新下面），收起只有更新
    assert '${expanded?`<button type="button" class="prov-test" data-mobile-prov-test="${esc(p.name)}">测速</button>`:""}' in html
    assert html.count('data-mobile-prov-update')>=2  # 更新按钮常驻+绑定
    # 网页端 v0.8.33 起同样有桌面测速按钮（见 v0833 专项）
    assert "data-prov-test" in html
    # 位置：更新 top:11，测速 top:45 在其下面，同 right 对齐
    assert ".prov-upd{position:absolute;top:11px;right:12px" in html
    assert ".prov-test{position:absolute;top:45px;right:12px" in html
    # 测速范围：只测展开供应商全部节点，带其健康检查地址，结果记缓存
    assert "async function testProviderNodes(p,btn){" in html
    assert 'const names=((p&&p.proxies)||[]).map(n=>n.name).filter(Boolean);' in html
    assert 'liveAction({action:"delay_all",names,url:p.healthCheckUrl||""}' in html
    assert "rememberDelay(n,d)" in html
    # 两端绑定且不触发卡片展开/收起
    assert 'box.querySelectorAll("[data-mobile-prov-test]")' in html
    assert html.count("await testProviderNodes(p,tb)")==2  # 手机展开卡 + 网页弹窗卡
    assert "供应商卡更新按钮下面加测速按钮" in html and "手机展开后显示" in html
    assert "手机供应商卡展开后更新按钮下面加测速按钮" in readme
    assert "网页端供应商弹窗左侧供应商卡同样在更新按钮下面有测速按钮" in readme


def test_v0831_node_card_delay_same_font_size_as_type():
    import re
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    def sizes(sel):
        return re.findall(re.escape(sel)+r"\{[^}]*font-size:([0-9.]+px)",html)
    # 选择页节点卡（网页+手机共用）：类型 node-meta 与延迟同字号，取最后生效规则
    assert sizes(".sel-item.node-card .node-meta")[-1]==sizes(".sel-item.node-card .delay")[-1]=="11px"
    # 手机内联节点卡
    assert sizes(".m-sel-item .node-meta")[-1]==sizes(".m-sel-item .delay")[-1]=="11px"
    # 手机供应商展开节点卡：类型左下、延迟右下同字号
    assert sizes(".prov-node-type")[-1]==sizes(".prov-node-foot .delay")[-1]=="11.5px"
    # 桌面供应商节点行
    assert sizes(".prov-nodes .node-meta")[-1]==sizes(".prov-nodes .node-line .delay")[-1]=="12px"
    assert "节点卡延迟数字与节点类型同字号" in readme


def test_v0831_mobile_overview_rate_heat_fixed_all_no_route_picker():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 手机概览隐藏流量类型选择：历史与实时都隐藏（不再只历史），并强制趋势路由为全部
    assert 'const hideOverviewRoute=mobilePage==="1";' in html
    assert 'hideOverviewRoute=mobilePage==="1"&&globalMode!=="live"' not in html
    assert 'routesHistory.trend="all";routesLive.trend="all";saveRoutes()' in html
    # 速率热力图手机固定全部四排，存量已选代理也不影响；网页仍跟随选择
    assert 'const sel=isMobile()?"all":routeFor("trend");' in html
    seg=html[html.index("function drawRateCurve()"):html.index("let rulesHeatSig")]
    assert '["proxyDown","22,119,255","↓"],["proxyUp","22,119,255","↑"],' in seg
    assert '["directDown","124,58,237","↓"],["directUp","124,58,237","↑"]' in seg
    # 底部速率：sel=全部时代理/直连两组都不隐藏
    assert 'sel==="直连"' in seg and 'sel==="代理"' in seg
    # 其他手机页流量类型选择保留（排行页仍可选择），网页趋势卡 routeseg 保留
    assert 'id="mobileRouteSel" aria-label="选择代理类型"' in html
    assert '<span data-routeseg="trend"></span>' in html
    assert "手机概览速率热力图固定显示全部且不可选择" in readme
    assert "概览不显示流量类型选择、速率热力图固定全部四排" in html


def test_v0831_mobile_dns_proxy_mode_button_clickable():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 根因：手机 .main-card 与 .meta span 的 overflow:hidden 裁掉绝对定位的模式菜单
    assert ".main-card{overflow:hidden}" in html
    assert ".main-card .meta span" in html
    # 修复：DNS 卡与模式控件放开溢出、抬高层级、触摸事件不被挡
    assert "#cardProxy{overflow:visible!important;position:relative;z-index:5}" in html
    assert "#cardProxy .meta{overflow:visible!important}" in html
    assert "#proxyModeMobileSlot,#proxyModePicker,#proxyModeMenu{overflow:visible!important;pointer-events:auto}" in html
    assert "#cardProxy #proxyModeBtn{position:relative;z-index:46;pointer-events:auto;touch-action:manipulation}" in html
    assert "#proxyModeMenu{z-index:47}" in html
    assert "#proxyModeMenu button{pointer-events:auto;touch-action:manipulation}" in html
    # 事件与真实切换逻辑保持：点按钮展开/收起菜单，点选项走 switch_mode
    assert '$("proxyModeBtn").onclick=e=>{e.stopPropagation();const mm=$("proxyModeMenu");mm.classList.toggle("open")' in html
    assert 'liveAction({action:"switch_mode",mode:b.dataset.pmode})' in html
    assert 'data-pmode="rule">RULE' in html and 'data-pmode="global">GLOBAL' in html
    assert 'data-pmode="direct">DIRECT' in html
    assert "手机 DNS 模式卡代理模式按钮修复可点" in readme
    assert "DNS 模式卡右侧 RULE/GLOBAL/DIRECT 按钮可点开切换代理模式" in html
    assert beacon.VERSION == "0.8.67"


def test_v0832_super_search_short_fixed_width():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 搜索框改短固定宽，不再弹性拉长占满工具栏
    assert '.super-toolbar .super-search{flex:0 0 132px!important;width:132px!important;min-width:132px!important;max-width:132px!important}' in html
    assert '.super-search{flex:1' not in html and '.super-toolbar .super-search{flex:1' not in html
    # 窄宽再缩到 104px 固定宽，防重叠
    assert '.super-toolbar .super-search{flex-basis:104px!important;width:104px!important;min-width:104px!important;max-width:104px!important' in html
    # 图例右侧、关闭最右顺序不变，整排高度 40
    assert html.index('id="superSearch"') < html.index('class="super-legend"') < html.index('id="superClose"')
    assert '.super-toolbar .super-title,.super-toolbar .super-search' in html and 'height:40px!important' in html
    assert "超级导图顶部搜索框改短固定宽度" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0832_hot_icon_original_color_no_overlay():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 颜色不能叠加图标：全站无 multiply 融色
    assert "multiply" not in html
    assert "#trendHot .gicon{width:30px;height:30px;border-radius:8px;object-fit:contain;flex:none;background:transparent;mix-blend-mode:normal}" in html
    # 策略命中、超级导图同类图标不叠色
    assert ".group-hit-cell .gicon{background:transparent;mix-blend-mode:normal}" in html
    assert ".super-node .super-icon .gicon{background:transparent;mix-blend-mode:normal}" in html
    # 卡片底色保留
    assert "颜色不能叠加在图标上" in readme and "图标原色显示" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0832_main_card_meta_wraps_no_truncation():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 左三卡小字换行完整显示：取消 nowrap/ellipsis，网页手机一致
    assert ".main-card .meta,.main-card .meta span{white-space:normal!important;overflow:visible!important;text-overflow:clip!important;overflow-wrap:anywhere}" in html
    assert ".main-card .meta{font-size:11.5px;line-height:1.5;text-align:right}" in html
    # 固定分行：连接数卡内存/运行各一行，存活卡小字一行
    assert 'upSec==null?"":`<span class="meta-line">运行 ${fmtUptime(upSec)}</span>`' in html
    assert '<span class="meta-line">${aliveN}/${totalN}</span>' in html
    assert "左三卡小字固定分行完整换行显示、不截断" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0832_conn_card_fixed_three_lines_uptime_minutes():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 当前连接数卡小字固定三行：代理/直连、内存 ·、运行时间（meta-line 分行，无多余 br 空行）
    assert '<span id="ovDirectPct"></span><span id="ovDirectIO"></span>' in html
    assert 'setHtml("ovDirectPct",connSplitHtml(nProxy,liveData.connections.length-nProxy))' in html
    assert '<span class="meta-line">内存 ${cfg.memory_inuse?fmt(cfg.memory_inuse):"--"}${upSec==null?"":" ·"}</span>' in html
    assert 'upSec==null?"":`<span class="meta-line">运行 ${fmtUptime(upSec)}</span>`' in html
    # 存活卡大字存活率、小字一行 N/M
    assert '<span class="meta-line">${aliveN}/${totalN}</span>' in html
    assert '可用节点 ${aliveN}/总节点 ${totalN}' not in html
    # meta-line 固定整行不拆，网页手机共用同一渲染
    assert ".main-card .meta .meta-line{display:block;white-space:normal!important;overflow-wrap:anywhere}" in html
    assert html.count('id="cardDirect"')==1 and html.count('id="cardTotal"')==1
    # 运行时间最小单位分、不显示秒
    assert "最小单位分，不显示秒" in html
    assert 'ss+"秒"' not in html and 'sec+"秒"' not in html
    assert ':h?h+"小时"+String(m).padStart(2,"0")+"分":m+"分"}' in html
    assert "运行时间最小单位分、不显示秒" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0832_history_main_cards_meta_lines_no_truncation():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 历史代理/直连卡固定两行：占百分比／下载 · 上传（meta-line 整行，网页手机共用渲染）
    assert 'setHtml("ovProxyPct",`<span class="meta-line">占 ${(p/t*100).toFixed(1)}%</span>`)' in html
    assert 'setHtml("ovDirectPct",`<span class="meta-line">占 ${(q/t*100).toFixed(1)}%</span>`)' in html
    assert 'setHtml("ovProxyIO",`<span class="meta-line">下载 ${fmt(pr.down)} · 上传 ${fmt(pr.up)}</span>`)' in html
    assert 'setHtml("ovDirectIO",`<span class="meta-line">下载 ${fmt(qr.down)} · 上传 ${fmt(qr.up)}</span>`)' in html
    # 历史总计卡两行：数据库:X／保存周期:D天，不显示当前连接（网页手机共用）
    assert 'setHtml("ovMeta",`<span class="meta-line">数据库:${fmtDb(ovDb)}</span><span class="meta-line">保存周期:${ovRet}天</span>`)' in html
    assert 'return n.toFixed(1)+u[i]};' in html  # 数据库大小一位小数、无空格，如 99.1MB
    assert '"保存周期":"Retention"' in html
    assert "当前连接 ${ovConn} · 数据库" not in html
    # 旧单行拼接与截断样式不再用于历史左三卡；meta-line 可换行完整显示
    assert '$("ovMeta").textContent=`当前连接' not in html
    assert '$("ovProxyIO").textContent="下载 "' not in html
    assert ".main-card .meta,.main-card .meta span{white-space:normal!important;overflow:visible!important;text-overflow:clip!important;overflow-wrap:anywhere}" in html
    assert ".main-card .meta .meta-line{display:block;white-space:normal!important;overflow-wrap:anywhere}" in html
    assert "历史代理/直连卡两行（占 X.X%／下载 X · 上传 Y），历史总计卡两行（数据库:X／保存周期:D天，不显示当前连接）" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0832_history_mom_same_baseline_as_title():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 根因：卡片内容垂直居中，标题不在固定 top:14px，绝对定位环比必然高低错位
    assert ".main-card{background:var(--inner-bg);border:1px solid rgba(255,255,255,.5);border-radius:16px;padding:14px 16px;flex:1;display:flex;flex-direction:column;justify-content:center}" in html
    # 环比放进标题行靠右、与左边小字同一基线，网页手机共用同一 DOM/CSS
    for lab,el in [("labProxy","ovProxyMom"),("labDirect","ovDirectMom"),("labTotal","ovTotalMom")]:
        seg=html[html.index(f'id="{lab}"'):html.index(f'id="{lab}"')+260]
        assert f'<span class="ov-mom" id="{el}"></span></div>' in seg, lab
    assert ".main-card .lab{align-items:baseline}" in html
    assert ".ov-mom{margin-left:auto;flex:none;font-size:12px;font-weight:600;line-height:18px" in html
    assert ".ov-mom{position:absolute" not in html and "padding-right:112px" not in html
    # 手机同样基线对齐、不裁切
    assert 'body[data-global-mode="history"] .main-card .lab{align-items:baseline!important;min-height:18px;overflow:visible!important}' in html
    # 重写历史标题时带回环比槽位与上次值；实时标题不带环比、仍强制隐藏兜底
    assert "const momSlot=(id,i)=>" in html and 'momSlot("ovProxyMom",0)' in html
    assert 'momSlot("ovDirectMom",1)' in html and 'momSlot("ovTotalMom",2)' in html
    assert 'body[data-global-mode="live"] .ov-mom{display:none!important}' in html
    assert "与左边小字标题同排同一基线" in html
    assert "环比变化率与左边小字标题同排同一基线" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0832_mobile_history_main_cards_no_overlap_no_truncation():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 手机历史三卡网格：标题整行（环比靠右同排），大数字与小字下一行，小字右对齐
    assert 'body[data-global-mode="history"] .main-card{display:grid!important;' in html
    assert 'body[data-global-mode="history"] .main-card>div{display:contents}' in html
    assert 'body[data-global-mode="history"] .main-card .lab{grid-column:1/-1;grid-row:1;' in html
    assert 'body[data-global-mode="history"] .main-card .lab .ov-mom{margin-left:auto;flex:none}' in html
    assert 'body[data-global-mode="history"] .main-card .meta{grid-column:2;grid-row:2;align-self:center;' in html
    assert 'body[data-global-mode="history"] .main-card .meta .meta-line{display:block;text-align:right}' in html
    # 覆盖旧手机 nowrap/ellipsis：小字完整换行，上传不截断
    assert 'body[data-global-mode="history"] .main-card .meta span,' in html
    assert 'white-space:normal!important;overflow:visible!important;text-overflow:clip!important;overflow-wrap:anywhere}' in html
    # 历史总计只数据库/保存周期，无当前连接残留
    assert 'setHtml("ovMeta",`<span class="meta-line">数据库:${fmtDb(ovDb)}</span><span class="meta-line">保存周期:${ovRet}天</span>`)' in html
    assert "当前连接 ${ovConn}" not in html
    assert "手机历史三卡标题整行、环比靠右与标题同排不重叠" in readme
    assert "手机历史三卡标题整行、环比靠右与标题同排不重叠" in html
    assert beacon.VERSION == "0.8.67"


def test_v0833_delay_hist_tip_above_popup_no_flicker():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 根因：通用 .tip z-index:60 低于节点选择弹窗 .pop-overlay z-index:61，悬停卡被遮罩盖住
    assert ".tip{position:fixed" in html and "z-index:60" in html
    assert ".pop-overlay{position:fixed" in html and "z-index:61" in html
    # 历史延迟卡抬到弹窗/设置遮罩/超级导图之上（200），仍低于 toast(300)
    assert ".delay-hist-tip{z-index:200;" in html
    assert "max-height:calc(100vh - 16px)" in html
    # 原生 title 提示与自定义卡重叠，已改 aria-label
    assert 'title="悬停看历史延迟' not in html
    assert '"悬停看历史延迟，点击测速"' in html
    # 同一徽章重复 mouseover 不重绘，防闪烁；移出清除元素引用
    assert "delayHistEl===el" in html and "delayHistEl=null" in html
    # 位置钳制与上下翻转保持，最新 10 条不变
    assert "Math.min(r.left,innerWidth-w-8)" in html
    assert "r.bottom+8+h<innerHeight" in html
    assert "rows.slice(0,10)" in html
    assert "历史延迟悬停卡" in readme and beacon.VERSION == "0.8.50"


def test_v0833_desktop_provider_card_test_button_below_update():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 网页弹窗左侧每张供应商卡：更新按钮下面新增测速按钮（同 .prov-test 位置 top:45 在更新 top:11 下面）
    assert '<button type="button" class="prov-upd" data-prov-update="${esc(p.name)}">更新</button><button type="button" class="prov-test" data-prov-test="${esc(p.name)}">测速</button>' in html
    assert ".prov-upd{position:absolute;top:11px;right:12px" in html
    assert ".prov-test{position:absolute;top:45px;right:12px" in html
    # 点击不触发卡片选择重渲染，测该供应商全部节点后刷新弹窗看新延迟
    assert 'document.querySelectorAll("[data-prov-test]")' in html
    assert "const p=provs.find(x=>x.name===tb.dataset.provTest)" in html
    assert "selProvider=tb.dataset.provTest" in html
    assert "await testProviderNodes(p,tb);renderProviderPop()" in html
    # 测速范围复用 testProviderNodes：全部节点 + 健康检查地址 + 延迟缓存
    assert 'const names=((p&&p.proxies)||[]).map(n=>n.name).filter(Boolean);' in html
    assert 'liveAction({action:"delay_all",names,url:p.healthCheckUrl||""}' in html
    # 手机已有保持：展开才显示测速、收起只有更新
    assert 'data-mobile-prov-test' in html and 'data-mobile-prov-update' in html
    assert "网页供应商弹窗左侧供应商卡更新按钮下面新增测速按钮" in readme
    assert "供应商卡更新按钮下面加测速按钮" in html
    assert beacon.VERSION == "0.8.67"


def test_v0833_node_delay_click_test_success_not_failure():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 三处节点延迟徽章都绑定点击测速：供应商弹窗右侧、节点选择页、手机展开（供应商/内联/全部组）
    assert html.count('bindDelayButtons($("popPanel"))')>=2  # 供应商弹窗 + 节点选择页
    seg=html[html.index("function renderMobileProviders"):html.index("async function mobileProviderBulk")]
    assert "bindDelayButtons(box)" in seg and "data-mobile-prov-test" in seg
    assert 'const p=provs.find(x=>x.name===tb.dataset.mobileProvTest)' in seg
    seg2=html[html.index("function bindMobileExpand"):html.index("const rowsSig")]
    assert "bindDelayButtons(box)" in seg2 and "data-mobile-prov-test" not in seg2
    # 延迟徽章带节点名/供应商 healthCheck 地址/组，点哪测哪
    assert 'delayHtml(n.name,measuredDelay(n.name)||n.delay,sel.healthCheckUrl||"")' in html
    assert 'delayHtml(n.name,measuredDelay(n.name)||n.delay,p.healthCheckUrl||"")' in html
    assert 'delayHtml(n.name,measuredDelay(n.name)||n.delay,"",group||"",!liveGroupInfo(n.name))' in html
    assert 'liveAction({action:"delay",name:el.dataset.delay,url:el.dataset.delayUrl||"",group:el.dataset.delayGroup||""}' in html
    # 根因修复：成功直接显示新延迟并 return，不再落入失败分支
    _b=html.index("function bindDelayButtons(root){"); seg3=html[_b:html.index("/* 日志弹窗",_b)]
    assert "if(r&&r.delay){" in seg3 and "rememberDelay(el.dataset.delay,r.delay)" in seg3
    assert seg3.index("rememberDelay")<seg3.index('el.textContent="测速失败"')
    assert "return}" in seg3[seg3.index("rememberDelay"):seg3.index('el.textContent="测速失败"')]
    # 失败显示核心错误原因；测速中防重复点击；固定徽章宽度不撑大节点卡
    assert 'showSwitchToast("测速失败："+((r&&r.error)||"核心无返回"),true)' in seg3
    assert "if(el.dataset.testing)return" in seg3
    assert 'el.style.minWidth=el.offsetWidth+"px"' in seg3
    assert ".delay{color:#8a97a5;cursor:pointer}" in html
    # 后端：expected=204 校验 503 时同地址去 expected 重试成功（不误报失败）
    beacon._measured_delays.clear(); orig=beacon.mihomo_api; calls=[]
    def fake(method,path,body=None,timeout=6):
        calls.append(path)
        if "expected=204" in path:
            raise ValueError("mihomo HTTP 503 expected status mismatch")
        return {"delay":91}
    beacon.mihomo_api=fake
    try:
        assert beacon._delay_one("节点Z",url="https://www.gstatic.com/generate_204")==91
        assert "expected=204" in calls[0] and "expected=204" not in calls[1]  # 第三次起为缓存刷新 /proxies
        assert "timeout=2000" in calls[0]
    finally:
        beacon.mihomo_api=orig; beacon._measured_delays.clear()
    assert "节点卡点击延迟测速修复" in readme and beacon.VERSION == "0.8.50"


def test_v0833_web_selector_node_card_chain_via_dialer():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    src=open(os.path.join(os.path.dirname(__file__),"..","app","beacon.py"),encoding="utf-8").read()
    # 根因：供应商节点合并进策略组时须带 dialer-proxy，否则选择页成员无链式信息
    assert '"dialer-proxy": _dialer_proxy(x)' in src
    assert 'cur["dialer-proxy"] = _dialer_proxy(x)' in src
    # /proxies 节点本身无 dialer、供应商有：成员 dialer_proxy 兜底下发
    data={"proxies":{
        "HKG-RLY":{"type":"Selector","now":"hkHKG-B-02-D-RLY-vless",
                   "all":["hkHKG-B-02-D-RLY-vless","普通节点"]},
        "hkHKG-B-02-D-RLY-vless":{"type":"Vless"},
        "普通节点":{"type":"Trojan"}}}
    prov={"hkHKG-B-02-D-RLY-vless":{"type":"Vless","dialer-proxy":"RLY-ENTER"}}
    out=beacon.live_proxies(data,provider_nodes=prov)
    members={n["name"]:n for n in out["groups"][0]["all"]}
    assert members["hkHKG-B-02-D-RLY-vless"]["dialer_proxy"]=="RLY-ENTER"
    assert members["普通节点"]["dialer_proxy"]==""  # 无则不显示
    assert out["groups"][0]["now_dialer_proxy"]=="RLY-ENTER"
    # 前端：只网页节点选择页节点卡显示链式，手机节点卡不加；缺失时按名兜底
    assert "function nodeMetaHtml(n,showChain){" in html
    assert "const dialer=showChain?(n.dialer_proxy||dialerOfName(n.name)):\"\";" in html
    seg=html[html.index("function openGroupSelector"):html.index("let allCat=")]
    assert "${nodeMetaHtml(n,!isMobile())}" in seg
    seg_m=html[html.index("function mobileNodeItemHtml"):html.index("function mobileGroupExpandHtml")]
    assert "${nodeMetaHtml(n)}" in seg_m and "showChain" not in seg_m
    seg_i=html[html.index("function mobileInlineSelectorHtml"):html.index("function mobileChainHtml")]
    assert "${nodeMetaHtml(n)}" in seg_i
    # 网页供应商弹窗节点一致显示；卡尺寸不变靠 node-meta 单行省略
    assert "${nodeMetaHtml(n,true)}" in html
    assert ".sel-item.node-card .node-meta{display:block" in html
    assert "white-space:nowrap;overflow:hidden;text-overflow:ellipsis" in html
    assert "链式 经 RLY-ENTER" in readme and "手机节点卡不加此标注" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0834_registered_fixes():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    src=open(os.path.join(os.path.dirname(__file__),"..","app","beacon.py"),encoding="utf-8").read()
    assert beacon.VERSION == "0.8.67"
    for x in ["firstLaunch","欢迎使用 Beacon","装 NAS/电脑填路由器局域网地址","exportDataBtn","restoreDataBtn","dataPath","mUrl","mDataPath"]:
        assert x in html
    for x in ["connection_configured","export_data_bytes","restore_data_bytes","/api/data/export","/api/data/restore","node_hits"]:
        assert x in src
    assert "min-height:104px" in html  # 手机历史三卡等高
    assert "/providers/proxies/%s/%s/healthcheck" in src
    assert 'showSwitchToast(m==="live"?"已切换到实时模式":"已切换到历史模式")' in html
    assert ".super-route{display:none!important}" in html
    assert "SUPER_RANK" in html and "只流向下一级" in readme and "不穿越其他卡片" in readme
    assert "playbackRate" in html and "调速不拨相位" in html
    assert "先开后刷新" in html and "先开后刷新" in readme
    assert '<span class="heat-title">动态</span>' in html
    assert 'id="nodeHitsGrid"' in html and "slice(0,6)" in html
    assert "底色深浅跟延迟" in readme
    # 导出不含密钥
    raw=beacon.export_data_bytes()
    import zipfile,io
    z=zipfile.ZipFile(io.BytesIO(raw)); assert "beacon.db" in z.namelist()
    assert b'"secret"' not in z.read("settings.json")


def _v0835_live_setup(connections, proxies, providers):
    """隔离实时动态延迟测试状态；返回 restore() 还原，避免污染其它测试。"""
    saved = {
        "api_cache": dict(beacon._api_cache),
        "api_next_try": dict(beacon._api_next_try),
        "connections": beacon._live.get("connections"),
        "memory": beacon._live.get("memory"),
        "measured": dict(beacon._measured_delays),
        "measured_at": dict(beacon._measured_delay_at),
        "measured_url": dict(beacon._measured_delay_url),
        "prov_table": dict(beacon._provider_delay_table_cache),
        "schedule": beacon._schedule_api_refresh,
        "mihomo_api": beacon.mihomo_api,
    }
    now = time.time()
    beacon._measured_delays.clear(); beacon._measured_delay_at.clear()
    beacon._measured_delay_url.clear()
    beacon._provider_delay_table_cache.update(
        {"ts": None, "raw": None, "delays": {}, "delays_norm": {}})
    beacon._api_cache.clear(); beacon._api_next_try.clear()
    beacon._api_cache.update({
        "/proxies": (now, {"proxies": proxies}),
        "/providers/proxies": (now, providers),
        "/configs": (now, {"mode": "rule"}),
        "/version": (now, {"version": "test"}),
        "/rules": (now, {"rules": []}),
    })
    beacon._live["connections"] = connections
    beacon._live["memory"] = 1024
    beacon._schedule_api_refresh = lambda path: False
    def restore():
        beacon._api_cache.clear(); beacon._api_cache.update(saved["api_cache"])
        beacon._api_next_try.clear(); beacon._api_next_try.update(saved["api_next_try"])
        beacon._live["connections"] = saved["connections"]
        beacon._live["memory"] = saved["memory"]
        beacon._measured_delays.clear(); beacon._measured_delays.update(saved["measured"])
        beacon._measured_delay_at.clear(); beacon._measured_delay_at.update(saved["measured_at"])
        beacon._measured_delay_url.clear(); beacon._measured_delay_url.update(saved["measured_url"])
        beacon._provider_delay_table_cache.clear()
        beacon._provider_delay_table_cache.update(saved["prov_table"])
        beacon._schedule_api_refresh = saved["schedule"]
        beacon.mihomo_api = saved["mihomo_api"]
    return restore

def _v0835_conn(node, total, route="代理"):
    return {"node": node, "group": "默认代理", "rule": "RuleSet",
            "rulePayload": "x", "route": route, "total": total}

def test_v0835_dynamic_node_delay_from_provider_healthcheck():
    # /proxies history 为空、延迟只在供应商 healthCheck 里：动态卡也要显示，
    # 且与节点列表同一数字；取值顺序 手动测速 > /proxies > 供应商。
    hc = "https://www.gstatic.com/generate_204"
    proxies = {
        "PROV1-HKG-01": {"type": "Vless", "alive": True, "history": [], "extra": {}},
        "PROV2-JPN-01": {"type": "Vless", "alive": True,
                       "history": [{"time": "2026-12-29T17:00:00+08:00", "delay": 88}]},
        "MANUAL-01": {"type": "Vless", "alive": True,
                      "history": [{"time": "2026-12-29T17:00:00+08:00", "delay": 66}]},
        "DIRECT": {"type": "Direct", "alive": True, "history": [{"delay": 5}]},
        "REJECT": {"type": "Reject", "alive": True, "history": [{"delay": 6}]},
    }
    providers = {"providers": {"ProviderA": {
        "vehicleType": "HTTP", "healthCheck": {"url": hc},
        "proxies": [
            {"name": "PROV1-HKG-01", "type": "Vless", "alive": True, "history": [],
             "extra": {hc: {"history": [{"time": "2026-12-29T17:01:00+08:00", "delay": 123}]}}},
            {"name": "PROV2-JPN-01", "type": "Vless", "alive": True,
             "extra": {hc: {"history": [{"delay": 55}]}}},
            {"name": "MANUAL-01", "type": "Vless", "alive": True,
             "extra": {hc: {"history": [{"delay": 44}]}}},
            {"name": "DIRECT", "type": "Direct", "alive": True,
             "extra": {hc: {"history": [{"delay": 7}]}}},
        ]}}}
    conns = [_v0835_conn("PROV1-HKG-01", 5000), _v0835_conn("PROV2-JPN-01", 4000),
             _v0835_conn("MANUAL-01", 3000),
             _v0835_conn("DIRECT", 2000, route="直连"), _v0835_conn("REJECT", 1000)]
    restore = _v0835_live_setup(conns, proxies, providers)
    try:
        beacon._remember_measured_delay("MANUAL-01", 33, hc)
        beacon._remember_measured_delay("DIRECT", 9, hc)
        out = beacon.live_payload()  # 轻量轮询路径（非 full）
        hits = {h["key"]: h["delay"] for h in out["node_hits"]}
        assert hits["PROV1-HKG-01"] == 123, hits   # 供应商独有延迟
        assert hits["PROV2-JPN-01"] == 88, hits     # /proxies 优先于供应商 55
        assert hits["MANUAL-01"] == 33, hits      # 手动测速缓存最优先
        assert hits["DIRECT"] == 0 and hits["REJECT"] == 0, hits  # 直连/内置 --
        # 排序仍按流量，不因延迟改动
        assert [h["key"] for h in out["node_hits"]] == [
            "PROV1-HKG-01", "PROV2-JPN-01", "MANUAL-01", "DIRECT", "REJECT"]
        # 全量路径节点列表与动态卡同一套合并逻辑、同一数字
        full = beacon.live_payload(full=True)
        assert full["proxies"]["nodes"]["PROV1-HKG-01"]["delay"] == 123
        assert {h["key"]: h["delay"] for h in full["node_hits"]} == hits
    finally:
        restore()
    readme = open(os.path.join(os.path.dirname(__file__), "..", "README.md"),
                  encoding="utf-8").read()
    assert beacon.VERSION == "0.8.67"
    assert "动态节点延迟" in readme

def test_v0835_dynamic_node_delay_light_polling_derived_cache_no_rescan():
    # 轻量轮询只查供应商延迟派生缓存：同一缓存条目不重复扫描、不新增请求；
    # 新一轮供应商数据为空或缓存被失效时保留上次成功延迟，不覆盖成 --。
    hc = "https://www.gstatic.com/generate_204"
    proxies = {"PROV1-HKG-01": {"type": "Vless", "alive": True, "history": []}}
    providers = {"providers": {"ProviderA": {
        "vehicleType": "HTTP", "healthCheck": {"url": hc},
        "proxies": [{"name": "PROV1-HKG-01", "type": "Vless", "alive": True,
                     "extra": {hc: {"history": [{"delay": 123}]}}}]}}}
    restore = _v0835_live_setup([_v0835_conn("PROV1-HKG-01", 5000)], proxies, providers)
    builds, calls = [], []
    orig_build = beacon._build_provider_delay_table
    beacon._build_provider_delay_table = lambda raw: (builds.append(1), orig_build(raw))[1]
    beacon.mihomo_api = lambda *a, **k: calls.append(a) or {}
    try:
        assert beacon.live_payload()["node_hits"][0]["delay"] == 123
        assert beacon.live_payload()["node_hits"][0]["delay"] == 123
        assert len(builds) == 1, builds          # 第二轮轻量轮询不重扫供应商
        assert calls == [], calls                # 不新增 mihomo 请求
        # 同一缓存对象原地变化不重扫（生产中刷新会换新对象+新时刻）
        providers["providers"]["ProviderA"]["proxies"][0]["extra"][hc]["history"][0]["delay"] = 999
        assert beacon.live_payload()["node_hits"][0]["delay"] == 123
        # 新一轮供应商数据为空：保留上次成功表
        beacon._api_cache["/providers/proxies"] = (time.time() + 1, {"providers": {}})
        assert beacon.live_payload()["node_hits"][0]["delay"] == 123
        # 缓存被失效（刷新间隙）：同样保留上次成功表
        beacon._api_cache.pop("/providers/proxies", None)
        assert beacon.live_payload()["node_hits"][0]["delay"] == 123
        # 真有新数据（新对象）才更新
        fresh = {"providers": {"ProviderA": {
            "vehicleType": "HTTP", "healthCheck": {"url": hc},
            "proxies": [{"name": "PROV1-HKG-01", "type": "Vless", "alive": True,
                         "extra": {hc: {"history": [{"delay": 77}]}}}]}}}
        beacon._api_cache["/providers/proxies"] = (time.time() + 2, fresh)
        assert beacon.live_payload()["node_hits"][0]["delay"] == 77
    finally:
        beacon._build_provider_delay_table = orig_build
        restore()

def test_v0835_dynamic_node_delay_measured_expires_falls_back_to_provider():
    hc = "https://www.gstatic.com/generate_204"
    proxies = {"PROV1-HKG-01": {"type": "Vless", "alive": True, "history": []}}
    providers = {"providers": {"ProviderA": {
        "vehicleType": "HTTP", "healthCheck": {"url": hc},
        "proxies": [{"name": "PROV1-HKG-01", "type": "Vless", "alive": True,
                     "extra": {hc: {"history": [{"delay": 123}]}}}]}}}
    restore = _v0835_live_setup([_v0835_conn("PROV1-HKG-01", 5000)], proxies, providers)
    try:
        beacon._remember_measured_delay("PROV1-HKG-01", 33, hc)
        assert beacon.live_payload()["node_hits"][0]["delay"] == 33
        # 手动测速缓存过期（60 秒）后回落供应商 healthCheck 值，不是 --
        beacon._measured_delay_at["PROV1-HKG-01"] = time.time() - beacon.MEASURED_DELAY_TTL - 1
        assert beacon.live_payload()["node_hits"][0]["delay"] == 123
    finally:
        restore()

def test_v0835_dynamic_node_delay_invisible_char_name_match():
    # 连接节点名与供应商名只差不可见字符（变体选择符/零宽连接符）时规范化匹配，
    # 显示仍用原名；精确名存在时精确优先于规范化撞名。
    hc = "https://www.gstatic.com/generate_204"
    shown = "🇭🇰\ufe0fPROV1-HKG-01"
    exact = "NODE\u200dA"
    proxies = {}
    providers = {"providers": {"ProviderA": {
        "vehicleType": "HTTP", "healthCheck": {"url": hc},
        "proxies": [
            {"name": "🇭🇰PROV1-HKG-01", "type": "Vless", "alive": True,
             "extra": {hc: {"history": [{"delay": 77}]}}},
            {"name": "NODEA", "type": "Vless", "alive": True,
             "extra": {hc: {"history": [{"delay": 99}]}}},
            {"name": exact, "type": "Vless", "alive": True,
             "extra": {hc: {"history": [{"delay": 44}]}}},
        ]}}}
    restore = _v0835_live_setup(
        [_v0835_conn(shown, 5000), _v0835_conn(exact, 4000)], proxies, providers)
    try:
        hits = beacon.live_payload()["node_hits"]
        by_key = {h["key"]: h["delay"] for h in hits}
        assert by_key[shown] == 77, by_key       # 规范化名兜底
        assert by_key[exact] == 44, by_key       # 精确优先，不拿撞名的 99
        assert hits[0]["key"] == shown            # 显示原名不变
    finally:
        restore()

def test_v0835_dynamic_node_color_relative_among_six():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    seg=html[html.index('const nodeBox=$("nodeHitsGrid")'):html.index('const gmax=')]
    # 只取当前显示六个的有效延迟互相比较，不再按绝对延迟对数分档
    assert "const delays=nhits.map(h=>h.delay||0).filter(d=>d>0)" in seg
    assert "Math.min(...delays)" in seg and "Math.max(...delays)" in seg
    assert ".18+(d-dmin)/(dmax-dmin)*.72" in seg
    assert "Math.log10(1+d)" not in seg
    # 单个有效/相同延迟中间深浅，无延迟最浅；延迟文字保持显示
    assert "dmax>dmin" in seg and ":.54):.12" in seg
    assert '${d?d+"ms":"--"}' in seg
    assert "六个节点卡之间按延迟互相比较" in html
    assert "六个节点卡之间按延迟互相比较相对深浅" in readme
    assert "不再按延迟绝对值分档" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0835_alive_rate_toolbar_delay_history_mobile_nav():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # 存活率大字黑色（继承文字色清掉内联色），小字只存活数/总数
    assert 'setText("ovTotal",avail.toFixed(1)+"%");$("ovTotal").style.color=""' in html
    assert '<span class="meta-line">${aliveN}/${totalN}</span>' in html
    assert "可用率:${avail" not in html
    # 超级导图顶部从搜索整排靠右，重置/关闭胶囊统一不再圆形
    assert ".super-toolbar .super-search{margin-left:auto!important}" in html
    assert ".super-toolbar #superReset,.super-toolbar #superClose{min-width:72px!important" in html
    assert "border-radius:999px!important}" in html
    # 历史延迟只节点卡：徽章带 data-delay-history 才弹，策略组卡传 false
    assert 'function delayHtml(name,d,url,group,history=true)' in html
    assert "data-delay-history" in html
    assert 'closest("[data-delay-history]")' in html
    assert html.count('delayHtml(g.now||g.name,measuredDelay(g.now)||g.delay,"","",false)')==2
    assert 'delayHtml(n.name,measuredDelay(n.name)||n.delay,"",group||"",!liveGroupInfo(n.name))' in html
    assert "策略组本身不取历史延迟，只取节点" in html
    # 手机导航改矮保留安全区
    assert "--mobile-nav-h:38px;--mobile-nav-gap:6px" in html
    assert "--mobile-nav-bottom:max(var(--mobile-nav-gap),calc(env(safe-area-inset-bottom) - 22px))" in html
    assert "#mobileNav button{height:30px!important" in html
    for x in ["存活率大字","从搜索框开始整排控件","重置/关闭改胶囊","历史延迟只对节点卡生效","手机底部导航改矮"]:
        assert x in readme, x
    assert beacon.VERSION == "0.8.67"


def test_v0836_mobile_pwa_nav_not_stacked_safe_area():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    # PWA 全屏：安全区不叠加，导航压低
    assert "--mobile-nav-h:38px" in html
    assert "--mobile-nav-bottom:max(var(--mobile-nav-gap),calc(env(safe-area-inset-bottom) - 22px))" in html
    assert "calc(var(--mobile-nav-gap) + env(safe-area-inset-bottom))" not in html
    assert "#mobileNav button{height:30px!important" in html
    assert "安全区不叠加" in readme and "PWA" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0836_settings_help_readable_and_super_color_stable():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    help_seg=html[html.index('<div id="pane-help"'):html.index('<div id="pane-delay"')]
    for x in ["快速上手","颜色怎么看","筛选与时间","超级导图（网页端）","数据与存储","地区怎么算"]:
        assert x in help_seg, x
    assert help_seg.count("<li>")>=18 and len(help_seg)<3500
    assert "完整路径关联从" not in help_seg and "21组" not in help_seg
    assert "一般不用改。地区先按 IP 判断" in html
    # 卡片颜色稳定：不重置呼吸相位、边变化不重建、同色不重绘、呼吸幅度收小
    assert "an.currentTime=performance.now()%5000" not in html
    assert "if(oldIds!==newIds)superRenderGraph()" in html
    assert "card.dataset.paintKey!==paintKey" in html
    assert "opacity:.55;transform:scale(.97)" in html and "opacity:.68;transform:scale(1.02)" in html
    assert "设置说明重新整理" in readme and "卡片颜色保持稳定" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0837_mobile_nav_wider_shorter_bottom_and_rate_immediate():
    html=open(os.path.join(os.path.dirname(__file__),"..","app","index.html"),encoding="utf-8").read()
    readme=open(os.path.join(os.path.dirname(__file__),"..","README.md"),encoding="utf-8").read()
    assert "--mobile-nav-h:34px;--mobile-nav-gap:2px" in html
    assert "calc(env(safe-area-inset-bottom) - 28px)" in html
    assert "#mobileNav{left:4px!important;right:4px!important" in html
    assert "#mobileNav button{height:28px!important" in html
    assert 'if(key==="trend"&&cardMode("trend")==="live"' in html and "drawRateCurve();" in html
    assert "宽一点、矮一点、贴底" in readme and "立即变色" in readme
    assert beacon.VERSION == "0.8.67"


def test_v0837_delay_timeout_string_type_not_str_to_socket():
    # 测速失败 must be real number, not str：超时可能是字符串（设置/恢复数据），
    # 必须在传给 mihomo 查询参数与 urlopen/socket 前统一转数字，坏值回退默认。
    assert beacon.normalize_delay_test({"timeout": "2500"})["timeout"] == 2500
    assert beacon.normalize_delay_test({"timeout": "2500.0"})["timeout"] == 2500
    assert beacon.normalize_delay_test({"timeout": "bad"})["timeout"] == 2000
    assert beacon.normalize_delay_test({"timeout": None})["timeout"] == 2000
    assert beacon._timeout_ms(" 3000 ") == 3000 and beacon._timeout_ms(True) == 2000
    assert beacon._timeout_sec("2.5") == 2.5 and beacon._timeout_sec("bad") == 6.0
    # mihomo_api 即使收到字符串超时，传给 urlopen 的也必须是 float
    seen = {}
    class _Resp:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self, n=-1): return b'{"delay": 88}'
    orig_open, orig_settings = beacon.urllib.request.urlopen, beacon.load_settings
    beacon.urllib.request.urlopen = lambda req, timeout=None: (seen.update(timeout=timeout), _Resp())[1]
    beacon.load_settings = lambda: {"mihomo_url": "http://127.0.0.1:9090", "secret": ""}
    try:
        assert beacon.mihomo_api("GET", "/proxies/x/delay?timeout=2500", timeout="5.5") == {"delay": 88}
        assert seen["timeout"] == 5.5 and isinstance(seen["timeout"], float)
    finally:
        beacon.urllib.request.urlopen, beacon.load_settings = orig_open, orig_settings
    # _delay_one：cfg 超时为字符串时，查询参数与 API 超时都为数字
    calls = []
    orig_api, orig_load = beacon.mihomo_api, beacon.load_settings
    beacon.load_settings = lambda: {"delay_test": {"mode": "panel", "url": "https://www.gstatic.com/generate_204",
                                                   "timeout": "2500", "independent": False, "group_urls": {}}}
    def fake(method, path, body=None, timeout=6):
        calls.append((path, timeout)); return {"delay": 77}
    beacon.mihomo_api = fake
    try:
        assert beacon._delay_one("节点T") == 77
        assert "timeout=2500" in calls[0][0]
        assert isinstance(calls[0][1], float) and calls[0][1] == 5.5
    finally:
        beacon.mihomo_api, beacon.load_settings = orig_api, orig_load
        beacon._measured_delays.clear()
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    assert "delayTest.timeout=Math.max(500,Math.min(15000,+e.target.value||2000))" in html
    readme = open(os.path.join(os.path.dirname(__file__), "..", "README.md"), encoding="utf-8").read()
    assert "must be real number" in readme and beacon.VERSION == "0.8.50"


def test_v0837_history_provider_rank_by_provider_list_not_prefix():
    # 历史供应商排行：按供应商节点列表匹配已有节点历史回算，绝不按前缀；
    # 以前历史能找回，未匹配置底，零用量供应商也列，Compatible 不算供应商。
    c = beacon.db(); c.execute("DELETE FROM hourly")
    base = int(time.time() // 3600) * 3600
    mb = 1024 * 1024
    rows = [
        (base, "node", "无前缀节点甲", "代理", 500000, 1000000),      # 1.5MB，计入用了几个
        (base, "node", "ZZZ-看起来像乙的节点", "代理", 100000, 400000),  # 0.5MB<1MB，不计个数；前缀像乙，实际在甲名单
        (base, "node", "甲零用量节点", "代理", 48576, 1000000),        # 恰好 1MB，计入
        (base, "node", "乙节点", "代理", 48575, 1000000),              # 差 1 字节不到 1MB，不计个数
        (base, "node", "乙大节点", "代理", 1000000, 1000000),          # 2MB，计入
        (base, "node", "DIRECT", "直连", 5, 45),
        (base, "node", "已下架旧节点", "代理", 1, 9),
    ]
    c.executemany("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)", rows)
    c.commit(); c.close()
    prov = {"providers": {
        "甲供应商": {"vehicleType": "http", "proxies": [
            {"name": "无前缀节点甲"}, {"name": "ZZZ-看起来像乙的节点"}, {"name": "甲零用量节点"}]},
        "乙供应商": {"vehicleType": "http", "proxies": [{"name": "乙节点"}, {"name": "乙大节点"}]},
        "丙供应商": {"vehicleType": "file", "proxies": [{"name": "丙节点"}]},
        "默认代理": {"vehicleType": "Compatible", "proxies": [{"name": "乙节点"}]},
    }}
    out = beacon.query_provider_rank("today", "all", prov_raw=prov)
    by = {r["key"]: r for r in out}
    # 用了几个节点：单节点所选时段总量 >=1MB 才计，1MB 以下不计个数但流量仍入总量
    assert by["甲供应商"]["total"] == 1500000 + 500000 + mb and by["甲供应商"]["node_count"] == 2
    assert by["甲供应商"]["provider_nodes"] == 3
    assert by["乙供应商"]["total"] == (mb - 1) + 2000000 and by["乙供应商"]["node_count"] == 1
    assert by["乙供应商"]["provider_nodes"] == 2
    assert by["丙供应商"]["total"] == 0 and by["丙供应商"]["node_count"] == 0  # 零用量也列
    assert "默认代理" not in by
    assert out[-1]["key"] == "未匹配供应商" and out[-1]["total"] == 60 and out[-1]["node_count"] == 0
    assert sum(r["total"] for r in out) == sum(r[4] + r[5] for r in rows)  # 与节点排行总量对得上
    # 路由筛选跟随节点卡：只看直连时只有未匹配
    direct = {r["key"]: r for r in beacon.query_provider_rank("today", "直连", prov_raw=prov)}
    assert direct["未匹配供应商"]["total"] == 50 and direct["甲供应商"]["total"] == 0
    # 供应商名单取不到：不按前缀猜，全部归未获取
    none_out = beacon.query_provider_rank("today", "all", prov_raw={"providers": {}})
    assert len(none_out) == 1 and none_out[0]["key"] == "供应商列表未获取"
    # 前端：供应商选项并入节点卡流量类型选择，只历史（网页下拉+手机下拉），实时无此选项
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "index.html"), encoding="utf-8").read()
    readme = open(os.path.join(os.path.dirname(__file__), "..", "README.md"), encoding="utf-8").read()
    assert "data-nodeview" not in html and "data-mnodeview" not in html and "node-view-seg" not in html
    assert 'PROVIDER_ROUTE_OPT=["provider","供应商"' in html
    assert 'if(key==="node"&&cardMode(key)!=="live")return [...ROUTE_OPTS.slice(0,3),PROVIDER_ROUTE_OPT]' in html
    assert 'routeSelFor(key)==="provider"' in html or 'nodeRankView==="provider"?"provider":routeFor(key)' in html
    assert "applyRoutePick(routeKey,e.target.value)" in html  # 手机流量类型下拉同一逻辑
    assert 'nodeRankView=store.get("nodeRankView"' in html
    assert 'apiDim=dim==="node"&&nodeRankView==="provider"&&cardMode("node")!=="live"?"provider":dim' in html
    assert "供应商排行" in readme and "不按节点名前缀" in readme and "流量类型" in readme
    assert "达到 1MB" in readme and "1MB 以下小流量不计个数" in readme
    assert 'prov-nodes' in html and "1MB以下不计" in html  # v0.8.38 节点数独立成列
    # 供应商行：名称后节点个数直接跟总流量，不显示上传/下载列，表头同步
    assert 'class="num num-total">${fmt(r.total)}' in html and "prov-row" in html and "prov-view" in html
    assert 'prov-nodes" title=' in html  # v0.8.38 供应商行节点列+总流量列
    assert ".rank-card.prov-view .list-head .lh-down" in html and ".lh-up" in html
    assert "只显示总流量、不显示上传和下载" in readme
    assert beacon.PROVIDER_USED_NODE_MIN_BYTES == 1024 * 1024
    c = beacon.db(); c.execute("DELETE FROM hourly"); c.commit(); c.close()


def test_v0837_history_report_and_homepage_mom_removed():
    import pathlib
    html = pathlib.Path(beacon.__file__).with_name("index.html").read_text(encoding="utf-8")
    readme = pathlib.Path(beacon.__file__).parent.parent.joinpath("README.md").read_text(encoding="utf-8")
    # 主页三卡环比全移除（网页+手机共用 DOM），报告里才有环比
    assert "ov-mom" not in html and "momHtml" not in html and "clearOverviewMom" not in html
    assert "ovProxyMom" not in html and "momWindow" not in html
    # 入口「报告」与超级导图同排、同一统一按钮规则、仅历史显示
    assert html.index('id="reportBtn"') < html.index('id="superBtn"')
    assert ".head-right #superBtn,.head-right #reportBtn" in html
    assert 'body[data-global-mode="live"] #reportBtn{display:none!important}' in html
    assert 'id="reportOverlay"' in html and "昨天 · 历史报告" in html
    assert 'data-rperiod' not in html and 'data-rroute' not in html  # v0.8.38 只看昨天全部
    assert ".report-up{color:#1f9d55}" in html and ".report-down{color:#e11d48}" in html
    assert "平均每小时" in html and "report-counts" in html
    assert "历史报告" in readme and "主页三卡环比已移除" in readme
    # 后端口径：昨天完整自然日、环比上一等长周期、直连不算节点、最高速率30分钟平均
    now = time.time(); off = -480 * 60
    midnight = int((now - off) // 86400) * 86400 + off
    y = midnight - 86400; mb = 1024 * 1024
    c = beacon.db()
    rows = [
        (y + 21 * 3600, "route", "代理", "", 2 * mb, 20 * mb),
        (y + 21 * 3600, "route", "直连", "", mb, 5 * mb),
        (y - 86400 + 21 * 3600, "route", "代理", "", mb, 10 * mb),
        (y - 86400 + 21 * 3600, "route", "直连", "", mb, 5 * mb),
        (y + 21 * 3600, "node", "报告节点A", "代理", mb, 9 * mb),
        (y + 21 * 3600, "node", "DIRECT", "直连", mb, 5 * mb),
        (y + 21 * 3600, "domain", "report.example.com", "代理", mb, 9 * mb),
        (y + 21 * 3600, "device", "报告设备", "代理", mb, 9 * mb),
        (y + 21 * 3600, "group", "报告策略组", "代理", mb, 9 * mb),
        (y + 21 * 3600, "region", "中国香港", "代理", mb, 9 * mb),
        (y + 21 * 3600 + 1800, "route10", "代理", "", 1800 * 1000, 1800 * 9000),
    ]
    c.executemany("INSERT INTO hourly VALUES(?,?,?,?,?,?) "
                  "ON CONFLICT(hour_ts,dim,key,route) DO UPDATE SET up=up+excluded.up,down=down+excluded.down", rows)
    c.commit(); c.close()
    prov = {"providers": {"报告供应商": {"vehicleType": "HTTP", "proxies": [{"name": "报告节点A"}]}}}
    d = beacon.query_report("yesterday", "all", -480, now=now, prov_raw=prov)
    assert d["start"] == y and d["end"] == midnight and len(d["buckets"]) == 24
    assert d["cur"]["sel"] >= 28 * mb and d["prev"]["sel"] >= 17 * mb
    assert d["peak"]["ts"] == y + 21 * 3600 and d["peak"]["share"] > 0
    assert d["peak_rate"]["down"]["rate"] >= 9000 and d["peak_rate"]["up"]["rate"] >= 1000
    assert all(r["key"].upper() != "DIRECT" for r in d["nodes"])
    assert any(r["key"] == "报告供应商" and r["node_count"] >= 1 for r in d["providers"])
    assert d["counts"]["domains_proxy"] >= 1 and d["counts"]["nodes"] >= 1
    d2 = beacon.query_report("yesterday", "direct", -480, now=now, prov_raw=prov)
    assert d2["route"] == "直连" and d2["cur"]["sel"] == d2["cur"]["direct"]
    d7 = beacon.query_report("7d", "all", -480, now=now, prov_raw=prov)
    assert len(d7["buckets"]) == 7 and d7["bucket_step"] == 86400


def test_v0838_report_six_cats_mom_and_provider_columns():
    import pathlib
    html = pathlib.Path(beacon.__file__).with_name("index.html").read_text(encoding="utf-8")
    # 报告六分类一排前3、供应商翡翠绿、每卡环比胶囊、数量四小卡
    assert "report-grid{display:grid;grid-template-columns:repeat(6" in html
    assert '"#10b981"' in html and "mom-pill" in html and "report-count" in html
    assert 'reportCat("供应商"' in html and 'reportCat("设备"' in html
    assert "23:00" not in html  # 峰值分钟是动态拼的，不写死
    assert 'p2(pk.getHours())+":00–"' in html
    # 主页供应商分列 + 未匹配不显示
    assert "prov-nodes" in html and 'r.key!=="未匹配供应商"' in html
    assert beacon.VERSION == "0.8.67"
    # 后端环比：前天同一节点/供应商/数量
    now = time.time(); off = -480 * 60
    midnight = int((now - off) // 86400) * 86400 + off
    y = midnight - 86400; mb = 1024 * 1024
    c = beacon.db()
    rows = [
        (y - 86400 + 20 * 3600, "node", "环比节点", "代理", mb, 4 * mb),
        (y + 20 * 3600, "node", "环比节点", "代理", mb, 9 * mb),
        (y - 86400 + 20 * 3600, "domain", "mom.example.com", "代理", 0, mb),
        (y + 20 * 3600, "domain", "mom.example.com", "代理", 0, 2 * mb),
    ]
    c.executemany("INSERT INTO hourly VALUES(?,?,?,?,?,?) "
                  "ON CONFLICT(hour_ts,dim,key,route) DO UPDATE SET up=up+excluded.up,down=down+excluded.down", rows)
    c.commit(); c.close()
    prov = {"providers": {"环比供应商": {"vehicleType": "HTTP", "proxies": [{"name": "环比节点"}]}}}
    d = beacon.query_report("yesterday", "all", -480, now=now, prov_raw=prov)
    node = [r for r in d["nodes"] if r["key"] == "环比节点"][0]
    assert node["prev_total"] >= 5 * mb and node["total"] >= 10 * mb
    prov_row = [r for r in d["providers"] if r["key"] == "环比供应商"][0]
    assert prov_row["prev_total"] >= 5 * mb
    assert "prev_counts" in d and d["prev_counts"]["domains"] >= 1


def test_v0839_rate_heat_route_not_reset_on_desktop_and_provider_used_only():
    import pathlib
    html = pathlib.Path(beacon.__file__).with_name("index.html").read_text(encoding="utf-8")
    assert 'const hideOverviewRoute=isMobile()&&mobilePage==="1"' in html
    assert '${r.node_count||0}</span>' in html  # 只显示使用节点数，不带 /总数
    assert beacon.VERSION == "0.8.67"


def test_v0846_smart_demote_and_mobile_overview_nav():
    import pathlib
    calls = []
    orig = beacon.mihomo_api
    def fake(method, path, body=None, timeout=None):
        calls.append((method, path))
        if path == "/connections":
            return {"connections": [
                {"id": "a", "chains": ["N1", "HKG", "Google"]},
                {"id": "b", "chains": ["N1", "HKG"]},
                {"id": "c", "chains": ["N2", "HKG"]},
                {"id": "d", "chains": ["N1", "Other"]},
            ]}
        return {}
    beacon.mihomo_api = fake
    try:
        r = beacon.live_action({"action": "smart_demote", "group": "HKG", "node": "N1"})
    finally:
        beacon.mihomo_api = orig
    assert r["ok"] and r["demoted"] == 2 and r["failed"] == 0
    assert ("DELETE", "/connections/smart/a") in calls
    assert ("DELETE", "/connections/smart/b") in calls
    assert not any(p.endswith(("/c", "/d")) for _, p in calls)
    html = pathlib.Path(beacon.__file__).with_name("index.html").read_text(encoding="utf-8")
    assert "降权将影响该节点当前全部连接" in html
    assert 'data-smart-link="1"' in html and "animateMotion" in html and "#38bdf8" in html  # v0.8.50 亮蓝取代亮青
    assert 'body[data-global-mode="live"] #rulesHeat{display:none!important}' in html
    assert 'id="connEntryBtn"' in html and 'id="provEntryBtn"' in html and 'id="cardEntry"' in html
    assert '["1","2","3","6","5"]' in html  # 历史导航无域名/地区
    assert "49px + env(safe-area-inset-bottom)" in html
    assert "<span>概览</span>" in html and "<span>设置</span>" in html
    # 英文小字：连接数用 conns，不与 rules 混淆；规则集条数仍 rules
    assert '"条":"conns"' in html and '"条 ·":"conns ·"' in html
    assert '"条":"rules"' not in html and "${h.count} rules" not in html
    assert "${h.count} conns" in html and "${prov.ruleCount} 条规则" in html
    assert '"条规则":"rules"' in html and '"条记录":"entries"' in html
    assert beacon.VERSION == "0.8.67"

def test_v0847_smart_demote_six_points_and_ui():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text()
    # Smart 光点去导线更密集、徽章同大小（v0.8.50 改亮蓝、测速徽章框取消回原位）
    assert "#38bdf8" in html and "#10a37f" not in html  # v0.8.50 光点改节点分色/分散出发，旧密集文案已取代
    assert ".smart-badge,.smart-demote,.weight-badge" in html
    assert 'smart-side">${smartWeightHtml' in html  # v0.8.50 延迟回 vl 行无框
    # 小字在导图底部、手机节点小字移除（只剩导图底部一处）
    assert html.count("降权将影响该节点当前全部连接") == 1
    assert "chain-smart-note" in html
    # 连接数中文也 conns
    assert " 条连接" not in html and "conns" in html
    # 手机导航直角不透明、报告仅网页、策略组/规则卡移除
    assert "border-radius:0!important;background:#fff!important" in html
    assert "#reportBtn{display:none!important}" in html
    assert "#cardEntry{display:none!important}" in html
    # 三卡按钮同大小同位置、小字左下、连接数只留内存、条状图移除
    assert "width:96px!important;height:40px!important" in html
    assert ".main-card .ratio{display:none!important}" in html
    assert 'isMobile()?"":connSplitHtml' in html
    # 历史趋势 v0.8.50 恢复条状图（圆角渐变悬停高亮），取消平滑曲线面积填充
    assert "bezierCurveTo" not in html and "createLinearGradient" in html
    # README 一键安装
    readme = (pathlib.Path(__file__).parent.parent / "README-public.md").read_text()
    assert "一键安装" in readme and "opkg install /tmp/luci-app-beacon.ipk" in readme

def test_v0847_smart_demote_backend(monkeypatch):
    calls = []
    def fake_api(method, path, timeout=None, **kw):
        calls.append((method, path))
        if method == "GET":
            return {"connections": [
                {"id": "a/1", "chains": ["NODE1", "SMARTG", "TOP"]},
                {"id": "a/1", "chains": ["NODE1", "SMARTG"]},
                {"id": "b2", "chains": ["NODE1", "OTHER"]},
                {"id": "c3", "chains": ["NODE2", "SMARTG"]},
                {"id": "d4", "chains": ["NODE1", "SMARTG"]}]}
        if path.endswith("d4"):
            raise RuntimeError("boom")
        return {}
    monkeypatch.setattr(beacon, "mihomo_api", fake_api)
    r = beacon.live_action({"action": "smart_demote", "group": " SMARTG ", "node": " NODE1 "})
    assert r["matched"] == 2 and r["demoted"] == 1 and r["failed"] == 1 and r["errors"]
    assert ("DELETE", "/connections/smart/a%2F1") in calls  # quote 编码 + 去重只删一次
    assert sum(1 for m, _ in calls if m == "DELETE") == 2
    # 参数为空直接拒绝、不发请求
    calls.clear()
    r = beacon.live_action({"action": "smart_demote", "group": " ", "node": ""})
    assert r["ok"] is False and r["matched"] == 0 and not calls
    # 查询失败区分、不误报成功
    def fail_api(method, path, timeout=None, **kw):
        raise RuntimeError("down")
    monkeypatch.setattr(beacon, "mihomo_api", fail_api)
    r = beacon.live_action({"action": "smart_demote", "group": "G", "node": "N"})
    assert r["ok"] is False and "查询连接失败" in r["error"] and r["demoted"] == 0

def test_v0848_ui_eight_items():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 1 测速徽章框取消：无框规则，桌面/手机延迟都回 vl 行，smart 区只留权重+降权
    assert ".smart-side .delay" not in html and ".smart-row .delay" not in html
    assert 'smart-side">${smartWeightHtml(_sg,it.name)}${smartDemoteHtml(_sg,it.name)}' in html
    assert 'smart-row">${smartWeightHtml(_mSg,it.key)}${smartDemoteHtml(_mSg,it.key)}' in html
    assert '${st.dim==="device"?"":delayHtml(delayTarget(it.name),d,"","",!isGroup)}' in html
    # 2 Smart 光点与徽章亮蓝，旧亮青全清；降权紫色不变
    assert ".smart-badge{background:#38bdf8}" in html
    assert 'fill="#38bdf8" color="#38bdf8"' in html and "#10a37f" not in html
    assert ".smart-demote{background:#7c3aed" in html
    # 3 历史趋势条状图：堆叠圆角渐变+悬停高亮，无曲线
    assert "bezierCurveTo" not in html and "createLinearGradient" in html
    assert "quadraticCurveTo" in html and "c._hover" in html
    assert '"#60a5fa","#1677ff"' in html and '"#a78bfa","#7c3aed"' in html
    # 4 策略组切换按钮同权重徽章 46x21
    assert ".m-switch{box-sizing:border-box;width:46px;min-width:46px;height:21px" in html
    assert ".smart-badge,.smart-demote,.weight-badge" in html and "min-width:46px;height:21px" in html
    # 5 手机导航回贴底位置（无 100dvh top 定位大空白），去上圆角+不透明保留
    assert "100dvh - 49px" not in html and "100vh - 49px" not in html
    assert "#mobileNav{border-radius:0!important;background:#fff!important" in html
    assert "top:auto!important;bottom:0!important" in html
    assert 'body[data-global-mode="history"] #mobileNav button[data-mpage="4"]' in html
    # 6 手机实时下两卡主文字靠左同第一卡
    assert 'body[data-global-mode="live"] #cardDirect .lab' in html
    assert 'body[data-global-mode="live"] #cardTotal .big' in html
    assert "text-align:left!important;align-self:stretch;width:100%" in html
    # 7 历史直连/代理百分比与下载上传靠右只限手机（v0.8.50 撤销桌面靠右）
    assert 'body[data-global-mode="history"] .main-card .meta{text-align:right}' not in html
    assert 'body[data-global-mode="history"] .main-card .meta{text-align:right!important' in html
    # README 一键安装版本号同步
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk

def test_v0848_fast_start_listen_before_init(monkeypatch):
    import pathlib, threading
    assert beacon.VERSION == "0.8.67"
    src = pathlib.Path(beacon.__file__).read_text(encoding="utf-8")
    main_seg = src[src.index("def main():"):]
    # 先监听、后后台初始化：顺序不可反
    assert main_seg.index("ThreadingHTTPServer") < main_seg.index("_start_background_init()")
    assert main_seg.index("_start_background_init()") < main_seg.index("serve_forever()")
    assert "load_geo()" not in main_seg and "cleanup()" not in main_seg
    # 后台初始化仍启动 geo_loop/collector 并做 cleanup，重复启动只跑一次
    calls = []
    done = threading.Event()
    monkeypatch.setattr(beacon, "load_geo", lambda: calls.append("geo") or [])
    monkeypatch.setattr(beacon, "geo_loop", lambda: calls.append("geo_loop"))
    monkeypatch.setattr(beacon, "cleanup", lambda: calls.append("cleanup"))
    def fake_collector():
        calls.append("collector"); done.set()
    monkeypatch.setattr(beacon, "collector", fake_collector)
    monkeypatch.setattr(beacon, "_init_started", False)
    assert beacon._start_background_init() is True
    assert beacon._start_background_init() is False  # 重复启动不冲突
    assert done.wait(5)
    assert calls == ["geo", "geo_loop", "cleanup", "collector"], calls
    # 初始化期间 _geo 空不崩：地区未知兜底，db 按需建表
    monkeypatch.setattr(beacon, "_geo", [])
    assert beacon.region_of("8.8.8.8") == "未知"
    c = beacon.db(); c.close()

def test_v0849_four_items_ui():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 1 靠右只限手机：桌面规则已撤销，手机 media 内保留
    assert 'body[data-global-mode="history"] .main-card .meta{text-align:right}' not in html
    assert 'body[data-global-mode="history"] .main-card .meta .meta-line{display:block;text-align:right}' in html  # 手机旧规则
    mobile_seg = html[html.index("v0.8.49 历史三卡"):]
    assert "@media(max-width:700px)" in mobile_seg[:200]
    assert 'body[data-global-mode="history"] .main-card .meta{text-align:right!important;align-self:stretch}' in mobile_seg
    # 2 报告四小卡百分比+名称整体垂直居中，左三卡不动
    assert ".report-count{position:relative" in html and "flex-direction:column;align-items:center;justify-content:center" in html
    assert ".report-count .report-mom{position:static" in html
    assert ".report-card .rb{font-size:26px" in html
    # 3 手机导航 fixed bottom:0 整宽 49px+安全区，去圆角不透明，内容预留，standalone 校正
    assert "#mobileNav{position:fixed!important;left:0!important;right:0!important;top:auto!important;bottom:0!important" in html
    assert "height:calc(49px + env(safe-area-inset-bottom))!important" in html
    assert "body{padding-bottom:calc(49px + env(safe-area-inset-bottom) + 8px)!important}" in html
    assert "function syncMobileNav()" in html and "window.screen.height" in html
    assert "display-mode: standalone" in html and "navigator.standalone" in html
    assert 'body[data-global-mode="history"] #mobileNav button[data-mpage="4"]' in html
    # 4 自定义背景：两模式选项最后加自定义，上传/删除入口，cover，手机不加载
    hist = html[html.index('id="bgHistory"'):html.index('id="bgRealtime"')]
    assert hist.index('data-b="default"') < hist.index('data-b="heat"') < hist.index('data-b="custom"')
    real = html[html.index('id="bgRealtime"'):html.index('id="customBgRow"')]
    assert real.index('data-b="default"') < real.index('data-b="blue"') < real.index('data-b="custom"')
    assert 'id="customBgUpload"' in html and 'id="customBgDelete"' in html and 'id="customBgFile"' in html
    assert "body.custom-bg{background-size:cover;background-position:center" in html
    assert 'const wantCustom=!isMobile()&&' in html
    assert "wantCustom&&customBg.exists" in html  # 无图回退默认背景
    assert "请先上传自定义背景图片" in html
    assert "#customBgRow{display:none!important}" in html
    assert '#bgHistory button[data-b="custom"]' in html
    assert '"自定义背景":"Custom background"' in html and '"上传图片":"Upload image"' in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk

def test_v0849_custom_bg_backend(monkeypatch, tmp_path):
    import json as _json
    monkeypatch.setattr(beacon, "DATA", str(tmp_path))
    monkeypatch.setattr(beacon, "SETTINGS", str(tmp_path / "settings.json"))
    png = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64
    jpg = b"\xff\xd8\xff\xe0" + b"\x00" * 64
    webp = b"RIFF\x40\x00\x00\x00WEBP" + b"\x00" * 32
    gif = b"GIF89a" + b"\x00" * 32
    assert beacon._custom_bg_ext(png) == ".png" and beacon._custom_bg_ext(jpg) == ".jpg"
    assert beacon._custom_bg_ext(webp) == ".webp" and beacon._custom_bg_ext(gif) == ".gif"
    assert beacon._custom_bg_ext(b"not an image") is None
    # 上传 png 落数据目录，settings 只存版本不存 base64
    info = beacon.save_custom_bg(png)
    assert info["exists"] and info["ext"] == ".png" and info["version"] > 0
    assert (tmp_path / "custom-bg.png").exists()
    saved = _json.loads((tmp_path / "settings.json").read_text())
    assert saved["custom_bg_version"] == info["version"]
    assert "base64" not in str(saved) and len(str(saved)) < 2000
    # 换 jpg 删旧 png，只留一张
    info2 = beacon.save_custom_bg(jpg)
    assert info2["ext"] == ".jpg" and (tmp_path / "custom-bg.jpg").exists()
    assert not (tmp_path / "custom-bg.png").exists()
    assert len(list(tmp_path.glob("custom-bg.*"))) == 1
    # 超限与坏格式拒绝，旧图保留
    for bad in (b"\xff\xd8\xff" + b"\x00" * beacon.CUSTOM_BG_MAX_BYTES, b"hello", b""):
        try:
            beacon.save_custom_bg(bad)
            assert False, "应拒绝"
        except ValueError:
            pass
    assert (tmp_path / "custom-bg.jpg").exists()
    # bg 设置 custom 保存与回读；旧 bg_mode=custom 不复活
    s = beacon.load_settings()
    s["bg_history"] = "custom"; s["bg_mode"] = "custom"; s["bg_realtime"] = "custom"
    beacon.save_settings(s)
    s2 = beacon.load_settings()
    assert s2["bg_history"] == "custom" and s2["bg_realtime"] == "custom" and s2["bg_mode"] == "custom"
    (tmp_path / "settings.json").write_text(_json.dumps({"bg_mode": "custom"}))
    assert beacon.load_settings()["bg_history"] == "heat"
    # 删除后无图，版本更新
    beacon.save_custom_bg(png)
    out = beacon.delete_custom_bg()
    assert out["exists"] is False and out["removed"] is True
    assert beacon.custom_bg_path() is None and beacon.custom_bg_info()["exists"] is False

def test_v0850_desktop_smart_photons_and_trend():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 1 大卡内闪蓝：SVG 压卡下（仅桌面）+ 光点裁剪到卡间间隙 + 淡入淡出
    assert "@media(min-width:701px)" in html and ".chain-svg{z-index:0}" in html and ".chain-cols{z-index:1}" in html
    assert "chainGap" in html and "clip-path" in html and 'values="0;.95;.95;0"' in html
    # 2 分散出发/到达
    assert "const sy=p.t+p.h*(.18+.64*k/6),ey=c.t+c.h*(.18+.64*k/6)" in html
    # 3 速度按流量对数映射 1.0-3.0，桌面不再写死
    assert "3.4-.32*Math.log10(1+edgeTotal)" in html
    assert "Math.max(1.0,Math.min(3.0" in html
    # 4 节点分色色板避层级色、按流量首次分配固定、同色小圆点、Smart 徽章亮蓝不变
    assert 'SMART_NODE_COLORS=["#10b981","#d946ef","#84cc16","#ff6b6b","#0f766e"]' in html
    assert "_smartNodeColors" in html and "node-color-dot" in html
    assert ".smart-badge{background:#38bdf8}" in html
    assert 'data-smart-node="${esc(it.name)}"' in html
    # 5 网页端趋势取消悬停高亮、提示保留；手机不变
    assert "hover=isMobile()?(c._hover==null?-1:c._hover):-1" in html
    assert "if(isMobile()&&(c._hover==null?-1:c._hover)" in html
    assert "代理 ${fmt(b.p" in html  # 悬停提示保留
    # 手机不变：旧亮蓝写死光点路径保留在 !desktop 分支，手机导航/展开未动
    assert "手机端保持 v0.8.49" in html and 'fill="#38bdf8" color="#38bdf8"' in html
    assert "const desktop=!isMobile()" in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk

def test_v0851_mobile_live_and_desktop_chain():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 1 手机活动列表下一级：图标+同字号灰色、没有不显示、展开根卡不重复
    assert "function mobileNextGroupHtml(group)" in html
    assert 'routeFor("group")!=="active"' in html and "liveGroupInfo(next)" in html
    assert 'class="m-next-group"' in html and ".m-next-group{display:inline-flex" in html
    assert "font-size:inherit" in html and "isGrp&&!mOpen?mobileNextGroupHtml" in html
    # 2 手机策略组展开只到节点（实时），历史域名保留
    assert '!(live&&dim==="group")' in html
    # 3 手机小字去重复：单链同值中间组隐藏，同层多个不去重；节点页同规则
    assert 'if((dim==="group"||dim==="node")&&maxDepth>=0)' in html
    assert "vals.length===1&&prev&&vals[0].count===prev.count" in html
    assert "${dedupeDepths.has(depth)?" in html  # 节点层一并去重复
    # 4 自动收起：切导航、点别处、区域外滑动；区域内不收
    assert "if(page!==mobilePage)collapseMobileLiveExpand()" in html
    assert "function collapseMobileLiveExpand()" in html
    assert '["group","node"].includes(st.dim)' in html
    assert "展开安全区外滑动自动收起；安全区内、或朝未露出的展开滑动不误收" in html
    assert 'closest(".list-row.open,[data-mexpand]' in html
    # 5 概览命中前三：速率下 DNS 上、按流量排序、颜色按流量、历史/桌面不显示
    assert 'id="mobileHitGroupsCard"' in html and "function renderMobileHitGroups()" in html
    assert ".sort((a,b)=>(b.total||0)-(a.total||0)).slice(0,3)" in html
    assert "Math.pow((h.total||0)/max,.5)" in html
    assert 'body[data-global-mode="live"] .top-row #mobileHitGroupsCard{order:2' in html
    assert 'body[data-global-mode="live"] .top-row .main-cards{order:3}' in html
    assert 'body[data-global-mode="history"] #mobileHitGroupsCard{display:none!important}' in html
    assert "#mobileHitGroupsCard{display:none}" in html  # 桌面默认隐藏
    # 6 网页单节点亮蓝、多节点分色
    assert 'if(nodes.length<=1)' in html and '__singleBlue:"#38bdf8"' in html
    assert 'dot.style.background="#38bdf8"' in html
    assert 'SMART_NODE_COLORS=["#10b981","#d946ef","#84cc16","#ff6b6b","#0f766e"]' in html
    # 7 网页弹窗去重复同规则
    assert "网页端弹窗小字去重复跟手机同规则" in html
    assert "vals[0].count!==conns.length||vals[0].total!==total" in html
    # 8 设备到二级、Smart 徽章、尾光点、不显示连接/节点
    assert "next&&liveGroupInfo(next)?[c.route,c.group,next]:[c.route,c.group]" in html
    assert 'data-smart-trailing="1"' in html and "device-trailing" in html
    assert "设备链路二级 Smart 尾光点" in html and "smartBadgeHtml()" in html
    assert 'if(st.dim!=="device"&&st.dim!=="rule")' in html  # 设备无域名/连接列
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk

def test_v0852_dedupe_placeholder_and_mobile_nav():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 1 小字去重复保留第二行占位：网页弹窗+手机展开都占位，高度一致
    assert html.count('class="vl vl-empty" aria-hidden="true">&nbsp;</div>') == 1  # 只网页端占位，手机可变矮
    assert ".chain-node .vl-empty{visibility:hidden}" in html and ".m-chain-node .vl-empty" not in html
    assert "网页端小字去重复保留第二行占位" in html
    assert '${dedupeDepths.has(depth)?' in html  # 手机节点层一并去重复
    assert '${dedupeVl&&(isGroup||(st.dim==="device"&&depth===0))?' in html
    # 2 手机导航永远贴底：fixed bottom:0 + standalone screen.height 校正用 important
    assert "top:auto!important;bottom:0!important" in html
    assert 'nav.style.setProperty("top",Math.max(0,bottomEdge-navH)+"px","important")' in html  # v0.8.64 物理屏底锚定
    assert 'nav.style.setProperty("bottom","auto","important")' in html
    assert "window.screen.height" in html and "display-mode: standalone" in html
    # 所有手机页面切页都重校
    assert "syncMobileTop();syncMobileNav();requestAnimationFrame(syncMobileNav);" in html
    assert 'window.addEventListener("pageshow",syncMobileNav)' in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0853_dedupe_card_name_vertically_centered_desktop():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 去重复卡挂 dedupe-center，第一行整卡垂直居中，占位保留等高
    assert 'const _dedupe=dedupeVl&&(isGroup||(st.dim==="device"&&depth===0));' in html
    assert '${_dedupe?"dedupe-center":""}' in html
    assert ".chain-node.dedupe-center .nm{position:absolute;left:0;right:0;width:auto;top:50%;transform:translateY(-50%);justify-content:center}" in html
    assert "layoutDedupeNames" in html  # v0.8.56 实测徽章左边缘
    assert ".chain-node.dedupe-center .vl-empty{margin-top:24px}" in html
    assert html.count('class="vl vl-empty" aria-hidden="true">&nbsp;</div>') == 1
    # 只网页端：居中规则在 min-width:701px 内，手机无 dedupe-center 样式
    assert "v0.8.56 网页端无小字去重复卡" in html
    assert ".m-chain-node.dedupe-center" not in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0854_dedupe_group_horizontally_centered_desktop():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # v0.8.56 取代整组居中：徽章靠右，图标+名称在徽章左侧空间居中；只网页端
    assert "_inlineSmart" not in html
    assert ".has-smart-badge .nm{right:66px}" not in html
    assert "justify-content:center}" in html
    assert ".chain-node.dedupe-center .vl-empty{margin-top:24px}" in html


def test_v0855_dedupe_name_left_space_and_mobile_nav_cap():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 1 无小字去重复：Smart徽章靠右不动（smart-side），图标+名称在徽章左侧空间居中
    assert "_inlineSmart" not in html
    assert 'const _side=isGroup&&isSmartGroup(it.name)?`<span class="smart-side">${smartBadgeHtml()}</span>`' in html
    assert ".chain-node.dedupe-center .nm{position:absolute;left:0;right:0;width:auto;top:50%;transform:translateY(-50%);justify-content:center}" in html
    assert ".has-smart-badge .nm{right:66px}" not in html
    assert ".chain-node.dedupe-center .vl-empty{margin-top:24px}" in html
    assert "有小字不变，手机不变" in html
    # 有小字状态不挂 dedupe-center，显示不变
    assert '${_dedupe?"dedupe-center":""}' in html
    assert 'const _dedupe=dedupeVl&&(isGroup||(st.dim==="device"&&depth===0));' in html
    # 2 手机导航锚定物理屏底（v0.8.64 取代 v0.8.55 封顶）：底边恒为 screen.height，导航高49+安全区兜底
    assert "导航锚定物理屏底" in html
    assert "const bottomEdge=screenH||Math.max(layoutH,visualH);" in html
    assert "Math.min(screenH,Math.max(layoutH,visualH)+safeB)" not in html
    assert "const navH=Math.max(nav.offsetHeight||0,49+safeB);" in html
    assert "env(safe-area-inset-bottom)" in html and "getComputedStyle(probe).paddingBottom" in html
    assert 'nav.style.setProperty("top",Math.max(0,bottomEdge-navH)+"px","important")' in html
    assert "Math.max(0,h-nav.offsetHeight)" not in html
    assert "syncMobileTop();syncMobileNav();requestAnimationFrame(syncMobileNav);" in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0856_dedupe_name_between_card_left_and_badge_left():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 根因修复：width:auto 解除 .nm width:100% 与 left/right 过约束（right 被忽略致偏右）
    assert ".chain-node.dedupe-center .nm{position:absolute;left:0;right:0;width:auto;top:50%;transform:translateY(-50%);justify-content:center}" in html
    assert ".has-smart-badge .nm{right:66px}" not in html  # 不写死徽章宽度
    # 徽章不动（smart-side 原样），只移动图标+名称：实测徽章左边缘设名称行右界
    assert ".chain-node .smart-side{position:absolute;right:9px;top:50%;transform:translateY(-50%)" in html
    assert "function layoutDedupeNames(panel){" in html
    assert 'panel.querySelectorAll(".chain-node.dedupe-center.has-smart-badge")' in html
    assert 'card.querySelector(".smart-side .smart-badge")' in html
    assert 'nm.style.right=Math.max(0,(cr.right-2)-br.left)+"px";' in html
    assert 'nm.style.left="-2px";' in html
    assert 'layoutDedupeNames($("chainPanel"));' in html
    assert "if(!panel||isMobile())return;" in html  # 手机不变
    # 有小字不挂 dedupe-center、等高占位保留、手机导航物理屏底锚定保留
    assert '${_dedupe?"dedupe-center":""}' in html
    assert ".chain-node.dedupe-center .vl-empty{margin-top:24px}" in html
    assert "导航锚定物理屏底" in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0857_mobile_nav_anchored_physical_screen_bottom():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 根因：v0.8.55 封顶 min(物理屏高,布局高+安全区)，内容不满一屏时布局/可视高变小把导航拉高
    assert "Math.min(screenH,Math.max(layoutH,visualH)+safeB)" not in html
    # 竖屏主屏幕全屏底边恒为物理屏高（内容铺满时正确的同一高度），与内容多少无关
    assert "const bottomEdge=screenH||Math.max(layoutH,visualH);" in html
    assert "导航锚定物理屏底" in html and "不看内容高度" in html
    # 切底防护保留：导航高 49+安全区兜底，完整显示避指示器
    assert "const navH=Math.max(nav.offsetHeight||0,49+safeB);" in html
    assert 'nav.style.setProperty("top",Math.max(0,bottomEdge-navH)+"px","important")' in html
    assert 'nav.style.setProperty("bottom","auto","important")' in html
    # 页面撑满整屏高；所有手机页面切页重校
    assert "html,body{min-height:100vh;min-height:100dvh}" in html
    assert "syncMobileTop();syncMobileNav();requestAnimationFrame(syncMobileNav);" in html
    assert 'window.addEventListener("pageshow",syncMobileNav)' in html
    # SGP 居中 v0.8.56 保留，桌面规则不变
    assert "function layoutDedupeNames(panel){" in html
    assert ".chain-node.dedupe-center .nm{position:absolute;left:0;right:0;width:auto;top:50%;transform:translateY(-50%);justify-content:center}" in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk

def test_v0858_icon_not_truncated():
    import pathlib
    from unittest import mock
    assert beacon.VERSION == "0.8.67"
    src = (pathlib.Path(__file__).parent.parent / "app" / "beacon.py").read_text(encoding="utf-8")
    assert "r.read(512 * 1024)" not in src
    assert "_ICON_MAX_BYTES = 4 * 1024 * 1024" in src

    class FakeResp:
        def __init__(self, payload, declared=None, ct="image/png"):
            self._buf, self._pos = payload, 0
            self.headers = mock.Mock()
            self.headers.get_content_type = lambda: ct
            self.headers.get = lambda k, d=None: (
                str(len(payload) if declared is None else declared)
                if k == "Content-Length" else d)
        def read(self, n=-1):
            chunk = self._buf[self._pos:self._pos + n]
            self._pos += len(chunk)
            return chunk
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def fetch(payload, declared=None):
        beacon._icon_bytes_cache.clear()
        with mock.patch.object(beacon, "group_icons",
                               return_value={"G": "https://example.com/i.png"}), \
             mock.patch.object(beacon.urllib.request, "urlopen",
                               return_value=FakeResp(payload, declared)):
            return beacon.icon_bytes("G")

    # >512KB 图标完整返回，不再截成半截，且进缓存
    big = b"\x89PNG" + b"x" * (700 * 1024)
    data, ct = fetch(big)
    assert data == big and ct == "image/png"
    assert beacon._icon_bytes_cache["https://example.com/i.png"][0] == big
    # 超 4MB 上限：返回 None，不截断、不缓存
    data, ct = fetch(b"x" * (beacon._ICON_MAX_BYTES + 1))
    assert data is None and ct is None and not beacon._icon_bytes_cache
    # Content-Length 声明超限：直接拒绝
    data, ct = fetch(b"x" * 100, declared=beacon._ICON_MAX_BYTES + 1)
    assert data is None and not beacon._icon_bytes_cache
    # 实际读到的比 Content-Length 少（不完整）：拒绝且不缓存
    data, ct = fetch(b"x" * 100, declared=200)
    assert data is None and not beacon._icon_bytes_cache
    beacon._icon_bytes_cache.clear()
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0859_icon_url_version_cache_bust():
    import pathlib, re
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    urls = re.findall(r"/api/icon\?[^\"`]*", html)
    assert len(urls) == 2, urls
    assert all(u.endswith("&v=__BEACON_VERSION__") for u in urls), urls
    # 后端替换后图标 URL 带当前版本号，破手机一天缓存
    assert beacon.HTML.count("/api/icon?") == 2
    assert beacon.HTML.count("&v=0.8.64\"") == 2
    assert "__BEACON_VERSION__" not in beacon.HTML
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0860_mobile_dedupe_node_layer_and_demote_font():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 手机单链三层（第一级>二级组>单节点）同值：只保留上一级，二级与节点都去掉
    assert "同样小字只保留上一级" in html
    assert '${dedupeDepths.has(depth)?"":`<div class="vl">' in html
    assert '${dedupeVl&&isGroup?' not in html  # 旧逻辑只藏组、节点仍重复，已补齐
    # 前提仍是单链每层一个且与根同值；同层多个（多节点）vals.length>1 不去重、各自保留
    assert "vals.length===1&&prev&&vals[0].count===prev.count" in html
    assert "同层多个组或节点、数字不同则每个保留自己小字" in html
    # 只手机端：桌面弹窗去重复规则原样保留
    assert '${dedupeVl&&(isGroup||(st.dim==="device"&&depth===0))?' in html
    # 降权字体与权重徽章一样大：以权重徽章 11px 为准，按钮继承同字体，不放大权重
    assert ".m-chain-node .smart-row .smart-demote,.m-chain-node .smart-row .weight-badge{font-size:11px;font-family:inherit}" in html
    assert "font-family:inherit;font-weight:700" in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0861_mobile_node_dedupe_and_expand_safe_zone():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 节点页展开同理：去重复覆盖 group 与 node，单链同值只留上一级
    assert 'if((dim==="group"||dim==="node")&&maxDepth>=0)' in html
    assert "节点页展开同理（dim=node 已覆盖）" in html
    assert "vals.length===1&&prev&&vals[0].count===prev.count" in html
    # 安全区：展开卡上下 96px 余量内滑动不收；展开未露出时朝它滑动不收
    assert "function mobileExpandScrollShouldCollapse(startY,curY)" in html
    assert "const M=96;" in html
    assert "if(startY>=top-M&&startY<=bottom+M)return false;" in html
    assert "if(bottom>vh&&dy<0)return false;" in html
    assert "if(top<0&&dy>0)return false;" in html
    assert "mobileExpandScrollShouldCollapse(touchStart.y,t.clientY)" in html
    # 点外/切导航收起保留
    assert "closeMobileGroupExpandOutside()" in html
    assert "collapseMobileLiveExpand(); // v0.8.51 切导航自动收起" in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0862_mobile_default_page_by_mode():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 两模式选项：实时 概览/策略组/节点/供应商；历史 概览/策略组/节点/设备
    assert 'live:[["1","概览"],["2","策略组"],["3","节点"],["8","供应商"]]' in html
    assert 'history:[["1","概览"],["2","策略组"],["3","节点"],["6","设备"]]' in html
    # 切换默认模式立即联动；已选/旧存无效栏目回概览
    assert "function syncMobileDefaultPageOptions()" in html
    assert "syncMobileDefaultPageOptions(); // 切换默认模式时栏目选项立即联动" in html
    assert 'mobilePrefs.defaultPage="1"; // 已选栏目在新模式不存在/旧存无效栏目（域名/地区等）回概览不落空' in html
    assert 'mobilePrefs.defaultMode=e.target.value;normalizeMobileDefaultPage();' in html
    # 打开按默认模式+默认栏目进入（mobilePage 取已规范化的 defaultPage）
    assert 'let mobilePage=isMobile()?mobilePrefs.defaultPage:"1";' in html
    assert "normalizeMobileDefaultPage();\nif(![\"traffic\",\"all\"]" in html
    # 默认模式与默认栏目相邻，模式在前、栏目紧跟
    assert html.index('id="mDefaultMode"') < html.index('id="mDefaultPage"')
    between = html[html.index('id="mDefaultMode"'):html.index('id="mDefaultPage"')]
    assert between.count('class="row"') == 1  # 只有默认栏目自己一行，无其他设置隔开
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0863_group_type_badges_auto_no_switch():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 短名映射：URL-Test->Auto、Fallback、Load-Balance->Balance、Smart 照常
    assert '{smart:"Smart",urltest:"Auto",fallback:"Fallback",loadbalance:"Balance"}' in html
    assert "function groupTypeBadgeHtml(name)" in html
    assert 'class="smart-badge group-type-badge"' in html  # 与 Smart 同位置同样式
    assert ".chain-node.has-type-badge{padding-right:88px}" in html
    # 自动组不给切换：手机展开/根切换/内联与全部策略组点击/桌面选择弹窗只读
    assert "function isAutoGroup(name)" in html and "function canSwitchGroup(name)" in html
    assert 'const switchTarget=live&&dim==="group"&&isGroup&&canSwitchGroup(it.key)?it.key:""' in html
    assert 'live&&dim==="group"&&canSwitchGroup(r.key)' in html
    assert "if(_auto)return; // 自动组只看当前节点/测速，不手动切换" in html
    assert html.count("!canSwitchGroup(group)") >= 2
    # 桌面导图 root+中间组徽章、手机展开+根徽章、当前节点显示
    assert "const _rootBadge=groupTypeBadgeHtml(st.group);" in html
    assert 'const _badge=isGroup?groupTypeBadgeHtml(it.name):"";' in html
    assert "${live&&isGroup?groupTypeBadgeHtml(it.key):live&&!isGroup" in html  # v0.8.64 节点卡改 Via 徽章
    assert "groupTypeBadgeHtml(r.key)" in html
    assert "· 当前 " in html
    # 后端已传 type（mihomo /proxies type），前端 liveGroupInfo 直接读
    py = (pathlib.Path(__file__).parent.parent / "app" / "beacon.py").read_text(encoding="utf-8")
    assert 'groups.append({"name": name, "type": info.get("type") or "",' in py
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0864_mobile_history_dedupe_per_level():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 历史模式覆盖：手机去重复不再限 live，group/node 都按层判断
    assert "v0.8.64 覆盖历史模式：按层判断" in html
    assert 'const dedupeVl=live&&(dim==="group"||dim==="node")' not in html
    assert "const dedupeDepths=new Set();" in html
    assert "if((dim===\"group\"||dim===\"node\")&&maxDepth>=0)" in html
    # 同样小字只保留上一级：与上一级同值才去掉（如直连=Bypass、JPN=节点）
    assert "同样小字只保留上一级" in html
    assert "vals[0].down===prev.down&&vals[0].up===prev.up)dedupeDepths.add(d);" in html
    # 数字不同保留并成为新上一级；同层多个每个保留、下一层不误去重
    assert "else prev=vals.length===1?vals[0]:null" in html
    assert "同层多个组或节点、数字不同则每个保留自己小字" in html
    assert '${dedupeDepths.has(depth)?"":`<div class="vl">' in html
    # 桌面弹窗去重复原样不动
    assert "const dedupeVl=maxDepth>0&&(()=>{" in html
    for name in ("README-public.md", "README.md"):
        assert "luci-app-beacon_0.8.67-1_all.ipk" in (
            pathlib.Path(__file__).parent.parent / name).read_text(encoding="utf-8"), name
    mk = (pathlib.Path(__file__).parent.parent / "luci-app-beacon" / "Makefile").read_text(encoding="utf-8")
    assert "PKG_VERSION:=0.8.67" in mk


def test_v0864_mobile_history_expand_auto_collapse_like_live():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 历史展开自动收起跟实时一样：收起函数不再限 live 模式
    assert "历史模式展开自动收起跟实时一样" in html
    assert "历史与实时同策略：点展开区域外/安全区外滑动收起" in html
    assert 'if(!st||st.mode!=="live"||!["group","node"].includes(st.dim))return false;' not in html
    assert 'if(!st||st.mode!=="live"||!["group","node"].includes(st.dim)||st.closing)return;' not in html
    assert 'if(!st||!["group","node"].includes(st.dim))return false;' in html
    assert 'if(!st||!["group","node"].includes(st.dim)||st.closing)return;' in html
    # 切导航收起、点外收起、区域外滑动（touch/wheel）收起共用同一判定
    assert "if(page!==mobilePage)collapseMobileLiveExpand();" in html
    assert html.count("closeMobileGroupExpandOutside()") >= 3
    assert "mobileExpandScrollShouldCollapse(touchStart.y,t.clientY)" in html
    assert "mobileExpandScrollShouldCollapse(e.clientY,e.clientY-(e.deltaY>0?20:-20))" in html
    # 安全区内滑动不收、展开未露出时朝展开滑动不误收（与实时同一函数）
    assert "if(startY>=top-M&&startY<=bottom+M)return false;" in html
    assert "if(bottom>vh&&dy<0)return false;" in html
    assert "if(top<0&&dy>0)return false;" in html


def test_v0864_mobile_conn_card_dedupe_io():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 连接卡小字去重复：单卡且下载/上传与第一级相同去掉重复流量
    assert "手机展开连接卡小字去重复" in html
    assert "const dupIo=doms.length===1&&(d.down||0)===(tree.down||0)&&(d.up||0)===(tree.up||0);" in html
    assert "if(!dupIo)parts.push(ioTxt(d.down,d.up));" in html
    # 只留规则/设备等不重复信息；无剩余信息不渲染空小字行
    assert 'if(live&&d.rule)parts.push(esc(d.rule)+" "+esc(d.rulePayload));' in html
    assert "if(live&&d.device)parts.push(esc(d.device));" in html
    assert '${parts.length?`<div class="vl">${parts.join(" · ")}</div>`:""}' in html
    # 多张各自不同保留（doms.length===1 前提），旧无条件流量写法已移除
    assert '${ioTxt(d.down,d.up)}${live&&d.device' not in html


def test_v0864_mobile_settings_version_footer():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 手机设置页底部版本号：读后端替换的 __BEACON_VERSION__，不写死
    assert '<div class="m-version">Beacon v__BEACON_VERSION__</div>' in html
    assert "Beacon v0.8.67</div>" not in html
    assert ".m-version{text-align:center" in html
    # 位于手机设置 pane 内、保存栏之后
    pane = html.split('<div id="pane-mobile">', 1)[1]
    assert pane.index('id="mSave"') < pane.index('class="m-version"')
    # 后端替换机制存在，渲染后即当前版本
    assert beacon.HTML.count("Beacon v" + beacon.VERSION) == 1
    assert "__BEACON_VERSION__" not in beacon.HTML

def test_v0864_mobile_provider_test_keeps_list_and_desktop_open_instant():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 手机：测速中状态只标该供应商，空刷新保留上次列表
    assert 'mobileProvTesting="",mobileProvCache=[]' in html
    assert "if(provs.length)mobileProvCache=provs;else provs=mobileProvCache" in html
    assert 'mobileProvTesting===p.name?"测速中…":"测速"' in html
    assert "finally{mobileProvTesting=\"\"" in html
    # 网页端：点击立即打开，后台刷新，不再 await 后才打开
    assert '$("providerBtn").onclick=async()=>{await ensureFull();renderProviderPop()}' not in html
    assert '$("providerBtn").onclick=()=>{renderProviderPop();' in html
    assert "ensureFull().then(" in html


def test_v0864_via_badge_both_ends_live_node():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 判断依据：mihomo dialer-proxy 真实字段（后端 _dialer_proxy 下发 dialer_proxy），不靠节点名猜
    assert "按 mihomo dialer-proxy 真实字段判断" in html
    assert "function viaBadgeHtml(name){const dialer=dialerOfName(name);" in html
    assert beacon._dialer_proxy({"dialer-proxy": "底层A"}) == "底层A"
    assert beacon._dialer_proxy({}) == ""
    # 徽章文字统一英文 Via，中英文模式一致（不在翻译字典里），样式同 Smart
    assert 'class="smart-badge via-badge" data-via-badge title="Via ${esc(dialer)}">Via</span>' in html
    assert '"Via"' not in html
    assert ".via-badge{flex:none}" in html
    # 手机端：展开节点卡 + 节点根卡（只实时）
    assert 'live&&!isGroup&&(dim==="group"||dim==="node")?viaBadgeHtml(it.key)' in html
    assert 'isNode&&mOpen&&cardMode("node")==="live"?viaBadgeHtml(r.key)' in html
    # 网页端：实时链路节点卡 + 节点根卡；历史导图根卡不加
    assert '!isGroup&&st.dim!=="device"?viaBadgeHtml(it.name)' in html
    assert 'st.dim==="node"?viaBadgeHtml(st.group)' in html
    assert html.count("viaBadgeHtml(") == 5  # 定义1 + 手机2 + 网页2


def test_v0865_live_tombstone_group_node_super_and_rank():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 墓碑样式：导图卡与排行行变灰、不可点
    assert ".super-node.tomb{filter:grayscale(1);opacity:.45!important;pointer-events:none}" in html
    assert ".list-row.tomb{filter:grayscale(1);opacity:.45;pointer-events:none}" in html
    # 排行：只策略组/节点、只实时「活动」；保留10秒，新项提前顶最旧，到期移除
    assert "const TOMB_MS=10000;" in html
    assert "function tombRankApply(dim,rows){" in html
    assert 'if(dim==="group"||dim==="node")rows=tombRankApply(dim,rows)' in html
    assert "now-t.since>=TOMB_MS" in html
    assert "oldest.slice(0,added)" in html
    assert '${r._tomb?"tomb":""}' in html
    # v0.8.67 切筛选不清墓碑：只按时间过期（旧版切走清状态已改）
    assert "tombRank[dim].prev=new Map();tombRank[dim].tombs=new Map()" not in html
    assert "切筛选不清墓碑" in html
    # 导图：节点/策略组/二级消失变灰保留10秒，重新出现恢复，新卡可提前占墓碑位翻牌
    assert '["group","subgroup","node"].includes(cell.node.type)' in html
    assert "Date.now()-(cell.tombAt||0)<10000" in html
    assert 'cell.el.classList.add("tomb")' in html
    assert 'cell.el.classList.remove("tomb")' in html
    assert "c.tomb&&c.el" in html
    # 历史导图不走 superLiveSync（仅实时轮询调用）
    assert html.count("superLiveSync(next)") == 2  # 定义1 + 实时轮询调用1


def test_v0865_custom_bg_super_follows_no_bg_motion():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 超级导图跟随同一张自定义图（变量由 applyLook 设置/清除，盖过橙/蓝/选中渐变）
    assert "body.custom-bg .super-overlay{background-image:var(--custom-bg-img)!important" in html
    assert 'document.body.style.setProperty("--custom-bg-img","url(/api/custom-bg?v="' in html
    assert 'document.body.style.removeProperty("--custom-bg-img")' in html
    # 只取消背景动态：呼吸光晕层停用、背景过渡去掉
    assert "body.custom-bg .super-overlay::before{display:none;animation:none}" in html
    assert "transition:opacity .45s ease}" in html
    # 卡片动态保留：选中卡呼吸与光泽、翻牌动画不被 custom-bg 规则关掉
    assert ".super-node.selected .super-card{animation:superSelectedBreathing" in html
    assert "animation:superSelectedBreathingGloss" in html
    assert ".super-node.flip-in{animation:superFlipIn" in html
    for line in html.splitlines():
        if "custom-bg" in line and ("super-card" in line or "super-node" in line):
            raise AssertionError("custom-bg 不应关卡片动态: " + line)
    # 手机端不变：自定义仍只网页端（wantCustom 带 !isMobile），导图手机不显示
    assert "const wantCustom=!isMobile()&&" in html
    assert "@media(max-width:700px){.super-overlay{display:none!important}}" in html

def test_v0865_super_bottom_gradient_left_only():
    import pathlib
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 底部渐变只覆盖左侧说明卡范围，右侧无菜单不遮卡片
    assert ".super-bottom::before{content:\"\";position:fixed;left:0;width:min(640px,62vw);bottom:0" in html
    assert "mask-image:linear-gradient(to right,#000 72%,transparent 100%)" in html
    # 顶部渐变保留（工具栏横跨），左说明卡保留
    assert ".super-overlay::after{content:\"\";position:absolute;left:0;right:0;top:0;height:190px" in html
    assert ".super-info{max-width:520px" in html


def test_v0866_super_no_overlap_center_gather():
    import pathlib
    assert beacon.VERSION == "0.8.67"
    html = (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")
    # 布局记录画面尺寸，卡片中心钳制在画面内不被切
    assert "superState.worldW=W;superState.worldH=H" in html
    assert "cx=Math.max(cardW/2+2,Math.min(W-cardW/2-2,cx))" in html
    assert "cy=Math.max(cardH/2+2,Math.min(H-cardH/2-2,cy))" in html
    # 填充旧格子时越界钳回
    assert "cell.left=Math.max(2,Math.min(maxL,cell.left))" in html
    # 实时同步按中心距离选位，不按数组顺序拿边缘/底部格子
    assert "const cellDist=c=>" in html and "const byCenter=(a,b)=>cellDist(a)-cellDist(b)" in html
    assert "superState.cells.filter(c=>c.free&&c.prevType===n.type).sort(byCenter)[0]" in html
    assert "superState.cells.filter(c=>c.repeat&&c.el).sort(byCenter)[0]" in html
    # 选中态外圈散卡 + 中心有空位/墓碑/填充位 -> 整图平滑重排聚拢
    assert "const strayVisible=!!superState.selected" in html
    assert "if(strayVisible&&centerHole)return false" in html
    # 选中态新卡只能落外圈 -> 重排进中心圈，不与拉开邻卡叠加
    assert "&&cellDist(cell)>compactDist)return false" in html
    # 选中态不往边缘/底部塞重复填充卡
    assert "if(!superState.selected)\n superState.cells.filter(c=>c.free" in html


# ===== v0.8.67 审查修复13条专项 =====
def _html0867():
    import pathlib
    return (pathlib.Path(__file__).parent.parent / "app" / "index.html").read_text(encoding="utf-8")

def _pysrc0867():
    import pathlib
    return (pathlib.Path(__file__).parent.parent / "app" / "beacon.py").read_text(encoding="utf-8")

def test_v0867_no_cors_status():
    assert beacon.VERSION == "0.8.67"
    src = _pysrc0867()
    assert "Access-Control-Allow-Origin" not in src
    assert "cors=True" not in src and "cors=False" not in src

def test_v0867_icon_block_private_and_redirect():
    for url in ("http://127.0.0.1/x.png", "http://192.168.2.1/x.png",
                "http://10.0.0.5/x.png", "http://169.254.169.254/latest",
                "http://[::1]/x.png", "ftp://8.8.8.8/x.png", "http://256.256.256.256/x.png"):
        assert beacon._icon_url_blocked(url), url
    assert not beacon._icon_url_blocked("https://8.8.8.8/x.png")
    src = _pysrc0867()
    assert "class _IconRedirectHandler" in src
    assert "if _icon_url_blocked(newurl)" in src
    assert "if _icon_url_blocked(url)" in src

def test_v0867_restore_limits():
    import io as _io, zipfile as _zf, pytest
    def mkzip(entries):
        buf = _io.BytesIO()
        with _zf.ZipFile(buf, "w", _zf.ZIP_DEFLATED) as z:
            for k, v in entries.items():
                z.writestr(k, v)
        return buf.getvalue()
    # 条目数>4
    with pytest.raises(ValueError):
        beacon.restore_data_bytes(mkzip({"beacon.db": b"x", "a": b"1", "b": b"2", "c": b"3", "d": b"4"}))
    # settings 解压>1MB（高压缩率小包）
    with pytest.raises(ValueError):
        beacon.restore_data_bytes(mkzip({"beacon.db": b"x", "settings.json": b" " * (1024 * 1024 + 1)}))
    # 分块实读计数：元数据之外实际读超限也拦
    raw = mkzip({"settings.json": b"x" * 5000})
    z = _zf.ZipFile(_io.BytesIO(raw))
    with pytest.raises(ValueError):
        beacon._read_restore_entry(z, z.infolist()[0], 100, 0)
    assert beacon._RESTORE_LIMITS["beacon.db"] == 300 * 1024 * 1024
    assert beacon._RESTORE_TOTAL_MAX == 310 * 1024 * 1024

def test_v0867_status_rows_cache_10s():
    beacon._status_rows_cache[0] = time.time(); beacon._status_rows_cache[1] = 424242
    assert beacon._db_rows_cached() == 424242  # 10秒内不重数
    beacon._status_rows_cache[0] = time.time() - 11
    n = beacon._db_rows_cached()
    assert isinstance(n, int) and n != 424242
    assert "rows_n = _db_rows_cached()" in _pysrc0867()

def test_v0867_content_length_and_thread_limit():
    assert beacon._content_length(None) == 0
    assert beacon._content_length("123") == 123
    assert beacon._content_length("-5") is None
    assert beacon._content_length("abc") is None
    src = _pysrc0867()
    assert "BoundedSemaphore(16)" in src
    assert 'length > 1024 * 1024' in src
    # 信号量满时 process_request 直接503不建线程
    import socket as _sock
    srv = beacon.BeaconHTTPServer(("127.0.0.1", 0), beacon.H)
    try:
        for _ in range(16):
            assert beacon._HTTP_SEMAPHORE.acquire(blocking=False)
        a, b = _sock.socketpair()
        try:
            srv.process_request(a, ("127.0.0.1", 12345))
            b.settimeout(2)
            assert b"503" in b.recv(4096)
        finally:
            b.close()
            for _ in range(16):
                beacon._HTTP_SEMAPHORE.release()
    finally:
        srv.server_close()

def test_v0867_export_unique_tmp_concurrent():
    import threading as _th, io as _io, zipfile as _zf, glob as _glob, os as _os
    results, errors = [], []
    def run():
        try:
            results.append(beacon.export_data_bytes())
        except Exception as e:
            errors.append(e)
    threads = [_th.Thread(target=run) for _ in range(4)]
    [t.start() for t in threads]; [t.join() for t in threads]
    assert not errors and len(results) == 4
    for raw in results:
        assert "beacon.db" in _zf.ZipFile(_io.BytesIO(raw)).namelist()
    assert not _glob.glob(beacon.DB + ".export*.tmp")
    assert 'uuid.uuid4().hex + ".tmp"' in _pysrc0867()

def test_v0867_tomb_rank_restore_not_added_node_sim():
    import shutil as _sh, subprocess as _sp, tempfile as _tf, os as _os
    html = _html0867()
    assert "const wasTomb=st.tombs.delete(k)" in html
    assert "if(!st.prev.has(k)&&!wasTomb)added++" in html
    node = _sh.which("node")
    if not node:
        return
    seg = html[html.index("const TOMB_MS=10000;"):html.index("function liveRows(dim){")]
    js = seg + """
const row=k=>({key:k,total:1});
tombRankApply("node",[row("A"),row("B")]);
let out=tombRankApply("node",[]);              // A、B 都进墓碑
if(out.filter(r=>r._tomb).length!==2)throw new Error("tombs2");
out=tombRankApply("node",[row("A")]);          // A 恢复，不应挤掉 B
if(!out.some(r=>r.key==="B"&&r._tomb))throw new Error("B squeezed by restore");
out=tombRankApply("node",[row("A"),row("C")]); // C 真新项，顶掉最旧墓碑 B
if(out.some(r=>r.key==="B"))throw new Error("B should be replaced by new C");
console.log("ok");
"""
    with _tf.NamedTemporaryFile("w", suffix=".js", delete=False) as f:
        f.write(js); path = f.name
    try:
        r = _sp.run([node, path], capture_output=True, text=True, timeout=20)
        assert r.returncode == 0 and "ok" in r.stdout, r.stderr
    finally:
        _os.unlink(path)

def test_v0867_super_truncated_repeat_filter_selected_tomb():
    html = _html0867()
    # 12 跌出TopN截断直接隐藏不变灰
    assert "const truncated=Object.keys(nodes).filter(id=>!kept.has(id))" in html
    assert "const truncatedIds=new Set(next.truncated||[])" in html
    assert "if(truncatedIds.has(id)){" in html
    # 13 墓碑到期/被占清 repeatEls
    assert "const clearRepeat=cell=>" in html
    assert html.count("clearRepeat(cell)") >= 3
    # 14 切筛选不清墓碑
    assert "切筛选不清墓碑" in html
    assert "tombRank[dim].tombs=new Map()" not in html
    # 15 选中先墓碑10秒到期才取消
    assert "选中卡消失先墓碑10秒" in html
    assert "selectedTombDirect" in html
    assert 'if(superState.selected&&!next.nodes.some(n=>n.id===superState.selected))superState.selected="";\n  // 位置冻住' not in html

def test_v0867_load_settings_bad_values():
    import os as _os
    old = None
    if _os.path.exists(beacon.SETTINGS):
        old = open(beacon.SETTINGS, "rb").read()
    try:
        with open(beacon.SETTINGS, "w") as f:
            f.write('{"retention_days":"bad","refresh_sec":null,"card_opacity":"x",'
                    '"auto_refresh":"false","mihomo_url":123,"secret":456,'
                    '"layout":{"rows":5,"pairs":"bad"},"custom_bg_version":"NaN"}')
        s = beacon.load_settings()
        assert s["retention_days"] == beacon.RETENTION_DAYS
        assert s["refresh_sec"] == 30 and s["card_opacity"] == 92
        assert s["auto_refresh"] is False
        assert isinstance(s["mihomo_url"], str) and isinstance(s["secret"], str)
        assert s["custom_bg_version"] == 0
        with open(beacon.SETTINGS, "w") as f:
            f.write('[1,2,3]')
        s = beacon.load_settings()
        assert s["refresh_sec"] == 30
        with open(beacon.SETTINGS, "w") as f:
            f.write('{"retention_days":"45","refresh_sec":"60"}')
        s = beacon.load_settings()
        assert s["retention_days"] == 45 and s["refresh_sec"] == 60
    finally:
        if old is None:
            try: _os.unlink(beacon.SETTINGS)
            except OSError: pass
        else:
            with open(beacon.SETTINGS, "wb") as f: f.write(old)

def test_v0867_restore_validate_first_and_rollback():
    import io as _io, zipfile as _zf, sqlite3 as _sq, os as _os, pytest
    # 现有库放标记行，现有设置写已知内容
    c = beacon.db()
    c.execute("INSERT OR REPLACE INTO hourly VALUES(?,?,?,?,?,?)",
              (1700000000, "node", "ROLLBACK-MARKER", "", 7, 8))
    c.commit(); c.close()
    old_settings = open(beacon.SETTINGS, "rb").read() if _os.path.exists(beacon.SETTINGS) else None
    def mkdb():
        import tempfile as _tf
        fd, path = _tf.mkstemp(suffix=".db"); _os.close(fd)
        cc = _sq.connect(path)
        cc.execute("CREATE TABLE hourly(hour_ts INTEGER,dim TEXT,key TEXT,route TEXT,up INTEGER,down INTEGER)")
        cc.commit(); cc.close()
        raw = open(path, "rb").read(); _os.unlink(path)
        return raw
    def mkzip(entries):
        buf = _io.BytesIO()
        with _zf.ZipFile(buf, "w", _zf.ZIP_DEFLATED) as z:
            for k, v in entries.items():
                z.writestr(k, v)
        return buf.getvalue()
    def marker():
        cc = beacon.db()
        try:
            return cc.execute("SELECT COUNT(*) FROM hourly WHERE key='ROLLBACK-MARKER'").fetchone()[0]
        finally:
            cc.close()
    try:
        # settings 坏 JSON：校验阶段失败，库未动
        with pytest.raises(ValueError):
            beacon.restore_data_bytes(mkzip({"beacon.db": mkdb(), "settings.json": b"{bad"}))
        assert marker() == 1
        # 替换后 save_settings 失败：回滚库与设置
        orig_save = beacon.save_settings
        beacon.save_settings = lambda s: (_ for _ in ()).throw(OSError("boom"))
        try:
            with pytest.raises(OSError):
                beacon.restore_data_bytes(mkzip(
                    {"beacon.db": mkdb(), "settings.json": b'{"refresh_sec":99}'}))
        finally:
            beacon.save_settings = orig_save
        assert marker() == 1
        now_settings = open(beacon.SETTINGS, "rb").read() if _os.path.exists(beacon.SETTINGS) else None
        assert now_settings == old_settings
        # 正常恢复成功
        out = beacon.restore_data_bytes(mkzip(
            {"beacon.db": mkdb(), "settings.json": b'{"refresh_sec":99}'}))
        assert out["ok"] and marker() == 0
        assert beacon.load_settings()["refresh_sec"] == 99
    finally:
        if old_settings is None:
            try: _os.unlink(beacon.SETTINGS)
            except OSError: pass
        else:
            with open(beacon.SETTINGS, "wb") as f: f.write(old_settings)

def test_v0867_flush_waits_during_restore():
    import threading as _th
    beacon._pending.clear()
    beacon._pending[(1700000000, "node", "PAUSE-MARKER", "")] = [1, 2]
    done = []
    beacon._db_maintenance_lock.acquire()
    try:
        t = _th.Thread(target=lambda: done.append(beacon.flush()))
        t.start(); t.join(0.5)
        assert t.is_alive() and not done  # 恢复期间采集落盘等待
        assert (1700000000, "node", "PAUSE-MARKER", "") in beacon._pending
    finally:
        beacon._db_maintenance_lock.release()
    t.join(5)
    assert done and not t.is_alive()
