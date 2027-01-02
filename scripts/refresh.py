# -*- coding: utf-8 -*-
"""
臻彩影视 · 每 3 小时自动测活更新（纯 Python 标准库，无第三方依赖）

- 直播：读取 channels/live_base.txt 频道池，对所有线路做连通性 + 首分片实测，
  只保留真正能播且响应快的线路，按分组输出 live_mj.txt；香港分组同步输出 live_hk.txt。
- 点播：读取 channels/vod_base.json 源配置，逐源校验接口、抽检分类与影片播放链路，
  连续失效的源/分类才剔除（避免偶发抖动误杀），输出 zctv.json。
- 状态：status.json 记录更新时间、各分组存活数、连续失败计数。
"""
import concurrent.futures as cf
import json
import os
import re
import ssl
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASE_LIVE = ROOT / "channels" / "live_base.txt"
BASE_VOD = ROOT / "channels" / "vod_base.json"
OUT_LIVE = ROOT / "live_mj.txt"
OUT_HK = ROOT / "live_hk.txt"
OUT_VOD = ROOT / "zctv.json"
STATE_FILE = ROOT / "status.json"

CTX = ssl.create_default_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE
UA_LIVE = {"User-Agent": "okhttp/3.15"}
UA_VOD = {"User-Agent": "okhttp/4.9.0"}

LIVE_TIMEOUT = 6.0      # 单条直播线路超时（秒），超过即视为卡顿
LIVE_MAX_LINES = 2      # 同一频道最多保留几条备用线路
VOD_TIMEOUT = 12.0
FAIL_THRESHOLD = 3      # 连续失败几次才剔除源/分类


def http_get(url, timeout=6.0, read=4096, headers=None):
    t0 = time.time()
    req = urllib.request.Request(url, headers=headers or UA_LIVE)
    with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
        body = r.read(read) if read else r.read()
        return time.time() - t0, r.status, r.geturl(), r.headers.get("Content-Type", ""), body


def is_media(body, ct):
    if not body:
        return False
    if body[:3] == b"FLV" or body[:4] == b"\x46\x4c\x56\x01":
        return True
    if body[0] == 0x47 and len(body) >= 564 and body[188] == 0x47:
        return True
    if "video/" in ct or "mpegurl" in ct or "octet-stream" in ct:
        return len(body) >= 100 and b"<html" not in body[:200].lower()
    return False


def probe_stream(url, timeout=LIVE_TIMEOUT):
    """实测直播线路：HTTP 状态 + m3u8 首分片 / FLV / TS 头"""
    dt, status, final, ct, body = http_get(url, timeout, 4096)
    if status != 200:
        return False, dt, "http %d" % status
    txt = body.decode("utf-8", "replace")
    if "#EXTM3U" in txt:
        lines = [x.strip() for x in txt.splitlines() if x.strip() and not x.startswith("#")]
        if not lines:
            return False, dt, "empty m3u8"
        target = urllib.parse.urljoin(final, lines[-1] if "#EXT-X-STREAM-INF" in txt else lines[0])
        dt2, st2, _, ct2, seg = http_get(target, timeout, 4096)
        if st2 == 200 and (len(seg) >= 100 or is_media(seg, ct2)) and b"<html" not in seg[:200].lower():
            return True, dt + dt2, ""
        return False, dt + dt2, "bad segment"
    if is_media(body, ct):
        return True, dt, ""
    return False, dt, "not media"


def parse_live(text):
    """解析分组频道池，返回 [(group, [(name, url), ...]), ...]"""
    groups = []
    current = "未分组"
    for raw in text.replace("\r\n", "\n").split("\n"):
        line = raw.strip()
        if not line:
            continue
        if line.endswith("#genre#") and "," in line:
            current = line[:-len(",#genre#")].strip()
            groups.append((current, []))
            continue
        if "," not in line or "://" not in line:
            continue
        name, urls = line.split(",", 1)
        name = name.strip()
        if not name:
            continue
        # FongMiTV LiveParser 用 # 分隔同一频道的多条备用线路
        for url in urls.split("#"):
            url = url.strip()
            if not url.startswith(("http://", "https://")):
                continue
            if not groups:
                groups.append((current, []))
            groups[-1][1].append((name, url))
    return groups


def refresh_live(state, dry_run=False):
    groups = parse_live(BASE_LIVE.read_text(encoding="utf-8-sig"))
    tasks = []
    for g, items in groups:
        for n, u in items:
            tasks.append((g, n, u))
    print("live: probing %d lines in %d groups..." % (len(tasks), len(groups)), flush=True)
    results = {}
    with cf.ThreadPoolExecutor(max_workers=24) as ex:
        futs = {ex.submit(probe_stream, u): (g, n, u) for g, n, u in tasks}
        for fut in cf.as_completed(futs):
            g, n, u = futs[fut]
            try:
                ok, dt, err = fut.result()
            except Exception as e:
                ok, dt, err = False, 99.0, repr(e)[:60]
            results.setdefault(g, {}).setdefault(n, []).append((ok, dt, u, err))

    out = []
    stats = {}
    for g, _ in groups:
        by_name = results.get(g, {})
        lines = []
        alive = 0
        # 保持原始频道顺序
        seen_names = set()
        for _, n0, _ in [(g, n, u) for gg, items in groups if gg == g for n, u in items]:
            if n0 in seen_names:
                continue
            seen_names.add(n0)
            cands = [x for x in by_name.get(n0, []) if x[0]]
            cands.sort(key=lambda x: x[1])
            # 同 URL 去重
            used = set()
            keep = []
            for ok, dt, u, err in cands:
                if u in used:
                    continue
                used.add(u)
                keep.append(u)
                if len(keep) >= LIVE_MAX_LINES:
                    break
            if keep:
                lines.append("%s,%s" % (n0, "#".join(keep)))
                alive += 1
        stats[g] = alive
        out.append("%s,#genre#" % g)
        out.extend(lines)
        out.append("")
        print("  %-10s %4d / %4d 存活" % (g, alive, len(seen_names)), flush=True)

    # 安全护栏：存活总数过低时保留上一版，避免网络异常清空清单
    total = sum(stats.values())
    if OUT_LIVE.exists() and total < 80:
        print("WARN: only %d alive lines, keep previous live_mj.txt" % total, flush=True)
    elif not dry_run:
        OUT_LIVE.write_text("\n".join(out), encoding="utf-8", newline="\n")
        (ROOT / "live.txt").write_text("\n".join(out), encoding="utf-8", newline="\n")

    # 香港独立清单
    hk_lines, in_hk = [], False
    for line in out:
        if line.endswith("#genre#"):
            in_hk = line.startswith("香港电视,")
            continue
        if in_hk and "," in line:
            hk_lines.append(line)
    if not dry_run and hk_lines:
        OUT_HK.write_text("香港电视,#genre#\n" + "\n".join(hk_lines) + "\n", encoding="utf-8", newline="\n")
    state["live"] = {"updated": time.strftime("%Y-%m-%d %H:%M:%S"), "groups": stats, "lines": total}
    print("live: total %d alive lines" % total, flush=True)
    return total


def pick_best_flag(flags, urls):
    """与 App Flag.best 同款：优先直链 .m3u8/.mp4，避开网页播放页"""
    best, best_score = 0, -9999
    for i, (f, u) in enumerate(zip(flags, urls)):
        name = (f or "").lower()
        url = (u or "").lower()
        score = 0
        if "m3u8" in name:
            score += 30
        elif "mp4" in name:
            score += 25
        if ".m3u8" in url:
            score += 20
        elif ".mp4" in url:
            score += 15
        if any(k in name for k in ("yun", "player", "web", "html")):
            score -= 20
        if "/play/" in url and ".m3u8" not in url:
            score -= 10
        if score > best_score:
            best_score, best = score, i
    return best


def api_get(api, query, timeout=VOD_TIMEOUT):
    sep = "&" if "?" in api else "?"
    req = urllib.request.Request(api + sep + query, headers=UA_VOD)
    with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def probe_vod(site):
    api = site["api"]
    j = api_get(api, "ac=list")
    classes = j.get("class") or []
    cmap = {str(c.get("type_id")): c.get("type_name") for c in classes}
    names = set(cmap.values())
    cats = [c for c in site.get("categories", []) if c in names]
    if not cats:
        return False, "no valid categories", cats
    # 抽检前 3 个分类 + 首部影片播放链路
    for cat in cats[:3]:
        tid = next((k for k, v in cmap.items() if v == cat), None)
        if tid is None:
            continue
        lst = api_get(api, "ac=videolist&t=%s&pg=1" % tid).get("list") or []
        if not lst:
            continue
        vid = lst[0].get("vod_id")
        detail = api_get(api, "ac=detail&ids=%s" % vid).get("list") or []
        if not detail:
            continue
        v = detail[0]
        fs = (v.get("vod_play_from") or "").split("$$$")
        gs = (v.get("vod_play_url") or "").split("$$$")
        if not fs or not gs:
            continue
        idx = pick_best_flag(fs, gs)
        ep = gs[idx].split("#")[0]
        url = ep.rsplit("$", 1)[-1] if "$" in ep else ep
        if not url.startswith("http"):
            continue
        _, st, final, ct, body = http_get(url, VOD_TIMEOUT, 4096, UA_VOD)
        if st != 200:
            continue
        txt = body.decode("utf-8", "replace")
        if "#EXTM3U" in txt:
            lines = [x.strip() for x in txt.splitlines() if x.strip() and not x.startswith("#")]
            if not lines:
                continue
            target = urllib.parse.urljoin(final, lines[-1] if "#EXT-X-STREAM-INF" in txt else lines[0])
            _, st2, _, _, seg = http_get(target, VOD_TIMEOUT, 4096, UA_VOD)
            if st2 == 200 and len(seg) >= 100:
                return True, "", cats
        elif is_media(body, ct):
            return True, "", cats
    return False, "play chain failed", cats


def refresh_vod(state, dry_run=False):
    base = json.loads(BASE_VOD.read_text(encoding="utf-8"))
    fails = state.setdefault("vod_fail", {})
    cat_fails = state.setdefault("cat_fail", {})
    sites = [s for s in base.get("sites", []) if s.get("type") == 1]
    others = [s for s in base.get("sites", []) if s.get("type") != 1]
    print("vod: probing %d sites..." % len(sites), flush=True)
    kept = []
    with cf.ThreadPoolExecutor(max_workers=4) as ex:
        futs = {ex.submit(probe_vod, s): s for s in sites}
        for fut in cf.as_completed(futs):
            s = futs[fut]
            name = s["name"]
            try:
                ok, err, cats = fut.result()
            except Exception as e:
                ok, err, cats = False, repr(e)[:80], []
            if ok:
                fails[name] = 0
                # 仅当确认某分类在服务端已不存在时累计失败
                valid = []
                for c in s.get("categories", []):
                    key = name + "/" + c
                    if c in cats:
                        cat_fails[key] = 0
                        valid.append(c)
                    else:
                        n = cat_fails.get(key, 0) + 1
                        cat_fails[key] = n
                        if n < FAIL_THRESHOLD:
                            valid.append(c)
                s["categories"] = valid or cats
                kept.append(s)
                print("  OK   %-20s cats=%d" % (name, len(s["categories"])), flush=True)
            else:
                n = fails.get(name, 0) + 1
                fails[name] = n
                if n < FAIL_THRESHOLD:
                    kept.append(s)
                print("  FAIL %-20s %s (streak %d)" % (name, err[:60], n), flush=True)
    base["sites"] = kept + others
    if not dry_run:
        OUT_VOD.write_text(json.dumps(base, ensure_ascii=False, indent=1), encoding="utf-8", newline="\n")
    state["vod"] = {"updated": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "ok": len(kept), "total": len(sites),
                    "names": [s["name"] for s in kept]}
    print("vod: %d / %d sites OK" % (len(kept), len(sites)), flush=True)
    return len(kept)


def main():
    dry = "--dry-run" in sys.argv
    only_live = "--only-live" in sys.argv
    only_vod = "--only-vod" in sys.argv
    state = {}
    if STATE_FILE.exists():
        try:
            state = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            state = {}
    if not only_vod:
        refresh_live(state, dry)
    if not only_live:
        refresh_vod(state, dry)
    state["last_run"] = time.strftime("%Y-%m-%d %H:%M:%S")
    if not dry:
        STATE_FILE.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
