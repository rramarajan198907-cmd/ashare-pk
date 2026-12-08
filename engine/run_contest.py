#!/usr/bin/env python3
"""
A股多策略全市场(5000+)实时选股与净值推演引擎
- 数据源：新浪财经全A股行情接口 (node=hs_a, 全市场5000+只) + 新浪80日K线接口 (MA5/10/20/60, ATR14)
- 制度约束：严格 A 股 T+1（当日买入锁定、次日可卖）、涨跌幅限制、佣金万2.5 + 卖出印花税0.05% + 滑点0.05%
- 零编造价格：所有成交价与现价均来自实时接口，拉取失败绝不估算
"""

import json
import math
import os
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from datetime import time as dtime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_FILE = ROOT / "data" / "contest_portfolios.json"
TEMPLATE_FILE = ROOT / "template" / "index_template.html"
OUTPUT_HTML = ROOT / "index.html"

CN_TZ = timezone(timedelta(hours=8))
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36",
    "Referer": "https://finance.sina.com.cn/",
}

BUY_FEE_RATE = 0.00075   # 佣金0.025% + 滑点0.05%
SELL_FEE_RATE = 0.00125  # 佣金0.025% + 印花税0.05% + 滑点0.05%

# ---- 行情抓取容错参数（仅影响抓取层，不触碰选股规则/持仓/净值逻辑）----
MAX_PAGE = 100            # 全A股约 5400 只、每页 100 只，留足余量
PAGE_CONCURRENCY = 4      # 4 线程小并发提速，控制请求频率避免被新浪限流
FETCH_TIMEOUT = 20        # 单页请求超时 20 秒
PAGE_RETRIES = 3          # 单页失败重试 3 次
PAGE_BACKOFF = (2, 4, 8)  # 指数退避间隔：2s -> 4s -> 8s
KLINE_RETRIES = 2         # 单只 K 线失败重试 2 次
KLINE_BACKOFF = (1, 2)
KLINE_CONCURRENCY = 4     # K 线拉取线程数

# ---- A 股交易时段（北京时间）----
# 仅连续竞价时段允许成交：上午 09:30-11:30，下午 13:00-14:57
# 09:15-09:25 开盘集合竞价、11:30-13:00 午间休市、14:57-15:00 收盘集合竞价、15:00 后收盘，一律不成交
CONTINUOUS_SESSIONS = (
    (dtime(9, 30), dtime(11, 30)),
    (dtime(13, 0), dtime(14, 57)),
)
CLOSE_TIME = dtime(15, 0)


def in_continuous_session(now: datetime) -> bool:
    t = now.time()
    return any(start <= t < end for start, end in CONTINUOUS_SESSIONS)


def describe_phase(now: datetime, is_close: bool) -> str:
    t = now.time()
    if is_close or t >= CLOSE_TIME:
        return "15:00 收盘结算（仅按收盘价结算净值，不成交）"
    if t < dtime(9, 30):
        return "开盘前（未到 09:30 连续竞价，不成交）"
    if dtime(11, 30) <= t < dtime(13, 0):
        return "午间休市（11:30-13:00 不成交，仅按 11:30 真实价格更新净值）"
    if dtime(14, 57) <= t < CLOSE_TIME:
        return "收盘集合竞价（14:57-15:00 不成交）"
    return "连续竞价时段全A股扫描推演"


def fetch_market_trade_date() -> str | None:
    """读取新浪实时行情中上证指数的最新行情日期，用于识别法定节假日休市。
    返回 'YYYY-MM-DD'；拉取失败返回 None（调用方据此禁止成交，宁可不做也不猜）。"""
    url = "https://hq.sinajs.cn/list=sh000001"
    last_err = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read().decode("gbk", errors="ignore")
            body = raw.split('"')[1] if raw.count('"') >= 2 else ""
            fields = body.split(",")
            if len(fields) > 30:
                d = fields[30].strip()
                if len(d) == 10 and d[4] == "-" and d[7] == "-":
                    return d
            last_err = "返回格式异常"
        except Exception as e:
            last_err = e
        time.sleep(1 + attempt)
    print(f"[WARN] 上证指数行情日期拉取失败: {last_err}")
    return None


def http_get_json(url: str, timeout: int = 12):
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="ignore")
    return json.loads(raw)


def _page_url(page: int) -> str:
    return (
        "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        f"Market_Center.getHQNodeData?page={page}&num=100&sort=amount&asc=0&node=hs_a&symbol=&_s_r_a=page"
    )


def _fetch_page(page: int):
    """拉取单页，内部含 3 次指数退避重试。成功返回 (page, rows)，彻底失败返回 (page, None)。"""
    last_err = None
    for attempt in range(PAGE_RETRIES + 1):
        try:
            rows = http_get_json(_page_url(page), timeout=FETCH_TIMEOUT)
            if isinstance(rows, list):
                return page, rows
            last_err = f"返回类型异常({type(rows).__name__})"
        except Exception as e:
            last_err = e
        if attempt < PAGE_RETRIES:
            wait = PAGE_BACKOFF[min(attempt, len(PAGE_BACKOFF) - 1)]
            print(f"[WARN] 第 {page} 页第 {attempt + 1} 次失败: {last_err}，{wait}s 后重试")
            time.sleep(wait)
    print(f"[WARN] 第 {page} 页重试 {PAGE_RETRIES} 次后仍失败: {last_err}，标记待补拉")
    return page, None


def _merge_rows(universe: dict, rows: list) -> None:
    """把单页原始记录并入 universe（去重按 6 位代码）"""
    for r in rows:
        code = str(r.get("code", "")).strip()
        symbol = str(r.get("symbol", "")).strip().lower()
        name = str(r.get("name", "")).strip()
        if len(code) != 6 or not code.isdigit():
            continue
        price = float(r.get("trade") or 0)
        prev_close = float(r.get("settlement") or price)
        amount = float(r.get("amount") or 0)  # 元
        volume = float(r.get("volume") or 0)
        if price <= 0:
            continue
        chg_pct = float(r.get("changepercent") or 0)
        turnover = float(r.get("turnoverratio") or 0)
        per = float(r.get("per") or 0)
        pb = float(r.get("pb") or 0)
        mktcap = float(r.get("mktcap") or 0) / 10000.0  # 亿元 (新浪返回万元)
        nmc = float(r.get("nmc") or 0) / 10000.0        # 流通市值 亿元
        is_st = ("ST" in name.upper()) or ("退" in name)
        limit_pct = 20.0 if (code.startswith("30") or code.startswith("688")) else (30.0 if code.startswith(("8", "4", "9")) else 10.0)
        universe[code] = {
            "code": code,
            "symbol": symbol or (("sh" if code.startswith(("6", "5")) else "sz") + code),
            "name": name,
            "price": round(price, 2),
            "prev_close": round(prev_close, 2),
            "chg_pct": round(chg_pct, 2),
            "amount_yi": round(amount / 1e8, 2),
            "volume": volume,
            "turnover": round(turnover, 2),
            "per": round(per, 2),
            "pb": round(pb, 2),
            "mktcap_yi": round(mktcap, 2),
            "nmc_yi": round(nmc, 2),
            "is_st": is_st,
            "limit_pct": limit_pct,
        }


def fetch_all_a_shares() -> dict:
    """分页拉取沪深京全A股实时快照（覆盖全市场 5000+ 只股票）

    容错策略：
    1. 单页 20s 超时 + 3 次指数退避重试（2s -> 4s -> 8s）；
    2. 某页彻底失败只记录页码并继续拉下一页，绝不 break 截断；
    3. 只有接口正常返回空列表、或该页不足 100 条，才判定到达末页；
    4. 第一轮结束后对所有失败页集中补拉一轮；
    5. 4 线程小并发 + 每批 0.1s 间隔，兼顾速度与限流风险。
    """
    t0 = time.time()
    universe = {}
    failed_pages = []
    end_page = None
    page = 1

    with ThreadPoolExecutor(max_workers=PAGE_CONCURRENCY) as pool:
        while page <= MAX_PAGE:
            batch = list(range(page, min(page + PAGE_CONCURRENCY, MAX_PAGE) + 1))
            futs = {pool.submit(_fetch_page, p): p for p in batch}
            results = {}
            for fut in as_completed(futs):
                p, rows = fut.result()
                results[p] = rows
            stop = False
            for p in batch:
                rows = results.get(p)
                if rows is None:
                    failed_pages.append(p)
                    continue
                if not rows:
                    end_page = p
                    stop = True
                    break
                _merge_rows(universe, rows)
                if len(rows) < 100:
                    end_page = p
                    stop = True
                    break
            if stop:
                break
            page += PAGE_CONCURRENCY
            time.sleep(0.1)

    # 失败页集中补拉一轮（仍带 3 次重试）
    recovered = 0
    if failed_pages:
        print(f"[INFO] 第一轮失败页码 {failed_pages}，开始集中补拉…")
        for p in failed_pages:
            _, rows = _fetch_page(p)
            if rows:
                _merge_rows(universe, rows)
                recovered += 1
            elif rows is None:
                print(f"[WARN] 补拉后第 {p} 页仍然失败，本轮放弃该页（约 100 只）")
        time.sleep(1)

    elapsed = time.time() - t0
    print(
        f"[INFO] 成功拉取全A股真实快照：{len(universe)} 只"
        f"（末页第 {end_page if end_page else '?'} 页，首轮失败 {len(failed_pages)} 页，补拉成功 {recovered} 页，耗时 {elapsed:.1f}s）"
    )
    return universe


def fetch_kline_indicators(symbol: str) -> dict | None:
    """拉取新浪最近80日K线，计算 MA5/10/20/60、ATR(14)、量比与60日高点"""
    url = (
        "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        f"CN_MarketData.getKLineData?symbol={symbol}&scale=240&ma=no&datalen=80"
    )
    bars = None
    for attempt in range(KLINE_RETRIES + 1):
        try:
            bars = http_get_json(url, timeout=15)
            break
        except Exception as e:
            if attempt < KLINE_RETRIES:
                wait = KLINE_BACKOFF[min(attempt, len(KLINE_BACKOFF) - 1)]
                time.sleep(wait)
            else:
                print(f"[WARN] {symbol} K线拉取失败(已重试{KLINE_RETRIES}次): {e}")
                return None
    if not isinstance(bars, list) or len(bars) < 25:
        return None
    closes = [float(b["close"]) for b in bars if float(b.get("close", 0)) > 0]
    highs = [float(b["high"]) for b in bars if float(b.get("high", 0)) > 0]
    lows = [float(b["low"]) for b in bars if float(b.get("low", 0)) > 0]
    vols = [float(b["volume"]) for b in bars]
    if len(closes) < 25:
        return None

    def sma(arr, n):
        sub = arr[-n:] if len(arr) >= n else arr
        return sum(sub) / len(sub)

    ma5 = sma(closes, 5)
    ma10 = sma(closes, 10)
    ma20 = sma(closes, 20)
    ma60 = sma(closes, 60)
    vol5 = sma(vols, 5)
    vol20 = sma(vols, 20)
    vol_ratio = (vols[-1] / vol20) if vol20 > 0 else 1.0

    # ATR(14)
    trs = []
    for i in range(max(1, len(closes) - 14), len(closes)):
        tr = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]),
        )
        trs.append(tr)
    atr14 = sum(trs) / len(trs) if trs else closes[-1] * 0.02
    high60 = max(closes[-60:]) if len(closes) >= 60 else max(closes)
    ret20 = (closes[-1] - closes[-20]) / closes[-20] * 100 if len(closes) >= 20 else 0.0

    return {
        "ma5": round(ma5, 2),
        "ma10": round(ma10, 2),
        "ma20": round(ma20, 2),
        "ma60": round(ma60, 2),
        "vol_ratio": round(vol_ratio, 2),
        "atr14": round(atr14, 3),
        "atr_pct": round(atr14 / closes[-1], 4) if closes[-1] > 0 else 0.02,
        "high60": round(high60, 2),
        "ret20": round(ret20, 2),
    }


def enrich_candidates(universe: dict, held_codes: set) -> dict:
    """6 个独立初筛桶 + 4 线程并发拉取 80 日 K 线（每桶 40-45 只）

    桶1 主线大成交额前45 —— 大中军/白马，给主线动量类策略用
    桶2 强势动量前40     —— 当日涨幅 2%-8.8% 且成交额≥3亿
    桶3 双创弹性前40     —— 300/301/688 开头、成交额≥2亿
    桶4 中盘稳健前40     —— 市值80-500亿、成交额1.5-15亿、涨跌幅-2.5%~+4%
    桶5 低估值蓝筹前45   —— PE 3-18、PB≤3.5、市值≥200亿
    桶6 低换手冷门价值前40 —— 换手≤1.2%、成交额0.8-8亿、PE 3-20、市值≥60亿
    """
    t0 = time.time()
    allstk = [v for v in universe.values() if v["price"] > 0]
    base_clean = [
        s for s in allstk
        if not s["is_st"] and s["amount_yi"] >= 3.0 and s["mktcap_yi"] >= 50.0 and s["price"] >= 3.0
    ]

    # 桶1：主线大成交额前45
    b1 = sorted(base_clean, key=lambda x: -x["amount_yi"])[:45]

    # 桶2：强势动量前40（涨幅2%-8.8%，成交额≥3亿）
    b2 = sorted(
        [s for s in allstk if not s["is_st"] and 2.0 <= s["chg_pct"] <= 8.8 and s["amount_yi"] >= 3.0],
        key=lambda x: -x["chg_pct"],
    )[:40]

    # 桶3：双创弹性前40（300/301/688，成交额≥2亿）
    b3 = sorted(
        [s for s in allstk if not s["is_st"] and s["code"].startswith(("300", "301", "688")) and s["amount_yi"] >= 2.0],
        key=lambda x: -x["amount_yi"],
    )[:40]

    # 桶4：中盘稳健前40（市值80-500亿、成交额1.5-15亿、涨跌幅-2.5%~+4%）
    b4 = sorted(
        [
            s for s in allstk
            if not s["is_st"]
            and 80.0 <= s["mktcap_yi"] <= 500.0
            and 1.5 <= s["amount_yi"] <= 15.0
            and -2.5 <= s["chg_pct"] <= 4.0
        ],
        key=lambda x: -x["amount_yi"],
    )[:40]

    # 桶5：低估值蓝筹前45（PE 3-18、PB≤3.5、市值≥200亿）
    b5 = sorted(
        [
            s for s in allstk
            if not s["is_st"]
            and 3.0 <= s["per"] <= 18.0
            and 0 < s["pb"] <= 3.5
            and s["mktcap_yi"] >= 200.0
        ],
        key=lambda x: (x["per"], -x["mktcap_yi"]),
    )[:45]

    # 桶6：低换手冷门价值前40（换手≤1.2%、成交额0.8-8亿、PE 3-20、市值≥60亿）
    b6 = sorted(
        [
            s for s in allstk
            if not s["is_st"]
            and 0 < s["turnover"] <= 1.2
            and 0.8 <= s["amount_yi"] <= 8.0
            and 3.0 <= s["per"] <= 20.0
            and s["mktcap_yi"] >= 60.0
        ],
        key=lambda x: x["turnover"],
    )[:40]

    buckets = [b1, b2, b3, b4, b5, b6]
    target_codes = set(held_codes)
    for grp in buckets:
        for s in grp:
            target_codes.add(s["code"])
    codes = sorted(c for c in target_codes if c in universe)
    print(
        "[INFO] 候选池 6 桶：主线成交额{0}｜强势动量{1}｜双创弹性{2}｜中盘稳健{3}｜低估值蓝筹{4}｜逆拥挤冷门{5}"
        "，去重合并 {6} 只".format(
            len(b1), len(b2), len(b3), len(b4), len(b5), len(b6), len(codes)
        )
    )

    def _work(code):
        stk = universe.get(code)
        if not stk:
            return None
        ind = fetch_kline_indicators(stk["symbol"])
        time.sleep(0.02)  # 轻微限速，避免 4 线程打满被新浪限流
        if not ind:
            return None
        return code, {**stk, **ind}

    enriched = {}
    with ThreadPoolExecutor(max_workers=KLINE_CONCURRENCY) as pool:
        for res in pool.map(_work, codes):
            if res:
                enriched[res[0]] = res[1]

    elapsed = time.time() - t0
    print(f"[INFO] 已完成 {len(enriched)} 只核心标的的80日K线均线与ATR计算（候选 {len(codes)} 只，{KLINE_CONCURRENCY} 线程并发，耗时 {elapsed:.1f}s）")
    return enriched


def push_feed(data: dict, now_str: str, strategy_nick: str, tag_type: str, tag_text: str, msg: str):
    feed = data.setdefault("trade_feed", [])
    feed.insert(0, {
        "time": now_str,
        "strategy": strategy_nick,
        "tagType": tag_type,
        "tagText": tag_text,
        "msg": msg,
    })
    del feed[80:]


def buy_position(s: dict, stk: dict, weight: float, reason: str, today: str, now_str: str, data: dict) -> bool:
    if s["cash_nav"] < weight or weight <= 0.01:
        return False
    # 涨停买不进保护
    if stk["chg_pct"] >= stk["limit_pct"] - 0.3:
        return False
    fee = round(weight * BUY_FEE_RATE, 5)
    s["cash_nav"] = round(s["cash_nav"] - weight - fee, 4)
    existing = next((p for p in s["positions"] if p["code"] == stk["code"]), None)
    if existing:
        new_w = round(existing["weight"] + weight, 4)
        existing["cost"] = round((existing["cost"] * existing["weight"] + stk["price"] * weight) / new_w, 2)
        existing["weight"] = new_w
        existing["locked_weight"] = round(existing.get("locked_weight", 0) + weight, 4)
        existing["shares"] = max(100, int((new_w * 100000) / existing["cost"] // 100 * 100))
        existing["peak_price"] = max(existing.get("peak_price", stk["price"]), stk["price"])
        existing["reason"] = reason
        push_feed(data, now_str, s.get("nickname", s["name"]), "buy", "加仓 T+1",
                  f"{stk['name']}({stk['code']}) +{int(weight*100)}% @ {stk['price']:.2f}｜{reason}")
    else:
        s["positions"].append({
            "name": stk["name"],
            "code": stk["code"],
            "cost": stk["price"],
            "shares": max(100, int((weight * 100000) / stk["price"] // 100 * 100)),
            "weight": round(weight, 4),
            "sellable_weight": 0.0,
            "locked_weight": round(weight, 4),
            "buy_date": today,
            "pending_sell_reason": None,
            "current": stk["price"],
            "peak_price": stk["price"],
            "stop_price": round(stk["price"] - 2.0 * stk["atr14"], 2),
            "pnl": 0.0,
            "reason": reason,
            "ma20": f"MA20 {stk['ma20']:.2f}",
            "ma60": f"MA60 {stk['ma60']:.2f}",
        })
        push_feed(data, now_str, s.get("nickname", s["name"]), "buy", "买入 T+1",
                  f"{stk['name']}({stk['code']}) {int(weight*100)}% @ {stk['price']:.2f}｜{reason}")
    return True


def sell_position(s: dict, idx: int, fraction: float, reason: str, is_rotate: bool, now_str: str, data: dict, universe: dict) -> bool:
    p = s["positions"][idx]
    sellable = float(p.get("sellable_weight", 0))
    if sellable <= 0.0001:
        if not p.get("pending_sell_reason"):
            p["pending_sell_reason"] = reason
            push_feed(data, now_str, s.get("nickname", s["name"]), "lock", "T+1挂单",
                      f"{p['name']}({p['code']}) 触发「{reason}」，因当日买入受T+1限制，挂单次日开盘执行")
        return False
    stk = universe.get(p["code"])
    cur = stk["price"] if stk else float(p["current"])
    # 跌停卖不出保护
    if stk and stk["chg_pct"] <= -(stk["limit_pct"] - 0.3):
        return False
    sell_w = sellable if fraction >= 0.99 else round(min(sellable, p["weight"] * fraction), 4)
    if sell_w <= 0.0001:
        return False
    proceeds = sell_w * (cur / p["cost"])
    fee = proceeds * SELL_FEE_RATE
    s["cash_nav"] = round(s["cash_nav"] + proceeds - fee, 4)
    s["realized_pnl"] = round(s.get("realized_pnl", 0) + (proceeds - sell_w - fee), 4)
    ret_pct = (cur - p["cost"]) / p["cost"] * 100
    p["sellable_weight"] = round(max(0.0, sellable - sell_w), 4)
    p["weight"] = round(p["sellable_weight"] + p.get("locked_weight", 0.0), 4)
    if p["weight"] <= 0.0001:
        s["positions"].pop(idx)
        push_feed(data, now_str, s.get("nickname", s["name"]), "rotate" if is_rotate else "sell",
                  "换股卖出" if is_rotate else "清仓",
                  f"{p['name']}({p['code']}) @ {cur:.2f} ({ret_pct:+.2f}%)｜{reason}")
    else:
        p["shares"] = max(100, int((p["weight"] * 100000) / p["cost"] // 100 * 100))
        push_feed(data, now_str, s.get("nickname", s["name"]), "sell", "减仓",
                  f"{p['name']}({p['code']}) 卖出{int(sell_w*100)}% @ {cur:.2f} ({ret_pct:+.2f}%)｜{reason}")
    return True


def recalc_strategy(s: dict, universe: dict, enriched: dict, today: str, is_close: bool):
    equity_nav = 0.0
    unrealized = 0.0
    for p in s["positions"]:
        stk = enriched.get(p["code"]) or universe.get(p["code"])
        cur = stk["price"] if stk else float(p["current"])
        p["current"] = round(cur, 2)
        p["peak_price"] = max(p.get("peak_price", cur), cur)
        w = float(p.get("weight", 0.2))
        pnl = w * (cur - p["cost"]) / p["cost"]
        p["pnl"] = round(pnl, 4)
        equity_nav += w + pnl
        unrealized += pnl
        if stk and "ma20" in stk:
            p["ma20"] = f"MA20 {stk['ma20']:.2f} ({'线上' if cur >= stk['ma20'] else '线下'})"
            p["ma60"] = f"MA60 {stk['ma60']:.2f} ({'线上' if cur >= stk['ma60'] else '线下'})"
    s["equity_nav"] = round(equity_nav, 4)
    s["unrealized_pnl"] = round(unrealized, 4)
    new_nav = round(s["cash_nav"] + equity_nav, 4)
    s["nav"] = new_nav
    base_nav = float(s.get("base_nav", 1.0))
    s["return_pct"] = round((new_nav - base_nav) / base_nav * 100, 2)
    hist = s.setdefault("history", [])
    if hist and hist[-1]["date"] == today:
        hist[-1]["nav"] = new_nav
        hist[-1]["return_pct"] = s["return_pct"]
    elif is_close or not hist:
        hist.append({"date": today, "nav": new_nav, "return_pct": s["return_pct"]})
    s["elapsed_days"] = len(hist)
    peak = max([1.0] + [h["nav"] for h in hist] + [new_nav])
    dd = (peak - new_nav) / peak * 100 if peak > 0 else 0.0
    s["max_drawdown_pct"] = round(max(float(s.get("max_drawdown_pct", 0)), dd), 2)


def run_strategy_rules(s: dict, enriched: dict, universe: dict, today: str, now_str: str, data: dict):
    sid = s["id"]
    held = {p["code"] for p in s["positions"]}
    pool = list(enriched.values())
    actions = []

    def pnl_pct(p):
        return (p["current"] - p["cost"]) / p["cost"] * 100 if p["cost"] > 0 else 0.0

    # 1. 先检查现有持仓的止损/止盈/风控（严格 T+1）
    for i in range(len(s["positions"]) - 1, -1, -1):
        p = s["positions"][i]
        stk = enriched.get(p["code"])
        if not stk:
            continue
        ret = pnl_pct(p)
        hard_stop = -10.0 if p["code"].startswith(("300", "301", "688")) else -7.0
        if sid in ("buffett_cash_compound", "duan_yongping_benfen"):
            if ret <= -20.0:
                if sell_position(s, i, 1.0, "浮亏达-20%触发基本面重审清仓", False, now_str, data, universe):
                    actions.append(f"清仓{p['name']}")
        elif sid == "space_bunny_anti_crowding":
            if ret <= -15.0:
                if sell_position(s, i, 1.0, "触发-15%硬止损", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif ret >= 30.0 and p["weight"] > 0.10:
                if sell_position(s, i, 0.33, "三段止盈第一段(+30%减1/3)", False, now_str, data, universe):
                    actions.append(f"止盈{p['name']}")
        elif sid == "deepseek_odds_hunter":
            p["stop_price"] = max(p.get("stop_price", 0), round(stk["price"] - 2.0 * stk["atr14"], 2))
            if stk["price"] < p["stop_price"]:
                if sell_position(s, i, 1.0, f"触发2×ATR移动止损({p['stop_price']})", False, now_str, data, universe):
                    actions.append(f"ATR止损{p['name']}")
        else:
            if ret <= hard_stop:
                if sell_position(s, i, 1.0, f"触发硬止损({hard_stop}%)", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif stk["price"] < stk["ma20"] and sid in ("doubao_volume_price_band", "gpt6_volume_price_timing", "grok_mainline_hunt"):
                if sell_position(s, i, 1.0, "跌破MA20趋势线离场", False, now_str, data, universe):
                    actions.append(f"破MA20清仓{p['name']}")
            elif stk["price"] < stk["ma60"] and sid in ("right_trend_main", "kimi_right_hunt"):
                if sell_position(s, i, 1.0, "跌破MA60中期趋势线清仓", False, now_str, data, universe):
                    actions.append(f"破MA60清仓{p['name']}")

    # 2. 13 个策略各自独立筛选与排序（已彻底拆开，不再共用 else 分支）
    held = {p["code"] for p in s["positions"]}
    if len(s["positions"]) < 3 and s["cash_nav"] >= 0.20:
        cands = []
        reason = ""
        w = 0.20

        if sid == "right_trend_main":
            # 潮信红利·右侧趋势：PE4-16、市值≥200亿、站稳MA20与MA60、低波动
            cands = [
                x for x in pool
                if x["code"] not in held
                and 4.0 <= x["per"] <= 16.0
                and x["mktcap_yi"] >= 200.0
                and x["price"] > x["ma20"] and x["price"] > x["ma60"]
            ]
            cands.sort(key=lambda x: (x["atr_pct"], x["per"]))
            reason = "红利右侧趋势：低估大市值站稳MA20/MA60，ATR最低优先"
            w = 0.20

        elif sid == "gemini_zero_twin":
            # Gemini·主线铁律：大成交额中军（≥15亿）、MA5>MA10>MA20、当日涨幅0%-5.5%，按成交额降序
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["amount_yi"] >= 15.0
                and x["ma5"] > x["ma10"] > x["ma20"]
                and 0.0 <= x["chg_pct"] <= 5.5
            ]
            cands.sort(key=lambda x: -x["amount_yi"])
            reason = "主线铁律：MA5>MA10>MA20多头排列且涨幅0-5.5%，成交额最大优先"
            w = 0.20

        elif sid == "deepseek_odds_hunter":
            # DeepSeek·赔率猎手：距60日高点回撤≥8%但站回MA5、ret20≤6%、量比≥1.05，按回撤赔率降序
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["ret20"] <= 6.0
                and x["price"] <= x["high60"] * 0.92
                and x["price"] >= x["ma5"]
                and x["vol_ratio"] >= 1.05
            ]
            cands.sort(key=lambda x: (-(x["high60"] / x["price"]), x["atr_pct"]))
            reason = "赔率猎手：距60日高点回撤≥8%且站回MA5、量比≥1.05，回撤赔率最高优先"
            w = 0.20

        elif sid == "hunyuan_mainline_dragon":
            # 元宝·主线擒龙：领涨龙头，涨幅3%-8.8%、接近或突破60日新高（≥high60×0.95）、换手率≥3%，按涨幅×量比降序
            cands = [
                x for x in pool
                if x["code"] not in held
                and 3.0 <= x["chg_pct"] <= 8.8
                and x["price"] >= x["high60"] * 0.95
                and x["turnover"] >= 3.0
            ]
            cands.sort(key=lambda x: -(x["chg_pct"] * x["vol_ratio"]))
            reason = "主线擒龙：领涨且贴近60日新高、换手活跃，涨幅×量比最强优先"
            w = 0.20

        elif sid == "kimi_right_hunt":
            # Kimi·右侧猎杀：中盘成长突破，市值80-600亿、MA20>MA60、接近60日新高（≥high60×0.93），按ret20与量比降序
            cands = [
                x for x in pool
                if x["code"] not in held
                and 80.0 <= x["mktcap_yi"] <= 600.0
                and x["ma20"] > x["ma60"]
                and x["price"] >= x["high60"] * 0.93
            ]
            cands.sort(key=lambda x: -(x["ret20"] * x["vol_ratio"]))
            reason = "右侧猎杀：中盘成长MA20>MA60且逼近60日高点，20日涨幅×量比优先"
            w = 0.20

        elif sid == "doubao_volume_price_band":
            # 豆包·量价波段：多头趋势（MA20>MA60）缩量回踩MA20（偏离±3.5%内、量比0.45-1.10、当日-2.5%~+1.8%）
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["ma20"] > x["ma60"]
                and x["ma20"] > 0
                and abs(x["price"] / x["ma20"] - 1.0) <= 0.035
                and 0.45 <= x["vol_ratio"] <= 1.10
                and -2.5 <= x["chg_pct"] <= 1.8
            ]
            cands.sort(key=lambda x: abs(x["price"] / x["ma20"] - 1.0))
            reason = "量价波段：多头趋势缩量回踩MA20(±3.5%内)，贴合度最高优先"
            w = 0.20

        elif sid == "gpt6_volume_price_timing":
            # GPT-6·量价择时：放量启动（量比≥1.8）、刚站上MA20上方0%-4.5%、ret20≤12%，按量比降序
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["vol_ratio"] >= 1.8
                and x["ma20"] > 0
                and 0.0 <= (x["price"] / x["ma20"] - 1.0) <= 0.045
                and x["ret20"] <= 12.0
            ]
            cands.sort(key=lambda x: -x["vol_ratio"])
            reason = "量价择时：放量启动且刚站上MA20(0~4.5%)，量比最大优先"
            w = 0.20

        elif sid == "grok_mainline_hunt":
            # Grok·主线猎杀：专攻双创高弹性（300/301/688）、成交额≥3亿、站稳MA20，按换手率×涨幅降序
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["code"].startswith(("300", "301", "688"))
                and x["amount_yi"] >= 3.0
                and x["price"] > x["ma20"]
            ]
            cands.sort(key=lambda x: -(x["turnover"] * x["chg_pct"]))
            reason = "主线猎杀：双创高弹性站稳MA20，换手×涨幅最强优先"
            w = 0.20

        elif sid == "minimax_institution_hunter":
            # Minimax·制度猎手：机构控盘慢牛，市值150-1200亿、PE10-35、换手1.0%-3.5%、MA20>MA60，按低波动与稳健涨幅排序
            cands = [
                x for x in pool
                if x["code"] not in held
                and 150.0 <= x["mktcap_yi"] <= 1200.0
                and 10.0 <= x["per"] <= 35.0
                and 1.0 <= x["turnover"] <= 3.5
                and x["ma20"] > x["ma60"]
            ]
            cands.sort(key=lambda x: (x["atr_pct"], -x["ret20"]))
            reason = "制度猎手：机构控盘慢牛(MA20>MA60)，低波动与稳健涨幅优先"
            w = 0.20

        elif sid == "buffett_cash_compound":
            # 巴菲特·现金复利：超大盘护城河，市值≥800亿、PE4-14、PB≤2.2、换手≤1.5%，按PE×PB升序
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["mktcap_yi"] >= 800.0
                and 4.0 <= x["per"] <= 14.0
                and 0 < x["pb"] <= 2.2
                and x["turnover"] <= 1.5
            ]
            cands.sort(key=lambda x: x["per"] * x["pb"])
            reason = "现金复利：超大盘低估值护城河，PE×PB最低优先"
            w = 0.25

        elif sid == "danbin_time_rose":
            # 但斌·时间的玫瑰：核心成长白马，市值≥400亿、PE16-55（避开纯低估值银行股）、站稳MA60，按市值×成交额降序
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["mktcap_yi"] >= 400.0
                and 16.0 <= x["per"] <= 55.0
                and x["price"] > x["ma60"]
            ]
            cands.sort(key=lambda x: -(x["mktcap_yi"] * x["amount_yi"]))
            reason = "时间的玫瑰：核心成长白马站稳MA60，市值×成交额最大优先"
            w = 0.25

        elif sid == "duan_yongping_benfen":
            # 段永平·本分守正：好生意逆向回调，市值≥300亿、PE8-22、PB1.2-4.0、ret20≤2.5%，按回调幅度与低换手排序
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["mktcap_yi"] >= 300.0
                and 8.0 <= x["per"] <= 22.0
                and 1.2 <= x["pb"] <= 4.0
                and x["ret20"] <= 2.5
            ]
            cands.sort(key=lambda x: (x["ret20"], x["turnover"]))
            reason = "本分守正：好生意逆向回调，回撤幅度与低换手优先"
            w = 0.25

        elif sid == "space_bunny_anti_crowding":
            # Space Bunny·逆拥挤：全市场极低拥挤冷门，换手≤0.8%、成交0.8-8亿、PE4-15、PB≤1.8，按换手率升序
            cands = [
                x for x in pool
                if x["code"] not in held
                and 0 < x["turnover"] <= 0.8
                and 0.8 <= x["amount_yi"] <= 8.0
                and 4.0 <= x["per"] <= 15.0
                and 0 < x["pb"] <= 1.8
            ]
            cands.sort(key=lambda x: x["turnover"])
            reason = "逆拥挤：极低换手冷门低估值，换手率最低优先"
            w = 0.15

        if cands and buy_position(s, cands[0], w, reason, today, now_str, data):
            actions.append(f"买入{cands[0]['name']}({cands[0]['code']})")

    s["last_review_time"] = f"{today} {now_str}"
    if actions:
        s["last_review_result"] = f"全A股扫描({len(universe)}只)成交：" + "；".join(actions)
        s["status"] = f"持仓 {len(s['positions'])} 只｜T+1实盘跟踪中"
    else:
        s["last_review_result"] = f"全A股扫描({len(universe)}只)完成，本轮维持现有仓位，无新增成交。"
        s["status"] = f"持仓 {len(s['positions'])} 只｜盯盘中" if s["positions"] else "空仓等待信号"


def main():
    now = datetime.now(CN_TZ)
    today = now.strftime("%Y-%m-%d")
    now_str = now.strftime("%H:%M")
    # 15:00 之后无论是否带 --close，一律按收盘结算处理
    is_close = ("--close" in sys.argv) or (now.time() >= CLOSE_TIME)

    # 周末 A 股休市：不拉行情、不成交、不改动任何数据
    if now.weekday() >= 5:
        print(f"[INFO] {today} 为周末，A股休市，本轮不做任何推演与成交。")
        return

    data = json.loads(DATA_FILE.read_text(encoding="utf-8"))
    universe = fetch_all_a_shares()
    if len(universe) < 1000:
        print(f"[ERROR] 全A股拉取数量异常({len(universe)})，中止本轮更新以保证数据准确。")
        sys.exit(1)

    # 法定节假日识别：上证指数最新行情日期不是今天 => 今天休市
    mkt_date = fetch_market_trade_date()
    if mkt_date and mkt_date != today:
        print(f"[INFO] 上证指数最新行情日期为 {mkt_date}，今日 {today} 为休市日，本轮不做任何推演与成交。")
        return
    trade_day_confirmed = mkt_date == today

    # 只有「确认是交易日 + 处于连续竞价时段 + 非收盘结算」三者同时满足才允许成交
    can_trade = trade_day_confirmed and (not is_close) and in_continuous_session(now)
    phase = describe_phase(now, is_close)
    if not trade_day_confirmed:
        phase = "无法确认今日是否开市（行情日期拉取失败），为保证真实性本轮不成交"
    print(f"[INFO] 当前时段：{phase}｜允许成交：{'是' if can_trade else '否'}")

    last_date = data.get("last_trade_date", "")
    # 跨交易日解锁 T+1：仅在确认今天是交易日时执行
    if trade_day_confirmed and last_date and last_date < today:
        for s in data["strategies"]:
            for p in s.get("positions", []):
                if p.get("locked_weight", 0) > 0:
                    p["sellable_weight"] = round(p.get("sellable_weight", 0) + p["locked_weight"], 4)
                    p["locked_weight"] = 0.0

    # T+1 挂单：只在连续竞价时段执行；跌停卖不出则保留挂单继续等
    if can_trade:
        for s in data["strategies"]:
            for i in range(len(s.get("positions", [])) - 1, -1, -1):
                p = s["positions"][i]
                rsn = p.get("pending_sell_reason")
                if rsn and float(p.get("sellable_weight", 0)) > 0.0001:
                    sell_position(s, i, 1.0, f"执行T+1挂单：{rsn}", False, now_str, data, universe)

    if can_trade:
        held_codes = {p["code"] for s in data["strategies"] for p in s.get("positions", [])}
        enriched = enrich_candidates(universe, held_codes)
    else:
        enriched = {}

    for s in data["strategies"]:
        if can_trade:
            run_strategy_rules(s, enriched, universe, today, now_str, data)
        else:
            s["last_review_time"] = f"{today} {now_str}"
            s["last_review_result"] = f"{phase}：本轮不成交，仅按真实行情更新持仓净值。"
            if not s.get("positions"):
                s["status"] = "空仓等待信号"
        recalc_strategy(s, universe, enriched, today, is_close)

    if trade_day_confirmed:
        data["last_trade_date"] = today
    data["market_meta"] = {
        "universe_size": len(universe),
        "enriched_count": len(enriched),
        "updated_at": f"{today} {now_str}",
        "mode": phase,
    }

    DATA_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")

    # 重新渲染静态 index.html
    tpl = TEMPLATE_FILE.read_text(encoding="utf-8")
    out_html = tpl.replace("__CONTEST_JSON__", json.dumps(data, ensure_ascii=False, separators=(",", ":")))
    OUTPUT_HTML.write_text(out_html, encoding="utf-8")
    print(f"[OK] 已完成全A股({len(universe)}只)推演并生成 {OUTPUT_HTML}")


if __name__ == "__main__":
    main()
