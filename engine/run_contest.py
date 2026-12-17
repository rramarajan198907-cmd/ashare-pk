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
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from statistics import median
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

BUY_FEE_RATE = 0.00075      # 佣金0.025% + 滑点0.05%
SELL_FEE_RATE = 0.00125     # 股票卖出：佣金0.025% + 印花税0.05% + 滑点0.05%
ETF_SELL_FEE_RATE = 0.00075 # 场内ETF卖出免印花税：仅佣金0.025% + 滑点0.05%

try:
    import hithink_adapter as _hithink
except Exception:
    _hithink = None


def is_etf_code(code: str) -> bool:
    c = str(code or "").strip()
    return len(c) == 6 and c.isdigit() and c.startswith(("51", "56", "58", "15", "16"))


# 精选 24 只高流动性 A 股场内 ETF 核心池（按风格分类，与个股同台公平参与各策略选股）
# 分类：dividend(红利低波/银行) / broad(核心宽基) / tech(科技主线高弹性) / cycle_cons(消费医药周期资源)
CORE_ETF_POOL = (
    ("510880", "sh510880", "红利ETF", "dividend", 10.0),
    ("512890", "sh512890", "红利低波ETF", "dividend", 10.0),
    ("515080", "sh515080", "中证红利ETF", "dividend", 10.0),
    ("515180", "sh515180", "100红利ETF", "dividend", 10.0),
    ("512800", "sh512800", "银行ETF", "dividend", 10.0),
    ("510300", "sh510300", "沪深300ETF", "broad", 10.0),
    ("510050", "sh510050", "上证50ETF", "broad", 10.0),
    ("510500", "sh510500", "中证500ETF", "broad", 10.0),
    ("512100", "sh512100", "中证1000ETF", "broad", 10.0),
    ("512050", "sh512050", "A500ETF", "broad", 10.0),
    ("159915", "sz159915", "创业板ETF", "broad", 20.0),
    ("588000", "sh588000", "科创50ETF", "broad", 20.0),
    ("512480", "sh512480", "半导体ETF", "tech", 10.0),
    ("588200", "sh588200", "科创芯片ETF", "tech", 20.0),
    ("512760", "sh512760", "芯片ETF", "tech", 10.0),
    ("159819", "sz159819", "人工智能ETF", "tech", 10.0),
    ("515880", "sh515880", "通信ETF", "tech", 10.0),
    ("515000", "sh515000", "科技ETF", "tech", 10.0),
    ("515030", "sh515030", "新能源车ETF", "tech", 10.0),
    ("512660", "sh512660", "军工ETF", "tech", 10.0),
    ("159928", "sz159928", "消费ETF", "cycle_cons", 10.0),
    ("512010", "sh512010", "医药ETF", "cycle_cons", 10.0),
    ("512400", "sh512400", "有色金属ETF", "cycle_cons", 10.0),
    ("515220", "sh515220", "煤炭ETF", "cycle_cons", 10.0),
)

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


def _fetch_idx_sina() -> dict | None:
    url = "https://hq.sinajs.cn/list=sh000001,sh000300"
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=8) as resp:
        raw = resp.read().decode("gbk", errors="ignore")
    res = {"source": "新浪"}
    for line in raw.strip().splitlines():
        if "=" not in line or '"' not in line:
            continue
        sym = line.split("=")[0].split("_")[-1].strip()
        f = line.split('"')[1].split(",")
        if len(f) > 30:
            px = float(f[3] or 0)
            if px > 0:
                res[sym] = round(px, 2)
            d = f[30].strip()
            if len(d) == 10 and d[4] == "-" and d[7] == "-":
                res["date"] = d
    return res if ("sh000001" in res or "date" in res) else None


def _fetch_idx_tencent() -> dict | None:
    url = "https://qt.gtimg.cn/q=sh000001,sh000300"
    req = urllib.request.Request(url, headers={"User-Agent": HEADERS["User-Agent"]})
    with urllib.request.urlopen(req, timeout=8) as resp:
        raw = resp.read().decode("gbk", errors="ignore")
    res = {"source": "腾讯"}
    for line in raw.strip().splitlines():
        if "=" not in line or "~" not in line:
            continue
        sym = line.split("=")[0].split("_")[-1].strip()
        f = line.split("~")
        if len(f) > 30:
            px = float(f[3] or 0)
            if px > 0:
                res[sym] = round(px, 2)
            ts = f[30].strip()
            if len(ts) >= 8 and ts[:8].isdigit():
                res["date"] = f"{ts[:4]}-{ts[4:6]}-{ts[6:8]}"
    return res if ("sh000001" in res or "date" in res) else None


def _fetch_idx_ths() -> dict | None:
    """同花顺公开分时指数接口：hs_1A0001(上证)、hs_399300(沪深300)"""
    hdr = {"User-Agent": HEADERS["User-Agent"], "Referer": "https://stockpage.10jqka.com.cn/"}
    res = {"source": "同花顺"}
    for ths_code, sym in (("hs_1A0001", "sh000001"), ("hs_399300", "sh000300")):
        url = f"https://d.10jqka.com.cn/v6/time/{ths_code}/last.js"
        req = urllib.request.Request(url, headers=hdr)
        with urllib.request.urlopen(req, timeout=8) as resp:
            raw = resp.read().decode("utf-8", errors="ignore")
        body = raw[raw.find("(") + 1 : raw.rfind(")")]
        obj = json.loads(body).get(ths_code) or {}
        bars = [x for x in str(obj.get("data", "")).split(";") if x]
        if bars:
            px = float(bars[-1].split(",")[1] or 0)
            if px > 0:
                res[sym] = round(px, 2)
        dt = str(obj.get("date", "")).strip()
        if len(dt) == 8 and dt.isdigit():
            res["date"] = f"{dt[:4]}-{dt[4:6]}-{dt[6:8]}"
    return res if ("sh000001" in res or "date" in res) else None


def _fetch_idx_eastmoney() -> dict | None:
    """东方财富公开指数K线接口：1.000001(上证)、1.000300(沪深300)"""
    hdr = {"User-Agent": HEADERS["User-Agent"], "Referer": "https://quote.eastmoney.com/"}
    res = {"source": "东方财富"}
    for secid, sym in (("1.000001", "sh000001"), ("1.000300", "sh000300")):
        url = (
            "https://push2his.eastmoney.com/api/qt/stock/kline/get"
            f"?secid={secid}&fields1=f1,f2,f3&fields2=f51,f52,f53,f54,f55&klt=101&fqt=0&end=20500101&lmt=3"
        )
        req = urllib.request.Request(url, headers=hdr)
        with urllib.request.urlopen(req, timeout=8) as resp:
            obj = json.loads(resp.read().decode("utf-8", errors="ignore"))
        kl = (obj.get("data") or {}).get("klines") or []
        if kl:
            parts = kl[-1].split(",")
            px = float(parts[2] or 0)
            if px > 0:
                res[sym] = round(px, 2)
            d = parts[0].strip()
            if len(d) == 10 and d[4] == "-" and d[7] == "-":
                res["date"] = d
    return res if ("sh000001" in res or "date" in res) else None


def fetch_multi_source_index_consensus() -> dict:
    """4 源并发交叉核验大盘指数与交易日（新浪 / 腾讯 / 同花顺 / 东方财富）。
    - 交易日：多源多数投票，避免单站故障误判休市；
    - 指数点位：取多源中位数，自动剔除单站异常毛刺并输出偏差核验日志。"""
    fetchers = [
        ("新浪", _fetch_idx_sina),
        ("腾讯", _fetch_idx_tencent),
        ("同花顺", _fetch_idx_ths),
        ("东方财富", _fetch_idx_eastmoney),
    ]
    results = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(fn): name for name, fn in fetchers}
        for fut in as_completed(futs):
            name = futs[fut]
            try:
                r = fut.result()
                if r:
                    results.append(r)
            except Exception as e:
                print(f"[WARN] 大盘核验源[{name}]拉取失败: {e}")

    dates = [r["date"] for r in results if r.get("date")]
    trade_date = Counter(dates).most_common(1)[0][0] if dates else None

    sh_vals = [r["sh000001"] for r in results if r.get("sh000001", 0) > 0]
    hs_vals = [r["sh000300"] for r in results if r.get("sh000300", 0) > 0]
    sh_px = round(float(median(sh_vals)), 2) if sh_vals else 0.0
    hs_px = round(float(median(hs_vals)), 2) if hs_vals else 0.0

    # 检查多源最大偏差（超过 0.5% 发出告警，但仍取中位数）
    if len(sh_vals) >= 2 and sh_px > 0:
        diff_pct = (max(sh_vals) - min(sh_vals)) / sh_px * 100.0
        if diff_pct > 0.5:
            print(f"[WARN] 上证指数多源点位存在偏差({diff_pct:.2f}%)：{sh_vals}，已取中位数 {sh_px}")

    ok_names = [r["source"] for r in results]
    detail_str = "｜".join(
        f"{r['source']}(上证{r.get('sh000001','-')}/沪深300:{r.get('sh000300','-')}/日:{r.get('date','-')})"
        for r in results
    )
    print(
        f"[INFO] 大盘四源交叉核验({len(ok_names)}/4成功: {'/'.join(ok_names) if ok_names else '无'})"
        f"：确认交易日={trade_date}｜上证中位数={sh_px}｜沪深300中位数={hs_px}"
    )
    if detail_str:
        print(f"[INFO] 各源明细：{detail_str}")

    return {
        "trade_date": trade_date,
        "sh000001": sh_px,
        "sh000300": hs_px,
        "ok_sources": ok_names,
        "source_summary": f"{len(ok_names)}/4源核验({'/'.join(ok_names)})" if ok_names else "0/4源失败",
    }


def fetch_market_trade_date() -> str | None:
    """兼容入口：返回多源交叉核验确认的最新交易日。"""
    return fetch_multi_source_index_consensus().get("trade_date")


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
        "last_close": round(closes[-1], 2),
        "bars_count": len(closes),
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


def _fetch_index_kline_tencent(symbol: str) -> dict | None:
    """腾讯 80 日指数 K 线兜底（极稳，抗限流），当新浪指数 K 线不可达时优先接管。"""
    url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={symbol},day,,,80,qfq"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": HEADERS["User-Agent"]})
        with urllib.request.urlopen(req, timeout=10) as resp:
            obj = json.loads(resp.read().decode("utf-8", errors="ignore"))
        node = (obj.get("data") or {}).get(symbol) or {}
        bars = node.get("qfqday") or node.get("day") or []
        closes = [float(b[2]) for b in bars if len(b) > 2 and float(b[2] or 0) > 0]
        if len(closes) < 25:
            return None
        ma20 = sum(closes[-20:]) / 20.0
        ma60 = sum(closes[-60:]) / min(60, len(closes))
        return {"last_close": round(closes[-1], 2), "ma20": round(ma20, 2), "ma60": round(ma60, 2)}
    except Exception as e:
        print(f"[WARN] 腾讯指数K线兜底({symbol})失败: {e}")
        return None


def _fetch_index_kline_eastmoney(secid: str) -> dict | None:
    """东方财富 80 日指数 K 线兜底，当新浪指数 K 线不可达时自动接管计算 MA20/MA60。"""
    hdr = {"User-Agent": HEADERS["User-Agent"], "Referer": "https://quote.eastmoney.com/"}
    url = (
        "https://push2his.eastmoney.com/api/qt/stock/kline/get"
        f"?secid={secid}&fields1=f1,f2,f3&fields2=f51,f52,f53,f54,f55&klt=101&fqt=0&end=20500101&lmt=80"
    )
    try:
        req = urllib.request.Request(url, headers=hdr)
        with urllib.request.urlopen(req, timeout=10) as resp:
            kl = (json.loads(resp.read().decode("utf-8", errors="ignore")).get("data") or {}).get("klines") or []
        closes = [float(x.split(",")[2]) for x in kl if float(x.split(",")[2] or 0) > 0]
        if len(closes) < 25:
            return None
        ma20 = sum(closes[-20:]) / 20.0
        ma60 = sum(closes[-60:]) / min(60, len(closes))
        return {"last_close": round(closes[-1], 2), "ma20": round(ma20, 2), "ma60": round(ma60, 2)}
    except Exception as e:
        print(f"[WARN] 东方财富指数K线兜底({secid})失败: {e}")
        return None


def fetch_market_regime(universe: dict, idx_consensus: dict | None = None) -> dict:
    """基于四源交叉核验实时指数点位（新浪/腾讯/同花顺/东方财富）+ 指数80日K线（新浪主用、东方财富兜底）
    与全市场涨跌家数快照计算大盘环境。不编造任何数据。"""
    sh = fetch_kline_indicators("sh000001") or _fetch_index_kline_tencent("sh000001") or _fetch_index_kline_eastmoney("1.000001")
    hs300 = fetch_kline_indicators("sh000300") or _fetch_index_kline_tencent("sh000300") or _fetch_index_kline_eastmoney("1.000300")
    rt = idx_consensus or fetch_multi_source_index_consensus()
    total = len(universe)
    up_cnt = sum(1 for v in universe.values() if v["chg_pct"] > 0)
    limit_down_cnt = sum(1 for v in universe.values() if v["chg_pct"] <= -(v["limit_pct"] - 0.5))
    total_amount_yi = round(sum(v["amount_yi"] for v in universe.values()), 1)
    up_ratio = round(up_cnt / total, 4) if total > 0 else 0.5

    sh_px = rt.get("sh000001") or (sh["last_close"] if sh else 0.0)
    hs300_px = rt.get("sh000300") or (hs300["last_close"] if hs300 else 0.0)

    sh_above_ma20 = bool(sh and sh_px >= sh["ma20"])
    sh_above_ma60 = bool(sh and sh_px >= sh["ma60"])
    hs300_above_ma20 = bool(hs300 and hs300_px >= hs300["ma20"])
    hs300_above_ma60 = bool(hs300 and hs300_px >= hs300["ma60"])

    if not sh and not hs300:
        regime = "neutral"
    elif (
        ((not sh_above_ma20) and (not hs300_above_ma20) and (not sh_above_ma60) and (not hs300_above_ma60))
        or limit_down_cnt >= 35
        or up_ratio < 0.30
    ):
        regime = "defensive"
    elif (
        (sh_above_ma20 and sh_above_ma60)
        or (hs300_above_ma20 and hs300_above_ma60)
        or ((sh_above_ma20 or hs300_above_ma20) and up_ratio >= 0.55 and limit_down_cnt < 20)
    ):
        regime = "offensive"
    else:
        regime = "neutral"

    label_map = {"offensive": "进攻", "neutral": "震荡", "defensive": "防守"}
    print(
        f"[INFO] 大盘环境：{label_map[regime]}({regime})｜{rt.get('source_summary', '')}"
        f"｜上证 {sh_px:.2f}(MA20={sh_above_ma20}/MA60={sh_above_ma60})"
        f"｜沪深300 {hs300_px:.2f}(MA20={hs300_above_ma20}/MA60={hs300_above_ma60})"
        f"｜上涨家数占比={up_ratio*100:.1f}%｜跌停家数={limit_down_cnt}｜两市成交≈{total_amount_yi:.0f}亿"
    )
    return {
        "regime": regime,
        "regime_label": label_map[regime],
        "sh_above_ma20": sh_above_ma20,
        "sh_above_ma60": sh_above_ma60,
        "hs300_above_ma20": hs300_above_ma20,
        "hs300_above_ma60": hs300_above_ma60,
        "up_ratio": up_ratio,
        "limit_down_cnt": limit_down_cnt,
        "total_amount_yi": total_amount_yi,
        "source_summary": rt.get("source_summary", ""),
    }


def _fetch_etf_kline_tencent(symbol: str) -> dict | None:
    """拉取腾讯最近 80 日场内 ETF 前复权 K 线，计算 MA5/10/20/60、ATR14、量比、60日高点与 20 日涨幅。"""
    url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={symbol},day,,,80,qfq"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": HEADERS["User-Agent"]})
        with urllib.request.urlopen(req, timeout=12) as resp:
            obj = json.loads(resp.read().decode("utf-8", errors="ignore"))
        node = (obj.get("data") or {}).get(symbol) or {}
        bars = node.get("qfqday") or node.get("day") or []
        closes = [float(b[2]) for b in bars if len(b) > 5 and float(b[2] or 0) > 0]
        highs = [float(b[3]) for b in bars if len(b) > 5 and float(b[3] or 0) > 0]
        lows = [float(b[4]) for b in bars if len(b) > 5 and float(b[4] or 0) > 0]
        vols = [float(b[5]) for b in bars if len(b) > 5]
        if len(closes) < 25:
            return None

        def sma(arr, n):
            sub = arr[-n:] if len(arr) >= n else arr
            return sum(sub) / len(sub)

        ma5 = sma(closes, 5)
        ma10 = sma(closes, 10)
        ma20 = sma(closes, 20)
        ma60 = sma(closes, 60)
        vol20 = sma(vols, 20)
        vol_ratio = (vols[-1] / vol20) if vol20 > 0 else 1.0
        trs = []
        for i in range(max(1, len(closes) - 14), len(closes)):
            tr = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
            trs.append(tr)
        atr14 = sum(trs) / len(trs) if trs else closes[-1] * 0.015
        high60 = max(closes[-60:]) if len(closes) >= 60 else max(closes)
        ret20 = (closes[-1] - closes[-20]) / closes[-20] * 100.0 if len(closes) >= 20 else 0.0
        return {
            "last_close": round(closes[-1], 3),
            "bars_count": len(closes),
            "ma5": round(ma5, 3),
            "ma10": round(ma10, 3),
            "ma20": round(ma20, 3),
            "ma60": round(ma60, 3),
            "vol_ratio": round(vol_ratio, 2),
            "atr14": round(atr14, 4),
            "atr_pct": round(atr14 / closes[-1], 4) if closes[-1] > 0 else 0.015,
            "high60": round(high60, 3),
            "ret20": round(ret20, 2),
        }
    except Exception as e:
        print(f"[WARN] ETF {symbol} K线拉取失败: {e}")
        return None


def fetch_core_etf_snapshots() -> dict:
    """批量拉取 24 只精选场内 ETF 实时行情快照（优先复用同花顺 Financial-API，默认腾讯直连）。"""
    meta = {c: (sym, alias, cat, lim) for c, sym, alias, cat, lim in CORE_ETF_POOL}
    syms = [sym for _, sym, _, _, _ in CORE_ETF_POOL]
    out = {}
    try:
        url = "https://qt.gtimg.cn/q=" + ",".join(syms)
        req = urllib.request.Request(url, headers={"User-Agent": HEADERS["User-Agent"]})
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("gbk", errors="ignore")
        for line in raw.strip().splitlines():
            if "=" not in line or "~" not in line:
                continue
            f = line.split("~")
            if len(f) <= 38:
                continue
            code = str(f[2]).strip()
            if code not in meta:
                continue
            px = float(f[3] or 0)
            prev = float(f[4] or px)
            if px <= 0:
                continue
            sym, alias, cat, lim = meta[code]
            chg_pct = float(f[32] or 0)
            amt_yi = round(float(f[37] or 0) / 10000.0, 2)  # 腾讯字段37为万元
            turnover = float(f[38] or 0)
            out[code] = {
                "code": code,
                "symbol": sym,
                "name": alias,
                "price": round(px, 3),
                "prev_close": round(prev, 3),
                "chg_pct": round(chg_pct, 2),
                "amount_yi": amt_yi,
                "volume": float(f[36] or 0),
                "turnover": round(turnover, 2),
                "per": 0.0,
                "pb": 0.0,
                "mktcap_yi": 500.0,
                "nmc_yi": 500.0,
                "is_st": False,
                "is_etf": True,
                "etf_cat": cat,
                "limit_pct": lim,
            }
    except Exception as e:
        print(f"[WARN] 场内ETF实时快照拉取失败: {e}")

    # 若配置了同花顺官方 Financial-API Key，则优先用同花顺官方实时价覆盖校验
    if _hithink and _hithink.is_configured() and out:
        ht = _hithink.fetch_prices_snapshot(list(out.keys()))
        if ht:
            for c, v in ht.items():
                if c in out and v.get("price", 0) > 0:
                    out[c]["price"] = v["price"]
            print(f"[INFO] 已通过同花顺官方 Financial-API 核验 {len(ht)} 只场内ETF实时价格")
    print(f"[INFO] 成功拉取精选场内ETF实时快照：{len(out)}/{len(CORE_ETF_POOL)} 只")
    return out


def enrich_etf_candidates(etf_snaps: dict) -> dict:
    """4 线程并发拉取精选场内 ETF 的 80 日 K 线指标，并入统一候选池。"""
    if not etf_snaps:
        return {}
    enriched = {}

    def _work(item):
        code, stk = item
        ind = _fetch_etf_kline_tencent(stk["symbol"])
        if not ind:
            return None
        return code, {**stk, **ind}

    with ThreadPoolExecutor(max_workers=KLINE_CONCURRENCY) as pool:
        for res in pool.map(_work, etf_snaps.items()):
            if res:
                enriched[res[0]] = res[1]
    print(f"[INFO] 已完成 {len(enriched)}/{len(etf_snaps)} 只精选场内ETF的80日K线均线与ATR计算")
    return enriched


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
    allstk = [v for v in universe.values() if v["price"] > 0 and not v.get("is_etf")]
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
    target_codes = {c for c in held_codes if not is_etf_code(c)}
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
    ts = now_str if "-" in str(now_str) else f"{datetime.now(CN_TZ).strftime('%m-%d')} {now_str}"
    feed.insert(0, {
        "time": ts,
        "strategy": strategy_nick,
        "tagType": tag_type,
        "tagText": tag_text,
        "msg": msg,
    })
    del feed[120:]


def buy_position(s: dict, stk: dict, weight: float, reason: str, today: str, now_str: str, data: dict) -> bool:
    fee = round(weight * BUY_FEE_RATE, 5)
    if s["cash_nav"] < weight + fee or weight <= 0.01:
        return False
    # 涨停买不进保护
    if stk["chg_pct"] >= stk["limit_pct"] - 0.3:
        return False
    s["cash_nav"] = round(s["cash_nav"] - weight - fee, 4)
    existing = next((p for p in s["positions"] if p["code"] == stk["code"]), None)
    if existing:
        new_w = round(existing["weight"] + weight, 4)
        existing["cost"] = round((existing["cost"] * existing["weight"] + stk["price"] * weight) / new_w, 2)
        existing["weight"] = new_w
        existing["locked_weight"] = round(existing.get("locked_weight", 0) + weight, 4)
        existing["shares"] = max(100, int((new_w * 100000) / existing["cost"] // 100 * 100))
        existing["peak_price"] = max(existing.get("peak_price", stk["price"]), stk["price"])
        existing["add_count"] = int(existing.get("add_count", 0)) + 1
        existing["last_add_date"] = today
        existing["reason"] = reason
        s["last_action_date"] = today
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
            "last_add_date": None,
            "add_count": 0,
            "tp_stage": 0,
            "breakeven_armed": False,
            "pending_sell_reason": None,
            "current": stk["price"],
            "peak_price": stk["price"],
            "stop_price": round(stk["price"] - 2.0 * stk["atr14"], 2),
            "pnl": 0.0,
            "reason": reason,
            "ma20": f"MA20 {stk['ma20']:.2f}",
            "ma60": f"MA60 {stk['ma60']:.2f}",
        })
        s["last_open_date"] = today
        s["last_action_date"] = today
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
    fee_rate = ETF_SELL_FEE_RATE if is_etf_code(p["code"]) else SELL_FEE_RATE
    fee = proceeds * fee_rate
    s["cash_nav"] = round(s["cash_nav"] + proceeds - fee, 4)
    s["realized_pnl"] = round(s.get("realized_pnl", 0) + (proceeds - sell_w - fee), 4)
    ret_pct = (cur - p["cost"]) / p["cost"] * 100
    p["sellable_weight"] = round(max(0.0, sellable - sell_w), 4)
    p["weight"] = round(p["sellable_weight"] + p.get("locked_weight", 0.0), 4)
    action_day = datetime.now(CN_TZ).strftime("%Y-%m-%d")
    s["last_action_date"] = action_day
    if p["weight"] <= 0.0001:
        if ret_pct < 0:
            s["consecutive_losses"] = int(s.get("consecutive_losses", 0)) + 1
            s["last_loss_date"] = action_day
        else:
            s["consecutive_losses"] = 0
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
        p["current"] = round(cur, 3 if is_etf_code(p["code"]) else 2)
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


LOW_FREQ_STRATEGIES = {
    "buffett_cash_compound",
    "danbin_time_rose",
    "duan_yongping_benfen",
    "space_bunny_anti_crowding",
}
TAIL_ONLY_STRATEGIES = {
    "hunyuan_mainline_dragon",
    "doubao_volume_price_band",
}
TAIL_WINDOW_START = dtime(14, 20)
TAIL_WINDOW_END = dtime(14, 57)


def _days_between(d1: str | None, d2: str) -> int:
    if not d1:
        return 999
    try:
        dt1 = datetime.strptime(d1, "%Y-%m-%d").date()
        dt2 = datetime.strptime(d2, "%Y-%m-%d").date()
        return (dt2 - dt1).days
    except Exception:
        return 999


def _current_drawdown_pct(s: dict) -> float:
    hist = s.get("history") or []
    cur_nav = float(s.get("nav", 1.0))
    peak = max([1.0] + [float(h.get("nav", 1.0)) for h in hist] + [cur_nav])
    return round((peak - cur_nav) / peak * 100.0, 2) if peak > 0 else 0.0


def compute_strategy_budget(s: dict, regime_info: dict) -> dict:
    """按各策略自身的大盘环境档位与账户净值回撤熔断规则，计算本轮总仓位上限与熔断动作。"""
    sid = s["id"]
    reg = regime_info.get("regime", "neutral")
    dd = _current_drawdown_pct(s)
    sh_ma20 = regime_info.get("sh_above_ma20", True)
    hs300_ma20 = regime_info.get("hs300_above_ma20", True)
    sh_ma60 = regime_info.get("sh_above_ma60", True)

    cap = 0.60
    single_cap = 0.30
    max_positions = 3
    block_open = False
    force_half = False
    force_clear = False
    force_cap = None
    note = ""

    if sid == "right_trend_main":
        cap = {"offensive": 0.80, "neutral": 0.50, "defensive": 0.25}[reg]
        single_cap = 0.30
        if dd >= 10.0:
            cap = min(cap, 0.30)
            block_open = True
            note = f"回撤{dd:.1f}%触发防守锁仓"
    elif sid == "gemini_zero_twin":
        cap = {"offensive": 0.85, "neutral": 0.45, "defensive": 0.15}[reg]
        single_cap = 0.35
        if dd >= 5.0:
            cap = min(cap, 0.20)
            block_open = True
            note = f"回撤{dd:.1f}%触发5%熔断，锁仓20%暂停开新仓"
    elif sid == "deepseek_odds_hunter":
        cap = {"offensive": 0.80, "neutral": 0.50, "defensive": 0.25}[reg]
        single_cap = 0.30
        if dd >= 10.0:
            cap = min(cap, 0.40)
            block_open = True
            note = f"回撤{dd:.1f}%触发一级熔断(≤40%)"
    elif sid == "hunyuan_mainline_dragon":
        cap = {"offensive": 0.85, "neutral": 0.45, "defensive": 0.20}[reg]
        if not sh_ma20:
            cap = min(cap, 0.20)
        single_cap = 0.30
        if dd >= 12.0:
            cap = min(cap, 0.10)
            block_open = True
            note = f"回撤{dd:.1f}%触发12%停手熔断"
        elif dd >= 8.0:
            cap = min(cap, 0.30)
            block_open = True
            note = f"回撤{dd:.1f}%触发8%降仓熔断(≤30%)"
    elif sid == "kimi_right_hunt":
        cap = {"offensive": 0.85, "neutral": 0.40, "defensive": 0.10}[reg]
        if not sh_ma60 and reg == "defensive":
            cap = min(cap, 0.10)
        single_cap = 0.30
        if dd >= 15.0:
            cap = 0.0
            block_open = True
            force_clear = True
            note = f"回撤{dd:.1f}%触发15%清仓熔断"
        elif dd >= 10.0:
            cap = min(cap, 0.30)
            block_open = True
            note = f"回撤{dd:.1f}%触发10%降仓熔断(≤30%)"
    elif sid == "doubao_volume_price_band":
        cap = {"offensive": 0.85, "neutral": 0.55, "defensive": 0.20}[reg]
        if not hs300_ma20 and reg == "defensive":
            cap = min(cap, 0.20)
        single_cap = 0.30
        if dd >= 10.0:
            cap = min(cap, 0.20)
            block_open = True
            note = f"回撤{dd:.1f}%触发10%防守熔断(≤20%)"
        elif dd >= 5.0:
            cap = min(cap, 0.50)
            block_open = True
            note = f"回撤{dd:.1f}%触发5%降仓熔断(暂停开新仓)"
    elif sid == "gpt6_volume_price_timing":
        cap = {"offensive": 0.80, "neutral": 0.45, "defensive": 0.15}[reg]
        single_cap = 0.30
        if dd >= 12.0:
            cap = 0.0
            block_open = True
            force_clear = True
            note = f"回撤{dd:.1f}%触发12%停止交易熔断"
        elif dd >= 8.0:
            cap = min(cap, 0.10)
            block_open = True
            note = f"回撤{dd:.1f}%触发8%压仓熔断(≤10%)"
        elif dd >= 5.0:
            cap = min(cap, 0.40)
            block_open = True
            note = f"回撤{dd:.1f}%触发5%降半仓熔断"
    elif sid == "grok_mainline_hunt":
        cap = {"offensive": 0.80, "neutral": 0.45, "defensive": 0.20}[reg]
        single_cap = 0.25
        consec_losses = int(s.get("consecutive_losses", 0))
        loss_gap = _days_between(s.get("last_loss_date"), datetime.now(CN_TZ).strftime("%Y-%m-%d"))
        if dd >= 12.0:
            cap = 0.0
            block_open = True
            force_clear = True
            note = f"回撤{dd:.1f}%触发12%强制空仓熔断"
        elif dd >= 8.0:
            cap = min(cap, 0.30)
            block_open = True
            note = f"回撤{dd:.1f}%触发8%降仓熔断(≤30%)"
        elif consec_losses >= 2 and loss_gap < 4:
            cap = min(cap, 0.30)
            block_open = True
            note = f"连续{consec_losses}笔止损触发3日停火防守(总仓≤30%暂停开新仓)"
    elif sid == "minimax_institution_hunter":
        cap = {"offensive": 0.75, "neutral": 0.55, "defensive": 0.25}[reg]
        single_cap = 0.30
        if dd >= 15.0:
            cap = 0.0
            block_open = True
            force_clear = True
            note = f"回撤{dd:.1f}%触发三级刹车(-15%全清)"
        elif dd >= 10.0:
            cap = min(cap, 0.30)
            block_open = True
            force_half = True
            note = f"回撤{dd:.1f}%触发二级刹车(-10%减半)"
        elif dd >= 6.0:
            cap = min(cap, 0.40)
            block_open = True
            note = f"回撤{dd:.1f}%触发一级刹车(-6%暂停开新仓)"
    elif sid == "buffett_cash_compound":
        # 长期价值复利：不受短期大盘均线左右，允许高集中度长拿
        cap = 0.90
        single_cap = 0.40
        max_positions = 3
    elif sid == "danbin_time_rose":
        cap = {"offensive": 0.90, "neutral": 0.75, "defensive": 0.45}[reg]
        single_cap = 0.40
        max_positions = 3
        if dd >= 15.0:
            cap = 0.20
            block_open = True
            force_cap = 0.20
            note = f"回撤{dd:.1f}%触发15%熔断(总仓压至≤20%)"
        elif dd >= 12.0:
            cap = min(cap, 0.45)
            block_open = True
            force_half = True
            note = f"回撤{dd:.1f}%触发12%熔断(无条件减仓一半)"
    elif sid == "duan_yongping_benfen":
        # 长期价值守正：零杠杆、重仓集中、不受短期大盘均线扰动
        cap = 0.90
        single_cap = 0.45
        max_positions = 3
    elif sid == "space_bunny_anti_crowding":
        # 逆拥挤：单票上限 20%、总仓位上限 65%（保留机动现金）
        cap = 0.65
        single_cap = 0.20
        max_positions = 3
    elif sid == "yaoshen_mainline_rotation":
        # 药神·主线大票右侧轮动：强市高仓位(90%)、震荡60%、弱市大幅降仓(25%)；成熟期4-6只大票真龙
        cap = {"offensive": 0.90, "neutral": 0.60, "defensive": 0.25}[reg]
        single_cap = 0.35
        max_positions = 5
        if dd >= 12.0:
            cap = min(cap, 0.30)
            block_open = True
            force_half = True
            note = f"回撤{dd:.1f}%触发12%逆境熔断(减半降档)"
        elif dd >= 8.0:
            cap = min(cap, 0.35)
            block_open = True
            note = f"回撤{dd:.1f}%触发8%逆境熔断(锁仓停手冷却)"

    return {
        "cap": cap,
        "single_cap": single_cap,
        "max_positions": max_positions,
        "block_open": block_open,
        "force_half": force_half,
        "force_clear": force_clear,
        "force_cap": force_cap,
        "dd": dd,
        "note": note,
    }


def compute_dynamic_entry_weight(
    sid: str,
    stk: dict,
    regime_info: dict,
    budget: dict,
    strategy_tag: str = "",
) -> float:
    """按 14 个策略各自原版规则动态计算首仓比例（彻底告别写死 20%）。
    返回保留 2 位小数的仓位比例（如 0.08、0.14、0.28），并自动受单票上限与可用预算约束。"""
    reg = regime_info.get("regime", "neutral")
    atr_pct = max(0.012, float(stk.get("atr_pct", 0.025)))
    per = float(stk.get("per", 15.0))
    pb = float(stk.get("pb", 2.0))
    ret20 = float(stk.get("ret20", 0.0))
    turnover = float(stk.get("turnover", 1.5))
    vol_ratio = float(stk.get("vol_ratio", 1.2))
    amount_yi = float(stk.get("amount_yi", 10.0))

    if sid == "deepseek_odds_hunter":
        # 原版公式：单笔仓位 = 1.5% ÷ (2 × ATR%)，波动大自动小仓、波动小自动大仓，区间 8%-30%
        stop_dist = max(0.05, 2.0 * atr_pct)
        w = 0.015 / stop_dist
        w = max(0.08, min(0.30, w))

    elif sid == "gpt6_volume_price_timing":
        # 原版公式：单笔最大亏损 0.5% ÷ 止损幅度，普通交易首仓不超过 10%（区间 5%-10%）
        stop_dist = 0.10 if str(stk.get("code", "")).startswith(("300", "301", "688")) else 0.07
        w = 0.005 / max(stop_dist, 2.0 * atr_pct)
        w = max(0.05, min(0.10, w))

    elif sid == "minimax_institution_hunter":
        # 原版公式：单笔风险预算 ≤ 0.8% ÷ max(8%, 2×ATR%)，进攻单票上限 10%（区间 5%-10%）
        stop_dist = max(0.08, 2.0 * atr_pct)
        w = 0.008 / stop_dist
        w = max(0.05, min(0.10, w))

    elif sid == "doubao_volume_price_band":
        # 原版规则：首仓 ≤ 15%，按大盘强势/震荡/弱势动态定仓（15% / 12% / 8%）
        w = {"offensive": 0.15, "neutral": 0.12, "defensive": 0.08}[reg]

    elif sid == "hunyuan_mainline_dragon":
        # 原版规则：进攻单票 ≤ 20%、震荡单票 ≤ 15%、防守单票 ≤ 10%
        w = {"offensive": 0.20, "neutral": 0.15, "defensive": 0.10}[reg]

    elif sid == "grok_mainline_hunt":
        # 原版规则：首仓不超过计划单票仓位的 50%（单票上限 25% -> 首仓 7%-12%）
        w = {"offensive": 0.12, "neutral": 0.09, "defensive": 0.07}[reg]

    elif sid == "gemini_zero_twin":
        # 原版规则：情绪周期定仓（主升重仓 25%-30%、混沌试探 15%-18%、防守轻仓 10%）
        if reg == "offensive":
            w = 0.30 if amount_yi >= 35.0 else 0.25
        elif reg == "neutral":
            w = 0.18 if amount_yi >= 30.0 else 0.15
        else:
            w = 0.10

    elif sid == "kimi_right_hunt":
        # 原版规则：单票首仓 ≤ 20%，随大盘进攻/震荡/防守动态给 18%-20% / 13%-15% / 8%
        if reg == "offensive":
            w = 0.20 if vol_ratio >= 1.5 else 0.18
        elif reg == "neutral":
            w = 0.15 if vol_ratio >= 1.5 else 0.13
        else:
            w = 0.08

    elif sid == "right_trend_main":
        # 原版规则：右侧确认试探，按大盘档位与波动率微调（12%-20%）
        base = {"offensive": 0.20, "neutral": 0.16, "defensive": 0.12}[reg]
        w = base if atr_pct <= 0.025 else max(0.10, base - 0.03)

    elif sid == "buffett_cash_compound":
        # 原版规则：单票上限 35%-40%，PE×PB 越便宜（安全边际越厚）下重注（20%-35%）
        score = max(1.0, per * pb)
        if score <= 8.0:
            w = 0.35
        elif score <= 14.0:
            w = 0.28
        else:
            w = 0.22

    elif sid == "danbin_time_rose":
        # 原版规则：时代龙头重仓集中（上限 35%-45%），进攻 35% / 震荡 26% / 防守 20%
        w = {"offensive": 0.35, "neutral": 0.26, "defensive": 0.20}[reg]

    elif sid == "duan_yongping_benfen":
        # 原版规则：好生意折扣越深越重仓（上限 40%-50%），按 20 日回撤折价给 25%-38%
        if ret20 <= -10.0:
            w = 0.38
        elif ret20 <= -5.0:
            w = 0.32
        else:
            w = 0.25

    elif sid == "space_bunny_anti_crowding":
        # 原版规则：单票 ≤ 15%、分三笔建仓 -> 首笔按极低换手拥挤度给 5%-9%
        if turnover <= 0.35:
            w = 0.09
        elif turnover <= 0.60:
            w = 0.07
        else:
            w = 0.05

    elif sid == "yaoshen_mainline_rotation":
        # 原版规则：单票 10%-30%，强市主引擎真龙重仓(25%-30%)、首阴低吸(16%-20%)、弱市降档(10%-15%)
        if strategy_tag == "panic":
            w = 0.18
        elif strategy_tag == "breakout":
            if reg == "offensive":
                w = 0.30 if (amount_yi >= 25.0 and vol_ratio >= 1.8) else 0.24
            elif reg == "neutral":
                w = 0.18
            else:
                w = 0.12
        else:
            # 首阴回踩低吸
            w = {"offensive": 0.20, "neutral": 0.16, "defensive": 0.11}[reg]
    else:
        w = 0.15

    # 受各自单票上限约束并保留 2 位小数
    w = min(w, float(budget.get("single_cap", 0.30)))
    return round(max(0.05, w), 2)


def run_strategy_rules(
    s: dict,
    enriched: dict,
    universe: dict,
    today: str,
    now: datetime,
    data: dict,
    regime_info: dict,
):
    sid = s["id"]
    now_str = now.strftime("%H:%M")
    pool = list(enriched.values())
    actions = []
    notes = []

    budget = compute_strategy_budget(s, regime_info)
    if budget["note"]:
        notes.append(budget["note"])

    def pnl_pct(p, cur_price):
        return (cur_price - p["cost"]) / p["cost"] * 100.0 if p["cost"] > 0 else 0.0

    # A. 账户级回撤熔断强平 / 强减（严格 T+1，只对可卖仓位或挂单执行）
    sold_today = set(s.get("sold_today_codes", [])) if s.get("sold_today_date") == today else set()
    pre_codes = {p["code"] for p in s["positions"]}
    if budget["force_clear"] and s["positions"]:
        for i in range(len(s["positions"]) - 1, -1, -1):
            p = s["positions"][i]
            if sell_position(s, i, 1.0, budget["note"], False, now_str, data, universe):
                actions.append(f"熔断清仓{p['name']}")
    elif budget["force_cap"] is not None and s["positions"]:
        cur_w = sum(float(p.get("weight", 0)) for p in s["positions"])
        if cur_w > budget["force_cap"] + 0.02:
            for i in range(len(s["positions"]) - 1, -1, -1):
                cur_w = sum(float(x.get("weight", 0)) for x in s["positions"])
                if cur_w <= budget["force_cap"] + 0.02:
                    break
                p = s["positions"][i]
                if float(p.get("sellable_weight", 0)) > 0.0001:
                    if sell_position(s, i, 0.5, budget["note"], False, now_str, data, universe):
                        actions.append(f"熔断压仓{p['name']}")
    elif budget["force_half"] and s["positions"]:
        for i in range(len(s["positions"]) - 1, -1, -1):
            p = s["positions"][i]
            if float(p.get("sellable_weight", 0)) > 0.0001 and not p.get("circuit_halved"):
                if sell_position(s, i, 0.5, budget["note"], False, now_str, data, universe):
                    p["circuit_halved"] = True
                    actions.append(f"熔断减半{p['name']}")

    # B. 13 个策略各自独立的持仓止损 / 止盈 / 保本 / 时间止损 / 泡沫兑现（严格 T+1）
    for i in range(len(s["positions"]) - 1, -1, -1):
        p = s["positions"][i]
        stk = enriched.get(p["code"])
        if not stk:
            continue
        cur = stk["price"]
        p["peak_price"] = max(float(p.get("peak_price", cur)), cur)
        ret = pnl_pct(p, cur)
        dd_from_peak = (p["peak_price"] - cur) / p["peak_price"] * 100.0 if p["peak_price"] > 0 else 0.0
        hold_days = _days_between(p.get("buy_date"), today)
        hard_stop = -10.0 if p["code"].startswith(("300", "301", "688")) else -7.0
        sellable = float(p.get("sellable_weight", 0))
        tp_stage = int(p.get("tp_stage", 0))

        if sid == "right_trend_main":
            if ret <= hard_stop:
                if sell_position(s, i, 1.0, f"触发硬止损({hard_stop}%)", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif cur < stk["ma60"]:
                if sell_position(s, i, 1.0, "跌破MA60中期趋势线清仓", False, now_str, data, universe):
                    actions.append(f"破MA60清仓{p['name']}")
            elif ret >= 15.0 and cur < stk["ma20"] and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.5, "浮盈≥15%跌破MA20锁利减半", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"MA20锁利{p['name']}")

        elif sid == "gemini_zero_twin":
            if ret >= 10.0:
                p["breakeven_armed"] = True
            if ret <= hard_stop:
                if sell_position(s, i, 1.0, f"触发硬止损({hard_stop}%)", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif p.get("breakeven_armed") and cur < p["cost"]:
                if sell_position(s, i, 1.0, "触发+10%保本止损线离场", False, now_str, data, universe):
                    actions.append(f"保本离场{p['name']}")
            elif ret >= 20.0 and (cur < stk["ma5"] or dd_from_peak >= 7.0):
                if sell_position(s, i, 1.0, "浮盈≥20%触发移动止盈(破MA5/高点回撤7%)", False, now_str, data, universe):
                    actions.append(f"移动止盈{p['name']}")
            elif cur < stk["ma20"]:
                if sell_position(s, i, 1.0, "跌破MA20趋势线离场", False, now_str, data, universe):
                    actions.append(f"破MA20清仓{p['name']}")

        elif sid == "deepseek_odds_hunter":
            p["stop_price"] = max(float(p.get("stop_price", 0)), round(cur - 2.0 * stk["atr14"], 2))
            if cur < p["stop_price"]:
                if sell_position(s, i, 1.0, f"触发2×ATR移动止损({p['stop_price']})", False, now_str, data, universe):
                    actions.append(f"ATR止损{p['name']}")
            elif ret >= 20.0 and dd_from_peak >= 15.0:
                if sell_position(s, i, 1.0, "浮盈≥20%自高点回撤15%清仓止盈", False, now_str, data, universe):
                    actions.append(f"回撤止盈{p['name']}")
            elif ret >= 20.0 and dd_from_peak >= 10.0 and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.5, "浮盈≥20%自高点回撤10%减半止盈", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"止盈减半{p['name']}")

        elif sid == "hunyuan_mainline_dragon":
            if ret >= 10.0:
                p["breakeven_armed"] = True
            if ret <= hard_stop:
                if sell_position(s, i, 1.0, f"触发硬止损({hard_stop}%)", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif p.get("breakeven_armed") and cur < p["cost"]:
                if sell_position(s, i, 1.0, "触发+10%保本止损线离场", False, now_str, data, universe):
                    actions.append(f"保本离场{p['name']}")
            elif cur < stk["ma10"]:
                if sell_position(s, i, 1.0, "跌破MA10趋势线清仓", False, now_str, data, universe):
                    actions.append(f"破MA10清仓{p['name']}")
            elif hold_days >= 14 and ret < 3.0:
                if sell_position(s, i, 1.0, "持有超10个交易日浮盈<3%时间止损", False, now_str, data, universe):
                    actions.append(f"时间止损{p['name']}")
            elif ret >= 15.0 and (cur < stk["ma5"] or (stk["vol_ratio"] >= 2.0 and stk["chg_pct"] < 2.0)) and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.5, "浮盈≥15%破MA5/放量滞涨减半", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"止盈减半{p['name']}")

        elif sid == "kimi_right_hunt":
            if ret <= hard_stop:
                if sell_position(s, i, 1.0, f"触发硬止损({hard_stop}%)", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif cur < stk["ma60"] or dd_from_peak >= 12.0:
                if sell_position(s, i, 1.0, "破MA60或自高点回撤≥12%清仓", False, now_str, data, universe):
                    actions.append(f"趋势清仓{p['name']}")
            elif ret >= 25.0 and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.33, "浮盈≥25%第一段止盈卖1/3", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"一段止盈{p['name']}")
            elif tp_stage == 1 and cur < stk["ma20"] and sellable > 0.0001:
                if sell_position(s, i, 0.5, "跌破MA20第二段止盈再卖1/3", False, now_str, data, universe):
                    p["tp_stage"] = 2
                    actions.append(f"二段止盈{p['name']}")

        elif sid == "doubao_volume_price_band":
            if ret <= hard_stop:
                if sell_position(s, i, 1.0, f"触发硬止损({hard_stop}%)", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif cur < stk["ma20"]:
                if sell_position(s, i, 1.0, "跌破MA20趋势锚点清仓", False, now_str, data, universe):
                    actions.append(f"破MA20清仓{p['name']}")
            elif dd_from_peak >= 8.0 and ret > 0:
                if sell_position(s, i, 1.0, "自阶段高点回落≥8%止盈清仓", False, now_str, data, universe):
                    actions.append(f"高点回落止盈{p['name']}")
            elif ret >= 30.0 and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.5, "累计盈利≥30%先止盈50%", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"止盈减半{p['name']}")

        elif sid == "gpt6_volume_price_timing":
            if ret <= hard_stop:
                if sell_position(s, i, 1.0, f"触发硬止损({hard_stop}%)", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif cur < stk["ma20"]:
                if sell_position(s, i, 1.0, "跌破MA20趋势线清仓", False, now_str, data, universe):
                    actions.append(f"破MA20清仓{p['name']}")
            elif ret >= 14.0 and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.33, "盈利达2R(+14%)卖出1/3", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"2R止盈{p['name']}")
            elif cur < stk["ma10"] and stk["vol_ratio"] >= 1.5 and tp_stage < 2 and sellable > 0.0001:
                if sell_position(s, i, 0.33, "跌破MA10且放量减仓1/3", False, now_str, data, universe):
                    p["tp_stage"] = 2
                    actions.append(f"破MA10减仓{p['name']}")

        elif sid == "grok_mainline_hunt":
            # 严格按 Grok 原版策略：浮亏达 -7% 或跌破 MA20 立即清仓（不套用双创 -10% 宽止损）
            if ret <= -7.0:
                if sell_position(s, i, 1.0, "触发Grok原版-7%硬止损清仓", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif cur < stk["ma20"]:
                if sell_position(s, i, 1.0, "跌破MA20趋势线清仓", False, now_str, data, universe):
                    actions.append(f"破MA20清仓{p['name']}")
            elif stk["chg_pct"] <= -5.0 and stk["vol_ratio"] >= 1.8:
                if sell_position(s, i, 1.0, "高位放量长阴(跌≥5%且放量)清仓", False, now_str, data, universe):
                    actions.append(f"放量长阴离场{p['name']}")
            elif ret >= 25.0 and cur < stk["ma5"]:
                if sell_position(s, i, 1.0, "浮盈≥25%后跌破MA5移动止盈", False, now_str, data, universe):
                    actions.append(f"MA5移动止盈{p['name']}")

        elif sid == "minimax_institution_hunter":
            # 吊灯移动止损：初始取 -8% 与 -2*ATR 较宽者；盈利后上移至最高价-3*ATR（+15%保本，+25%放宽至-5*ATR）
            init_stop = min(round(p["cost"] * 0.92, 2), round(p["cost"] - 2.0 * stk["atr14"], 2))
            if ret >= 25.0:
                trail = max(p["cost"], round(p["peak_price"] - 5.0 * stk["atr14"], 2))
            elif ret >= 15.0:
                trail = max(p["cost"], round(p["peak_price"] - 3.0 * stk["atr14"], 2))
            else:
                trail = init_stop
            p["stop_price"] = max(float(p.get("stop_price", init_stop)), trail)
            if cur < p["stop_price"]:
                if sell_position(s, i, 1.0, f"触发吊灯移动止损({p['stop_price']})", False, now_str, data, universe):
                    actions.append(f"吊灯止损{p['name']}")
            elif cur < stk["ma20"]:
                if sell_position(s, i, 1.0, "有效跌破MA20无条件止损", False, now_str, data, universe):
                    actions.append(f"破MA20清仓{p['name']}")

        elif sid == "buffett_cash_compound":
            # 长期价值：不因短线波动止损，仅 -20% 基本面重审清仓或估值严重泡沫化分批兑现
            if ret <= -20.0:
                if sell_position(s, i, 1.0, "浮亏达-20%触发空仓视角基本面重审清仓", False, now_str, data, universe):
                    actions.append(f"重审清仓{p['name']}")
            elif stk["per"] >= 30.0 and ret >= 30.0 and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.5, f"估值泡沫化(PE={stk['per']:.1f})分批兑现一半", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"泡沫兑现{p['name']}")

        elif sid == "danbin_time_rose":
            # 长期主义：无视10%-15%个股日常波动（靠账户级-12%/-15%回撤熔断保护），个股仅在估值极度泡沫化兑现
            if stk["per"] >= 65.0 and ret >= 25.0 and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.5, f"动态PE({stk['per']:.1f})突破65极度泡沫化分批兑现", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"泡沫兑现{p['name']}")

        elif sid == "duan_yongping_benfen":
            # 取消机械7%止损：单票浮亏-15%触发归零重审；估值严重泡沫化分批兑现
            if ret <= -15.0:
                if sell_position(s, i, 1.0, "浮亏达-15%触发空仓视角归零重审清仓", False, now_str, data, universe):
                    actions.append(f"归零重审清仓{p['name']}")
            elif stk["per"] >= 38.0 and ret >= 30.0 and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.5, f"估值泡沫化(PE={stk['per']:.1f})兑现一半", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"泡沫兑现{p['name']}")

        elif sid == "space_bunny_anti_crowding":
            if ret <= -15.0:
                if sell_position(s, i, 1.0, "触发-15%硬止损", False, now_str, data, universe):
                    actions.append(f"止损{p['name']}")
            elif stk["turnover"] >= 6.5:
                if sell_position(s, i, 1.0, f"拥挤度极高(换手{stk['turnover']:.2f}%)清仓", False, now_str, data, universe):
                    actions.append(f"高拥挤清仓{p['name']}")
            elif (ret >= 60.0 or stk["turnover"] >= 4.0) and tp_stage < 2 and sellable > 0.0001:
                if sell_position(s, i, 0.5, f"三段止盈二段(浮盈{ret:.1f}%/换手{stk['turnover']:.2f}%)减仓", False, now_str, data, universe):
                    p["tp_stage"] = 2
                    actions.append(f"二段止盈{p['name']}")
            elif ret >= 30.0 and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.33, "三段止盈第一段(+30%减1/3)", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"一段止盈{p['name']}")

        elif sid == "yaoshen_mainline_rotation":
            # 药神铁血风控：跌停必剁 / -20%无脑清仓 / -10%破MA20清仓 / 0-2天闪电纠错 / 高位偏离MA20分批止盈
            ma20_dev = (cur / stk["ma20"] - 1.0) * 100.0 if stk["ma20"] > 0 else 0.0
            if stk["chg_pct"] <= -(stk["limit_pct"] - 1.5):
                if sell_position(s, i, 1.0, "跌停/极端破位无条件止损", False, now_str, data, universe):
                    actions.append(f"跌停止损{p['name']}")
            elif ret <= -20.0:
                if sell_position(s, i, 1.0, "浮亏触及-20%硬红线无脑清仓", False, now_str, data, universe):
                    actions.append(f"硬止损{p['name']}")
            elif ret <= -10.0 and cur < stk["ma20"]:
                if sell_position(s, i, 1.0, "浮亏达-10%且破MA20生命线清仓", False, now_str, data, universe):
                    actions.append(f"破线止损{p['name']}")
            elif 1 <= hold_days <= 3 and (ret <= -4.5 or cur < stk["ma10"]):
                if sell_position(s, i, 1.0, f"0-2天闪电纠错(浮盈{ret:+.1f}%/破MA10一刀切清零)", False, now_str, data, universe):
                    actions.append(f"闪电纠错{p['name']}")
            elif ((ret >= 12.0 and ma20_dev >= 30.0) or (ret >= 18.0 and cur < stk["ma5"])) and sellable > 0.0001:
                if sell_position(s, i, 1.0, f"高位加速止盈撤退(浮盈{ret:+.1f}%/偏离MA20 {ma20_dev:+.1f}%/破MA5)", False, now_str, data, universe):
                    actions.append(f"高位止盈{p['name']}")
            elif ret >= 8.0 and ma20_dev >= 20.0 and tp_stage < 1 and sellable > 0.0001:
                if sell_position(s, i, 0.5, f"高位加速止盈(浮盈{ret:+.1f}%/偏离MA20 +{ma20_dev:.1f}%)，分批兑现50%", False, now_str, data, universe):
                    p["tp_stage"] = 1
                    actions.append(f"分批止盈{p['name']}")

    # 记录本轮被清仓/卖出的股票，禁止同日反手买回
    post_codes = {p["code"] for p in s["positions"]}
    newly_exited = pre_codes - post_codes
    if newly_exited:
        sold_today.update(newly_exited)
    s["sold_today_date"] = today
    s["sold_today_codes"] = sorted(sold_today)

    # C. 13 个策略各自独立的加仓纪律（趋势/动量只加盈利仓，巴菲特/段永平仅在跌10%-15%安全边际加仓）
    if not budget["block_open"]:
        total_w = sum(float(p.get("weight", 0)) for p in s["positions"])
        for p in s["positions"]:
            if int(p.get("add_count", 0)) >= 1 or p.get("buy_date") == today or p.get("last_add_date") == today:
                continue
            stk = enriched.get(p["code"])
            if not stk:
                continue
            cur = stk["price"]
            ret = pnl_pct(p, cur)
            add_w = 0.0
            add_reason = ""

            if sid in ("buffett_cash_compound", "duan_yongping_benfen"):
                pe_ok = (0 < stk["per"] <= (15.0 if sid == "buffett_cash_compound" else 22.0))
                if -15.0 <= ret <= -10.0 and pe_ok:
                    add_w = 0.15
                    add_reason = f"逆向安全边际加仓(较成本回撤{ret:.1f}%，PE={stk['per']:.1f})"
            elif sid == "danbin_time_rose":
                if ret >= 8.0 and cur > stk["ma60"]:
                    add_w = 0.10
                    add_reason = f"顺势确认加仓(浮盈{ret:+.1f}%站稳MA60)"
            elif sid == "space_bunny_anti_crowding":
                if ret >= 10.0 and stk["turnover"] <= 1.2:
                    add_w = 0.05
                    add_reason = f"低拥挤利润加仓(浮盈{ret:+.1f}%，换手{stk['turnover']:.2f}%)"
            elif sid == "deepseek_odds_hunter":
                if ret >= 3.0 and cur > stk["ma5"]:
                    add_w = 0.10
                    add_reason = f"浮盈加仓(浮盈{ret:+.1f}%，绝不摊亏)"
            elif sid == "kimi_right_hunt":
                if ret >= 8.0 and cur >= stk["ma10"]:
                    add_w = 0.10
                    add_reason = f"右侧盈利加仓(浮盈{ret:+.1f}%不破MA10)"
            elif sid == "doubao_volume_price_band":
                if ret >= 10.0 and cur >= stk["ma20"]:
                    add_w = 0.10
                    add_reason = f"波段盈利加仓(浮盈{ret:+.1f}%站稳MA20)"
            elif sid == "yaoshen_mainline_rotation":
                # 药神严禁补亏：仅在浮盈≥+5%、站稳MA5且偏离MA20≤+22%时顺势加仓
                if ret >= 5.0 and cur >= stk["ma5"] and stk["ma20"] > 0 and cur <= stk["ma20"] * 1.22:
                    add_w = 0.10
                    add_reason = f"主线真龙盈利加仓(浮盈{ret:+.1f}%站稳MA5，严禁补亏)"
            else:
                # 潮信红利 / Gemini / 元宝 / GPT-6 / Grok / Minimax：严格只加盈利仓（≥+5%且站稳MA20）
                if ret >= 5.0 and cur >= stk["ma20"]:
                    add_w = 0.10
                    add_reason = f"趋势确认盈利加仓(浮盈{ret:+.1f}%站稳MA20)"

            if add_w > 0:
                if float(p["weight"]) + add_w <= budget["single_cap"] + 1e-6 and total_w + add_w <= budget["cap"] + 1e-6:
                    if buy_position(s, stk, add_w, add_reason, today, now_str, data):
                        total_w += add_w
                        actions.append(f"加仓{p['name']}")
                        break

    # D. 13 个策略各自独立的新开仓规则（严格执行：同日最多新开1仓 + 当日卖出不买回 + 尾盘窗口 + 低频冷却 + 大盘仓位上限）
    held = {p["code"] for p in s["positions"]} | sold_today
    total_w = sum(float(p.get("weight", 0)) for p in s["positions"])
    can_open_new = True
    skip_reason = ""

    if budget["block_open"]:
        can_open_new = False
        skip_reason = budget["note"] or "触发回撤熔断暂停开新仓"
    elif len(s["positions"]) >= budget["max_positions"]:
        can_open_new = False
    elif s.get("last_open_date") == today:
        can_open_new = False
        skip_reason = "今日已新开1仓，按频率纪律不再开第2仓"
    elif sid in TAIL_ONLY_STRATEGIES and not (TAIL_WINDOW_START <= now.time() < TAIL_WINDOW_END):
        can_open_new = False
        skip_reason = "按规则仅在14:20-14:57尾盘确认开新仓"
    elif sid in LOW_FREQ_STRATEGIES and len(s["positions"]) >= 1 and _days_between(s.get("last_open_date"), today) < 3:
        can_open_new = False
        skip_reason = "低频价值冷却期内(间隔<3日)，不扎堆开新仓"

    if can_open_new:
        cands = []
        reason = ""
        strategy_tag = ""

        if sid == "right_trend_main":
            # 潮信红利·右侧趋势：低估大市值个股 OR 红利低波场内ETF，站稳MA20与MA60、低波动
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["price"] > x["ma20"] and x["price"] > x["ma60"]
                and (
                    (x.get("is_etf") and x.get("etf_cat") == "dividend")
                    or (not x.get("is_etf") and 4.0 <= x["per"] <= 16.0 and x["mktcap_yi"] >= 200.0)
                )
            ]
            cands.sort(key=lambda x: (x["atr_pct"], 8.0 if x.get("is_etf") else x["per"]))
            reason = "红利右侧趋势：低估大市值/红利ETF站稳MA20/MA60，ATR最低优先"

        elif sid == "gemini_zero_twin":
            # Gemini·主线铁律：大成交额中军个股 OR 高成交额宽基/科技主线ETF（≥15亿）
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["amount_yi"] >= 15.0
                and x["price"] > x["ma5"]
                and x["price"] > x["ma20"]
                and x["price"] > x["ma60"]
                and x["ma5"] > x["ma10"] > x["ma20"]
                and 0.0 <= x["chg_pct"] <= 5.5
                and (not x.get("is_etf") or x.get("etf_cat") in ("broad", "tech"))
            ]
            cands.sort(key=lambda x: -x["amount_yi"])
            reason = "主线铁律：站稳MA5/20/60且多头排列、涨幅0-5.5%，成交额最大优先(含主线ETF)"

        elif sid == "deepseek_odds_hunter":
            # DeepSeek·赔率猎手：距60日高点回撤≥8%但站回MA5、ret20≤6%、量比≥1.05（个股与场内ETF同台）
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["ret20"] <= 6.0
                and x["price"] <= x["high60"] * 0.92
                and x["price"] >= x["ma5"]
                and x["vol_ratio"] >= 1.05
            ]
            cands.sort(key=lambda x: (-(x["high60"] / x["price"]), x["atr_pct"]))
            reason = "赔率猎手：距60日高点回撤≥8%且站回MA5、量比≥1.05，回撤赔率最高优先(含ETF)"

        elif sid == "hunyuan_mainline_dragon":
            # 元宝·主线擒龙（仅14:20-14:57尾盘开仓）：领涨龙头个股 OR 领涨科技/周期行业ETF
            cands = [
                x for x in pool
                if x["code"] not in held
                and 3.0 <= x["chg_pct"] <= 8.8
                and x["price"] >= x["high60"] * 0.95
                and x["price"] > x["ma60"]
                and (
                    (x.get("is_etf") and x.get("etf_cat") in ("tech", "cycle_cons") and x["amount_yi"] >= 5.0)
                    or (not x.get("is_etf") and x["turnover"] >= 3.0)
                )
            ]
            cands.sort(key=lambda x: -(x["chg_pct"] * x["vol_ratio"]))
            reason = "主线擒龙(尾盘确认)：领涨站稳MA60且贴近60日新高，涨幅×量比最强优先(含行业ETF)"

        elif sid == "kimi_right_hunt":
            # Kimi·右侧猎杀：中盘成长突破个股 OR 科技/宽基突破ETF
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["price"] > x["ma60"]
                and x["ma20"] > x["ma60"]
                and x["price"] >= x["high60"] * 0.93
                and (
                    (x.get("is_etf") and x.get("etf_cat") in ("tech", "broad") and x["amount_yi"] >= 5.0)
                    or (not x.get("is_etf") and 80.0 <= x["mktcap_yi"] <= 600.0)
                )
            ]
            cands.sort(key=lambda x: -(x["ret20"] * x["vol_ratio"]))
            reason = "右侧猎杀：站稳MA60且逼近60日高点，20日涨幅×量比优先(含主线ETF)"

        elif sid == "doubao_volume_price_band":
            # 豆包·量价波段（仅14:20-14:57尾盘开仓）：多头趋势缩量回踩MA20（个股与场内ETF同台）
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
            reason = "量价波段(尾盘确认)：多头趋势缩量回踩MA20(±3.5%内)，贴合度最高优先(含ETF)"

        elif sid == "gpt6_volume_price_timing":
            # GPT-6·量价择时：放量启动（量比≥1.8）、刚站上MA20上方0%-4.5%、站稳MA60（个股与ETF同台）
            cands = [
                x for x in pool
                if x["code"] not in held
                and x.get("bars_count", 0) >= 60
                and x["vol_ratio"] >= 1.8
                and x["ma20"] > 0
                and x["price"] > x["ma60"]
                and 0.0 <= (x["price"] / x["ma20"] - 1.0) <= 0.045
                and x["ret20"] <= 12.0
            ]
            cands.sort(key=lambda x: -x["vol_ratio"])
            reason = "量价择时：站稳MA60且放量刚站上MA20(0~4.5%)，量比最大优先(含ETF)"

        elif sid == "grok_mainline_hunt":
            # Grok·主线猎杀：专攻双创高弹性个股（300/301/688）OR 双创/科技高弹性ETF
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["amount_yi"] >= 3.0
                and x["price"] > x["ma20"]
                and (
                    (x.get("is_etf") and (x["code"].startswith("588") or x["code"] == "159915" or x.get("etf_cat") == "tech"))
                    or (not x.get("is_etf") and x["code"].startswith(("300", "301", "688")))
                )
            ]
            cands.sort(key=lambda x: -(max(x["turnover"], 1.5 if x.get("is_etf") else 0.0) * x["chg_pct"]))
            reason = "主线猎杀：双创/科技高弹性站稳MA20，换手×涨幅最强优先(含双创ETF)"

        elif sid == "minimax_institution_hunter":
            # Minimax·制度猎手：机构控盘慢牛个股 OR 原版指定底仓红利/宽基ETF（收盘>MA20>MA60）
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["price"] > x["ma20"]
                and x["ma20"] > x["ma60"]
                and (
                    (x.get("is_etf") and x.get("etf_cat") in ("dividend", "broad"))
                    or (
                        not x.get("is_etf")
                        and 150.0 <= x["mktcap_yi"] <= 1200.0
                        and 10.0 <= x["per"] <= 35.0
                        and 1.0 <= x["turnover"] <= 3.5
                    )
                )
            ]
            cands.sort(key=lambda x: (x["atr_pct"], -x["ret20"]))
            reason = "制度猎手：机构慢牛/红利宽基ETF(收盘>MA20>MA60)，低波动与稳健涨幅优先"

        elif sid == "buffett_cash_compound":
            # 巴菲特·现金复利：超大盘护城河个股 OR 红利/沪深300/上证50核心宽基ETF
            cands = [
                x for x in pool
                if x["code"] not in held
                and (
                    (x.get("is_etf") and x.get("etf_cat") in ("dividend", "broad") and x["amount_yi"] >= 3.0)
                    or (
                        not x.get("is_etf")
                        and x["mktcap_yi"] >= 800.0
                        and 4.0 <= x["per"] <= 14.0
                        and 0 < x["pb"] <= 2.2
                        and x["turnover"] <= 1.5
                    )
                )
            ]
            cands.sort(key=lambda x: (10.0 if x.get("is_etf") else x["per"] * x["pb"], x["atr_pct"]))
            reason = "现金复利：超大盘护城河/红利宽基ETF，低估稳健优先"

        elif sid == "danbin_time_rose":
            # 但斌·时间的玫瑰：核心成长白马个股 OR 高成交核心宽基/科技消费龙头ETF（站稳MA60）
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["price"] > x["ma60"]
                and (
                    (x.get("is_etf") and x.get("etf_cat") in ("broad", "tech", "cycle_cons") and x["amount_yi"] >= 10.0)
                    or (not x.get("is_etf") and x["mktcap_yi"] >= 400.0 and 16.0 <= x["per"] <= 55.0)
                )
            ]
            cands.sort(key=lambda x: -(x["mktcap_yi"] * x["amount_yi"]))
            reason = "时间的玫瑰：核心白马/龙头宽基科技ETF站稳MA60，规模×流动性优先"

        elif sid == "duan_yongping_benfen":
            # 段永平·本分守正：好生意逆向回调个股 OR 消费/医药/核心宽基ETF逆向回调
            cands = [
                x for x in pool
                if x["code"] not in held
                and x["ret20"] <= 2.5
                and (
                    (x.get("is_etf") and x.get("etf_cat") in ("broad", "cycle_cons") and x["amount_yi"] >= 3.0)
                    or (
                        not x.get("is_etf")
                        and x["mktcap_yi"] >= 300.0
                        and 8.0 <= x["per"] <= 22.0
                        and 1.2 <= x["pb"] <= 4.0
                    )
                )
            ]
            cands.sort(key=lambda x: (x["ret20"], x["turnover"]))
            reason = "本分守正：好生意/核心消费宽基ETF逆向回调，回撤幅度与低换手优先"

        elif sid == "space_bunny_anti_crowding":
            # Space Bunny·逆拥挤：极低拥挤冷门个股 OR 原版首选红利低波/红利价值/有色ETF
            cands = [
                x for x in pool
                if x["code"] not in held
                and (
                    (x.get("is_etf") and x.get("etf_cat") in ("dividend", "cycle_cons") and x["turnover"] <= 1.5)
                    or (
                        not x.get("is_etf")
                        and 0 < x["turnover"] <= 0.8
                        and 0.8 <= x["amount_yi"] <= 8.0
                        and 4.0 <= x["per"] <= 15.0
                        and 0 < x["pb"] <= 1.8
                    )
                )
            ]
            cands.sort(key=lambda x: (x["turnover"] if x["turnover"] > 0 else 0.5, x["atr_pct"]))
            reason = "逆拥挤：极低换手冷门/红利低波ETF，低拥挤优先"

        elif sid == "yaoshen_mainline_rotation":
            # 药神·主线大票右侧轮动：中大市值真龙个股 OR 高流动性科技/宽基/周期主线ETF（≥8亿）
            in_morning_core = dtime(9, 30) <= now.time() <= dtime(11, 0)
            is_extreme_panic = (
                regime_info.get("regime") == "defensive"
                and int(regime_info.get("limit_down_cnt", 0)) >= 35
            )
            # 战法1（主引擎·放量突破新高追击，早盘09:30-11:00核心出击）
            breakout_cands = [
                x for x in pool
                if x["code"] not in held
                and x["amount_yi"] >= 8.0
                and x["ma20"] > 0
                and x["price"] > x["ma20"]
                and x["price"] <= x["ma20"] * 1.25
                and x["ma5"] > x["ma10"] > x["ma20"]
                and x["vol_ratio"] >= 1.3
                and x["price"] >= x["high60"] * 0.96
                and x["chg_pct"] >= (2.0 if x.get("is_etf") else 3.0)
                and (x.get("is_etf") or x["mktcap_yi"] >= 150.0)
            ]
            breakout_cands.sort(key=lambda x: -(x["amount_yi"] * x["vol_ratio"]))

            # 战法2（高盈亏比低吸·主升浪首阴回踩MA5/MA10）
            def _ys_pullback_dev(x):
                d5 = abs(x["price"] / x["ma5"] - 1.0) if x["ma5"] > 0 else 1.0
                d10 = abs(x["price"] / x["ma10"] - 1.0) if x["ma10"] > 0 else 1.0
                return min(d5, d10)

            pullback_cands = [
                x for x in pool
                if x["code"] not in held
                and x["amount_yi"] >= 6.0
                and x["ma20"] > 0
                and x["price"] <= x["ma20"] * 1.25
                and x["ma5"] > x["ma10"] > x["ma20"]
                and x["price"] >= x["high60"] * 0.90
                and -4.5 <= x["chg_pct"] <= -0.5
                and x["vol_ratio"] <= 1.15
                and _ys_pullback_dev(x) <= 0.025
                and (x.get("is_etf") or x["mktcap_yi"] >= 150.0)
            ]
            pullback_cands.sort(key=lambda x: (_ys_pullback_dev(x), -x["amount_yi"]))

            # 战法3（极端冰点深V抄底，仅限系统性流动性恐慌跌停≥35家）
            panic_cands = []
            if is_extreme_panic:
                panic_cands = [
                    x for x in pool
                    if x["code"] not in held
                    and x["amount_yi"] >= 5.0
                    and x["high60"] > 0 and x["ma20"] > 0
                    and 0.70 <= (x["price"] / x["high60"]) <= 0.85
                    and -0.20 <= (x["price"] / x["ma20"] - 1.0) <= -0.10
                    and x["vol_ratio"] >= 2.0
                    and (x.get("is_etf") or x["mktcap_yi"] >= 200.0)
                ]
                panic_cands.sort(key=lambda x: -x["vol_ratio"])

            if is_extreme_panic and panic_cands:
                cands = panic_cands
                reason = "药神冰点深V抄底：流动性恐慌日优质大票/ETF放量承接"
                strategy_tag = "panic"
            elif in_morning_core and breakout_cands:
                cands = breakout_cands
                reason = "药神主引擎(早盘突破)：大票真龙/主线ETF多头放量突破60日新高"
                strategy_tag = "breakout"
            elif pullback_cands:
                cands = pullback_cands
                reason = "药神首阴低吸：主升浪大票/ETF缩量回踩MA5/MA10精准买点"
                strategy_tag = "pullback"
            elif breakout_cands and not s["positions"]:
                cands = breakout_cands
                reason = "药神真龙试仓：大票/主线ETF多头放量突破60日新高"
                strategy_tag = "breakout"

        if cands:
            top_stk = cands[0]
            w = compute_dynamic_entry_weight(sid, top_stk, regime_info, budget, strategy_tag)
            avail_cap = round(budget["cap"] - total_w, 4)
            # 若剩余总仓位空间不足理想首仓、但仍≥最小5%且≥理想首仓一半，自动按剩余预算缩仓买入
            if avail_cap < w and avail_cap >= max(0.05, w * 0.5):
                w = round(avail_cap, 2)
            if total_w + w <= budget["cap"] + 1e-6:
                if buy_position(s, top_stk, w, reason, today, now_str, data):
                    actions.append(f"买入{top_stk['name']}({top_stk['code']} {int(round(w*100))}%)")
            else:
                skip_reason = f"大盘{regime_info['regime_label']}档位总仓上限{int(budget['cap']*100)}%，剩余空间不足本轮不开新仓"

    # E. 药神专属：1:1 同单无缝换股“弃弱切真龙”（仓位已高或有滞涨弱票时，直接卖弱买强）
    if sid == "yaoshen_mainline_rotation" and not budget["block_open"] and s["positions"]:
        held_now = {p["code"] for p in s["positions"]} | sold_today
        strong_dragons = [
            x for x in pool
            if x["code"] not in held_now
            and x["mktcap_yi"] >= 150.0
            and x["amount_yi"] >= 8.0
            and x["ma20"] > 0
            and x["price"] > x["ma20"]
            and x["price"] <= x["ma20"] * 1.25
            and x["ma5"] > x["ma10"] > x["ma20"]
            and x["vol_ratio"] >= 1.3
            and x["price"] >= x["high60"] * 0.96
            and x["chg_pct"] >= 3.0
        ]
        strong_dragons.sort(key=lambda x: -(x["amount_yi"] * x["vol_ratio"]))
        if strong_dragons:
            for i in range(len(s["positions"]) - 1, -1, -1):
                p = s["positions"][i]
                stk_old = enriched.get(p["code"])
                if not stk_old or float(p.get("sellable_weight", 0)) <= 0.0001:
                    continue
                hold_d = _days_between(p.get("buy_date"), today)
                ret_old = pnl_pct(p, stk_old["price"])
                is_weak = (stk_old["price"] < stk_old["ma5"] and ret_old < 5.0) or (hold_d >= 4 and ret_old < 2.0)
                if is_weak:
                    rot_w = round(min(float(p["weight"]), 0.25), 4)
                    if sell_position(s, i, 1.0, f"1:1无缝换股弃弱(滞涨/破MA5)切入{strong_dragons[0]['name']}", True, now_str, data, universe):
                        sold_today.add(p["code"])
                        s["sold_today_codes"] = sorted(sold_today)
                        actions.append(f"换股卖出{p['name']}")
                        if buy_position(s, strong_dragons[0], rot_w, "1:1无缝换股买入更强主线真龙", today, now_str, data):
                            actions.append(f"换股买入{strong_dragons[0]['name']}({strong_dragons[0]['code']})")
                    break

    s["last_review_time"] = f"{today} {now_str}"
    reg_tag = f"大盘:{regime_info['regime_label']}/上限{int(budget['cap']*100)}%"
    if actions:
        s["last_review_result"] = f"全A股扫描({len(universe)}只｜{reg_tag})成交：" + "；".join(actions)
        s["status"] = f"持仓 {len(s['positions'])} 只｜T+1实盘跟踪中"
    else:
        tail_msg = f"（{skip_reason}）" if skip_reason else ""
        if notes:
            tail_msg = f"（{'；'.join(notes)}）" + tail_msg
        s["last_review_result"] = f"全A股扫描({len(universe)}只｜{reg_tag})完成，本轮维持现有仓位，无新增成交。{tail_msg}"
        s["status"] = f"持仓 {len(s['positions'])} 只｜盯盘中" if s["positions"] else f"空仓等待信号{tail_msg}"


def emit_daily_idle_reviews(data: dict, today: str, now_str: str) -> int:
    """每个交易日收盘结算时，为当日无任何买卖操作的策略发一条『日终盯盘』分析到操作栏，
    证明其正常巡检运作，并说明未操作原因（每策略每个交易日最多发 1 条，绝不刷屏）。"""
    emitted = 0
    for s in data.get("strategies", []):
        if s.get("last_action_date") == today or s.get("last_open_date") == today:
            continue
        if s.get("last_review_feed_date") == today:
            continue
        sid = s.get("id", "")
        pos = s.get("positions") or []
        nav = float(s.get("nav", 1.0))
        ret = float(s.get("return_pct", 0.0))
        ret_str = f"{ret:+.2f}%"
        if pos:
            total_pct = int(round(sum(float(p.get("weight", 0)) for p in pos) * 100))
            names = "、".join(f"{p['name']}({int(round(float(p['weight'])*100))}%)" for p in pos)
            if sid in LOW_FREQ_STRATEGIES and _days_between(s.get("last_open_date"), today) < 3:
                reason = "处于低频价值冷却期，持仓均未触及止损/加仓/泡沫兑现线，按纪律稳拿不动"
            else:
                reason = "全市场巡检正常，现有持仓均未触发止损/止盈/加仓条件，按纪律持股观望"
            msg = f"今日无买卖｜持仓{len(pos)}只({names}，总仓{total_pct}%，净值{nav:.4f}/{ret_str})｜{reason}"
        else:
            if sid in TAIL_ONLY_STRATEGIES:
                reason = "全市场巡检正常，14:30-14:57 尾盘窗口未出现合格买点，继续空仓等待"
            else:
                reason = "全市场巡检正常，今日未出现同时满足自身严选标准的标的，严守纪律空仓观望"
            msg = f"今日无买卖｜空仓0%(净值{nav:.4f}/{ret_str})｜{reason}"
        push_feed(data, now_str, s.get("nickname", s["name"]), "review", "日终盯盘", msg)
        s["last_review_feed_date"] = today
        emitted += 1
    if emitted:
        print(f"[INFO] 已向操作栏推送 {emitted} 条『日终盯盘』无操作复盘分析")
    return emitted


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
    etf_snaps = fetch_core_etf_snapshots()
    universe.update(etf_snaps)

    # 法定节假日与大盘点位四源交叉核验（新浪/腾讯/同花顺/东方财富）
    idx_consensus = fetch_multi_source_index_consensus()
    mkt_date = idx_consensus.get("trade_date")
    if mkt_date and mkt_date != today:
        print(f"[INFO] 四源核验最新行情日期为 {mkt_date}，今日 {today} 为休市日，本轮不做任何推演与成交。")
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
        regime_info = fetch_market_regime(universe, idx_consensus)
        held_codes = {p["code"] for s in data["strategies"] for p in s.get("positions", [])}
        enriched = enrich_candidates(universe, held_codes)
        enriched.update(enrich_etf_candidates(etf_snaps))
    else:
        regime_info = {
            "regime": "neutral",
            "regime_label": "休市/结算",
            "source_summary": idx_consensus.get("source_summary", ""),
        }
        enriched = {}

    for s in data["strategies"]:
        if can_trade:
            run_strategy_rules(s, enriched, universe, today, now, data, regime_info)
        else:
            s["last_review_time"] = f"{today} {now_str}"
            s["last_review_result"] = f"{phase}：本轮不成交，仅按真实行情更新持仓净值。"
            if not s.get("positions"):
                s["status"] = "空仓等待信号"
        recalc_strategy(s, universe, enriched, today, is_close)

    if is_close and trade_day_confirmed:
        emit_daily_idle_reviews(data, today, now_str)

    if trade_day_confirmed:
        data["last_trade_date"] = today
    hithink_status = "同花顺官方API已接入" if (_hithink and _hithink.is_configured()) else "四源公开行情(已预置同花顺API接口)"
    data["market_meta"] = {
        "universe_size": len(universe),
        "etf_pool_size": len(etf_snaps),
        "enriched_count": len(enriched),
        "updated_at": f"{today} {now_str}",
        "mode": phase,
        "regime": regime_info.get("regime_label", ""),
        "index_verify": idx_consensus.get("source_summary", ""),
        "data_engine": hithink_status,
    }

    DATA_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")

    # 重新渲染静态 index.html
    tpl = TEMPLATE_FILE.read_text(encoding="utf-8")
    out_html = tpl.replace("__CONTEST_JSON__", json.dumps(data, ensure_ascii=False, separators=(",", ":")))
    OUTPUT_HTML.write_text(out_html, encoding="utf-8")
    print(f"[OK] 已完成全A股({len(universe)}只)推演并生成 {OUTPUT_HTML}")


if __name__ == "__main__":
    main()
