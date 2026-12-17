#!/usr/bin/env python3
"""
同花顺官方开源金融数据服务（Hithink-Tech-Org/Financial-API / 扶摇数据服务）即插即用适配层
- 仓库：https://github.com/Hithink-Tech-Org/Financial-API
- 鉴权：读取环境变量 HITHINK_FINANCE_API_KEY（或 GitHub Actions Secret 同名变量）
- 容错：未配置 Key 或额度/网络异常时，静默返回 None，由主引擎无缝回退至四源公开接口，绝不中断运行。
"""

import json
import os
import urllib.request

DEFAULT_BASE_URL = os.environ.get("HITHINK_FINANCE_BASE_URL", "https://fuyao.aicubes.cn/api/v1").rstrip("/")


def is_configured() -> bool:
    return bool(os.environ.get("HITHINK_FINANCE_API_KEY", "").strip())


def _to_thscode(code: str) -> str:
    c = str(code).strip()
    if "." in c:
        return c.upper()
    if c.startswith(("6", "5")):
        return f"{c}.SH"
    if c.startswith(("8", "4", "9")):
        return f"{c}.BJ"
    return f"{c}.SZ"


def fetch_prices_snapshot(codes: list[str], timeout: int = 10) -> dict[str, dict] | None:
    """调用同花顺 Financial-API 批量获取实时行情快照（支持 A 股、指数与场内 ETF）。
    未配置 API Key 时直接返回 None。"""
    api_key = os.environ.get("HITHINK_FINANCE_API_KEY", "").strip()
    if not api_key or not codes:
        return None
    thscodes = ",".join(_to_thscode(c) for c in codes)
    url = f"{DEFAULT_BASE_URL}/prices/snapshot?thscodes={thscodes}"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "X-API-Key": api_key,
        "Accept": "application/json",
        "User-Agent": "ashare-pk-5000/1.0",
    }
    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8", errors="ignore"))
        rows = payload.get("data") if isinstance(payload, dict) else payload
        if isinstance(rows, dict):
            rows = rows.get("items") or rows.get("records") or list(rows.values())
        if not isinstance(rows, list):
            return None
        out = {}
        for r in rows:
            if not isinstance(r, dict):
                continue
            raw_code = str(r.get("thscode") or r.get("code") or r.get("symbol") or "").split(".")[0].strip()
            px = float(r.get("latest") or r.get("price") or r.get("close") or 0)
            if len(raw_code) == 6 and px > 0:
                out[raw_code] = {
                    "price": round(px, 3 if raw_code.startswith(("51", "56", "58", "15", "16")) else 2),
                    "chg_pct": round(float(r.get("changeRatio") or r.get("chg_pct") or 0), 2),
                    "amount_yi": round(float(r.get("amount") or 0) / 1e8, 2),
                    "date": str(r.get("tradeDate") or r.get("date") or "")[:10],
                }
        return out or None
    except Exception as e:
        print(f"[WARN] 同花顺 Financial-API 快照调用失败，自动回退公开行情源: {e}")
        return None
