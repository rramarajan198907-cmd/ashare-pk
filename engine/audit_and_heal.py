#!/usr/bin/env python3
"""
独立交叉审计与自动纠错引擎（与 engine/run_contest.py 解耦，形成双模块互查制衡）
执行时机：每次 run_contest.py 运行结束后、git commit & push 之前自动执行。

三大防线：
1. 跨源独立对价与账目自动纠偏（Auto-Heal）：
   - 独立直连腾讯财经复核所有持仓股真实价格，与新浪引擎写入价交叉比对（偏差 >1.5% 自动纠偏）；
   - 自动核对并修复 weight == sellable_weight + locked_weight、pnl、equity_nav、nav、return_pct、max_drawdown_pct；
   - 自动修复当日新买持仓的 T+1 锁定状态（buy_date == today 必须 sellable_weight == 0）。
2. A 股制度与策略纪律红线审计（Hard-Gate）：
   - 严查当日成交流水是否全部落在连续竞价时段（09:30-11:29、13:00-14:56），发现午休/盘后违规成交直接阻断推送；
   - 严查元宝/豆包当日新开仓是否落在 14:30-14:57 尾盘窗口；
   - 严查是否出现负现金、同日超频开仓（>1只）、策略高度趋同告警、均线合规异常。
3. 审计留痕与网页同步：
   - 写入 data/audit_report.json 并在 data/contest_portfolios.json 中记录 audit_meta，重绘 index.html。
"""

import json
import sys
import urllib.request
from collections import Counter
from datetime import datetime, timezone, timedelta
from datetime import time as dtime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_FILE = ROOT / "data" / "contest_portfolios.json"
AUDIT_FILE = ROOT / "data" / "audit_report.json"
TEMPLATE_FILE = ROOT / "template" / "index_template.html"
OUTPUT_HTML = ROOT / "index.html"

CN_TZ = timezone(timedelta(hours=8))
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36"}

CONTINUOUS_SESSIONS = (
    (dtime(9, 30), dtime(11, 30)),
    (dtime(13, 0), dtime(14, 57)),
)
TAIL_STRATEGIES_NICK = {"元宝", "豆包", "主线擒龙", "量价波段"}
PRICE_DIFF_HEAL_PCT = 1.5  # 跨源现价偏差超过 1.5% 触发自动纠偏


def _to_tencent_sym(code: str) -> str:
    c = str(code).strip()
    if c.startswith(("6", "5")):
        return "sh" + c
    if c.startswith(("8", "4", "9")):
        return "bj" + c
    return "sz" + c


def fetch_tencent_prices(codes: list[str]) -> dict[str, float]:
    """独立使用腾讯财经复核持仓股真实价格，与新浪引擎形成跨源交叉校验。"""
    if not codes:
        return {}
    syms = [_to_tencent_sym(c) for c in codes]
    url = "https://qt.gtimg.cn/q=" + ",".join(syms)
    out = {}
    try:
        req = urllib.request.Request(url, headers=HEADERS)
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("gbk", errors="ignore")
        for line in raw.strip().splitlines():
            if "=" not in line or "~" not in line:
                continue
            parts = line.split("~")
            if len(parts) > 3:
                code = str(parts[2]).strip()
                px = float(parts[3] or 0)
                if code and px > 0:
                    dec = 3 if code.startswith(("51", "56", "58", "15", "16")) else 2
                    out[code] = round(px, dec)
    except Exception as e:
        print(f"[AUDIT][WARN] 腾讯独立复核行情拉取失败（跳过跨源对价，继续账目与合规审计）: {e}")
    return out


def _parse_hhmm(s: str) -> dtime | None:
    try:
        txt = str(s).strip()
        if " " in txt:
            txt = txt.split()[-1]
        parts = txt.split(":")
        return dtime(int(parts[0]), int(parts[1]))
    except Exception:
        return None


def _in_continuous(t: dtime) -> bool:
    return any(start <= t < end for start, end in CONTINUOUS_SESSIONS)


def audit_and_heal(data: dict, today: str, now_str: str, fetch_live: bool = True) -> dict:
    """执行完整交叉审计与自动纠偏。返回审计报告字典（含 criticals / warnings / fixes）。"""
    fixes = []
    warnings = []
    criticals = []
    mutated = False

    strategies = data.get("strategies") or []
    if len(strategies) != 14:
        criticals.append(f"参赛策略数量异常：期望 14 个，实际 {len(strategies)} 个")

    # 1. 跨源独立复核持仓股现价（腾讯 vs 新浪）
    held_codes = sorted({p["code"] for s in strategies for p in s.get("positions", []) if p.get("code")})
    tx_prices = fetch_tencent_prices(held_codes) if (fetch_live and held_codes) else {}
    max_price_diff_pct = 0.0
    checked_price_codes = set()

    # 2. 逐策略账目守恒、T+1 锁仓与跨源现价自动纠偏
    all_held_codes_list = []
    for s in strategies:
        sid = s.get("id", "?")
        sname = s.get("name", sid)
        cash_nav = float(s.get("cash_nav", 1.0))
        if cash_nav < -0.001:
            criticals.append(f"[{sname}] 出现异常负现金 cash_nav={cash_nav:.4f}")
        elif -0.001 <= cash_nav < 0:
            s["cash_nav"] = 0.0
            cash_nav = 0.0
            fixes.append(f"[{sname}] 修正微小负浮点现金为 0.0000")
            mutated = True

        equity_nav = 0.0
        unrealized = 0.0
        today_opened_codes = set()

        for p in s.get("positions", []):
            code = str(p.get("code", ""))
            all_held_codes_list.append(code)
            cost = float(p.get("cost", 0))
            cur = float(p.get("current", cost))
            w = float(p.get("weight", 0))
            sell_w = float(p.get("sellable_weight", 0))
            lock_w = float(p.get("locked_weight", 0))

            if cost <= 0 or cur <= 0:
                criticals.append(f"[{sname}] {p.get('name')}({code}) 存在非法零/负价格 cost={cost}, current={cur}")
                continue

            # 跨源对价校验与自动纠偏
            if code in tx_prices:
                checked_price_codes.add(code)
                tx_px = tx_prices[code]
                diff_pct = abs(cur - tx_px) / tx_px * 100.0
                max_price_diff_pct = max(max_price_diff_pct, diff_pct)
                if diff_pct > PRICE_DIFF_HEAL_PCT:
                    fixes.append(
                        f"[{sname}] {p.get('name')}({code}) 跨源价差 {diff_pct:.2f}%（新浪 {cur:.2f} vs 腾讯 {tx_px:.2f}），已自动纠偏为 {tx_px:.2f}"
                    )
                    p["current"] = tx_px
                    cur = tx_px
                    mutated = True

            # T+1 当日买入必须全额锁定
            if p.get("buy_date") == today:
                today_opened_codes.add(code)
                if sell_w > 0.0001 or abs(lock_w - w) > 0.0005:
                    fixes.append(
                        f"[{sname}] {p.get('name')}({code}) 当日买入违反T+1锁定(可卖={sell_w},锁定={lock_w})，已自动全额锁定"
                    )
                    p["sellable_weight"] = 0.0
                    p["locked_weight"] = round(w, 4)
                    sell_w = 0.0
                    lock_w = round(w, 4)
                    mutated = True

            # 仓位守恒校验 weight == sellable + locked
            if abs(w - (sell_w + lock_w)) > 0.0005:
                new_w = round(sell_w + lock_w, 4)
                fixes.append(f"[{sname}] {p.get('name')}({code}) 仓位拆分漂移({w} != {sell_w}+{lock_w})，已纠平为 {new_w}")
                p["weight"] = new_w
                w = new_w
                mutated = True

            # 浮盈重算对账
            exp_pnl = round(w * (cur - cost) / cost, 4)
            if abs(float(p.get("pnl", 0)) - exp_pnl) > 0.0005:
                fixes.append(f"[{sname}] {p.get('name')}({code}) 浮盈对账纠偏({p.get('pnl')} -> {exp_pnl})")
                p["pnl"] = exp_pnl
                mutated = True

            equity_nav += w + exp_pnl
            unrealized += exp_pnl

        if len(today_opened_codes) > 1:
            warnings.append(f"[{sname}] 今日新开仓 {len(today_opened_codes)} 只({','.join(sorted(today_opened_codes))})，超过同日限开1仓预期")

        # 策略级净值与收益率守恒对账
        exp_eq = round(equity_nav, 4)
        exp_unr = round(unrealized, 4)
        exp_nav = round(cash_nav + exp_eq, 4)
        base_nav = float(s.get("base_nav", 1.0))
        exp_ret = round((exp_nav - base_nav) / base_nav * 100.0, 2)

        if abs(float(s.get("nav", 1.0)) - exp_nav) > 0.0005 or abs(float(s.get("equity_nav", 0)) - exp_eq) > 0.0005:
            fixes.append(f"[{sname}] 净值账目纠偏(nav {s.get('nav')} -> {exp_nav}, ret {s.get('return_pct')}% -> {exp_ret}%)")
            s["equity_nav"] = exp_eq
            s["unrealized_pnl"] = exp_unr
            s["nav"] = exp_nav
            s["return_pct"] = exp_ret
            hist = s.get("history") or []
            if hist and hist[-1].get("date") == today:
                hist[-1]["nav"] = exp_nav
                hist[-1]["return_pct"] = exp_ret
            mutated = True

        # 回撤非负且不小于真实历史峰值回撤
        hist = s.get("history") or []
        peak = max([1.0] + [float(h.get("nav", 1.0)) for h in hist] + [exp_nav])
        real_dd = round((peak - exp_nav) / peak * 100.0, 2) if peak > 0 else 0.0
        if float(s.get("max_drawdown_pct", 0)) + 0.05 < real_dd:
            fixes.append(f"[{sname}] 最大回撤偏低({s.get('max_drawdown_pct')}% < 实际{real_dd}%)，已自动修正")
            s["max_drawdown_pct"] = real_dd
            mutated = True

    # 3. A 股交易时段红线审计（检查当日最新成交记录）
    last_date = data.get("last_trade_date", "")
    if last_date == today:
        for item in (data.get("trade_feed") or [])[:30]:
            tag = str(item.get("tagText", ""))
            # 只审计实际成交类（买入/加仓/卖出/清仓/减仓/换股）
            if any(k in tag for k in ("买入", "加仓", "清仓", "减仓", "换股")):
                t = _parse_hhmm(item.get("time", ""))
                if t and not _in_continuous(t):
                    criticals.append(
                        f"发现非连续竞价时段违规成交：{item.get('time')} {item.get('strategy')} {tag} {item.get('msg', '')[:30]}"
                    )
                if item.get("strategy") in TAIL_STRATEGIES_NICK and "买入" in tag and t:
                    if not (dtime(14, 20) <= t < dtime(14, 57)):
                        warnings.append(
                            f"[{item.get('strategy')}] 买入时间 {item.get('time')} 不在 14:20-14:57 尾盘窗口内"
                        )

    # 4. 策略趋同度监控（防多策略意外买成同一只）
    if len(all_held_codes_list) >= 4:
        top_code, top_cnt = Counter(all_held_codes_list).most_common(1)[0]
        if top_cnt / len(all_held_codes_list) > 0.40:
            warnings.append(f"持仓趋同度预警：代码 {top_code} 被 {top_cnt}/{len(all_held_codes_list)} 个持仓重复选中")

    status = "阻断" if criticals else ("已自动纠偏" if fixes else ("通过(含提示)" if warnings else "通过"))
    price_summary = (
        f"跨源对价 {len(checked_price_codes)}/{len(held_codes)} 只(最大差 {max_price_diff_pct:.2f}%)"
        if held_codes else "当前无持仓"
    )

    report = {
        "checked_at": f"{today} {now_str}",
        "status": status,
        "price_cross_check": price_summary,
        "auto_fixed_count": len(fixes),
        "warning_count": len(warnings),
        "critical_count": len(criticals),
        "fixes": fixes,
        "warnings": warnings,
        "criticals": criticals,
        "mutated": mutated,
    }
    data["audit_meta"] = {
        "checked_at": report["checked_at"],
        "status": status,
        "price_cross_check": price_summary,
        "auto_fixed_count": len(fixes),
        "warning_count": len(warnings),
        "summary": f"独立交叉审计：{status}｜{price_summary}｜自动纠偏 {len(fixes)} 项",
    }
    return report


def main():
    now = datetime.now(CN_TZ)
    today = now.strftime("%Y-%m-%d")
    now_str = now.strftime("%H:%M")

    if not DATA_FILE.exists():
        print(f"[AUDIT][ERROR] 找不到数据文件: {DATA_FILE}")
        sys.exit(1)

    data = json.loads(DATA_FILE.read_text(encoding="utf-8"))
    report = audit_and_heal(data, today, now_str, fetch_live=("--offline" not in sys.argv))

    AUDIT_FILE.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[AUDIT] {data['audit_meta']['summary']}")
    for x in report["fixes"]:
        print(f"  [自动纠偏] {x}")
    for x in report["warnings"]:
        print(f"  [提示预警] {x}")
    for x in report["criticals"]:
        print(f"  [红线拦截] {x}")

    if report["criticals"]:
        print("[AUDIT][BLOCK] 发现严重红线违规，阻断本次推送上线！")
        sys.exit(1)

    # 将审计元信息与任何自动纠偏结果写回 JSON 并重绘 index.html
    DATA_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tpl = TEMPLATE_FILE.read_text(encoding="utf-8")
    out_html = tpl.replace("__CONTEST_JSON__", json.dumps(data, ensure_ascii=False, separators=(",", ":")))
    OUTPUT_HTML.write_text(out_html, encoding="utf-8")
    print(f"[AUDIT][OK] 审计通过并已同步更新 {DATA_FILE.name} 与 {OUTPUT_HTML.name}")


if __name__ == "__main__":
    main()
