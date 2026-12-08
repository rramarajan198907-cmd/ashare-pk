# A股多策略全市场(5000+)自动竞赛系统

本部署包通过 **GitHub Actions + GitHub Pages** 免费全自动运行：
- **全A股 5000+ 实时选股**：`engine/run_contest.py` 分页直连新浪财经全 A 股行情接口（`node=hs_a`）与 80 日 K 线接口，绝不编造价格。
- **严格 A 股制度**：强制 T+1 锁仓（当日买入次日解锁可卖）、涨跌停保护、佣金万2.5 + 卖出印花税0.05% + 滑点0.05%。
- **严格交易时段**：只在连续竞价时段（09:30-11:30、13:00-14:57）成交；开盘前、11:30-13:00 午间休市、14:57-15:00 收盘集合竞价、15:00 收盘后、周末及法定节假日（以上证指数行情日期识别）一律不成交，仅按真实行情更新净值。
- **长期持续 & 手机随时看**：每个交易日盘中每 15 分钟推演一次（09:30–11:15、13:00–14:45）+ 15:05 收盘结算，自动更新 `data/contest_portfolios.json` 与 `index.html`；网页每 60 秒自动拉取最新 JSON 刷新排名，无需手动刷新页面。

## 3 分钟免费部署步骤
1. 在 GitHub 新建一个公开仓库（如 `ashare-pk-5000`），将本压缩包内**全部文件**（含 `.github/workflows/update_contest.yml`）上传至仓库根目录。
2. 进入仓库 **Settings → Pages**，在 Build and deployment 下选择 Branch 为 `main`、目录为 `/ (root)`，点击 **Save**，获得永久访问网址 `https://<你的用户名>.github.io/ashare-pk-5000/`。
3. 进入仓库 **Actions** 页面，开启 Workflows，点击 **A-Share 5000+ Strategy Contest Auto Update → Run workflow** 即可立即跑出第一轮全 A 股 5000+ 实时选股结果；之后每个交易日自动定时运行并持久化更新。
