# A股停更指标自建监控台（GitHub Pages 动静分离全自动版）

无需任何云服务器，完全免费运行在 GitHub Pages：
- **高频盘中实时刷新（浏览器端）**：打开看板后默认**每 1 分钟**（支持切换 30 秒 / 1 分钟 / 3 分钟 / 5 分钟 / 暂停或点击“立即刷新”）直连腾讯行情与分时接口，实时更新 ETF 折溢价、分时走势、宽基波动率、两市成交额、港股中国 ETF、券商代理、公募基金估值与增量资金情绪得分，彻底摆脱 GitHub Actions `schedule` 定时延迟问题。
- **低频历史与盘后底包（GitHub Actions）**：工作日盘前（09:15）、盘后（16:30）及晚间（20:00）自动拉取 10 年历史 K 线、AKShare（50ETF QVIX 波动率指数 + 沪深两融 + 央行存款等）、基金最新前十大重仓股与盘后份额数据，自动发布为公开 HTTPS 网页和 `data.json` 接口。

## 3 步上线（约 2 分钟）

1. 在 GitHub 新建一个仓库（例如 `a-share-monitor`，**Public 仓库免费无限额使用 Actions 与 Pages**）。
2. 将本压缩包解压后的全部文件（务必包含隐藏目录 `.github/workflows/update_monitor.yml`）上传或 `git push` 到仓库根目录。
3. 打开仓库的 **Settings → Pages → Build and deployment → Source**，选择 **GitHub Actions**。
4. 打开仓库顶部的 **Actions** 标签页，点击 **Auto Update A-Share Proxy Monitor → Run workflow** 首次触发。约 1 分钟后即可在 Pages 提供的 `https://<你的用户名>.github.io/<仓库名>/` 链接查看实时看板，原始 JSON 地址为 `.../data.json`。

## 自定义自选基金

直接编辑仓库里的 `watchlist.json`，填入你关注的公募基金代码、股票仓位与前十大重仓股权重，提交后下次自动刷新立即生效。
