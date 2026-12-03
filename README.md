# A股停更指标自建监控台（GitHub Actions + GitHub Pages 全自动版）

无需任何云服务器，完全免费运行在 GitHub 云端：交易时段每 10 分钟自动采集最新数据，盘后自动拉取 AKShare（50ETF QVIX 波动率指数 + 沪深两融），自动发布为公开 HTTPS 网页和 `data.json` 接口。

## 3 步上线（约 2 分钟）

1. 在 GitHub 新建一个仓库（例如 `a-share-monitor`，**Public 仓库免费无限额使用 Actions 与 Pages**）。
2. 将本压缩包解压后的全部文件（务必包含隐藏目录 `.github/workflows/update_monitor.yml`）上传或 `git push` 到仓库根目录。
3. 打开仓库的 **Settings → Pages → Build and deployment → Source**，选择 **GitHub Actions**。
4. 打开仓库顶部的 **Actions** 标签页，点击 **Auto Update A-Share Proxy Monitor → Run workflow** 首次触发。约 1 分钟后即可在 Pages 提供的 `https://<你的用户名>.github.io/<仓库名>/` 链接查看实时看板，原始 JSON 地址为 `.../data.json`。

## 自定义自选基金

直接编辑仓库里的 `watchlist.json`，填入你关注的公募基金代码、股票仓位与前十大重仓股权重，提交后下次自动刷新立即生效。
