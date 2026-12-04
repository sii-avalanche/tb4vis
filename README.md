# tb4vis — Terminal-Bench 4.1 测评监控看板

面向 **Terminal-Bench 4.1（66 题：CPU 52 / Compose 11 / GPU 3）** 的轻量级监控与模型对比看板，视觉风格与认证体系对齐 AvaVisualizer，支持开发机快速启动并平滑接入公网服务。

## 目录结构

- `server.py`：基于 `aiohttp` + `psycopg[binary,pool]` 的只读聚合服务、冷热缓存、定时刷新与认证中间件
- `index.html`：单文件前端看板（零外部 CDN 依赖，内网可用）
- `taxonomy.json`：从 `harbor-framework/terminal-bench@v4.1.0` 同步的官方 7 大领域分类与全部 66 题元数据
- `sync_taxonomy.py`：官方分类同步工具（支持 GitHub 或本地克隆仓库）
- `.env.example` / `config.example.json`：配置示例

## 核心特性

1. **严格三路白名单聚合**（自动排除 `*_mini-swe-agent`、`combined_*` 等非标准合集）：
   - `terminal_bench_4_1_image` → **CPU（52 题）**，按官方 7 大领域分类细分（可一键开启二级子类）
   - `terminal_bench_4_1_compose` → **Compose（11 题）**，按官方分类细分
   - `terminal_bench_4_1_gpu` → **GPU（3 题）**，独立展示
2. **三路自动合并 & 手动钉选**：
   - 默认按 `(model, run, model_step, collection_version)` 合并三路为一列。同组出现重复路由时另建一列。温度和 `owner` 可用于筛选，有分数的路由按 `sum(score * samples) / sum(samples)` 汇总。
   - 支持在 `config.json` 的 `pinnedModels` 中手动绑定任意 3 个 `run_id`（例如单独重跑 GPU 3 题后替换）。
3. **高效冷热增量缓存**：
   - 后台默认每轮完成后等待 45 秒，再扫描 `all_runs_view`。新出现、未结束、指标变化或缓存超过 600 秒的已结束 run 会批量查询 `rollouts`，并关联 `instances` 取得题目标识。
4. **与 AvaVisualizer 一致的认证与一键跳转**：
   - 默认使用 **PostgreSQL 个人账号登录**，Cookie 格式与 AvaVis `session-seal.ts`（AES-256-GCM）字节级兼容；同域反向代理且共享 `AVAVIS_CONFIG_DIR` 时自动单点免登。
   - 可选开启 **访问口令模式**（设置 `TB4VIS_PASSCODE` + `TB4VIS_SERVICE_POSTGRES_URL`）。
   - 看板默认空白。从左栏选择测评后，点击官方题目名称，可在新标签页打开对应版本的 GitHub 题目说明（`instruction.md`）。
   - 点击单题分数可查看 Trace。默认入口为 `http://118.196.152.186:8702/distillations/<run_id>?db=<db>&instance=<query_id>&q=<搜索词>&trial=<trial_id>`。链接使用该次运行的原始 instance ID，优先打开 trial 1，缺少时打开该题最小的可用 trial。点击 CPU、Compose 或 GPU 的汇总分可打开整次运行。
   - 选中多组测评后，可在「列控制」选择对比基准，查看其余列与该列相差的百分点。分享带有 `cols` 的看板地址可以复现已选列。
   - 对比表的题目列默认宽 320 像素，每个测评列默认宽 180 像素。拖动表头右边缘可单独调宽，双击边缘可恢复默认。浏览器会记住各列宽度，添加、移除或换位时保留已设宽度。

## 运行流程与端口

```mermaid
flowchart LR
    runner["上游测评任务"] -->|写入结果| db[("PostgreSQL · TCP 5432")]
    browser["浏览器"] -->|HTTPS 443| proxy["Caddy 或 Nginx"]
    proxy -->|HTTP 8788| app["server.py · 网页和 API"]
    app -->|只读 SQL| db
    browser -->|点击题目名称| github["GitHub · 官方题目说明"]
    browser -->|点击分数查看 Trace| avavis["AvaVisualizer · 默认 HTTP 8702"]
```

浏览器打开首页后先调用 `GET /api/auth/context`。使用 PostgreSQL 账号登录时，服务通过数据库验证账号，再向浏览器写入会话 Cookie。登录后的页面用 `GET /api/board` 读取内存快照，快照过期时服务会刷新。页面可见且开启自动刷新时会定时拉取，点击「立即刷新」会调用 `POST /api/refresh`。查看 Trace 时，浏览器直接打开 `AVAVIS_BASE_URL` 指向的 AvaVisualizer。

## 在新机器部署

以下命令适用于有 Git、Python 3.12（含 `venv`）和 tmux 的 Linux 主机。前端随 Python 服务一起提供。数据库应已有测评数据，读取账号需要连接目标库并读取 `public.all_runs_view`、`public.rollouts` 和 `public.instances`。

```bash
git clone https://github.com/sii-avalanche/tb4vis.git
cd tb4vis
python3.12 -m venv .venv
.venv/bin/python -m pip install aiohttp 'psycopg[binary,pool]' cryptography
test -f .env || install -m 600 .env.example .env
```

下面是**独立域名、反向代理与看板同机**的 `.env` 示例。将示例主机名替换为自己的域名和数据库地址。`TB4VIS_PUBLIC_ORIGIN` 填写浏览器看到的协议、域名和非默认端口（如有），路径留空。

```dotenv
TB4VIS_HOST=127.0.0.1
TB4VIS_PORT=8788
TB4VIS_PUBLIC_ORIGIN=https://board.example.com
TB4VIS_TRUST_PROXY=1
TB4VIS_ALLOW_INSECURE_HTTP=0
TB4VIS_POSTGRES_URL=postgresql://pg.example.internal:5432/agentrl
TB4VIS_DB_ID=agentrl
AVAVIS_BASE_URL=http://118.196.152.186:8702
TB4VIS_REFRESH_INTERVAL=45
TB4VIS_FINISHED_TTL=600
```

若要在无人登录时也刷新数据，在本机 `.env` 中设置 `TB4VIS_SERVICE_POSTGRES_URL` 为含只读账号凭据的完整 PostgreSQL 连接串。仅配置无凭据的数据库地址时，后台刷新依赖已登录用户的数据库连接。已有带凭据的 `POSTGRES` 环境变量也可以作为数据库来源。

进程已有的同名环境变量优先于 `.env`，修改配置后重启应用生效。使用项目默认的 `config/` 时，服务账号需要能在该目录创建和读取 `session-secret`。更新部署时保留该密钥，已有的登录 Cookie 才能继续使用。

在项目根目录启动后台服务。tmux 会在 SSH 断开后继续运行，主机重启后需重新启动此会话。

```bash
tmux new-session -d -s tb4vis -c "$PWD" 'umask 077; exec .venv/bin/python -u server.py >>tb4vis.log 2>&1'
tmux list-panes -t tb4vis -F '#{pane_pid} #{pane_current_command}'
ss -ltn 'sport = :8788'
curl -fsS http://127.0.0.1:8788/health | python3 -m json.tool
```

### HTTPS 入口

以 Caddy 为例，将看板域名的 DNS 指向入口机器，让该机器接收 TCP 80 和 443。在已运行的 Caddy 的 `/etc/caddy/Caddyfile` 中加入站点并重载。Caddy 会处理证书、HTTP 跳转以及 `X-Forwarded-Proto` 请求头。[Caddy 自动 HTTPS](https://caddyserver.com/docs/automatic-https) · [反向代理请求头](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy#headers)

```caddyfile
board.example.com {
    reverse_proxy 127.0.0.1:8788
}
```

```bash
sudo caddy validate --config /etc/caddy/Caddyfile
sudo systemctl reload caddy
```

代理与应用分机时，将 `TB4VIS_HOST` 设成应用机内网 IP（或 `0.0.0.0`），将 `reverse_proxy` 的目标设成代理可达的应用机地址。网络策略允许代理访问应用 TCP 8788、应用访问数据库 TCP 5432。用户通过 HTTPS 域名登录。

### 部署验收

在下面的命令中替换看板域名。配置了后台只读账号时，`/health` 中应看到 `mock: false`、数据库的 `cached: true`、持续更新的 `fetched_at` 和 `stale_warning: null`。使用个人账号连接时，先登录并打开看板，再检查缓存。

```bash
curl -fsS https://board.example.com/health | python3 -m json.tool
curl -fsS https://board.example.com/api/auth/context | python3 -m json.tool
curl -sS -o /dev/null -w '%{http_code}\n' https://board.example.com/api/board
tail -n 20 tb4vis.log
```

HTTPS 入口的 `credentialsAllowed` 应为 `true`。最后一个 HTTP 请求没有携带会话，预期返回 `401`。用浏览器登录后应看到评测列，日志中应周期性出现 `Refreshed db=...`。若首页正常但数据没有更新，先检查数据库网络、读取权限及日志中的刷新错误。

在无数据库配置的新克隆中，可先用 `TB4VIS_MOCK=1 .venv/bin/python server.py` 启动本机预览，通过 `http://127.0.0.1:8788` 访问。此时使用模板默认的回环监听，并将公网 Origin 留空。

### 复用 AvaVisualizer 的域名和登录

将 `tb4vis` 挂载在现有 AvaVisualizer 同一 HTTPS 站点的 `/tb4vis/` 路径下，在 `.env` 中设置以下值。两者需共享数据库 ID 与会话密钥。

```bash
AVAVIS_CONFIG_DIR=/path/to/AvaVisualizer/config
AVAVIS_BASE_URL=https://your-avavis-host.example
TB4VIS_PUBLIC_ORIGIN=https://your-avavis-host.example
TB4VIS_TRUST_PROXY=1
```

在该站点现有的 TLS `server` 块中加入以下 Nginx 配置。结尾的斜杠使上游收到 `/health`、`/api/board` 等应用原始路径。

```nginx
location = /tb4vis {
    return 301 /tb4vis/;
}
location /tb4vis/ {
    proxy_pass http://127.0.0.1:8788/;
    proxy_set_header Host $host;
    proxy_set_header Origin $http_origin;
    proxy_set_header X-Forwarded-Proto https;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
}
```

同域共享 `AVAVIS_CONFIG_DIR`（同一份 `databases.json` 与 `session-secret`）后，在 AvaVis 登录后直接打开 `/tb4vis/` 自动免登，点击单元格跳回 AvaVis 查看单题 Trace 也完全无缝。

## 更新官方分类

仓库已包含 `taxonomy.json`。需要重新同步时，在项目虚拟环境中安装 PyYAML 后执行同步脚本。

```bash
.venv/bin/python -m pip install PyYAML
.venv/bin/python sync_taxonomy.py --branch v4.1.0
# 或从本地仓库同步：
.venv/bin/python sync_taxonomy.py --repo /path/to/terminal-bench
```
