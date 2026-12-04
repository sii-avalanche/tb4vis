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
   - 默认按 `(model, run, model_step, collection_version)` 合并 3 个 `run_id` 为一列，区分不同温度（`sampling_params->>'temperature'`）与 `owner`，加权总分严格对齐 `sum(score * samples) / sum(samples)`。
   - 支持在 `config.json` 的 `pinnedModels` 中手动绑定任意 3 个 `run_id`（例如单独重跑 GPU 3 题后替换）。
3. **高效冷热增量缓存**：
   - 后台每 45s 只扫描 `all_runs_view` 检查变更指纹；仅对新出现、`running` 或指标变化的 `run_id` 查询 `rollouts`，绝不读取 `traces` / `messages` 大文本。
4. **与 AvaVisualizer 一致的认证与一键跳转**：
   - 默认使用 **PostgreSQL 个人账号登录**，Cookie 格式与 AvaVis `session-seal.ts`（AES-256-GCM）字节级兼容；同域反向代理且共享 `AVAVIS_CONFIG_DIR` 时自动单点免登。
   - 可选开启 **访问口令模式**（设置 `TB4VIS_PASSCODE` + `TB4VIS_SERVICE_POSTGRES_URL`）。
   - 点击任意题目单元格直接跳转到 `${AVAVIS_BASE_URL}/benchmarks/<run_id>?db=<db>&instance=<query_id>` 查看单题 Trace。

## 开发机快速启动

```bash
cd /root/tb4vis

# 1. 复制配置模板并填写真实数据库地址 / AvaVis 地址
cp .env.example .env
chmod 600 .env
# 编辑 .env，配置 AVAVIS_CONFIG_DIR 或 TB4VIS_POSTGRES_URL，以及 AVAVIS_BASE_URL

# 2. 启动服务（默认监听 http://127.0.0.1:8788）
python3 server.py
```

如需在无数据库环境下先预览 UI 效果：

```bash
TB4VIS_MOCK=1 python3 /root/tb4vis/server.py
```

## 接入公网服务（Nginx 同域部署推荐）

将 `tb4vis` 挂载在现有 AvaVisualizer 同一域名的 `/tb4vis/` 路径下，并在 `.env` 中设置：

```bash
AVAVIS_CONFIG_DIR=/path/to/AvaVisualizer/config
AVAVIS_BASE_URL=https://your-avavis-host.example
TB4VIS_PUBLIC_ORIGIN=https://your-avavis-host.example
TB4VIS_TRUST_PROXY=1
```

Nginx 配置示例：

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

```bash
python3 /root/tb4vis/sync_taxonomy.py --branch v4.1.0
# 或从本地仓库同步：
python3 /root/tb4vis/sync_taxonomy.py --repo /path/to/terminal-bench
```
