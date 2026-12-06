# 地图瓦片缓存预热面板

旧 Redis 节点换机后，值班员用**旧库快照**为新库补热。Flask 网页内置快照（瓦片编号 / 源站路径 / 原到期时刻），预热期间仍可在网页查缓存、写入新版路径、让某块瓦片失效。

## 启动

```bash
docker compose up --build -d
# 网页 http://127.0.0.1:8080
```

* `web`：Flask + gunicorn，内置 `app/data/snapshot.json`
* `redis`：新库 `redis:7.2-alpine`，仅作缓存（不持久化，见下方“待补项”）
* Redis 只在 `127.0.0.1:6379` 暴露给宿主机，容器内通过 `redis://redis:6379/0` 互联

停止 / 清空：`docker compose down`（新库无持久化，清空后再点一次预热即可，快照始终可用）。

## 规则（与服务实现一致）

| 场景 | 预热动作 |
| --- | --- |
| 新库无该键，且原到期时刻未到 | 写入源站路径，`EXPIREAT` 到**原到期时刻**（不按预热时间重算） |
| 新库已有该键 | 跳过，显示“已存在”；若当前路径与快照不同会标出 |
| 原到期时刻已过 | 跳过，不补写 |
| 快照后网页写入/失效过 | **永不回写旧路径**，即使之后未命中 |

“快照后操作过”用 Redis 元数据里的 `touched` 标记实现，由页面写入/失效的 Lua 脚本原子设置；预热脚本先看标记再看键值，所以并发写入不会被旧值覆盖，键过期或被淘汰后也不会“复活”旧路径。

## 页面

* `/` 瓦片面板：状态、当前值、剩余 TTL、最近操作；每行可“写入新版路径 / 失效”
* `/runs` 预热记录、`/runs/<id>` 逐项结果（已恢复 / 已存在 / 已过期 / 快照后操作 / 写入失败）与跳过原因
* 预热在后台线程执行，逐项**即时落盘**到 Redis；中断/回包丢失后，记录页仍能看到已处理的项，直接再点一次“开始预热（或重试）”即可
* `/healthz`、`/tiles/<id>/status` 供健康检查与轮询

单飞（single-flight）：Redis 锁 + 心跳防重入，锁超时后可由新任务接管，旧任务发现锁被接管会立即停写。

## 测试

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
REDIS_SERVER_BIN=$(command -v redis-server) pytest -q
```

测试会拉起真实 Redis 实例（非 mock），覆盖恢复/跳过规则、TTL 栈锚定原到期时刻、失效后重试、部分中断后重试、并发写不覆盖、单飞锁。

## 配置项（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | 新库地址 |
| `SNAPSHOT_PATH` | 内置 `app/data/snapshot.json` | 换成真快照时挂载文件 |
| `TILE_KEY_PREFIX` | `tile:` | 与业务读缓存键保持一致 |
| `DEFAULT_WRITE_TTL_SECONDS` | `3600` | 页面写入默认 TTL |
| `SECRET_KEY` | `change-me`（compose 内） | Flash 会话签名，生产必改 |

快照格式见 `app/data/snapshot.json`：`snapshot_id`、`snapshot_at`（带时区）、`tiles[]`（`tile_id` / `source_path` / `original_expiry`）。启动时严格校验，坏快照直接拒绝启动。
