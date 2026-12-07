# 装机镜像下载网关（FastAPI + 双 HTTP 上游 Range 取块 + 原地更新）

装机端提交镜像清单（镜像路径、总长度、块大小、各块 SHA-256、起读偏移），网关从
**两个 HTTP 上游**按 `Range` 取块：**整块 SHA-256 验过之后**才把请求范围内的字节
发给装机端。一路断流、挂起或给了错块就立即换另一路；两路各有坏块时可互相补齐；
同一当前块两路都失败时，响应在块边界截断，装机端凭清单长度识别"下载未完"，
用**原清单 + 新偏移**续读。镜像边验边发，网关正文缓冲只占一个块，不随镜像大小增长；
装机端断开后网关取消在途回源。

装机盘放不下第二份镜像时，改用 **`POST /v1/update` 原地更新**：提交同一格式的目标
清单，网关在**挂载的同尺寸镜像文件**上分块改写——原位已正确的块跳过；目标内容在
盘上别处就从盘上复制；几块互相占位置（环）时**最多暂存一块**到内存解环；只有盘上
完全没有的内容才走双上游回源；每块**写入前**先按目标摘要核对。两路都取不到所需块
则报"未完成"并指出该块（已写好的块保留），同一清单重试时按盘上现状续作。

配套的 `upstream/` 是一个可通过管理 API 注入 **断流（drop）/挂起（stall）/错块
（corrupt）/500（error）/限速** 的本地模拟上游；`docker-compose.yml` 一键启动
`gateway + upstream-a + upstream-b`，`scripts/selftest.py` 是 75 项端到端 API 自测。

---

## 1. 快速开始（Docker Compose）

```bash
# 0. 生成模拟装机盘（原地更新的目标文件；会创建 fixtures/target/disk.img）
python3 scripts/prepare_target.py            # 默认 mixed 场景，可用 --scenario 换

# 1. 构建并启动三个服务（首次会拉 python:3.11-slim 并 pip 安装依赖）
docker compose up --build

# 方式 A：在容器网络内跑自测（推荐，与交付环境一致）
docker compose --profile test run --rm selftest

# 方式 B：在宿主机跑自测（需要 python3，仅用标准库）
python3 scripts/selftest.py
# 或
bash scripts/run_selftest.sh
```

端口：

| 服务 | 地址 | 说明 |
|---|---|---|
| gateway | http://127.0.0.1:8000 | `POST /v1/download`、`POST /v1/update` |
| upstream-a | http://127.0.0.1:8081 | 镜像 `GET /images/demo.img`，故障管理 `/admin/*` |
| upstream-b | http://127.0.0.1:8082 | 同上 |

自测默认打到上述宿主机端口；脚本参数可覆盖：

```bash
python3 scripts/selftest.py \
  --gateway http://127.0.0.1:8000 \
  --upstream-a http://127.0.0.1:8081 \
  --upstream-b http://127.0.0.1:8082 \
  --target-file fixtures/target/disk.img
```

模拟上游启动时自动生成确定性夹具 `demo.img`（默认 16 MiB，64 × 256 KiB 块，
两个上游字节完全一致），清单可从 `GET http://127.0.0.1:8081/admin/manifest` 获取。

重置故障：

```bash
curl -X POST http://127.0.0.1:8081/admin/faults/reset
curl -X POST http://127.0.0.1:8082/admin/faults/reset
curl -X POST http://127.0.0.1:8081/admin/config -H 'Content-Type: application/json' \
  -d '{"throttle_bytes_per_sec": 0}'
```

---

## 2. 装机端 API 契约

### 2.1 发起下载：`POST /v1/download`

请求体（JSON）：

```json
{
  "image_path": "demo.img",
  "total_size": 16777216,
  "block_size": 262144,
  "sha256_blocks": ["<block0 sha256>", "...", "<block63 sha256>"],
  "offset": 0
}
```

| 字段 | 说明 |
|---|---|
| `image_path` | 镜像路径，**相对上游镜像根**（网关请求 `{upstream}/images/{image_path}`）；禁止绝对路径、`..`、反斜杠 |
| `total_size` | 镜像总长度（字节），`> 0` |
| `block_size` | 块大小（字节）；`sha256_blocks[i]` 对应区间 `[i*block_size, min((i+1)*block_size,total_size))` 的 SHA-256 |
| `sha256_blocks` | 每块 64 位十六进制 SHA-256，条数必须等于 `ceil(total_size/block_size)`（大小写均可） |
| `offset` | 起读偏移，默认 0，**不必块对齐**；必须 `< total_size` |

也接受别名字段 `image` 代替 `image_path`。

成功响应：

- `200 OK`，`Content-Type: application/octet-stream`，**chunked 帧**；
- 正文恰为镜像字节区间 `[offset, total_size)`，逐块先验后发；
- 响应头：`X-Session-Id`、`X-Block-Size`、`X-Total-Size`、`X-Start-Offset`、
  `X-Expected-Bytes = total_size - offset`。

> 为什么不用 `Content-Length`：块失败时流需要在中途干净结束。网关采用 chunked，
> 装机端用清单里的 `total_size - offset`（即 `X-Expected-Bytes`）判定是否收全；
> 这与"客户端持有原始清单"的续读模型一致。

清单非法时返回 `400`（语义校验）或 `422`（Pydantic 类型/约束），JSON 形如：

```json
{"error": {"code": "invalid_manifest", "message": "sha256_blocks has 63 entries ... requires 64 blocks"}}
```

### 2.2 会话状态：`GET /v1/sessions/{session_id}`

```json
{
  "session_id": "sess_...",
  "state": "failed",            // created | streaming | completed | failed | canceled
  "start_offset": 2621440,
  "bytes_delivered": 2621440,
  "next_offset": 2621440,
  "resume_offset": 2621440,
  "failed_block": 10,
  "error": {
    "code": "block_unavailable",
    "block": 10,
    "resume_offset": 2621440,
    "failures": [
      {"block": 10, "source": "a", "ok": false, "kind": "bad_sha256", "detail": "..."},
      {"block": 10, "source": "b", "ok": false, "kind": "bad_sha256", "detail": "..."}
    ]
  },
  "block_sources": {"0": "a", "1": "b", "...": "..."}
}
```

### 2.3 显式会话流程（可选）

- `POST /v1/sessions`：同样的清单体，返回 `201` 会话 JSON（不发字节）；
- `GET /v1/sessions/{id}/stream`：按会话创建时的 `offset` 流式下载。

`POST /v1/download` 内部即"建会话 + 流式"，并通过 `X-Session-Id` 回传会话 ID，
是推荐的主入口。

### 2.4 装机端续读协议

```
offset = 初始起读偏移（通常 0）
循环：
  1. POST /v1/download，body = 原始清单 + {"offset": offset}
  2. 读取响应正文并落盘，累计 R 个字节（R 为本次实际收到的字节数）
  3. 若 R == total_size - offset：本次完成；对每个完整块复核 SHA-256 后结束
  4. 否则（连接提前结束 / 收到字节少于 X-Expected-Bytes）：
       下载未完。新偏移 new_offset = offset + R
       （也可 GET /v1/sessions/{X-Session-Id} 取 resume_offset / failed_block 佐证）
     用【同一份原始清单】和 new_offset 回到第 1 步
```

两路同块失败时，网关只可能在**块边界**截断（失败块之前的完整块都已验发），
因此此时 `R` 块对齐，`new_offset` 正好是失败块起点；若中断发生在块内（例如装机端
自己取消），`new_offset` 可能仍在块内——网关会重新取整块、验签后只发所需后缀，
`scripts/selftest.py` 的场景 3 专门覆盖这一点。

---

## 3. 原地更新 API（装机盘放不下第二份镜像）

### 3.1 发起原地更新：`POST /v1/update`

请求体与 `POST /v1/download` **完全同格式**（`image_path / total_size / block_size /
sha256_blocks`；`offset` 字段兼容接受但被忽略）。目标是网关侧配置的
`UPDATE_TARGET_PATH`（Compose 中把宿主机 `./fixtures/target/` 挂到网关 `/target`，
目标文件即 `/target/disk.img`，**普通文件模拟装机盘**）。目标文件必须已存在且
长度 == `total_size`，否则 `409`（`target_not_found` / `target_size_mismatch`）。

网关对目标文件**原地分块改写**，不改文件大小、不创建第二份镜像：

1. **扫描**：分块读取目标文件，算出每块当前 SHA-256；
2. **跳过**：当前摘要已等于目标摘要的块原样保留；
3. **盘上复用**：块 `i` 的目标内容若在盘上另一位置 `j`（已完成的块优先），
   先按目标摘要核对 `j` 的内容，再分块复制 `j → i`；
4. **解环**：若若干块互相占着对方要写的位置（如两块互换），把其中**一块暂存
   到内存**（任何时候最多一块），环断开后逐个落位，最后写回暂存块；
5. **回源**：盘上完全没有的内容才走双上游（与下载相同的整块验签 + failover）；
6. **核对**：每一块都是**先验后写**——内容摘要等于目标值才允许写入该块位置。

完成响应 `200`（未列出的块即原位已正确、被跳过）：

```json
{
  "status": "completed",
  "target_path": "/target/disk.img",
  "blocks": 64,
  "summary": {
    "already_ok": 57, "disk_copied": 2, "stash_written": 1, "disk_reused": 3,
    "upstream_fetched": 4, "stash_ops": 1, "stash_peak_blocks": 1,
    "blocks_written": 7, "bytes_written": 1835008, "elapsed_ms": 94
  },
  "block_actions": {
    "3": "disk:9", "9": "stash:3",
    "20": "upstream:a", "21": "upstream:a", "22": "upstream:a",
    "30": "disk:31", "31": "upstream:a"
  },
  "failed_block": null,
  "error": null
}
```

`block_actions` 取值：`disk:<j>`（从盘上块 j 复制）、`stash:<j>`（块 j 曾暂存内存、
从暂存写回）、`upstream:<name>`（双上游回源，name 为实际供数源）。

### 3.2 未完成与重试

所需块两路都取不到时，网关**停止本次更新**并返回 `409`，已写好的块全部保留：

```json
{
  "status": "incomplete",
  "failed_block": 21,
  "summary": {"already_ok": 61, "upstream_fetched": 1, "blocks_written": 1, ...},
  "error": {
    "code": "block_unavailable",
    "block": 21,
    "failures": [
      {"block": 21, "source": "a", "kind": "bad_sha256", "detail": "..."},
      {"block": 21, "source": "b", "kind": "bad_sha256", "detail": "..."}
    ],
    "resume": "fix the upstreams and POST the same manifest again; ..."
  }
}
```

**重试即续作**：解除故障后用**同一清单**再次 `POST /v1/update`，网关重新扫描，
已正确的块（含上次写好的）全部跳过，只补还差的块；全部正确时再跑一遍为空操作
（`already_ok == blocks`，零回源）。若更新进程在"暂存后、写回前"崩溃，盘上丢失
的那块内容会在重试时按"缺块"自动回源补齐。

其他约束：同一时刻只允许一个更新（并发收到第二个返回 `409 update_in_progress`）；
清单块数超过 `UPDATE_MAX_BLOCKS`（默认 1048576）返回 `400`；目标文件在更新期间
被外部改动时，逐块"写前核对"会发现源块摘要不符并自动改为回源。

### 3.3 演示（Compose 栈 + curl）

```bash
python3 scripts/prepare_target.py --scenario mixed   # 互换3/9 + 缺块20-22 + 内容移位30→31
docker compose up --build -d
curl -s http://127.0.0.1:8081/admin/manifest > /tmp/manifest.json
curl -s -X POST http://127.0.0.1:8000/v1/update \
  -H 'Content-Type: application/json' -d @/tmp/manifest.json | python3 -m json.tool
# 再跑一遍：already_ok=64，零回源（幂等）
```

`prepare_target.py` 场景：`pristine`（完好）、`swap`（两块互换）、`missing`
（若干块损坏）、`mixed`（三者混合，即 3.1 响应示例的来源）。

---

## 4. 网关容错与流式实现要点

- **块几何**：块 `i` 的字节区间为 `[i*block_size, min((i+1)*block_size, total_size))`，
  上游请求头 `Range: bytes=<start>-<end_inclusive>`，要求 `206` 且 `Content-Range` 匹配。
- **先验后发**：每个块的响应在 `bytearray` 中增量计算 SHA-256，收齐且摘要等于
  清单值后才返回；任何 `HTTP 状态异常 / Content-Range 不符 / 短读 / 超时 / 网络断开 /
  摘要不符` 都记为该源该块失败，立即尝试下一个源。
- **双源顺序 failover**：默认顺序 `UPSTREAM_URLS`（compose 中为 a,b），每源默认 1 次
  尝试（`ATTEMPTS_PER_SOURCE` 可调）。块 `i` 最终由哪个源供数记录在
  `session.block_sources[i]`，失败明细保留最近 128 条。
- **互相补齐**：故障按"源 + 块"注入，与源内其他块无关；A 的坏块可由 B 补、
  B 的坏块可由 A 补。
- **内存有界**：同时只持有当前块（≤ `block_size`，默认上限 64 MiB）和 64 KiB 收发
  块；不缓存整个镜像，RSS 与镜像大小无关。
- **断开即停源**：`StreamingResponse` 自带 disconnect 监听，装机端断连会经 anyio
  取消流任务；在途的 `httpx` 流式请求随 `async with client.stream(...)` 上下文关闭，
  上游生成器被取消、计数 `active` 归零、不再发起后续块请求。
- **失败信号**：同块两路皆败时会话置 `failed` 并记录全部尝试；流提前结束（chunked
  终止），装机端按清单长度判定未完并续读。

原地更新引擎（`updater.py`）要点：

- **读依赖图**：块 `i` 的内容若取自盘上块 `j`，则有向边 `i → j`（`i` 必须先于
  `j` 被改写）。源选择优先"已完成"的块（只读、不产生边），否则选盘上最低索引的
  同内容块；盘上没有则为 `upstream` 终结点。
- **拓扑执行**：堆维护"无未决读者"的块按索引升序落位；每写一块释放它持有的边。
- **环与暂存**：堆空而余块未净即遇环（函数图每分量至多一个环）。取环上一块读入
  内存暂存（其读者改读暂存、其位置变为可写），整环随级联在一个波次内解完，
  暂存槽随即释放——因此**任意时刻暂存不超过一块**（响应 `stash_peak_blocks`
  可证）。内容缺失本就由回源覆盖，故无需第二暂存槽。
- **写前核对**：盘上复制先哈希源块、等于目标摘要才复制；暂存写回前重核内存
  摘要；回源块由 fetcher 整块验签。任何与扫描结果不符的盘上变化都退化为回源。
- **分块读写**：扫描/复制/写入均按 `UPDATE_IO_CHUNK_SIZE`（默认 1 MiB）分块，
  `os.pread/pwrite` 定位读写；除"工作块 + 暂存块各 ≤ 1 块"外不持有镜像数据；
  收尾 `fsync`。

代码结构：

```
gateway/app/
  config.py      # 环境变量配置
  models.py      # DownloadRequest 清单模型（接受 image 别名）
  manifest.py    # 清单校验、路径安全、块几何
  sources.py     # 上游源与 URL 构造
  session.py     # 内存会话注册表与状态
  fetcher.py     # 单块 Range 拉取 + SHA-256 校验 + 双源 failover
  stream.py      # 块级编排、边验边发、取消/失败记账
  updater.py     # 原地更新：扫描/规划/解环/分块改写/未完成记账
  main.py        # FastAPI 路由、lifespan、响应头
```

---

## 5. 模拟上游与故障注入

`upstream/mock_upstream.py`（FastAPI + uvicorn，纯本地夹具）：

- `GET /images/{image_path}`：单 Range `206`，支持 `Content-Range`；
- `GET /admin/manifest`：夹具清单（块哈希）；
- `GET /admin/stats`：请求数、Range 数、字节数、在途/取消/各类故障计数；
- `POST /admin/faults`：`{"rules":[{"block": 3, "mode": "corrupt"}]}`；
  也可用 `{"range_start": 2621440, "mode": "drop"}` 按精确字节起点匹配；
- `POST /admin/faults/reset`：清空规则；
- `POST /admin/config`：`{"throttle_bytes_per_sec": 100000}` 限速（用于断开测试）；
- `POST /admin/stats/reset`：清零计数。

故障模式：

| mode | 行为 | 网关侧表现 |
|---|---|---|
| `corrupt` | 翻转块内一个字节 | 整块 SHA-256 不符 → `bad_sha256`，切源 |
| `drop` | 发出约半个块后断开连接 | `RemoteProtocolError`/短读 → `network`，切源 |
| `stall` | 回 206 头但永不发正文 | 读超时（`UPSTREAM_READ_TIMEOUT`）→ `timeout`，切源 |
| `error` | Range 请求直接 500 | `http_status`，切源 |

故障块索引按 `FAULT_BLOCK_SIZE`（与清单 `block_size` 一致）从 Range 起点换算。

---

## 6. 配置项

网关环境变量（见 `docker-compose.yml`）：

| 变量 | 默认 | 说明 |
|---|---|---|
| `UPSTREAM_URLS` | `http://upstream-a:8080,http://upstream-b:8080` | 逗号分隔，按顺序 failover |
| `UPSTREAM_NAMES` | `a,b`（按 URL 主机名兜底） | 日志/会话中的源名 |
| `UPSTREAM_CONNECT_TIMEOUT` | `5` | 建连超时（秒） |
| `UPSTREAM_READ_TIMEOUT` | `6` | 相邻读块/响应头超时（秒），stall 由此触发 |
| `UPSTREAM_WRITE_TIMEOUT` / `UPSTREAM_POOL_TIMEOUT` | `5` | 写 / 连接池超时 |
| `BLOCK_CHUNK_SIZE` | `65536` | 上游读取/哈希块 |
| `YIELD_CHUNK_SIZE` | `65536` | 向装机端发送的分片 |
| `MAX_BLOCK_SIZE` | `67108864` | 清单允许的块大小上限（内存保护） |
| `ATTEMPTS_PER_SOURCE` | `1` | 每个源每块的尝试次数 |
| `SESSION_MAX` | `512` | 内存会话上限（FIFO 淘汰） |
| `UPDATE_TARGET_PATH` | `/target/disk.img` | 原地更新目标（挂载的同尺寸镜像文件） |
| `UPDATE_IO_CHUNK_SIZE` | `1048576` | 更新时扫描/复制/写入的分块大小（字节） |
| `UPDATE_MAX_BLOCKS` | `1048576` | 原地更新允许的清单块数上限（内存保护） |
| `LOG_LEVEL` | `INFO` | 日志级别 |

上游环境变量：`UPSTREAM_NAME`、`DATA_DIR`、`IMAGE_PATH`、`FIXTURE_SIZE_MB`、
`MANIFEST_BLOCK_SIZE`、`FAULT_BLOCK_SIZE`、`STALL_SECONDS`。

---

## 7. 自测覆盖（`scripts/selftest.py`，纯标准库，75 项断言）

1. **清单校验**：哈希条数不符、路径穿越、`offset==total`、缺字段 → 400/422；健康检查。
2. **跨源补块 / 互相补齐**：A 的块 1 `drop`、块 2 `stall`、块 3 `corrupt` 全部由 B
   补齐；B 的块 7 `corrupt` 由 A 提供；整镜像 64 块逐块 SHA-256 正确；会话
   `block_sources` 与失败原因记录符合预期；上游管理计数佐证故障真实命中。
3. **块内续读**：`offset=100000`（块内）整段与直连上游参考字节一致；读 50000 字节
   后主动断开 → 会话 `canceled`；以 `100000+50000=150000`（仍在块内）用原清单续读，
   余数与参考完全一致。
4. **两路失败 + 续读补齐**：A/B 同一块 10 均 `corrupt`；下载在收到恰好
   `10*262144=2621440` 字节（10 个完整块）后截断，客户端判定未完；会话
   `failed / failed_block=10 / resume_offset=2621440`，含两条 `bad_sha256`；
   清除故障后用原清单 + 该偏移续读，尾段与参考一致，首段+续段拼接后 64 块全部验签。
5. **断开停源**：A 限速 100 KB/s，客户端在 A 收到块请求后立即关连接；A 在途请求
   归零、`cancelled` 计数 +1，随后 2 秒内请求数/字节数不再增长；网关会话 `canceled`。
6. **原地更新**（`POST /v1/update`，目标文件由 `--target-file` 指定）：
   - **两块互换**（块 3↔9）：两块均从盘上复用、恰好暂存一块解环、两上游
     **零 Range 请求**，更新后全盘 64 块与清单一致；
   - **内容移位**（块 30 内容被挪到块 31、原位置损坏）：块 30 从盘上块 31 复用，
     块 31 回源，上游合计恰好 1 次 Range 请求；
   - **缺块 + 两路皆坏 → 重试**：块 20/21/22 损坏且两上游对块 21 注入错块 →
     `409 incomplete`、`failed_block=21`、两路各一条 `bad_sha256`；块 20 已写好
     保留（0..20 与清单一致），21/22 仍是旧字节；解除故障后**同一清单重试**：
     62 块跳过、只回源缺失 2 块（不重取已写好的块 20），全盘一致；再跑一遍
     为空操作（64 块全跳过、零回源）；
   - **目标校验**：尺寸不符 `409 target_size_mismatch`、文件缺失
     `409 target_not_found`、清单非法 `400 invalid_manifest`。

自测输出 JSON（`--result-file`）含每项 `name/ok/detail` 与汇总。实测结果见
[`REPORT.md`](./REPORT.md)。

---

## 8. 无 Docker 时的本地运行（开发/核验用）

需要 Python 3.11+ 与依赖（版本与 Dockerfile 锁定一致）：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r gateway/requirements.txt -r upstream/requirements.txt

# 两个上游（各自生成相同夹具；在各自目录下启动以便 import fixture.py）
(cd upstream && DATA_DIR=/tmp/idg-a UPSTREAM_NAME=a \
  python -m uvicorn mock_upstream:app --host 127.0.0.1 --port 18081 &)
(cd upstream && DATA_DIR=/tmp/idg-b UPSTREAM_NAME=b \
  python -m uvicorn mock_upstream:app --host 127.0.0.1 --port 18082 &)

# 网关
(cd gateway && UPSTREAM_URLS=http://127.0.0.1:18081,http://127.0.0.1:18082 \
  UPSTREAM_NAMES=a,b UPDATE_TARGET_PATH=/tmp/idg-target/disk.img \
  python -m uvicorn app.main:app --host 127.0.0.1 --port 18000 &)

python3 scripts/selftest.py \
  --gateway http://127.0.0.1:18000 \
  --upstream-a http://127.0.0.1:18081 \
  --upstream-b http://127.0.0.1:18082 \
  --target-file /tmp/idg-target/disk.img
```

或用 `scripts/prepare_fixture.py` 在宿主机生成夹具与清单供检查；原地更新的
模拟装机盘由 `scripts/prepare_target.py --target /tmp/idg-target/disk.img` 生成
（自测场景 6 会自行覆写该文件，无需预先准备）。
