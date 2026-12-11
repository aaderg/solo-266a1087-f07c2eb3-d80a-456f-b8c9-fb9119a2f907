# BSON 1.1 持久卷归档服务

Python 3.11 标准库实现的持久化 `.bson` 归档 HTTP API。面向「合入 BSON 1.1
备份并脱敏」与「**MongoDB OP_MSG（opCode 2013）抓包回放 / 从仓同步**」场景：
不经过 JSON 中转，因此 **int32/int64 位宽、二进制子类型、字段键序与原始字节
全部保留**；流式解析与落盘使坏流/超长流不会撑爆内存；不可变版本段 + 快照钉选
+ 压实回收保证慢导出期间并发写/删/压实不断流，`kill -9` 重启后已回执状态与
版号连续。除裸 BSON 流接口外，`POST /api/v1/opmsg` 直接接收拼接的 OP_MSG
帧（CRC-32C 校验、`insert→documents` 覆写、`delete→deletes` 整篇删档），
`GET /api/v1/opmsg` 导出带校验帧的全量或 `since` 变动终态，可在空仓/从仓间
闭环回放且导出一致。

## 启动（Docker Compose，推荐）

```bash
docker compose up --build -d
docker compose ps
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/api/v1/info
```

- 服务监听容器内 `8080`，宿主机映射 `8080`（可用 `HOST_PORT=xxxx` 覆盖）。
- 数据保存在命名卷 `bson-archive-data`（容器内 `/data`），删除容器不丢数据。
- 健康检查：`GET /healthz`。
- 构建仅使用 `python:3.11-slim`，**无第三方依赖、无需 pip 安装**。

修改端口/限制（`docker-compose.yml` 的 `environment`）：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 持久卷根目录 |
| `HOST` | `0.0.0.0` | 监听地址 |
| `LISTEN_PORTS` / `PORT` | `8080` | 监听端口（逗号分隔可多端口） |
| `MAX_DOC_BYTES` | `16777216` | 单文档声明/实际长度上限（16 MiB） |
| `MAX_DEPTH` | `64` | 子文档嵌套深度上限（顶层为 0） |
| `COMPACT_EVERY` | `24` | 每多少个提交版本触发一次后台压实 |
| `MAINT_INTERVAL_SECONDS` | `2` | 维护/GC 线程轮询间隔 |

本地直接运行（无需 Docker，Python ≥ 3.11）：

```bash
DATA_DIR=./.data LISTEN_PORTS=8080 python3 -m bsonarchive.server
```

## API 概览

所有响应为 JSON（导出、单文档读取与 `GET /api/v1/opmsg` 除外，它们返回
原始二进制：`application/bson` 或拼接的 OP_MSG 帧流）。
`/api/v1` 前缀与不带前缀、`/api` 前缀的别名均可使用（如 `/stats`、
`/api/stats`、`/api/v1/stats` 等价）。浏览器打开 `http://localhost:8080/`
有中文交互说明页。

### 单号（幂等键）

写请求（上传、删字段）必须/建议携带单号，支持三种传递方式：

- 请求头 `X-Request-Id`（兼容 `X-Request-No`、`Request-Id`、
  `Idempotency-Key`、`X-Idempotency-Key`、`X-Ticket`）；
- 查询参数 `?request_id=...`（兼容 `request_no`、`ticket`、
  `idempotency_key` 等）；
- JSON 体中的 `request_id` 字段（删除/信封接口）。

语义：

- 同一单号 + **完全相同的请求字节**重交：返回首次提交的**原递增版号**，
  响应 `"idempotent": true`，不产生新版本、不改状态；
- 同一单号 + 不同载荷：`409 request_id_conflict`，响应附 `original_version`；
- 不带单号时服务端生成 `srv-<uuid>` 并在响应中回传（`ticket_generated`），
  客户端可用该单号继续做幂等重交。

### 端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 存活探针（含当前版号） |
| GET | `/api/v1/info` | 限制、允许类型码、单号约定、端点清单 |
| GET | `/api/v1/stats` | `version`、`documents`、`live_bytes`、`volume_bytes`、压实/钉选状态与预算判定 |
| POST/PUT | `/api/v1/bson` | 原始 BSON 流整批上传（也接受 `/upload`、`/write`、`/import` 等别名；JSON base64 信封见下） |
| GET | `/api/v1/export[.bson]` | 流式导出锁定起始版的全部文档原始字节；`?version=N` 尝试导出指定版（已压实回收则 409） |
| POST | `/api/v1/opmsg` | 接收**拼接 OP_MSG(2013) 帧**：flag 仅限位 0（置位验 CRC-32C）；`insert`+`documents` 覆写、`delete`+`deletes` 整篇删；整批全过升一版；错误带零基 `frame`/`offset` |
| GET | `/api/v1/opmsg` | 锁起始版导出**带 CRC 校验帧**：省 `since` 按 `_id` 升序导全量；`?since=N`（`0≤N<起始版`，早于压实 409、坏参 400）导变动终态（存活 insert / 已删 delete） |
| GET | `/api/v1/documents` | 文档清单（`_id`、字节数、所在段文件） |
| GET | `/api/v1/documents/{_id}` | 取单篇文档的原始 BSON |
| POST | `/api/v1/delete` | JSON 批量点路径删字段 |
| DELETE | `/api/v1/documents/{_id}/fields?path=a.b.c` | 单文档点路径删字段（也支持 JSON 体 `{"path":"..."}`） |
| POST | `/api/v1/compact` | 压实 + GC；默认同步完成并返回最新 stats；`?async=1` 后台调度（202） |
| GET | `/api/v1/compact` | 压实状态 |
| GET | `/api/v1/receipts/{ticket}` | 查单号回执（版号、种类、载荷 SHA-256、条目） |
| GET | `/samples/{name}` | 读取仓库附带样本（`nested_valid.bson`、`malformed/*.bson`、`MANIFEST.json`） |

#### 上传

请求体是**拼接的 BSON 文档流**（一个请求可含多篇文档，即一次备份/一批）。
Content-Type 建议 `application/bson`。也支持 JSON 信封
`POST /api/v1/upload`：

```json
{"request_id":"T-1","bson_base64":"<base64 的 BSON 流>"}
```

校验白名单（严格按任务要求）：

- `0x02` 字符串（严格 UTF-8、含 `0x00` 结尾）
- `0x03` 子文档（递归，受深度限制）
- `0x05` 二进制（保留 length 与 **subtype** 字节）
- `0x08` 布尔（值必须是 `0x00/0x01`）
- `0x10` int32、`0x12` int64（宽度原样保留；普通整数按范围自动选宽）

其余类型（double `0x01`、array `0x04`、ObjectId、datetime、regex 等）一律
`unsupported_type` 拒收。顶层必须有非空字符串 `_id`。

批内同一 `_id` 出现多次时**取最后一条**；跨请求同 `_id` 整文档覆盖。

成功响应：

```json
{"ok":true,"request_id":"T-1","version":1,"kind":"write",
 "idempotent":false,"documents_in_batch":3,"distinct_ids":3,
 "documents_total":3,"live_bytes":1610,"body_sha256":"..."}
```

#### 点路径删字段

```bash
curl -X POST http://localhost:8080/api/v1/delete \
  -H 'Content-Type: application/json' -H 'X-Request-Id: D-1' \
  -d '{"operations":[{"_id":"root-001","path":"meta.level1.level2.value"}]}'
```

- 路径以 `.` 分段；禁止删除顶层 `_id`（`400 forbidden_top_level_id_delete`）。
- 字段不存在 → `400 field_not_found`；中间段不是子文档 →
  `400 path_segment_not_document`；目标 `_id` 不存在 → `404 document_not_found`
  （带 `op_index`）。
- 整批原子：任一条失败则全部不提交、版号不增、原态不变。
- 重写采用**字节拼接**：被删元素的类型字节、键、其余值字节与所有保留字段
  的原始字节逐字节不动，键序不变；仅移除目标元素跨度，并重算被编辑文档及
  每个受影响嵌套祖先的总长前缀。

#### OP_MSG（MongoDB 2013）抓包回放与从仓同步

抓包文件或从仓复制的流量是 MongoDB wire protocol 的 **OP_MSG（opCode
`2013`）** 帧，而不是裸 BSON 流。`/api/v1/opmsg`（`/opmsg`、`/api/opmsg`
及 `/op_msg`、`/op-msg`、`/mongo/opmsg` 等同义路径均可）直接消费/产出
这种帧，并复用同一套单号幂等、MVCC 段存储、钉选导出与压实机制。

**POST `/api/v1/opmsg`** —— 请求体是若干帧首尾拼接的字节流：

```
MsgHeader (16B, LE): messageLength i32 | requestID i32 | responseTo i32 | opCode i32=2013
flagBits u32
Sections[]:
  payloadType u8 = 0 -> 一个 BSON 命令文档
  payloadType u8 = 1 -> DocumentSequence: size i32(含 size 自身) | identifier CString | BSON 文档*
[flag bit0 置位时] 末 4B = CRC-32C(Castagnoli, LE)，覆盖除校验字段外的整帧全部字节
```

校验与语义（任一不满足即整批 400、版号不增、原态不改、进程存活）：

- **空流**（0 字节）→ `empty_opmsg_stream`，`frame=0, offset=0`。
- **头错**：不足 16 字节、`opCode≠2013`（`opmsg_bad_opcode`，偏移指向
  opcode 字段）、`messageLength<20` 或声明长度超出本拼接体剩余字节
  （`opmsg_bad_length`，在长度字段处即拒，不按声明长分配内存）。
- **flag 错**：本端点方言只接受 `flagBits ∈ {0x0, 0x1}`；出现 bit0 以外
  的位（含 moreToCome/exhaust/未知位）→ `opmsg_bad_flags`，`offset`
  指向 flagBits（帧内 16）。
- **校验错**：bit0 置位时用标准 CRC-32C（与 MongoDB 规范一致：覆盖除
  checksum 自身外的所有帧字节）核对末 4 字节；不符 →
  `opmsg_bad_checksum`，`offset` 指向 CRC 字段。
- **段错**：payloadType 非 0/1（`opmsg_bad_section_type`）、sequence
  size 越界/与内容不符（`opmsg_bad_sequence`）、序列为空
  （`opmsg_empty_sequence`）、缺少或多于一个 type-0 命令段
  （`opmsg_missing_command_section` / `opmsg_multiple_command_sections`）、
  命令与序列 identifier 不配对（`opmsg_section_mismatch`）、不支持的命令
  （`opmsg_unsupported_command`）。
- **内层违规**：序列内 BSON 文档走与 `/bson` 完全相同的严格校验
  （允许类型白名单、严格 UTF-8、深度、重键、`_id` 必须为非空串、
  单文档上限等），错误码/偏移沿用 `unsupported_type`、`bad_utf8`、
  `duplicate_key`、`empty_id`、`document_too_large`、`depth_exceeded`
  等，`offset` 为相对整个 POST 拼接体的零基绝对偏移。
- 错误 JSON 统一含 `code`/`reason`/`frame`（**零基帧号**）/`offset`
  （**零基体偏移**）；多帧批次中出错帧的 `frame` 即其序号，例如第二帧
  flag 错返回 `frame=1`、`offset=第一帧长度+16`。

业务映射：

- 每帧**恰有一个 type-0 命令段 + 至少一个非空 type-1 序列**。
- `{"insert":"<coll>",...}` 配 identifier 为 **`documents`** 的序列：
  序列内每篇 BSON 即归档文档，校验规则与裸流上传一致；同批同 `_id`
  末条胜出，跨帧/跨请求按 `_id` **整文档覆写**（原始字节逐字节入库，
  位宽/子类型/键序保留）。
- `{"delete":"<coll>",...}` 配 identifier 为 **`deletes`** 的序列，
  每个条目解析出一个**非空字符串 `_id`** 并执行**整篇删除**，接受两种
  形状：简化形 `{"_id":"x"}` 与抓包常见形 `{"q":{"_id":"x"},"limit":1}`
  （`limit` 等可选字段缺省/忽略，“缺项无碍”）；`_id` 缺失/为空/类型错
  → `opmsg_bad_delete_target`。删除不存在的 `_id` 视为幂等成功，不报错。
- 一个 POST 可含任意多帧；**全部帧通过后在状态锁内分配恰好一个递增版号**
  （`kind:"opmsg"`），段文件只写入本批最终获胜的文档字节，删除 id 以
  `deleted` 墓碑清单写入版本回执；批内“先插后删/先删后插”按帧序取
  最终态。响应示例：

```json
{"ok":true,"request_id":"op-demo","version":1,"current_version":1,
 "kind":"opmsg","idempotent":false,"ticket_generated":false,
 "opmsg_frames":2,"opmsg_insert_frames":1,"opmsg_delete_frames":1,
 "documents_in_batch":3,"distinct_ids":2,
 "deletes_in_batch":1,"deleted_count":1,"deleted_ids":["old-1"],
 "documents_total":2,"live_bytes":1234,"body_sha256":"..."}
```

单号幂等与原接口完全一致：`X-Request-Id` 等头/查询参数/（opmsg 无 JSON
体）同一单号 + **完全相同请求字节**重交返回首次版号与 `"idempotent":true`；
同单号不同字节 → `409 request_id_conflict` 附 `original_version`；
不带单号则生成 `srv-<uuid>` 并回传。回执可经
`GET /api/v1/receipts/{ticket}` 查询（含每帧明细）。

**GET `/api/v1/opmsg`** —— 在状态锁内复制当前索引并钉选全部引用文件，
锁定**起始版** `V`（响应头 `X-Export-Version: V`），正文为可直接
回灌 `POST /opmsg` 的**带 CRC-32C 校验帧**（每帧 flag=0x1）：

- **省略 `since`（全量）**：把当前全部活文档按 `_id` 升序放入**一个**
  `insert` + `documents` 帧流式写出（64 KiB 分块 + 边算 CRC）；空仓时
  正文为 0 字节、`X-OPMSG-Frames: 0`。
- **`?since=N`（变动终态）**：要求整数 `0 ≤ N < V`，否则
  `400 bad_since`（非数字、负数、`N≥V` 均 400）。扫描 `(N, V]` 的版本
  回执，对所有被触碰的 `_id` 取锁定版终态：仍存活者按 `_id` 升序组成
  一个 `insert/documents` 帧；终态为已删除者按 `_id` 升序组成一个
  `delete/deletes` 帧（`{"_id":...}` 简化形）。即增量同步只传“每个
  变动 id 的最终状态”，天然包含删档。
- **压实边界**：若 `N` 早于最近压实基线 `compacted_version`（旧增量段
  已被回收），返回 `409 version_unavailable`（附 `compacted_version`），
  与 `GET /export?version=N` 的历史版语义一致；此时应改用无 `since`
  全量导出，或使用不早于压实点的 `since`。

**闭环一致性**：把 `GET /opmsg`（全量或 `since=0` 终态流）原样
`POST /opmsg` 到一个空仓，再 `GET /opmsg`，两次导出帧字节逐字节相同
（帧头 requestID 为确定性序号、CRC 覆盖一致、文档字节原样搬运）；向
已处于 `since` 位点的从仓回放变动终态后，双方全量导出一致。慢导出期间
并发 `POST /opmsg` 收发/整篇删、字段删、压实与 GC 不断流，导出正文与
起始版快照逐字节一致；排空（含钉释放）压实后仍满足
`volume_bytes ≤ 1.2 × live_bytes + 2 MiB`。

Python 侧可用仓库自带 codec 构造/解析帧（仅标准库）：

```python
from bsonarchive.opmsg import build_opmsg_frame, delete_descriptor
from bsonarchive.bson import encode_document

frame = build_opmsg_frame(
    "insert", "documents",
    [encode_document([("_id", "x1"), ("v", 1)])],
    request_id=1, checksum=True)          # 带正确 CRC-32C
delete = build_opmsg_frame(
    "delete", "deletes", [delete_descriptor("x1")], checksum=True)
```

### 错误格式

所有拒收返回 4xx/5xx JSON：

```json
{"ok":false,"error":"duplicate_key","code":"duplicate_key",
 "reason":"duplicate BSON key 'a' ...","offset":25}
```

`offset` 是相对请求流（样本文件）起始的零基字节偏移；校验类错误整批拒收、
不改原态，服务进程继续存活（每连接一线程，异常被捕获并返回 500 JSON）。

错误码：`empty_stream`、`unsupported_type`、`bad_boolean`、`bad_utf8`、
`missing_terminator`、`duplicate_key`、`missing_id`、`empty_id`、
`bad_id_type`、`truncated`、`document_too_large`、`depth_exceeded`、
`bad_document_length`、`bad_string_length`、`length_mismatch`、
`bad_dot_path`、`field_not_found`、`path_segment_not_document`、
`forbidden_top_level_id_delete`、`request_id_conflict`、`document_not_found`、
`version_unavailable`。

`/opmsg` 额外的帧级错误码（响应均带零基 `frame` 与体相对 `offset`）：
`empty_opmsg_stream`、`opmsg_bad_header`、`opmsg_bad_opcode`、
`opmsg_bad_flags`、`opmsg_bad_length`、`opmsg_bad_checksum`、
`opmsg_bad_section_type`、`opmsg_bad_sequence`、`opmsg_empty_sequence`、
`opmsg_missing_command_section`、`opmsg_multiple_command_sections`、
`opmsg_section_mismatch`、`opmsg_unsupported_command`、
`opmsg_bad_delete_target`、`opmsg_length_mismatch`、`bad_since`
（`since` 坏参 400；早于压实边界复用 `version_unavailable` 409）。

## 一致性与存储设计

```
/data
├── tmp/                 # 上传落盘暂存 / 删除重写暂存 / 压实临时文件（原子 rename）
├── segments/vNNNNNNNNNN.bson   # 每个提交版本的不可变增量段（写入的获胜文档原始字节）
├── compact/cGGGGGGGGGG.bson    # 压实后的全量活态文件（每 _id 一份最新原文字节）
└── meta/
    ├── vNNNNNNNNNN.json # 版本提交记录 = 单号回执（ticket/sha256/kind/entries/deleted/结果）
    └── cGGGGGGGGGG.json # 压实清单（generation/version/entries/live_bytes）
```

1. **写入持久化**：请求体先以 64 KiB 块流式落 `tmp/` 并算 SHA-256；
   解析校验通过后，在状态锁内分配递增版号，`rename` 为 `segments/vN.bson`
   （裸流接口直接把校验过的 spool 改名；`/opmsg` 则把本批最终获胜文档的
   原始字节按范围拷贝进新段，删除 id 写入清单的 `deleted` 墓碑数组），
   fsync 文件与目录，再原子写 `meta/vN.json` 并 fsync，最后更新内存索引。
   响应在所有 fsync 之后发出 → 已回执态在 `kill -9`/掉电后不丢。
2. **重启恢复**：取最新压实清单为基线，再按版本号重放其后的 `vN.json`
   条目重建 `_id -> Loc(file,offset,length)`，并应用 `deleted` 墓碑
   （整篇删除跨重启/压实不复活）；单号回执从全部 `vN.json` 加载；版号取
   最大提交号，**只增不复用**；清理 `tmp/` 残留。
3. **导出钉版本**：导出开始时在锁内复制当前索引（或重放指定版），得到
   排序的 `(_id, Loc)` 列表，并对所有引用的不可变数据文件加引用计数钉。
   响应头 `X-Export-Version` 即锁定版；正文按 `Content-Length` 分块流式
   写出。并发写只新增版本段、改内存索引；压实只切换索引到新 compact 文件；
   GC 跳过仍被钉选的文件。导出结束释放钉。因此慢导出期间写/删/压实不断流、
   正文与起始版逐字节一致。
4. **压实与盘占**：压实把当前全部活文档原文顺序写入 `compact/cG.bson`，
   写清单后在锁内切换索引，并重放压实期间到达的尾部提交；随后 GC 删除
   索引不可达且无钉的 `segments/v*.bson` 与旧 `compact/c*.bson`。
   维护线程每 2 秒做一次无锁可达性 GC，并在版数达到 `COMPACT_EVERY` 或
   卷字节超过 `1.5×live + 2MiB` 时后台压实；`POST /compact` 可同步触发。
   排空（含导出钉释放）后卷内数据 ≈ `live_bytes` 加小型 JSON 元数据，
   满足 `volume_bytes ≤ 1.2 × live_bytes + 2 MiB`（`/stats` 的
   `disk_budget.within_budget` 实时判定）。
5. **内存有界**：BSON 解析器使用固定小缓冲，绝不按声明长度预分配；
   长度前缀先与单文档上限/父文档边界校验；请求体与大批量不进内存；
   删除重写一次只持有一篇文档（≤ `MAX_DOC_BYTES`）；导出 64 KiB 分块。
   自测中连续上传 96 MB / 12000 篇文档后服务 RSS 约 32 MiB，且不随总量
   线性增长；声明 2 GiB 长度的畸形头在偏移 0 立即拒绝。

## 样本

- `samples/nested_valid.bson`：3 篇拼接文档，含深层嵌套（4 层）、全部允许
  类型、int32/int64 位宽对照（含小值以 int64 编码）、多种二进制 subtype
  （0x00/0x04/0x05/0x80）、布尔、非 ASCII UTF-8。
- `samples/deep_at_limit.bson`：恰好 `MAX_DEPTH=64` 层嵌套（应接受）。
- `samples/malformed/*.bson`：15 个畸形/边界样本，覆盖空流、坏类型
  （double）、坏布尔字节、键/值坏 UTF-8、缺 0x00 结尾、同层重键、
  缺 `_id`、空 `_id`、`_id` 类型错、越界截断、声明超长、非法长度、
  超深嵌套、第二批文档畸形（偏移为流内绝对偏移）。
- `samples/opmsg/good_*.opmsg`：5 个合法 OP_MSG 夹具——
  `good_insert_crc.opmsg`（flag=1 + 正确 CRC-32C，3 篇富文档含嵌套/
  位宽/二进制/中文）、`good_insert_nocrc.opmsg`（flag=0 无校验）、
  `good_delete_crc.opmsg`（`deletes` 简化形 `{"_id":...}` 两篇）、
  `good_delete_qshape_crc.opmsg`（抓包形 `{q:{_id},limit:1}`）、
  `good_mixed_concat.opmsg`（3 帧拼接、CRC/无 CRC 混用、批内先插后删）。
- `samples/opmsg/malformed/*.opmsg`：17 个坏帧，覆盖空流、截断头、
  坏 opcode、坏 flag 位、CRC 错、长度过小/声明超长、坏 section type、
  sequence size 越界、空序列、缺命令段、identifier 不配对、内层
  double/坏 UTF-8、delete 缺 `_id`/空 `_id`、第二帧 flag 错
  （`frame=1` 与绝对偏移）。每个样本的期望 `code/frame/offset` 都由
  `tools/make_samples.py` 用本仓 `opmsg` 解析器实际执行后写入
  `samples/MANIFEST.json` 的 `opmsg` 段。

重新生成：

```bash
python3 -I tools/make_samples.py
```

## 自测

```bash
python3 -I tools/selftest.py
```

约 3–5 分钟，全部使用标准库，覆盖：

1. 功能/单号幂等/冲突/别名/JSON 信封；
2. 15 个畸形 BSON 样本的状态码、错误码、偏移与 MANIFEST 一致，整批拒收且
   version/docs/receipts 不变；
3. 同批末条胜出、跨请求覆盖、点路径删除的字节级保留审计（类型码、键序、
   原始跨度、嵌套长度重算）、原子批失败；
4. 导出字节与上传逐字节相同；导出回灌空仓后再导出逐字节一致；
5. 慢速导出（16 KiB 读取 + 节流）期间 12 并发写、批量删、两次压实，
   导出正文与起始版快照**逐字节相同**；排空压实后盘占预算；
6. 40 次覆盖产生的垃圾段在压实后全部回收且满足 1.2×+2MiB；
7. 3 轮 `kill -9`（进程组 SIGKILL）+ 同卷重启：版号续增、旧单号原样
   重交回原版号、压实边界恢复、删除持久；
8. 96 MB / 12000 文档流式上传的 RSS 边界与声明超长攻击；
9. 路由别名、样本 HTTP 读取（含 `samples/opmsg/` 子目录）、路径穿越
   拦截、回执查询；
10. **OP_MSG 专项（102 项检查）**：17 个坏帧与 MANIFEST 的
    code/frame/offset 逐一一致且整批拒收；5 个出厂好样本按文档顺序
    回放到独立仓并收敛到预期活态；导出帧 CRC-32C 由自测内独立的
    位wise 实现逐帧复核（与 `opmsg.py` 的表驱动实现相互独立）；insert/documents 字节入库、delete/deletes 两种
    `_id` 形状整篇删、缺项无碍、删后单查/删字段均 404；单号幂等/409；
    全量 GET 帧回灌空仓后再导出**逐字节一致**；`since=0` 变动终态
    （insert+delete 两帧）回灌收敛；坏 `since` 400、压实边界后
    `since<compacted_version` 409、压实后新写打开新游标；慢速
    `/opmsg` 导出（8 KiB 节流 + 1.5 MiB 文档）期间并发 OP_MSG
    收发/整篇删/两次压实，快照正文逐字节一致且盘占预算达标；
    2 轮 SIGKILL 重启验证 OP_MSG 整篇删除不复活、版号续增、旧回执
    可重放。另对原有并发压实阶段做了 8 轮重复压力（含与全套自测
    并行），并修复了维护 GC 与压实切换之间的文件可达性 TOCTOU
    （GC 与压实周期共用可重入锁、在状态锁内完成快照与删除判定）。

最近一次在最终代码上连续运行的结果：**`CHECKS: 235  FAILURES: 0 — ALL SELF-TESTS PASSED`**
（含 3+2 轮 SIGKILL 重启、96 MB 流式内存、OP_MSG CRC/同步闭环、
并发钉选一致性、GC/压实竞态重复压力与盘占预算）。

## 目录

```
bsonarchive/
  bson.py      # BSON 1.1 流式校验解析器、字节拼接点路径删除、writer/decoder
  opmsg.py     # MongoDB OP_MSG(2013) 拼接帧流式解析/构造、CRC-32C、帧发射器
  store.py     # 持久化 MVCC 段存储、整篇删除墓碑、钉选快照、压实/GC、恢复、回执
  server.py    # ThreadingHTTPServer + 路由 + 流式上传/导出 + /opmsg
  config.py    # 环境变量配置
tools/
  make_samples.py  # 生成 BSON 与 OP_MSG 样本及 MANIFEST
  selftest.py      # 端到端自测（10 个阶段，235 项检查）
samples/           # 嵌套有效样本 + 畸形 BSON + opmsg/ 好/坏帧 + MANIFEST
Dockerfile  docker-compose.yml  .dockerignore
```
