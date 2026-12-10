# 可重启的现场发件队列（Field Outgoing Queue）

面向「现场网关把采样报文发往 JetStream」场景的**可重启、恰好一次、可交班、
有磁盘预算**的本地发件队列。基于工作区内的 nats-py 源码与随镜像提供的
`nats-server` v2.10.26，核心持久层只依赖 Python 3.11 标准库。

- 代码：`fieldqueue/`（持久核心 `store.py`、NATS 发送线程 `sender.py`、
  HTTP 网关 `server.py` / `__main__.py`、客户端 `client.py`、磁盘计量 `diskutil.py`）
- 单元测试：`tests/unit/test_fieldqueue.py`（11 项，含真实 SIGKILL 之外的
  掉电/半写恢复、快照冻结、回收、HTTP 契约）
- 完整验收：`tests/acceptance/queue_acceptance.py` + `run_queue_acceptance.sh`
  （真实 nats-server + 真实网关子进程 + 512×96 KiB 负载 + 全部故障注入）

```bash
cd /workspace/solution
python3 tests/unit/test_fieldqueue.py          # 秒级，无需 NATS
SMOKE=1 ./tests/acceptance/run_queue_acceptance.sh   # 快速冒烟（48×4KiB）
./tests/acceptance/run_queue_acceptance.sh     # 题目完整验收（512×96KiB, ≤12MiB）
```

完整验收产物：`run-queue/queue_acceptance_report.json`（每项检查与磁盘证据）、
`run-queue/acceptance.log`、`run-queue/logs/*.log`（nats-server 与各网关实例）。

---

## 1. 题目问题与对应机制

| 现场问题 | 本队列的机制 |
| --- | --- |
| 服务器已写入但回执丢失，调用方等到超时；同 MsgID 在去重窗口内重发拿到原序号，跨过窗口再发出现第二份 | 发送前**先按受理专属主题回查流**（`get_last_msg`），发现原消息即校验正文哈希并**采纳真实序号**，绝不二次发布；同时每条受理带稳定 `Nats-Msg-Id=fq-<key>` 作为窗口内去重的纵深防御 |
| 发布端重启后没有本地受理清单可续发 | 受理成功 = 正文 blob + 校验帧 WAL 均 `fsync` 落盘；同一 `--data-dir` 重开即恢复全部记录、清单与未送达任务，发送线程继续 |
| 两来源并发提交；带来源、调用方受理标识、原始正文 | 身份键 = `(source, accept_id)`（SHA-256 内部键）；进程内锁 + 跨进程 `flock`；HTTP 两线程/两来源并发安全 |
| 同来源同标识同正文重试须同一受理结果；换正文拒绝 | 受理即比对正文 SHA-256：相同返回原记录（同一 `order`/状态/序号，`reused:true`）；不同返回 `409 body_mismatch` 且不写任何新状态 |
| 已送达标识断网时无法核对正文须明确「暂不可核对」，联网后给原结果/拒绝 | `GET /verify`：NATS 可达时回查流并逐字节比对；不可达返回 `temporarily_unverifiable`（HTTP 200，显式状态），绝不谎报；联网后返回 `verified` 与真实序号 |
| 不同受理标识即不同采样，正文相同也要各送达；同名标识可跨来源 | 键含来源；每条受理一个专属主题 `<prefix>.<token(source)>.<token(accept_id)>`；同正文内容寻址 blob 去重但两条记录各自发布 |
| 同来源先受理的第一笔必须排在第二笔之前 | 全局单调 `order` 在受理临界区内分配并持久化；单发送线程严格按 `order` 处理，流序号顺序即受理顺序（跨来源也全局有序，更强） |
| 两位值班员不同时间打开清单、分次读取、看到开时状态；后续进展不影响旧清单；回收后仍可读 | 打开清单时生成**不可变快照**并原子写 `lists/HL-XXXXXX.json`；分页读只返回快照切片；回收只删已送达 blob 与压缩 WAL，不动清单 |
| 回收时仍可受理/发送/读旧清单 | 回收在存储锁内做短暂元数据/文件操作；发送按记录取字节、读完即关 fd；HTTP 多线程；回收与受理/发送/分页读交错安全 |
| 强杀在受理/记回执/回收时：半写记录不得成为有效受理或回执；已返回受理与已报序号必须保持；未返回受理可全成或全弃 | 帧格式 `magic+len+type+payload+crc32`，恢复时逐帧校验，首个坏/半帧即停并截断尾部分；所有成功响应都在 `fsync` 之后；回执帧先落盘，状态查询只读已提交状态 |
| 磁盘净增 ≤ 12 MiB（含临时文件、已删除仍占用文件） | 96KiB 正文存内容寻址 blob，**送达回执持久化后由回收删除**（验收在 ≥500 送达、两份清单打开、进展中调用回收，结束后再清扫尾部）；WAL 检查点压缩为每记录一帧；临时文件全部在 `tmp/` 内；压缩后立即重开 WAL fd，不残留 deleted-open；`diskutil` 同时统计 `st_blocks` 树与 `/proc/<pid>/fd` 删除占用 |
| 回执丢失 + 断网跨过去重窗口 + 期间重启，恢复后恰好一次并返回实际序号 | 验收 Phase 3 用可丢 PubAck 的 TCP 代理 + 5 秒流去重窗口 + `SIGKILL -9` + 同目录重启直接连服务器：回查采纳原序号，流中该键恰有一份 |

## 2. 运行形态与 HTTP 契约

网关是单进程：`ThreadingHTTPServer`（HTTP 线程池）+ 一个 asyncio/nats-py
发送线程（独立事件循环）+ 线程安全的 `QueueStore`。

```bash
python3 -m fieldqueue \
  --data-dir /var/lib/field-queue/q1 \
  --nats-url nats://127.0.0.1:4222 \
  --stream FIELD_GATEWAY \
  --subject-prefix field.gateway \
  --host 127.0.0.1 --port 8097 \
  --publish-timeout 6
# 环境变量等价：FIELDQUEUE_DATA_DIR / NATS_URL / FIELDQUEUE_STREAM /
# FIELDQUEUE_SUBJECT_PREFIX / FIELDQUEUE_HOST / PORT / FIELDQUEUE_PUBLISH_TIMEOUT
```

验收所用的既有持久流由验收脚本预先创建（题目中即现场已有流）：

```json
{
  "name": "FIELD_GATEWAY",
  "subjects": ["field.gateway.>"],
  "storage": "file",
  "duplicate_window": 5.0
}
```

> 对接外部验收时，只需让流的 subjects 覆盖 `--subject-prefix`（默认
> `field.gateway.>`），并把网关指向该流与 NATS 地址即可；流名/前缀均可配置。

| 方法与路径 | 说明 |
| --- | --- |
| `GET /healthz` | 存活 + 发送器连接/计数状态 |
| `POST /v1/queue/samples?source=&accept_id=` | 原始字节正文（`application/octet-stream`）受理；也支持 JSON `{"source","accept_id","body_b64"}`；成功 `201`，幂等重试 `200` 且 `reused:true` |
| `GET /v1/queue/status?source=&accept_id=` | `{state:"accepted"|"delivered", stream_seq, order, body_sha256,...}`；未知 `404 unknown_acceptance` |
| `GET /v1/queue/verify?source=&accept_id=` | 流内核对：`verified` / `mismatch` / `missing` / `temporarily_unverifiable`（断网显式） |
| `GET /v1/queue/records` | 全部受理记录（管理/验收用） |
| `GET /v1/queue/stats` | `{total,accepted,delivered,pending,nats_connected,...}` |
| `POST /v1/queue/handover-lists` `{"label":...}` | 打开不可变交班清单，返回 `list_id` 与当时全量条目 |
| `GET /v1/queue/handover-lists` | 清单元数据列表 |
| `GET /v1/queue/handover-lists/<id>/read?offset=&limit=` | 分次读取快照页 |
| `POST /v1/queue/reclaim` `{"dry_run":false}` | 回收已送达 blob/临时文件/WAL 检查点；返回前后磁盘计量 |
| `GET /v1/queue/disk` | 本目录实际分配 + 本进程 deleted-open 计量 |
| `POST /v1/admin/shutdown` | 优雅停机（崩溃测试一律用 SIGKILL） |

错误体统一 `{"ok":false,"error":"<code>","message":...}`；关键状态码：
`409 body_mismatch`、`404 unknown_acceptance` / `handover_list_not_found`、
`400 invalid_request`、`503 queue_locked`（同目录已有网关进程）。

Python 库用法（同步、线程安全）：

```python
from fieldqueue import QueueStore
from fieldqueue.sender import SenderThread
from fieldqueue.server import GatewayRuntime

store = QueueStore("/var/lib/field-queue/q1")   # 重开同一目录即恢复
rec = store.accept("site-a", "acc-0001", body_bytes)   # 已 fsync 才返回
store.status("site-a", "acc-0001")                       # 本地状态/序号
snap = store.open_handover_list("officer-A")
page = store.read_handover_list(snap["list_id"], 0, 64)
store.reclaim()
# 发送线程由 GatewayRuntime / python -m fieldqueue 启动；也可单独装配：
sender = SenderThread(store, "nats://127.0.0.1:4222", "FIELD_GATEWAY", "field.gateway")
sender.start()
```

## 3. 磁盘布局与崩溃协议

```
<data-dir>/
  queue.meta.json                 # schema/队列 id（原子写）
  locks/queue.lock                # flock：同一目录只允许一个网关
  wal/seg-00000001.log            # 帧化只增日志（ACCEPT / RECEIPT / STATE）
  blobs/<hh>/<sha256>             # 内容寻址原始正文（96KiB 负载的实际存放处）
  lists/HL-000001.json            # 不可变交班快照（元数据，不含正文）
  tmp/                            # blob/JSON/WAL 压缩的临时文件（崩溃残留启动清理）
```

帧格式：`b"FQUE" | u32BE payload_len | u8 type | JSON payload | u32BE crc32(payload)`。

提交点与崩溃边界：

1. **受理**：校验/判重（锁内）→ 正文写 `tmp/`、`fsync`、`os.replace` 进
   `blobs/xx/<sha>`、`fsync` 分片目录 → 追加 ACCEPT 帧并 `fsync` WAL →
   更新内存 → 才向调用方返回成功。杀在任一步之前/之中：调用方未拿到成功；
   恢复后要么没有该受理（半帧被 CRC/长度校验丢弃并截断），要么完整存在。
   孤儿 blob 由回收按「无记录引用」清理。
2. **送达回执**：JetStream PubAck（或回查采纳）拿到真实 `seq` 后，先追加
   RECEIPT 帧并 `fsync`，再更新内存状态；查询/API 只会读到已持久化的序号。
   杀在服务器写入后、回执落盘前：记录仍是 accepted，重开后回查原消息采纳同一
   序号，不会产生第二份。
3. **回收**：锁内先清 `tmp/` 与 WAL `*.tmp/*.new`；再删除「所有引用记录均已
   delivered」的 blob 与无引用孤儿 blob；随后把全部记录折叠为每记录一个 STATE
   帧写入 `wal/seg-00000001.log.compact-*.tmp`，`fsync` 后 `os.replace` 原子
   替换并 `fsync` 目录，**关闭旧追加 fd、以 O_APPEND 重开新段**（旧 inode 立即
   释放，不产生 deleted-open 占用）。杀在替换前：旧 WAL 完好、临时文件启动清理；
   杀在替换后：新 WAL 是完整折叠状态。回收幂等，可反复执行。
4. **并发/互斥**：进程内 `RLock` 串行化所有状态变更；跨进程 `flock(LOCK_EX|NB)`
   防止两个网关同目录（进程被杀时内核自动释放锁）。

## 4. 恰好一次的送达算法（发送线程单 worker，按 order 串行）

对每条 `state=accepted` 的最旧记录：

1. 计算专属主题 `field.gateway.<b64u(source)>.<b64u(accept_id)>`；
2. `jsm.get_last_msg(stream, subject)` 回查：
   - 命中 → 校验 `sha256(消息体) == 记录正文哈希`；一致则
     `record_receipt(key, msg.seq, how="reconcile")`，结束；哈希不符是不可能
     的身份/正文绑定破坏，记致命错误且**绝不重发**；
   - `NotFoundError(404)` → 该键在流中确定不存在，进入发布；
   - 连接/超时/503 等 → 退避重试，不做任何发布决定；
3. 发布：正文来自本地 blob（读完即关文件），头带
   `Nats-Msg-Id=fq-<key>` 与 `X-FQ-Key/X-FQ-Source/X-FQ-AcceptId/
   X-FQ-Body-Sha256/X-FQ-Order`，`js.publish(..., stream=...)` 等 PubAck；
4. PubAck 后持久化 RECEIPT（`duplicate:true` 时序号仍为原序号）。

由于「回查命中即采纳、只有确定 404 才发布」且单 worker + 持久 order，即使在
回查 404 与发布之间崩溃，重开后回查也能找到已写入的消息；`Nats-Msg-Id`
再兜住去重窗口内的重复发布。跨过去重窗口后 MsgID 已被服务器遗忘也无所谓——
专属主题回查不依赖去重窗口。

## 5. 验收脚本如何对应题目判据

`queue_acceptance.py` 五个阶段（报告 `checks[]` 逐项 PASS/FAIL）：

1. **disk**：全新 `queue-disk`，先测空目录基线；两线程从一个 512 作业队列
   交错消费（`disk-a`/`disk-b` 各 256，`sample-0000..0255` 同名标识跨来源），
   正文为 `SHAKE-256(src|i)` 生成的 96 KiB 不可压缩字节（附 gzip9 比例证据）；
   前 504 笔放行、最后 8 笔由闸门控制；轮询 `delivered>=500` 后打开清单 A
   （记录开时状态），读首页；等前 504 全送达后在更晚时刻打开清单 B；两个后台
   线程以 40 条分页反复通读两清单；释放最后 8 笔（受理继续）并并发调用
   `reclaim`（发送/受理/读清单全程进展）；随后等 512 全送达、再次回收尾部、
   计量磁盘（树 `st_blocks` + 网关 pid 的 `/proc/fd` deleted-open + 全机扫描），
   断言净增 ≤ 12 MiB 且 deleted-open=0；分页重读两份清单与开时快照逐字节相等；
   对 8 个旧键做同正文重试（`reused`、同 order、同序号）与改正文（409）；
   用独立 Oracle 全量扫描流，断言流恰有 512 条、每键专属主题恰一条、正文与
   SHA、网关序号全部一致；`verify` 在线 `verified`。
2. **semantics**：判重矩阵、409、404、送达后重试同序号；跨来源同名标识；
   同正文不同标识两条；`ord/o-00..23` 顺序受理 + 两来源各 12 笔跨线程顺序
   提交，Oracle 断言每来源流序号严格递增；清单冻结；回收后 **SIGTERM 重启同
   目录**，序号/清单/判重保持且新采样继续送达。
3. **faults**：启动可丢 PubAck 的帧解析 TCP 代理（逐帧识别服务器→客户端的
   JetStream PubAck JSON）。F-A 丢第一个回执后恢复，网关重试经回查采纳原序号；
   F-B 丢回执并捕获原始 `seq` 后 `SIGKILL -9` 网关，等待 `DUP_WINDOW+2=7s`
   跨过 5 秒去重窗口，再以同目录、同端口、**直连真实服务器**重启，断言恢复
   序号 == 被丢回执中的原序号、该专属主题流中恰一份、日志含 reconcile。
4. **crash**：24 笔基线送达后打开两份清单；驱动线程提交 120 笔（每笔间隔），
   主循环 6 轮「随机等待 + SIGKILL -9 + 同目录重启 + 等健康」；记录所有拿到
   200 的受理；恢复后对全部 144 键重试，断言所有已返回受理 order 不变；等全部
   送达；Oracle 断言每键恰一份且正文/序号一致；两份风暴前清单分页内容不变；
   再做 3 轮「回收请求在途时 SIGKILL + 重启」，最终回收后清单/判重/序号完好、
   deleted-open=0。
5. **offline**：停掉 nats-server（同一 file store 保留），网关继续运行，两线程
   提交 8 笔全部受理；同正文重试同结果、改正文 409；本地 status 为 accepted、
   `verify` 全部 `temporarily_unverifiable`、stats 显示断连；重启 nats-server
   （同端口同存储目录）后 8 笔全部送达，Oracle 核对恰好一次/正文/序号/每来源
   顺序，verify 全 verified。

脚本退出码 0 当且仅当全部检查通过；结构化报告含每项检查明细与全部计量证据。

## 6. 实测结果（512 × 96 KiB 完整验收，47/47 通过，64.3 s）

`tests/acceptance/run_queue_acceptance.sh`（默认参数即题目负载）以真实
nats-server v2.10.26（file store，流 `FIELD_GATEWAY`，subjects
`field.gateway.>`，`duplicate_window=5s`）+ 真实网关子进程跑完全部五阶段，
退出码 0；结构化证据见 `run-queue/queue_acceptance_report.json` 与
`run-queue/acceptance.log`。最近一次完整运行的关键数字：

- **磁盘预算（Linux 实际分配，`st_blocks*512`，与 `du -x -B1` 完全一致）**：

  | 计量点 | 字节 |
  | --- | --- |
  | 空队列目录基线 | 4,096 |
  | 回收 + 全部送达 + 终态后队列树 | 315,392（≈ 0.30 MiB） |
  | `/proc/<网关pid>/fd` 已删除仍打开 | 0 |
  | 全机 `/proc/*/fd` 扫描属于队列目录的删除占用 | 0 |
  | **净增** | **311,296 B ≈ 0.297 MiB ≤ 12 MiB（约 40 倍余量）** |

  第一次（交错进行中的）回收删除 504 个已送达 blob，释放
  49,545,216 个已分配字节（≈ 47.3 MiB），WAL 检查点压缩成功；终态
  `blobs/` 为 0、`tmp/` 为 0，仅余压缩后 WAL（175,654 B，512 条 STATE 帧）
  与两份交班快照（各 52,811 B）、锁与 meta。

- **恰好一次/序号**：全部阶段结束后流内共 **721** 条消息，与各阶段提交数
  严格一致（磁盘 512 + 语义矩阵/顺序/重启 55 + 故障注入 2 + 崩溃风暴 144 +
  离线 8 = 721），Oracle 逐键核对每个 `(source, accept_id)` 专属主题恰一条、
  正文逐字节一致、网关记录序号 == 流序号。
- **回执丢失 / 去重窗口 / 重启**：代理丢弃 F-A 的 PubAck（原始 seq 568），
  网关回查采纳 568、该主题仅 1 份；F-B 丢弃回执（原始 seq 569）后立即
  `SIGKILL -9`，等待 7 s 跨过 5 s 去重窗口，同目录重启直连服务器，恢复序号
  **569 == 原始 seq**，流中仍仅 1 份，网关日志含 `reconciled`。
- **崩溃风暴**：120 笔驱动提交中 100 笔拿到 200 受理响应、20 笔在杀进程时
  传输失败（对应题目允许的「未返回受理可整体生效或舍弃」）；6 轮
  SIGKILL/重启 + 3 轮「回收在途时 SIGKILL」后，144 个规划键全部送达且每键
  流中恰一份；**所有已返回受理的本地 order 保持不变**；风暴前打开的两份清单
  分页内容与开时快照逐字节相等；旧标识判重返回原序号。
- **离线**：停掉 nats-server 后两来源 8 笔全部受理（同正文重试同 order、
  改正文 409、verify 全部 `temporarily_unverifiable`）；同 store 目录重启
  nats-server 后 8 笔全部送达，顺序与正文核对通过，verify 转 `verified`。
- **交班清单**：两份清单分别在送达数越过 500（快照含 504 条）与更晚时刻
  打开；回收与尾批受理/发送期间两个后台读者以 40 条分页反复通读；回收完成、
  512 全送达后，两份清单分页重读与开时快照**完全相等**，分页边界
  （offset=10/limit=7、limit=1）正确；回收后 8 个旧键重试判重、改正文拒绝、
  状态序号均可查。
- 单元测试 `tests/unit/test_fieldqueue.py`：12/12 通过（0.7 s，无需 NATS），
  覆盖半写帧/坏 CRC/半写回执恢复、判重与正文冲突、重开持久化、快照冻结、
  回收活性集合与压缩后无 deleted-open、磁盘计量、HTTP 契约与离线 verify。

复现：

```bash
cd /workspace/solution
python3 tests/unit/test_fieldqueue.py
./tests/acceptance/run_queue_acceptance.sh          # 完整 47 项检查
SMOKE=1 ./tests/acceptance/run_queue_acceptance.sh  # 34 s 冒烟（48×4KiB）
```
