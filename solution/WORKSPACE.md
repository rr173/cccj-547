# 标定发布工作区（Release Workspace）

为标定接入端 `calib-access` 增加的**跨站标定发布工作区**子系统。它把一组
「站点 + 桶 + 探头键」固定为一个工作区：用建区时刻两站已有的标定值建立
不可变的初版（v0），此后所有检定读取与发布都针对工作区的版本快照；发布以
「预期当前版本号 + 整批变更」做乐观并发（CAS），检定员通过**会话凭据**固定
在某个已发布版本上分次读取，运维可回收旧版本空间，且全程具备崩溃恢复与
Linux 实际磁盘占用预算保证。

> 该子系统**只依赖 Python 标准库**（Python 3.11 可直接运行），不要求
> nats / aiohttp / pytest。原有基于 nats-py 的业务面与迁移功能保持不变；
> 当环境中装有 aiohttp 时，也可把同一套 API 挂载到原接入端进程的同一端口
> （见下文「与原接入端的集成」）。

## 1. 它解决了题目中的三个问题

| 现场问题 | 工作区机制 |
| --- | --- |
| 甲站 `probe-7` 已改、乙站同名探头未改，逐个查询读到跨站不一致的中间态 | 一次发布是**整批原子提交**：批内可同时包含甲乙两站同名探头的写入/删除，提交点是 `current.json` 的原子改名；任何读取只可能看到整批之前或整批之后的版本 |
| 检定员无法固定手上的标定版本，下午再读未查探头时读到新当前值 | 会话创建时取得当时当前版本号与随机凭据，会话内所有读取（包括开会话时从未读过的探头）都从该**不可变清单 + 内容寻址字节**中取；不同会话可停在不同版本，后续发布不影响已打开会话 |
| 旧版本占用无限增长、强制杀进程可能留下半成品 | 内容寻址 + 引用计数式 GC（只保留当前版、未关闭会话钉住的版本、显式 pin 与初版基线）；提交协议保证「部分持久内容永远不会成为当前版本」；重启自动清理临时文件并恢复；验收负载下净增长 ≈ 0.65 MiB（预算 8 MiB） |

## 2. 快速运行

### 启动工作区服务（零依赖）

```bash
cd solution
python3 -m calib_access.workspace --data-dir ./run-workspace/data \
    --host 127.0.0.1 --port 8090
# 也可以单工作区模式：--root /var/lib/calib-workspace
```

健康检查：`curl http://127.0.0.1:8090/healthz` → `{"status":"ok","service":"calib-workspace",...}`。

### 单元 / 集成测试（16 个用例，含真实 SIGKILL 重启）

```bash
cd solution
python3 tests/unit/test_workspace.py          # 标准库 unittest，无需 pytest
# 若环境装有 pytest（含 nats 工作区依赖），也可：
python3 -m pytest tests/unit/test_workspace.py -v
```

覆盖：初版导入、CAS 与三类整批拒绝、8 线程同版本竞争、会话钉版/关闭失效、
批量读取缺失态、GC 活性集合与交错、崩溃恢复与孤儿清单、磁盘计量、HTTP 层、
子进程 `SIGKILL -9` 后重启保留已确认发布/会话。

### 完整验收（题目负载 + 全部故障/磁盘判据）

```bash
cd solution
./tests/acceptance/run_workspace_acceptance.sh
# 等价于：
python3 tests/acceptance/workspace_acceptance.py \
    --workdir ./run-workspace --batches 1024 --value-size 16384
```

产物：

- `run-workspace/acceptance.log`：完整检查日志（72 项检查）；
- `run-workspace/workspace_acceptance_report.json`：每项检查、失败明细、
  磁盘计量证据；
- `run-workspace/source/`：验收用的两站源值树（**导入来源，不计入磁盘预算**）；
- `run-workspace/data/<workspace_id>/`：工作区持久数据根。

可用 `BATCHES=64 ./tests/acceptance/run_workspace_acceptance.sh` 做快速冒烟
（注意会话钉 v32 的检查要求 `BATCHES >= 33`）。

## 3. 概念模型与版本号约定

- **坐标 Coord**：`(site, bucket, key)`，例如 `("site-a","calib","probe-7")`。
  组内在建区时固定，之后不可增删成员；发布与读取引用组外坐标一律整批拒绝。
- **版本 Version**：整数，**初版为 v0**；每成功提交一批，当前版本 +1。
  因此第 32 批发布完成后当前版恰为 **v32**，1024 批后为 **v1024**。
- **清单 Manifest**：每个版本一个不可变 JSON，`entries` 为组内每个坐标给出
  `{"blob": "<sha256>"}`（有值）或 `null`（缺失：导入时无源值或被批内删除）。
  未在批中提到的坐标直接沿用当前清单中的引用，因此每批只新增变更探头的字节。
- **Blob**：原始标定字节按 SHA-256 内容寻址存于 `blobs/<前2位>/<sha256>`，
  不可变、天然去重；16 KiB 随机字节各自唯一。
- **会话 Session**：`POST .../sessions` 返回 `session_id` 与不透明凭据
  `sess-<hex>.<token>`；服务端只存 token 的 SHA-256。会话钉住开时的版本。
  关闭后记录保留为墓碑，旧凭据读取返回 `409 session_closed`（重启后依然）。
- **Pin**：显式版本保留。建区时自动写入名为 `baseline` 的 pin 保留 v0
  （即「值班员保留初版」）；也可随时 `POST .../pins` 钉任意仍在盘上的版本。
- **GC 活性集合** = `{当前版本}` ∪ `{所有未关闭会话的钉版}` ∪ `{所有 pin 的版本}`。
  其余清单与无任何活性清单引用的 blob 被回收，空分片目录与 `tmp/` 一并清理。

## 4. 磁盘布局与崩溃协议

```
<workspace_root>/
  workspace.json            # 组定义（成员坐标、id、建区时间），原子写
  current.json              # 提交指针 {"version":N,"manifest":"versions/v000000N.json"}
  versions/v0000000.json    # 不可变清单（v0 初版）
  versions/v0000001.json    # ...
  blobs/aa/<sha256hex>      # 内容寻址原始字节
  sessions/<sid>.json      # 会话记录（token 哈希、钉版、closed 标志）
  pins/baseline.json ...    # 版本保留记录
  locks/store.lock          # flock：跨进程互斥（进程被杀时内核自动释放）
  tmp/blobs/*.tmp           # 在写 blob；tmp/manifests/*.tmp
```

**提交序列（第 4 步的 `current.json` 原子改名是唯一提交点）**：

1. 进程内锁 + `flock` 临界区中校验 `expected_version == current`，并完成
   整批校验（形状、组内范围、批内重复）——任何不通过都在写任何字节前拒绝；
2. 每个 put 的字节先写 `tmp/` 临时文件，`flush + fsync` 后 `os.replace`
   进 CAS 树并 fsync 分片目录（同名内容已存在则直接复用）；
3. 新清单经临时文件 + fsync + 原子改名写入 `versions/vNNNNNNN.json`；
4. `current.json` 经临时文件 + fsync + `os.replace` 原子切换并 fsync 根目录；
   随后更新内存当前清单，向发布者返回新版本号。

崩溃语义：

- 杀在第 4 步之前：`current.json` 仍指旧版，批次**整批未生效**；残留临时文件
  与（可能已写好的）孤儿清单不被任何指针引用，重启时清理 `tmp/`，GC 回收孤儿。
  「只留下部分持久内容的批次」在结构上不可能成为当前版本。
- 杀在第 4 步之后：提交已持久化；客户端可能没收到响应——该发布要么已整批生效
  （重试带旧预期版本会得到 `409 stale_version`，正是题目允许的二义性），要么
  （若杀在更早）整批舍弃。验收的崩溃风暴中实测两种情形都出现过，不变量始终成立。
- 重启时 `WorkspaceStore.open` 获取 flock、清理 `tmp/`、读取 `current.json`
  与其清单；已确认的发布、会话创建/关闭均在原子文件替换后才返回成功，因此
  重开后原样生效；有效会话可继续读，发布与 GC 可继续。

**并发**：单进程内所有变更（发布/开会话/关闭/pin/GC）走同一把可重入锁，
CAS 在锁内基于内存当前版判定；HTTP 前端为 `ThreadingHTTPServer`，故两个发布者
拿同一预期版本并发提交时恰有一个成功。读路径不加锁：清单与 blob 不可变，
GC 只会删除活性集合之外的文件；GC 与读/发布/开会话交错时不会删掉在读版本的
任何字节。跨进程由 `locks/store.lock` 的非阻塞 flock 防止两个服务同根启动。

## 5. HTTP API 契约

控制面与原接入层风格一致：JSON 请求/响应、稳定错误码与 HTTP 状态；
探头数据读取返回**原始字节**（`application/octet-stream`）。所有路径同时接受
`/v1/workspaces` 与单数 `/v1/workspace` 前缀。

### 5.1 建区（初版导入）

```http
POST /v1/workspaces
Content-Type: application/json

{
  "name": "cross-station-calib",
  "sites": ["site-a", "site-b"],
  "buckets": ["calib"],
  "keys": ["probe-1","probe-2","probe-3","probe-4","probe-5","probe-6","probe-7","probe-8"],
  "source": {"type": "dir", "path": "/abs/path/to/source"}
}
```

成员也可用显式列表 `members:[{"site":...,"bucket":...,"key":...}, ...]`
（与 `sites×buckets×keys` 二选一）。`source.type` 支持：

- `dir`：从 `<path>/<site>/<bucket>/<key>` 读现有原始字节（验收负载使用；
  key 做百分号编码）；文件不存在视为缺失；
- `http`：从正在运行的标定接入端导入
  `GET {base_url}/v1/sites/{site}/buckets/{bucket}/keys/{key}`（404→缺失），
  对应「验收期间两站存储路由固定」；
- `inline`：请求内直接给 `values:[{site,bucket,key,value_b64}]`（测试/内嵌用）；
- `none`：全部成员初版缺失。

响应 `201`：工作区状态，含 `workspace_id`、`current_version: 0`、`members`、
`pins`（含自动 `baseline`）、`disk` 计量。

```bash
curl -s http://127.0.0.1:8090/v1/workspaces | python3 -m json.tool   # 列表
curl -s http://127.0.0.1:8090/v1/workspaces/<wid> | python3 -m json.tool
```

### 5.2 发布一批变更（CAS）

```http
POST /v1/workspaces/<wid>/releases
Authorization: （管理面，无需会话凭据）
Content-Type: application/json

{
  "expected_version": 0,
  "batch_id": "optional-client-uuid",
  "changes": [
    {"site":"site-a","bucket":"calib","key":"probe-7","op":"put",
     "value_b64":"<base64 原始字节>"},
    {"site":"site-b","bucket":"calib","key":"probe-7","op":"delete"}
  ]
}
```

- put 的值字段名兼容 `value_b64` / `value_base64` / `value`（base64）；
- delete 不带值；未出现的坐标沿用当前值；
- 成功 `200`：`{"workspace_id":...,"version":1,"expected_version":0,
  "batch_id":...,"applied":[...],"change_count":2}`。

整批拒绝（无任何版本推进、无部分写入成为当前版）：

| 情形 | 状态 | `error` 码 |
| --- | --- | --- |
| `expected_version` 不等于当前版（含并发落败） | 409 | `stale_version`（details 含 expected/current） |
| 坐标不在组内 | 400 | `probe_out_of_group` |
| 同一坐标在批内出现多次 | 400 | `duplicate_probe_in_batch` |
| JSON/字段/操作非法 | 400 | `invalid_request` / `invalid_batch` |
| 工作区不存在 | 404 | `workspace_not_found` |

别名路径：`/releases` 亦可写 `/publish`、`/batches`。

### 5.3 检定会话与版本化读取

```http
POST /v1/workspaces/<wid>/sessions   #  body 可选 {"label":"verifier-1"}
# 201 {"session_id":"sess-...","credential":"sess-....<token>","version":32,...}
```

单次读（原始字节；版本内缺失返回 404 JSON `probe_absent_in_version`）：

```bash
curl -sS -D - \
  -H "Authorization: Bearer sess-xxxx.yyyy" \
  http://127.0.0.1:8090/v1/workspaces/<wid>/session-probes/site-a/calib/probe-7 \
  -o probe7.bin
# 响应头含 X-Workspace-Version: 32、X-Blob-Sha256、Cache-Control: no-store
```

分批读（一次多个坐标，显式 present 标志，缺失不报错）：

```http
POST /v1/workspaces/<wid>/session-read
Authorization: Bearer <credential>
Content-Type: application/json
{"probes":[{"site":"site-a","bucket":"calib","key":"probe-1"}, ...]}
# 200 {"workspace_id":...,"version":32,"reads":[
#   {"site":...,"present":true,"value_b64":"...","blob_sha256":"..."},
#   {"site":...,"present":false}]}
```

凭据也可用 `X-Session-Credential` 头或 `?credential=` 传递；批量读也可把
`"credential"` 放在 JSON 体中。

结束会话：

```bash
curl -s -X POST -H "Authorization: Bearer <credential>" \
  http://127.0.0.1:8090/v1/workspaces/<wid>/sessions/close
# 或 DELETE /v1/workspaces/<wid>/sessions/<sid>（凭据须属于该 sid）
```

结束后旧凭据再读：`409 {"error":"session_closed",...}`；伪造/未知凭据：
`401 invalid_session_credential`。

### 5.4 运维：pin / GC / 版本与磁盘

```bash
# 钉住任意仍保留的版本（值班员保留初版也可显式做一次；baseline pin 已自动保留 v0）
curl -X POST .../pins -d '{"version":0,"name":"duty-officer-initial"}'
curl .../pins                       # 列出 pin
curl -X DELETE .../pins/baseline   # 解除（一般不建议删 baseline）

# 回收旧版空间（可先 {"dry_run":true} 预览）
curl -X POST .../gc -d '{}'
# 返回 live_versions、reclaimed_versions、removed_blob_count、
# freed_allocated_bytes、disk_before/disk_after

curl .../versions                   # 盘上所有清单及 live 标志
curl .../versions/32/probes/site-a/calib/probe-7   # 管理面读任意保留版本（原始字节/404）
curl .../disk                       # 实际分配计量（含本进程已删除但打开的文件）
```

## 6. Python 库与客户端

核心是同步、线程安全的 `WorkspaceStore`，可直接嵌入其它进程或测试：

```python
from calib_access.workspace import WorkspaceStore, Coord, Change
from calib_access.workspace.sources import DirSource

ws = WorkspaceStore.create("/var/lib/calib-ws/ws-1", name="cross-station",
                           members=[Coord("site-a", "calib", f"probe-{i}") for i in range(1, 9)]
                                  + [Coord("site-b", "calib", f"probe-{i}") for i in range(1, 9)],
                           source=DirSource("/data/existing-calib"))
ws.publish(0, [Change(Coord("site-a","calib","probe-7"), "put", value=b"\x00..." ),
               Change(Coord("site-b","calib","probe-7"), "delete")])
s = ws.open_session("verifier")
ws.read_session_probe(s.credential, Coord("site-a","calib","probe-7"))
ws.close_session(s.credential)
ws.gc()
ws.close()
# 重开：ws = WorkspaceStore.open("/var/lib/calib-ws/ws-1")
```

HTTP 客户端（验收脚本与测试使用，仅 urllib）：

```python
from calib_access.workspace.client import WorkspaceClient
c = WorkspaceClient("http://127.0.0.1:8090")
c.wait_healthy()
wid = c.create_workspace(name="x", sites=["site-a","site-b"], buckets=["calib"],
                         keys=[f"probe-{i}" for i in range(1, 9)],
                         source={"type":"dir","path":"/data/source"})["workspace_id"]
c.publish(wid, 0, [c.put_change("site-a","calib","probe-7", b"..."),
                   c.delete_change("site-b","calib","probe-7")])
s = c.open_session(wid)
data = c.read_session_probe(wid, s["credential"], "site-a", "calib", "probe-7")  # None=缺失
c.close_session(wid, s["credential"])
c.gc(wid)
```

多工作区进程用 `WorkspaceRegistry(data_dir)`（HTTP 服务内部即此对象）；
单根模式 `WorkspaceRegistry(None, fixed_root="/path/to/ws")`。

## 7. 与原接入端（aiohttp）的集成

原 `calib_access` 入口在装有 aiohttp+nats 的环境中可加 `--workspace-data-dir`，
把同一套 `/v1/workspaces...` 契约挂到既有端口（工作区调用经
`asyncio.to_thread` 执行，不阻塞事件循环）：

```bash
python3 -m calib_access --config deploy/config/routing.local.json \
    --port 8080 --workspace-data-dir ./run-workspace/data
```

无第三方依赖的独立工作区服务 `python3 -m calib_access.workspace` 是验收与
密封镜像中的主运行方式；两者共用 `calib_access.workspace.api.handle_request`，
行为与错误码完全一致。

## 8. 验收实测结果（8 探头 × 2 站 × 1024 批 × 16 KiB）

`tests/acceptance/workspace_acceptance.py` 以真实子进程 HTTP 服务执行题目负载，
最近一次完整运行（1024 批，每批甲乙同名探头各一份独立 SHAKE-256 生成、
gzip 后仍为 16407/16384 字节的不可压缩值）结果：

- **72/72 项检查通过**，退出码 0；1024 批顺序提交约 32 s（≈32 批/s）；
- 第 32 批后打开的两个会话均钉在 **v32**；1024 批后当前为 **v1024**；
- GC 活性集合恰为 `{0, 32, 1024}`，回收 1022 个旧清单；两个 v32 会话在
  GC 前后、以及最终 `SIGKILL -9` 重启后，对全部 16 个坐标的单读/批读/
  重复读均与 v32 预言字节逐字节一致；当前 v1024 与初版 v0 同样完整；
- GC 删除 **2016** 个无引用 blob，释放 `33,030,144` 个已分配字节；
  回收后盘上恰有 **48** 个活 blob（3 个版本 × 16 坐标 × 16 KiB），
  占用 `786,432` 字节；
- **磁盘预算（Linux 实际分配，`st_blocks*512`，含树内持久数据、`tmp/`
  临时文件与 `/proc/<pid>/fd` 下已删除仍打开文件；来源目录除外）**：

| 计量点 | 字节 |
| --- | --- |
| 初版刚建立后基线 | 380,928（≈ 0.36 MiB） |
| GC + 全部读取 + 重启校验后终态 | 1,064,960（≈ 1.02 MiB，与 `du -x -B1` 完全一致） |
| 已删除但仍占用 | 0 |
| **净增长** | **684,032 字节 ≈ 0.652 MiB ≤ 8 MiB** |

- 崩溃阶段：3 轮「发布风暴 + `SIGKILL -9` + 同数据目录重启」，每轮风暴在
  被杀前有 38–40 笔拿到成功响应的批次，重启后逐版本清单字节全部完好；
  个别在途发布在杀进程时已提交但响应丢失（允许的整批生效情形），当前指针
  始终指向完整清单；杀前打开的会话重启后可读、杀前关闭的会话重启后仍返回
  `session_closed`；重启后发布与 GC 均继续成功。

复现实验的机器/文件系统为 Linux ext4（`/workspace`），计量脚本同时给出
`st_blocks` 求和、GNU `du -B1` 交叉校验与 `/proc/<pid>/fd` 删除文件扫描；
完整结构化证据见 `run-workspace/workspace_acceptance_report.json`。

## 9. 需求对照

| 题目要求 | 实现位置 | 验证 |
| --- | --- | --- |
| 指定站点/桶/键组并用当时值建初版 | `model.expand_group`、`store.WorkspaceStore.create`、`sources.*`、`api` POST `/v1/workspaces` | 单测 + 验收 Phase C v0 全量比对 |
| 初版导入期源值无其他写入 | 由现场保证（题目给定）；导入为建区临界区内逐坐标点读，source 可固定为 dir/http | 验收源树只写一次 |
| 读取与发布都针对工作区、路由固定 | 工作区自含不可变版本；source 位置显式固定，不依赖迁移/重载 | 全部验收走工作区 API |
| 预期版本 CAS + 整批变更（写/删/未提沿用） | `store.publish` | 单测 + 验收 1024 批 + 8 路竞争 |
| 过时版本/越组/批内重复整批拒绝 | `StaleVersionError`/`OutOfGroupError`/`DuplicateProbeError`，校验先于写入 | 验收拒绝矩阵 + 竞争落败方无副作用 |
| 同版本并发仅一个成功（不同探头亦然） | 进程内锁 + 锁内 CAS；HTTP 多线程 | 单测 8 线程 + 验收 8 线程 |
| 会话凭据固定当时版本、分次读全部探头的原始字节/缺失 | `open_session`/`read_session_probe(_many)`，清单含全组成员 | 两个 v32 会话 × 16 坐标 × 多轮 |
| 不同会话留不同版本、发布不影响旧会话 | 不可变清单 + 内容寻址 | 单测 s0/s1/s2 |
| 结束后旧凭据明确失败 | 关闭写墓碑，`SessionClosedError` 409 | 单测 + 验收 + 重启后 |
| GC 回收旧空间且与发布/开会话/读交错安全 | `gc` 活性集合 + 无锁读 + flock | A2 四线程交错 2018 次读、Phase C GC 读者线程 |
| 强杀后已确认发布/会话生效；未回执可全成或全弃；半成品不成当前版 | 原子 current 指针提交协议 + fsync + 重启恢复 | 单测 SIGKILL + 验收 3 轮风暴 + 孤儿清单模拟 |
| 重开后有效会话可读、可继续发布/回收 | `WorkspaceStore.open` 恢复 | Phase B/D |
| 8 探头/1024 批/16KiB 难压缩、保留初版与两个 v32 会话、GC 后可读 | 验收负载与 pin/会话活性 | Phase C/D 72 项检查 |
| 实际分配增量 ≤ 8 MiB（含持久数据/临时/删除占用，排除来源） | `diskutil` 计量 + CAS/GC 只留三版 | 实测 +0.652 MiB，报告含逐项证据 |
