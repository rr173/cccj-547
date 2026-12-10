# 标定值在线接管（基于 nats-py 的校准 KV 接入层）

在 nats-py 之上实现的单实例接入层 `calib-access`：以**站点 + 探头键**为两站提供
标定值的读、写、删除与变更订阅，并支持在业务运行期间把一个站点的存储从源
JetStream **在线接管**到目标 JetStream，同时让短时离线的告警分析端用旧游标补齐
它错过的每一次变更。

## 为什么需要它（原生 KV 的两个缺口）

1. **普通 KV 监听会丢中间变更。** 甲站把 `probe-7` 从 `11` 改成 `12`、删除、再写回
   `11`，重开的 KV watcher 初始只能看到最后的 `11`。接入层把每次**已确认**的写/删
   追加到该站点的有序变更日志，分析端按游标续读，覆盖、删除、恢复原值等每一次
   变更都恰好返回一次。
2. **KV 没有可跨实例续读的游标。** 两站各自的 JetStream 上同名桶、同键、本地修订号
   都从 `1` 开始，客户端换连实例即读到另一站的值。接入层以**站点**为归属维度：
   路由按站点分发，迁移到同一实例后各站使用站点专属的物理桶
   （`calib__site-a`），游标形如 `site-a:42`，与具体存储实例无关，迁移前后持续有效。

## 架构

```
                 业务读写 (PUT/GET/DELETE)            管理面 (migrate/reload/status)
  站客户端 ──►  ┌──────────────────────────────┐  ◄── 值班员
  分析端  ──►  │         calib-access          │      （游标/变更订阅亦经此入口）
               │  路由表(站点→实例+物理桶)      │
               │  每站点写锁 + 有序变更日志      │
               └───────┬──────────────┬───────┘
                       │              │
                nats://source   nats://target
                KV calib        KV calib            （乙站原有）
                                KV calib__site-a    （甲站接管后）
```

- **数据面**：`Router` 按路由表把 `(site, bucket, key)` 映射到
  `(JetStream 实例, 物理桶)`。同站写/删经站点锁串行化，成功后才追加变更日志并返回；
  读不加锁，进入时解析一次路由，在途请求不受重载/切换影响。
- **变更日志**：每站点一条只增序列（`seq` 从 1 连续递增）。游标 = `站点:seq`，
  表示"已处理到 seq"。日志属于站点而非实例，因此**迁移前后游标语义不变**；
  迁移自身的拷贝操作从不进入日志。
- **迁移**（一次一个、单向）：后台增量 diff 轮把源桶当前值复制到目标实例的站点专属
  桶；收尾时在站点写锁内做最后一轮权威 diff 并原子切换路由、落盘新配置。
  切换前已确认的写入都在拷贝集合内，切换后的写入直达目标——接管期间业务零中断。
- **退役判定**：迁移完成且旧路由在途计数归零时，`GET /admin/migrations/{site}`
  返回 `source_retirable: true`，此时甲站旧存储即可停用。

## API

业务面（`PUT`/`GET`/`DELETE` 的请求体与响应体均为原始字节）：

| 方法与路径 | 说明 |
| --- | --- |
| `PUT /v1/sites/{site}/buckets/{bucket}/keys/{key}` | 写入标定值；返回 `{seq, cursor}` |
| `GET /v1/sites/{site}/buckets/{bucket}/keys/{key}` | 读当前值；不存在返回 404 |
| `DELETE /v1/sites/{site}/buckets/{bucket}/keys/{key}` | 删除已有标定值（不存在返回 404） |
| `POST /v1/sites/{site}/cursor` | 取得从当前开始跟踪该站的游标 |
| `GET /v1/sites/{site}/changes?cursor=..&wait=..&limit=..` | 游标之后的变更（长轮询），每项含站点、键、原始值(base64)或删除标记、下一游标 |

管理面：

| 方法与路径 | 说明 |
| --- | --- |
| `POST /admin/migrate` `{"site":"site-a"}` | 发起在线接管（202；进行中返回 409） |
| `GET /admin/migrations/{site}` | 进度；`source_retirable` 指示旧存储可停用 |
| `POST /admin/reload` | 平滑重载路由配置文件（在途请求正常完成） |
| `GET /admin/routes` | 当前生效路由表 |
| `GET /admin/changes/{site}` | 变更日志全量转储（审计/验收用） |

## 语义保证

- 同站已成功返回的写入，对之后发起的读取生效，直到被更新的变更覆盖；
  删除后读作不存在（404），同键重写后读到新值。
- 同站第一笔写入成功返回后才发起的第二笔写入，在变更流中排在它之后；
  相同字节先后写两次是两条独立变更。
- 游标之后已确认的每项变更恰好返回一次，包括后来被覆盖、删除或恢复原值的变更；
  已处理位置不再返回；其他站点数据与迁移自身的存储操作不出现在续读结果中。
- 值班窗口内取得的游标在迁移结束后的续读中仍有效。
- 即使桶名、探头键、本地修订号碰撞，两站标定值各自归属（站点级物理桶隔离）。

范围说明（本次）：单在役接入实例（变更日志随进程存续）、一次单向迁移、
受管写入都经同一业务入口、标定值无自动到期。

## 目录

```
calib_access/        接入层（config / backends / router / migration / changelog / server）
clients/             持续读写客户端 workload.py、告警分析端 analyzer.py
deploy/              Dockerfile.access / Dockerfile.client / docker-compose.yml / config/
tests/unit/          单元测试（内存 FakeKV，覆盖路由、迁移、变更日志语义）
tests/acceptance/    验收编排 orchestrate.py + run_local.sh / run_compose.sh
```

## 运行

单元测试（无需 NATS）：

```bash
cd solution && /workspace/.venv/bin/python -m pytest
```

本地验收（两个真实 JetStream 进程 + 接入层 + 两客户端 + 分析端）：

```bash
solution/tests/acceptance/run_local.sh
```

容器验收（独立源/目标 JetStream 容器 + 两个独立客户端容器）：

```bash
solution/tests/acceptance/run_compose.sh
```

验收流程：直连两种子实例播种两站既有值 → 两客户端持续读写 → 重载路由 →
发起甲站迁移并在复制期间完成 `probe-7` 改值/删除/重建 → 迁移完成、旧路由排空 →
再次重载（迁移已改写配置文件）→ 停用甲站旧实例 → 分析端用旧游标恢复 →
校验全程零非预期失败、变更流恰好一次且有序、两站当前值与已确认写入一致。
