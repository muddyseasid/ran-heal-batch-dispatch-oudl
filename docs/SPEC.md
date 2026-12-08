# 协议规范与接口契约（SPEC）

## 1. SSE / JSON 自愈流线协议

### 1.1 传输编码与帧分隔

- 字符编码：UTF-8；允许流起始位置存在 3 字节 BOM（`0xEF 0xBB 0xBF`），解析器自动剥离且不计入首帧字段名。
- 行分隔符：兼容 LF（`\n`）、CRLF（`\r\n`）及单独 CR（`\r`）；连续空行触发一次 SSE 事件分发。
- 支持字段：`event:`、`id:`、`retry:`、`data:` 及以 `:` 开头的注释保活行；字段冒号后允许存在单个可选前导空格。
- 多行 `data:` 字段按出现顺序以 `\n` 拼接为完整 JSON 文本，支持跨分块反斜杠转义（`\"`、`\\`、`\n`、`\uXXXX`）。

### 1.2 事件类型与状态转移

| 事件名 (`event`) | 语义类别 | 裁决路径 | 关键 JSON 字段 |
|---|---|---|---|
| `alarm_ctx` | 告警上下文头 | 增量早吐 | `alarm_id`, `ne_id`, `cell_id`, `severity`, `summary` |
| `diag_metric` | 只读指标遥测 | 增量早吐 | `ne_id`, `metric`, `value`, `unit` |
| `diag_note` | 排障说明文本 | 增量早吐 | `ne_id`, `note` |
| `heal_action` | 自愈控制动作 | 低危早吐 / 高危缓冲 | `action_seq`, `ne_id`, `command`, `params`, `risk_level` |
| `rollback_step` | 回滚预案步骤 | 与动作绑定缓冲 | `for_action_seq`, `ne_id`, `rollback_command`, `params` |
| `session_seal` | 会话提交封口 | 触发缓冲核验与原子落盘 | `total_actions`, `checksum` (可选) |
| `heartbeat` | 链路保活 | 忽略/记账 | `ts` (可选) |

合法状态路径：
- `IDLE` 仅接受 `alarm_ctx`（进入 `ALARM_HEADER`）或 `heartbeat`。
- `ALARM_HEADER` / `DIAGNOSTIC_STREAM` 接受 `diag_metric`、`diag_note`（转入 `DIAGNOSTIC_STREAM`）、`heal_action`（转入 `ACTION_STAGING`）或 `session_seal`（进入 `CLOSED`）。
- `ACTION_STAGING` 接受后续 `heal_action`、`diag_note`、`rollback_step`（进入 `ROLLBACK_PLAN`）或仅含低危只读动作时的 `session_seal`。
- `ROLLBACK_PLAN` 接受追加 `rollback_step`、下一批 `heal_action` 或 `session_seal`（进入 `CLOSED`）。
- `CLOSED` 后不再接受业务帧；若收到非法转移帧，隔离该帧并保留会话后续恢复能力。

### 1.3 安全与资源上限

- `max_session_buffer_bytes`: 默认 `65536` 字节，超限返回背压异常 `BufferQuotaExceededError`。
- `max_frame_bytes`: 默认 `32768` 字节，单帧超限立即隔离并触发流重同步。
- `max_nesting_depth`: 默认 `12` 层，防止恶意深嵌套 JSON 消耗栈空间。
- 命令参数禁止包含 shell 注入片段（`;`、`&&`、`||`、`` ` ``、`$()`、`../`、`|`）。

## 2. 跨网元冲突校核与裁决规则

按优先级从高到低依次评估，命中即阻断并返回明确冲突码：

1. `INJECTION_DETECTED`：参数或命令含命令注入或路径穿越特征。
2. `STALE_TOPOLOGY_VERSION`：会话锁定的拓扑版本与当前活跃版本不一致。
3. `UNKNOWN_NE` / `FORBIDDEN_COMMAND`：目标网元或命令不在锁定拓扑版本的白名单内。
4. `NEIGHBOR_MUTEX_CONFLICT`：目标网元或其 Xn 邻区网元当前持有活跃的高危互斥租约。
5. `CLUSTER_QUOTA_EXCEEDED`：集群内同时生效的高危动作数已达上限。
6. `RF_PARAM_OUT_OF_RANGE`：`tx_power_dbm` 超出 `[10.0, 46.0]` 或 `tilt_deg` 超出 `[0.0, 15.0]`。
7. `MISSING_ROLLBACK_PLAN`：高危动作未附带对应 `rollback_step`。

幂等键格式：`<session_id>:<action_seq>:<sha256(canonical_action_json)[:16]>`。重复提交同幂等键返回既有工单编号，不重复占用邻区互斥租约。

### 2.1 封口批次裁决与批次结论（batch conclusion）

- 一次 `session_seal` 对应的全部暂存 `heal_action`（含已附着的 `rollback_step` 与 `depends_on_seq` 依赖边）构成一个**封口批次**；批次边界由系统按会话封口与规范 `action_seq` 排序裁决，不随帧到达顺序、依赖出现位置或字节切分改变。
- 裁决为整包纯函数：先在单一拓扑/租约快照上按 `(action_seq, frame_index)` 规范序做依赖闭包定点解析，再逐单执行 §2 优先级校核；同批已放行的高危动作以临时占用集参与邻区互斥/配额判定。
- 依赖传播规则：
  - 前置动作被任一规则阻断（含 `NEIGHBOR_MUTEX_CONFLICT` 租约拦截、`RF_PARAM_OUT_OF_RANGE` 等）时，所有传递依赖它的动作判定为 `DEPENDENCY_BLOCKED`，**不得单独生成执行单**；结论中记录 `blocker_seq` 与 `root_reason_code`（根因冲突码）。
  - 依赖目标不在本批为 `DEPENDENCY_MISSING`；依赖图成环为 `CYCLIC_ACTION_DEPENDENCY`/`DEPENDENCY_CYCLE`，环上动作一律不放行。
  - 被依赖抑制的动作不占用邻区租约与集群配额。
- 批次结论 `BatchConclusion` 包含 `batch_id`（会话+规范动作内容的内容哈希，同整包同 ID）、`verdict`（`EMPTY`/`FULLY_DISPATCHED`/`PARTIALLY_DISPATCHED`/`REJECTED`）、计数、`conclusion_digest`（规范逐单去向摘要，可 `verify_digest` 复核）以及逐单 `BatchItemVerdict`（`disposition`、`reason_code`、`blocker_seq`、`order_id`、`quarantine_entry_id` 等）。
- 落盘次序：批次结论（含逐单裁决）先于任何执行单写入 `batch_conclusions`/`batch_item_verdicts` 表；每个落盘工单携带 `batch_id` 反向关联结论。因此同批一条参数越界时，其余合法动作可在 `PARTIALLY_DISPATCHED` 结论下逐单放行（不整批退回，避免拖住独立恢复小区），但任何工单都不可能在缺少批次结论时落盘，同批结论也不会悬空。
- 乱序事件、`depends_on_seq` 后置、整包/逐字节/随机分块三种喂入形态下，同一逻辑批次的 `batch_id`、`conclusion_digest` 与逐单 `(disposition, reason_code, blocker_seq, root_reason_code, order_seq)` 必须严格一致。
- 性能 SLO：流式管线吞吐不低于 **2400 frames/s**，单帧尾时延（P95）不高于 **1.5 ms**（由 `cli bench` 输出 `throughput_frames_per_sec`/`p95_frame_latency_ms` 及 `slo.passed` 度量）。

## 3. CLI 接口规范

- `python3 -m ran_heal_frames.cli demo [--data-dir PATH]`
  执行多基站流式解析、邻区冲突阻断、拓扑版本回滚隔离演示，输出包含 `"ok": true` 的 JSON。
- `python3 -m ran_heal_frames.cli bench [--items 600] [--data-dir PATH]`
  压测流式切分解析与落盘管线，统计总耗时（ms）、吞吐（frames/s）、P95 单帧时延（ms）与 `tracemalloc` 峰值内存（KiB），输出包含 `"ok": true` 的 JSON。
- `python3 -m ran_heal_frames.cli fuzz [--seed 42] [--iterations 40] [--data-dir PATH]`
  验证逐字节 / 随机分块 / 整包三态严格等价，并对截断残包、损坏 UTF-8、超深嵌套、注入载荷执行对抗重放，输出包含 `"ok": true` 的 JSON。
- `python3 -m ran_heal_frames.cli batch [--seed 42] [--items 600] [--data-dir PATH]`
  运行封口批次裁决探针：构造“邻区租约拦下前置闭锁 + 依赖复位不得单独成单 + 一条参数越界 + 独立恢复小区放行”矩阵，校验规范序/逆序/乱序裁决摘要一致、整包/逐字节/随机切分端到端一致、结论与工单持久化，并输出裁决吞吐与 SLO 判定，输出包含 `"ok": true` 的 JSON。
- `python3 -m ran_heal_frames.cli serve [--host 0.0.0.0] [--port 8000] [--data-dir PATH]`
  启动基于 `http.server.ThreadingHTTPServer` 的 HTTP 服务。

默认 `--data-dir` 优先读取环境变量 `DATA_DIR`，未设置时使用系统临时目录下的 `ran_heal_frames` 子目录，不向源码目录写入任何状态文件。

## 4. HTTP API 契约

- `GET /healthz`：健康检查，返回 `200` 与 `{"ok": true, "active_topology_version": <int>, ...}`。
- `GET /routes`：返回全部已注册路由列表。
- `GET /api/v1/topology/versions`：查询历史及当前活跃拓扑版本。
- `POST /api/v1/topology/versions`：基于 `expected_version` 乐观锁发布新拓扑版本（版本不匹配返回 `409`）。
- `POST /api/v1/topology/rollback`：回滚活跃拓扑至指定历史版本并使陈旧未提交会话失效。
- `POST /api/v1/sessions`：为指定基站网元开启自愈流会话并锁定当前拓扑版本。
- `POST /api/v1/sessions/<session_id>/chunks`：追加流式 SSE 文本或 Base64 字节分块，即时返回早吐诊断与隔离事件。
- `POST /api/v1/sessions/<session_id>/finish`：结束流、处理 EOF 并返回全部早吐记录、落盘工单与隔离记录；响应额外包含 `batch_conclusions`（本会话全部批次结论）与 `batch_conclusion`（最近一个，含逐单裁决）。
- `GET /api/v1/orders`：分页/全量查询已落盘安全下发工单及活跃互斥租约；工单含 `batch_id`，可回溯所属批次结论。
- `GET /api/v1/quarantine`：查询隔离库记录。
- `GET /api/v1/batches`：查询全部封口批次结论（含逐单 `items` 裁决清单与 `conclusion_digest`/`digest_verified`）。
- `GET /api/v1/batches/<batch_id>`：查询单个批次结论及其可逐单核对的执行单/隔离记录关联；不存在返回 `404`。
