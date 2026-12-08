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

## 3. CLI 接口规范

- `python3 -m ran_heal_frames.cli demo [--data-dir PATH]`
  执行多基站流式解析、邻区冲突阻断、拓扑版本回滚隔离演示，输出包含 `"ok": true` 的 JSON。
- `python3 -m ran_heal_frames.cli bench [--items 600] [--data-dir PATH]`
  压测流式切分解析与落盘管线，统计总耗时（ms）、吞吐（frames/s）、P95 单帧时延（ms）与 `tracemalloc` 峰值内存（KiB），输出包含 `"ok": true` 的 JSON。
- `python3 -m ran_heal_frames.cli fuzz [--seed 42] [--iterations 40] [--data-dir PATH]`
  验证逐字节 / 随机分块 / 整包三态严格等价，并对截断残包、损坏 UTF-8、超深嵌套、注入载荷执行对抗重放，输出包含 `"ok": true` 的 JSON。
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
- `POST /api/v1/sessions/<session_id>/finish`：结束流、处理 EOF 并返回全部早吐记录、落盘工单与隔离记录。
- `GET /api/v1/orders`：分页/全量查询已落盘安全下发工单及活跃互斥租约。
- `GET /api/v1/quarantine`：查询隔离库记录。
