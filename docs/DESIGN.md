# 系统架构与模块设计（DESIGN）

## 1. 设计目标

`ran_heal_frames` 面向无线接入网（RAN）基站故障自愈脚本的流式在线解析与安全下发场景。上游大模型或规则引擎在排查基站告警（如驻波比异常、RRU 过温、小区退服、Xn 切换失败）时，通过 SSE 事件流持续输出诊断信息、可执行 MML/控制指令以及对应的回滚步骤。本系统负责在任意网络分块到达的情况下，严格还原帧语义，校验跨网元邻区互斥与拓扑版本一致性，并生成原子落盘的安全下发工单。

## 2. 分层有向无环架构

系统由 8 个物理独立的业务子包和顶层编排入口（`coordinator.py`、`cli.py`、`http_api.py`）组成，子包之间严格遵循单向依赖（DAG），跨子包交互仅通过各子包的 `contracts.py`、`service.py` 或 `__init__.py` 公开门面进行：

```text
                +-------------------------------+
                |    coordinator / cli / http   |
                +---------------+---------------+
                                |
        +-----------------------+-----------------------+
        v                                               v
dispatch_gate_policy                           cell_stream_mux
  |      |      |                                       |
  |      |      +-------------------+                   |
  v      v                          v                   |
batch_settlement          corrupt_script_vault       |
  |      |      |                  |                   |
  |      |      +---------+--------+                   |
  v      v                v                           |
ne_conflict_checker                                     |
        |                                               |
        v                                               |
heal_script_fsm                     |                   |
        |                           |                   |
        v                           |                   |
sse_frame_lexer                     |                   |
        |                           |                   |
        v                           v                   v
multibyte_utf8_stitch           tower_checkpoint_db (SQLite WAL)
```

### 各子包职责

1. **`tower_checkpoint_db`**（持久化基础层）
   - 使用 SQLite WAL 模式维护 `topology_policies`（拓扑策略版本表，含邻区邻接图、命令白名单与并发上限）、`heal_sessions`（多基站自愈会话状态与已提交字节水位）、`dispatch_orders`（经幂等键去重的安全下发工单）、`ne_mutex_leases`（网元级互斥租约）以及 `quarantine_records`（隔离日志）。
   - 所有版本变更与回滚均通过 `BEGIN IMMEDIATE` 事务下的比较并交换（CAS）版本校验完成，拒绝过期写入覆盖。

2. **`multibyte_utf8_stitch`**（增量字节流解码层）
   - 维护最多 3 字节的跨块残余字节缓存，按 RFC 3629 逐字节状态机拼接 2/3/4 字节 UTF-8 序列（中文告警文本、Emoji 状态标识、组合变音符）。
   - 仅在流字节偏移 0 处剥离 UTF-8 BOM（`\xef\xbb\xbf`），即使 BOM 被拆散在多个单字节分片中也可准确识别；流中出现的合法 `U+FEFF` 原样保留。
   - 显式拦截 UTF-8 编码的 UTF-16 代理对（`U+D800..U+DFFF`）、过长编码（overlong）以及非法续接字节，输出替换字符并记录故障偏移，同时持续维护精确的 `byte_offset` 与 `char_offset`。

3. **`sse_frame_lexer`**（增量 SSE 与 JSON 词法扫描层）
   - 消费解码后的文本片段，使用有界片段列表及字节计数器累积行与字段，避免大流下反复字符串拼接引起的二次复杂度开销。
   - 完整处理 `\r\n`、`\n`、`\r` 混合换行，即使 `\r` 与 `\n` 分别落在相邻分片，也不会误判为空行从而提前切分 SSE 帧。
   - 支持 `event:`、`id:`、`retry:`、注释行 `:` 与多行 `data:` 续行拼接；内嵌增量 JSON 结构扫描器实时跟踪字符串引号、跨块反斜杠转义（`\"`、`\\`、`\uXXXX`）与大括号/中括号嵌套深度。

4. **`corrupt_script_vault`**（异常隔离与流重同步层）
   - 对接畸形帧、超深嵌套、未闭合引号、EOF 截断残包、命令注入特征（如 shell 管道、子命令替换、路径穿越）以及过期拓扑版本帧。
   - 记录脱敏片段与结构化故障码，持久化至隔离表；同时提供 `resync_stream` 能力，跳过损坏载荷并定位到下一合法 SSE 帧边界（空行 + 已知字段前缀），保证同一会话后续正常帧继续解析。

5. **`cell_stream_mux`**（多基站流接入与背压隔离层）
   - 按 `session_id` 隔离多个并发基站（gNodeB/eNodeB）的自愈流，开启会话时向 `tower_checkpoint_db` 读取并锁定当前活跃的 `topology_version`。
   - 采用带读游标 `head` 的 `bytearray` 增量缓冲区，仅在已消费字节达到阈值时压缩切片，确保吞吐近似线性；严格限制单会话与全局缓冲字节上限，超限时抛出明确背压错误而不影响其他会话。

6. **`heal_script_fsm`**（自愈协议状态机层）
   - 定义基站自愈流的合法协议阶段：`IDLE -> ALARM_HEADER -> DIAGNOSTIC_STREAM -> ACTION_STAGING -> ROLLBACK_PLAN -> COMMIT_SEAL -> CLOSED`。
   - 拒绝越序转移（如未声明告警上下文即下发重启命令、无动作暂存即提交回滚、重复封口），对超过最大嵌套深度或 JSON 解析失败的载荷返回协议故障对象，并在 EOF 时识别未完结的高危动作序列。

7. **`ne_conflict_checker`**（跨网元冲突校核层）
   - 根据会话锁定的 `topology_version` 加载该版本对应的邻区切换关系与策略约束，而非盲目读取全局最新配置。
   - 按固定优先级依次裁决：命令注入特征阻断 -> 命令/网元白名单校核 -> 邻区 Xn 切换互斥锁检查（禁止互为邻区的两个基站同时执行断站重启类高危动作） -> 集群高危并发配额校验 -> 射频参数安全区间校验 -> 回滚预案完备性检查。

8. **`dispatch_gate_policy`**（早吐与整块原子落盘裁决层）
   - 区分两类帧：只读诊断与告警信息帧（`alarm_ctx`、`diag_metric`、`diag_note`、只读命令）解析完毕立即增量早吐，降低运维排障延迟；断站重启类高危动作帧（`reboot_bbu`、`reset_rru`、`cell_lock`、`pci_reassign`）在内存暂存，直到收到配套 `rollback_step` 与 `session_seal`，通过 `ne_conflict_checker` 后再与 `tower_checkpoint_db` 执行单事务原子提交（写工单 + 占互斥租约 + 推进会话水位）。
   - 若提交前检测到活跃拓扑版本已升级或回滚，立即作废并隔离所有未提交的高危缓冲帧。
   - 封口时把完整暂存包委托给 `batch_settlement` 产出批次结论，并把结论挂到 `GateStepResult.batch_conclusion` 与会话报告。

9. **`batch_settlement`**（封口批次确定性裁决与批次结论层）
   - `BatchAdjudicator` 是整包纯函数：加载一次统一的拓扑/租约快照，按 `(action_seq, frame_index)` 规范序做依赖闭包定点解析（支持依赖目标后置、缺失与成环），再逐单复用 `NeConflictChecker` 的固定优先级裁决，并以规范序已放行的高危 NE 作为批内临时互斥占用。
   - 前置被邻区租约/任意规则阻断时，传递依赖的复位类动作判为 `DEPENDENCY_BLOCKED` 且不生成工单；一条参数越界只阻断该单，其余合法单在同一 `PARTIALLY_DISPATCHED` 结论下放行——既不整批退回拖住独立恢复小区，也不允许无结论部分放行。
   - `BatchSettlementService` 先持久化 `batch_conclusions`/`batch_item_verdicts`（含 `conclusion_digest` 与逐单去向），再逐单经 WAL 原子提交工单与租约并回写 `batch_id`/`order_id`，被抑制/阻断单写入隔离库，最后落定最终结论；`batch_id` 与摘要仅依赖规范后的整包内容，保证乱序、依赖后置与任意切分下逐单去向同整包一致。

## 3. 跨模块状态与版本传播

1. `tower_checkpoint_db` 持久化拓扑策略版本 `V` 及邻区图。
2. `cell_stream_mux` 在打开基站自愈会话时向 `tower_checkpoint_db` 登记会话并锁定 `locked_topology_version = V`。
3. 流式分块依次穿过 `multibyte_utf8_stitch`、`sse_frame_lexer`、`heal_script_fsm`，生成带版本上下文的协议事件。
4. `ne_conflict_checker` 严格依据 `V` 加载邻区白名单并检查当前活跃互斥租约。
5. `dispatch_gate_policy` 在最终落盘前把完整封口包交给 `batch_settlement`：先按规范序与依赖闭包产出确定性 `BatchConclusion`（逐单 `DISPATCHED`/`BLOCKED`/`DEPENDENCY_BLOCKED` 去向与摘要），再向 `tower_checkpoint_db` 发起带版本断言的原子事务：批次结论先行落盘，随后以幂等键落盘工单、写入租约并在工单上回写 `batch_id`；若版本已变更或回滚，则将未提交高危帧全部转入 `corrupt_script_vault` 隔离，同时将历史已吐出的只读诊断事件与未提交动作边界清晰分离。任何工单都可经 `batch_id` 回到批次结论逐单核对。
