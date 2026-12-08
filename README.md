> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# ran_heal_frames — 通信基站故障自愈脚本流式帧解析与跨网元冲突阻断

面向无线接入网（RAN）基站告警自愈场景的纯 Python 3.11 标准库流式协议解析与下发裁决服务。系统接收大模型或策略引擎输出的 SSE/JSON 自愈动作流，在任意字节切分条件下保持解析严格一致，结合拓扑策略版本与邻区互斥约束，区分只读诊断帧的增量早吐与断站重启类高危指令的整块校验落盘，生成安全可追溯的下发工单。

## 核心特性

- **任意切分流式状态机**：支持逐字节（1 byte）、随机分块（1–17 bytes）与整包输入三种喂入形态下的事件级严格等价；完整处理流首 UTF-8 BOM、跨块中文/Emoji/组合字符、CRLF/LF 混合劈断、跨块 JSON 反斜杠转义与多行 `data:` 续接。
- **有界内存与多基站会话隔离**：按网元会话维护带读游标的有界缓冲区，避免重复拼接引发的二次拷贝开销；超限触发背压隔离，单会话故障不影响并发流。
- **跨网元互斥与版本传播**：由 SQLite WAL 持久化拓扑策略版本与邻区切换图，会话开启时锁定拓扑版本；策略升级或回滚时自动隔离未提交高危动作帧，阻止过期规则下发脏工单。
- **早吐与整块原子裁决**：告警上下文与只读遥测诊断帧完结即刻早吐；BBU 重启、RRU 复位、小区闭锁、PCI 重配等高危动作缓冲至回滚步骤与封口标记齐全、通过邻区互斥与白名单校验后，经幂等键与互斥租约原子写入持久化账本。
- **封口批次结论与依赖级联**：每次 `session_seal` 由 `batch_settlement` 按规范序与 `depends_on_seq` 依赖闭包做整包确定性裁决，产出可验摘要的 `BatchConclusion` 与逐单 `BatchItemVerdict`：前置闭锁被邻区租约拦下时，依赖复位判为 `DEPENDENCY_BLOCKED` 且不单独成单；同批一条参数越界只阻断该单，其余合法动作在 `PARTIALLY_DISPATCHED` 结论下随批次结论落盘放行。乱序、依赖后置与任意字节切分下 `batch_id`/摘要/逐单去向严格一致；工单均带 `batch_id`，可经 `GET /api/v1/batches` 逐单核对。
- **性能 SLO**：流式管线吞吐 ≥ 2400 frames/s、P95 单帧尾时延 ≤ 1.5 ms，由 `cli bench` 的 `slo.passed` 与 `cli batch` 探针持续度量。
- **零第三方依赖**：仅使用 Python 3.11 标准库（`sqlite3`、`http.server`、`argparse`、`dataclasses`、`unittest`、`tracemalloc` 等），支持 Apple Silicon (`arm64`) 与 `x86_64` 无网直跑。

## 模块布局

- `src/ran_heal_frames/tower_checkpoint_db/`：SQLite WAL 拓扑版本表、会话水位检查点、幂等下发工单与网元互斥租约存储。
- `src/ran_heal_frames/multibyte_utf8_stitch/`：跨块 UTF-8 解码、流首 BOM 剥离、代理对/过长编码过滤与字节/字符偏移记账。
- `src/ran_heal_frames/sse_frame_lexer/`：SSE 字段增量切分、CRLF/LF 边界状态机、多行 `data:` 拼接及嵌套 JSON 深度/转义预扫。
- `src/ran_heal_frames/corrupt_script_vault/`：残缺帧、越界嵌套、命令注入片段与过期版本帧的隔离归档，以及流重同步定位。
- `src/ran_heal_frames/cell_stream_mux/`：多基站并发会话复用器、拓扑版本锁定、有界读缓冲管理与背压保护。
- `src/ran_heal_frames/heal_script_fsm/`：诊断段/动作段/回滚段/封口段协议状态机与非法状态转移拦截。
- `src/ran_heal_frames/ne_conflict_checker/`：按锁定拓扑版本执行邻区 Xn 切换互斥、并发限额、命令白名单与射频参数安全范围校验。
- `src/ran_heal_frames/dispatch_gate_policy/`：只读早吐 vs 高危整块确认裁决、拓扑版本回滚隔离与原子工单落盘。
- `src/ran_heal_frames/batch_settlement/`：封口批次确定性裁决（依赖闭包/级联抑制）、批次结论与逐单裁决持久化、结论先行的工单结算。

## 快速运行

```bash
# 运行完整单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行端到端基站自愈流演示
PYTHONPATH=src python3 -m ran_heal_frames.cli demo

# 运行吞吐、P95 时延与峰值内存基准
PYTHONPATH=src python3 -m ran_heal_frames.cli bench --items 600

# 运行随机切分等价性与畸形流对抗测试
PYTHONPATH=src python3 -m ran_heal_frames.cli fuzz --seed 42 --iterations 40

# 验证封口批次结论（依赖级联、部分放行、乱序/切分等价与 2400fps/1.5ms SLO）
PYTHONPATH=src python3 -m ran_heal_frames.cli batch --seed 42 --items 600

# 启动 HTTP API 服务（默认 0.0.0.0:8000）
PYTHONPATH=src python3 -m ran_heal_frames.cli serve --host 0.0.0.0 --port 8000
```

## Docker Compose 部署

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18331/healthz
curl -fsS http://127.0.0.1:18331/routes
docker compose down --remove-orphans
```
