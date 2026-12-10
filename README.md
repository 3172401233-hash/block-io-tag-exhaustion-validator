# block-io-tag-exhaustion-validator

纯内存的多队列块设备 tag 耗尽校验器。它把低队列深度、普通流量、高优先 I/O、`flush`、元数据写入、超时重排和迟到完成事件建模成确定性离散事件系统，并同时运行安全策略与遗留缺陷策略，输出可对账的统计和验收结论。

项目只操作普通 Python 对象和 JSON 文件，不访问 `/dev/*`，不加载内核模块，不发送真实块 I/O，也不依赖第三方包。运行环境使用 Python 3.10 及以上版本；当前验证环境为 Python 3.14.4。

## 复现命令

```bash
python3 --version
python3 -m unittest discover -s tests -p 'test_*.py' -v
python3 -m block_io_tag_validator acceptance \
  --seeds 7,42,101,20261210 \
  --output artifacts/acceptance-summary.json \
  --strict
python3 -m block_io_tag_validator demo
python3 -m block_io_tag_validator run \
  --scenario examples/tag-exhaustion-scenario.json \
  --json \
  --output artifacts/example-report.json
bash run_checks.sh
```

`run_checks.sh` 会依次执行语法编译、17 个单元测试、四组种子的 81 项验收检查和演示场景。验收报告写入 `artifacts/acceptance-summary.json`，演示输出写入 `artifacts/demo-output.txt`。

最近一次本机完整运行结果为：

- 单元测试：`17/17` 通过。
- 验收检查：`81/81` 通过。
- 四组种子最差持续 IOPS 比率：`1.0`，阈值为不低于 `0.75`。
- 四组种子最差稳态 P99 比率：`1.043478`，阈值为不高于 `1.15`。
- 确定性事故场景中，安全策略有 10 个逻辑请求、10 次有效完成、4 个旧代次完成被隔离、0 次预留 tag 被普通请求占用、0 次关键请求截止时间违约。
- 同一事故在遗留策略下复现 4 次普通流量占用预留 tag、2 次 `flush/metadata` 截止时间违约和 4 个请求的重复写回。

这些数字来自项目内置的确定性模型；修改调度参数或故障强度后，应重新运行验收命令，不能直接沿用旧报告。

## 解决的状态错误

题目中的故障链路包含四个相互关联的状态错误：

1. 超时请求获得新的 attempt 和 tag 后，旧完成事件仍按旧 tag 或原始请求上下文写入。
2. 完成处理缺少请求代次栅栏，同一个逻辑请求可能被旧 attempt 和新 attempt 各完成一次。
3. 普通请求和高优先请求可以分配属于 `flush` 与元数据的预留 tag，关键请求只能等待普通流量释放资源。
4. 完成记录、超时记录和事件记录无限增长，或者统计只累计事件数量而不核对请求与 tag 的实际状态。

安全策略在模型中使用以下规则消除这些错误：

- 每个逻辑请求拥有稳定的 `requestId`；每次分发创建递增的 `attemptNo` 和全局唯一 `generation`。
- 完成事件必须同时匹配当前未超时 attempt 的 `requestId`、`attemptNo`、`generation`、`deviceId`、`queueId` 和 `tag`。
- 超时处理把旧 attempt 标记为 `timed_out`，撤销其 tag 绑定；之后到达的旧完成事件分类为 `stale`，只记录统计，不执行写回。
- 同一完成事件 ID 重复到达时分类为 `duplicate`；同一当前 attempt 的第二个不同事件也不会第二次写回。
- 每个队列的 tag 固定划分为普通池和预留池。`normal` 与 `high` 只能使用普通池；`metadata` 与 `flush` 只使用预留池。
- 等待队列按绝对截止时间、请求优先级、到达时间和请求 ID 排序，保证相同时间点的结果可重复。
- 超时重排受 `MemoryLimits.max_attempts_per_request` 限制；超过次数后生成一次超时终态完成，请求不会无限重试。
- 所有记录型状态使用 `BoundedRing` 或 `BoundedLruTable`，容量在构造时固定；被淘汰的记录仍保留 `total_appended`、`evicted` 等计数。

## 模块结构

- `block_io_tag_validator/model.py`：请求类别、请求运行时状态、attempt、tag、完成事件、写回记录、超时记录、检查结果和违规对象。
- `block_io_tag_validator/budget.py`：有界环形记录和有界 LRU 表，提供真实容量与淘汰计数。
- `block_io_tag_validator/metrics.py`：线性插值百分位、延迟摘要、IOPS 和基线比率。
- `block_io_tag_validator/scenario.py`：确定性混合负载生成、设备拓扑、类权重、截止时间、故障参数和 JSON 场景解析。
- `block_io_tag_validator/engine.py`：离散事件堆、多队列 tag 分配、EDF 调度、超时重排、代次栅栏、完成分类、统计对账和报告生成。
- `block_io_tag_validator/acceptance.py`：确定性事故检查、多种子性能阈值、内存边界、未受影响设备和 legacy 负向对照。
- `block_io_tag_validator/cli.py`：`demo`、`run`、`acceptance` 命令。
- `tests/`：有界存储、指标、事故状态机、重复完成、CLI 和验收矩阵测试。
- `examples/tag-exhaustion-scenario.json`：可直接通过 `run --scenario` 加载的小型场景。

## 场景输入

JSON 场景的顶层字段为：

- `name`、`description`、`seed`：场景标识和随机种子。
- `measurementStartMs`、`measurementEndMs`：稳态 IOPS 与稳态延迟统计窗口。
- `devices`：设备、队列数、每队列 tag 数和每队列预留 tag 数。
- `arrivals`：按时间到达的请求，包含设备、队列、类别、扇区、字节数、绝对截止时间、服务时间、超时时间和迟到延迟。

示例中的 `deadlineMs` 是绝对模拟时间。例如请求在 `atMs=5` 到达且允许延迟 `80ms`，则 `deadlineMs=85`；内置负载生成器直接写入绝对截止时间。

运行自定义场景：

```bash
python3 -m block_io_tag_validator run \
  --scenario path/to/scenario.json \
  --mode safe \
  --json \
  --output artifacts/custom-report.json
```

`--mode legacy` 会关闭代次栅栏、预留池隔离、超时 tag 回收和幂等完成，用于验证校验器能否识别缺陷；正常验收使用 `safe`。

## 报告中的关键统计

`statistics` 包含以下对账口径：

- 请求：`submitted`、`requests_succeeded`、`requests_failed`、`requests_unfinished`。
- 分发：`dispatch_attempts`、`dispatched_requests`、`tag_allocations`、`tag_releases`、`tag_reuse`。
- 预留资源：`reserved_allocations`、`ordinary_allocations`、`normal_reserved_allocations`、`max_reserved_used`。
- 超时：`timeouts`、`timeout_requeues`、`timeout_terminal_failures`。
- 完成：`completion_events_received`、`completion_accepted`、`completion_duplicate`、`completion_stale`、`completion_unknown`、`completion_invalid`、`writeback_applications`。
- 截止时间：`deadline_misses`、`critical_deadline_misses`。

引擎在报告生成时执行三项主要对账：完成事件分类计数之和等于接收事件数；成功、失败和未完成请求数等于提交数；分发 attempt 数等于首次分发请求数加重排次数。tag 快照还会核对当前占用不超过固定 tag 总数。

`tagSummary.devices[].queues[]` 给出每个队列的普通池、预留池、当前占用、空闲数、等待队列长度和每个 tag 的绑定请求、attempt、generation。`memory` 给出请求注册表、完成记录、超时记录、事件记录、写回记录、去重 ID、违规记录和 tag 槽位的容量与当前长度。

## 验收判定

每种随机种子检查：

- 每个逻辑请求恰好一次写回。
- 每个超时都有对应重排，且旧完成被分类为 stale。
- 普通流量的预留 tag 分配数为零。
- 主设备上的全部 `flush` 和 `metadata` 在截止时间前完成。
- 稳态 IOPS 不低于同到达序列健康基线的 `75%`。
- 稳态 P99 不高于健康基线的 `115%`。
- 所有计数器和 tag 快照对账通过。
- 所有有界状态容器未超过容量。
- 未受影响设备 `nvme1n1` 的请求全部完成且无截止时间违约。
- legacy 策略产生可观察的重复写回，证明负向场景不会被误判为正常。

确定性事故另外检查 legacy 策略确实出现预留饥饿、关键请求违约和重复写回，避免验收只在安全实现上自说自话。

## 模型边界

这是事件级行为模型，不模拟具体 NVMe 控制器固件、PCIe 传输、内核 `blk-mq` 锁、中断合并或真实磁盘服务时间。模型中的毫秒是离散模拟时间，用于验证队列状态机、资源隔离、完成幂等和性能比率，不代表某台物理设备的实测延迟。

如果需要接入真实事件流，可以沿用 `CompletionEvent`、`TimeoutRecord` 和 `BlockTagSimulator` 的分类口径，把外部事件转换成相同数据结构后送入状态机；所有判定仍以请求 ID、attempt 代次和固定 tag 池为准。
