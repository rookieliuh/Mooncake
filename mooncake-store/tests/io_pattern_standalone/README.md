# IO pattern 优化：实现、自审与验证

基线：`95d8ef07dc3560774843bc3641071a77623a3ee8`，分支
`supercache-snapshot-930`。本次开发分支：`perf/io-pattern-async`。
在测试环境从 `rookieliuh/Mooncake` 的 `perf/io-pattern-async` 分支构建，
并用 `git rev-parse HEAD` 记录实际测试的提交。

## 实现范围

- Master 单 key GET、batch GET、PUT/Upsert 恢复访问观测，默认通过异步队列。
- 队列预分配，默认总计 4096 个槽、16 个分片，单个后台线程每批最多取 256 条。
  同一租户下的同一 key 总是进入同一分片。生产者最多尝试 8 次 CAS 预留槽位，
  写完才发布。消费者只按预留顺序读取，同片前序事件尚未发布时先处理其他片。
  上限是队列槽位加一批正在处理的事件，字节数仍取决于 key 长度。
  空闲后首条记录尝试唤醒消费者。持续流量下按分片深度或批内发布数合并唤醒，
  默认阈值 32 条，温态等待约 1 ms。超时、调度和后台工作都会影响统计可见时间。
- BatchGet 日志直接使用正式查询结果。逐项日志保留 key、下标、副本数和状态，
  时间只在整批记录，避免为了测量单项再次查询、计命中和续租。对照测试请在独立
  Master 进程中分别设置 `MC_HIFREQ_LOG_SAMPLE_RATE=0` 和 `=1`。
  异步批量提交沿用 `MASTER_GET_IO_RECORD` 计时，单次提交使用 `MASTER_IO_ACCESS_SUBMIT`。
- PutEnd 的元数据事务独立为 `PutEndMetadata`，成功返回且释放锁后提交观测。
  batch GET 在所有分片作用域结束后提交。单 key GET 已释放元数据分片锁，仍
  保留原有 snapshot 共享锁作用域；异步提交不等待 collector 或策略锁。
- 删除元数据和权威层级事件使旧观测 epoch 失效。epoch 使用 256 个哈希桶，
  空间固定；碰撞可能保守丢弃其他 key 的观测。它不是精确的对象版本号。
- Collector 快照排序移到锁外；累计丢弃计数改为原子读取。
- 评分通过索引查找模式，消除逐 key 线性搜索；零驱逐预算直接返回。
  预取也使用索引，批量准入共享索引。`PolicyContext` 建索引后必须保持 key
  和 pattern 数组不变；索引保存位置，不保存会因拷贝失效的指针。
- 策略计算先在短锁内取得不可变 engine 引用，再在锁外评分。
  调参发布新 engine，旧计算持有自己的版本。
- 报告驱动周期复用同一份快照；准入任务共享批次分析，每条获准任务仍调用一次晋升处理，以保留 Master 的触达计数。退出时仍取消尚未执行的排队任务。
- 未观测到的预取准确率用负值表示，不再把缺失值当成准确率为零而反复调参。
- 本地预取处理成功返回后登记观测时间。只接受时间戳严格晚于登记的 GET；PUT 和更早的 GET 不消耗标记。这衡量预取请求后的读命中，并不证明传输已完成。远端 CFM 上报沿用接收时刻，不能还原远端访问与本地预取的精确先后。
- VSegment 访问按内存层统计，PutEnd 只看本次 finalize 命中的副本：`ALL` 只记一次，内存/VSegment 优先于 NoF；显式 `LOCAL_DISK` 即使对象还有内存副本也记磁盘。存在内存/VSegment 副本时不因本次磁盘写额外请求晋升。无匹配副本不伪造访问。
- 抽出 `error_code.h` 以支持独立核心构建；原 `types.h` 仍包含它，错误码枚举
  名称、数值和底层类型保持不变。没有修改 CFM 的访问记录线格式。

配置（命令行和配置文件均支持）：

| 配置 | 默认值 | 用途 |
| --- | --- | --- |
| `io_pattern_access_mode` | `async` | `disabled` / `sync` / `async` |
| `io_pattern_access_queue_capacity` | `4096` | 总队列槽位，必须大于零 |

`sync` 是诊断对照，仍使用本次优化后的策略与 PutEnd 锁边界，**不是旧实现**。
`disabled` 在构造事件前关闭 Master 访问记录（包括批量缓冲的预留），不关闭 CFM 报告、压力驱逐或整个 IO pattern。`sync` 与 `async` 使用相同的 epoch 检查和准入入口。
本次没有修改租约、pin、引用计数、元数据的权威性或实际释放内存的安全条件。

## 初版的本机验证记录（c3bfad13，早于分片队列改造）

环境：Windows x86_64，Zig 0.14.1 提供的 C++20 工具链，`-O2`。
独立测试编译实际 collector、queue、analyzer、policy、executor、runtime 源码。
只有平台相关 SpDiag 打点后端使用测试替身，存储动作由测试回调验证。
这不等同于编译完整 Master 或验证 RDMA/URMA、etcd、HA。

第一轮开发的 10 组核心测试连续运行 25 轮全部通过；当时的独立 CMake/Ninja 构建和 CTest
也已在本机通过。重复测试原始输出保存在工作区
`mooncake-study/io-pattern-results/core-tests.json`。测试包括：

1. 队列满载拒绝、等待屏障、停止后拒绝、退出前排空。
2. 8 个生产者共 24000 次提交的计数守恒和同 key 顺序。
3. 后台回调异常隔离、失败计数、非法容量。
4. 层级移除、未见过的 key、删除失效、窗口过期与旧 epoch 拒绝。
5. 索引与非索引候选一致、tenant 隔离、索引复制/移动、零预算、水位拒绝、
   降层排除已有低层副本、LOCAL_DISK 预取。
6. 缺失预取反馈不会触发错误调参，有效反馈独立求平均。
7. runtime 异步采集、准入回调、过期事件计数、带积压退出。
8. 策略读取与工作负载/参数/会话更新并发。
9. runtime 构造过程中队列配置失败能清理已启动线程。
10. 不丢事件时异步与同步的访问数、写频率、覆盖比例、层级统计一致。

复审后增加三组核心回归：两种模式均拒绝过期事件；同批重复准入保留触达次数；先于预取的积压 GET 和后续 PUT 不消耗预取反馈。完整 Store 测试另增 `MasterServiceTest.DisabledObservationsPreservePutAndGetResults` 和 `MasterServiceTest.PutObservationTracksTheFinalizedReplica`，需要在 Linux 构建中运行。

复审版本 13 组核心测试通过 CTest 连续 25 轮。用同一独立二进制交替执行 `--access-latency-sync` 和 `--access-latency-async` 各 5 次：单生产者、256 个 key、9:1 读写、目标每秒 1 万条，预热 1000 次后每轮计时 1 万次。最终版本 5 轮 P99 的中位数为同步 2.8 μs、异步 2.1 μs；异步测量段共 5 万条，拒绝 0 条。合并唤醒前，异步 P99 中位数为 7.7 μs。这只测构造与提交（同步模式含处理），不包含 Master 元数据锁、真实 SpDiag 或 RPC，不能替代 B 与 B-off 的对照。原始记录位于工作区 `mooncake-study/io-pattern-results/access-latency-{before-coalescing,review}.csv`。

额外静态审查：Master 实现、配置传递和头文件没有新增语法解析错误；原头文件
的宏解析限制仍存在，不能把解析检查当成完整 C++ 编译。检查了所有 PutEndInternal
调用者，观测发生在原元数据事务释放锁之后。新增性能点追加在定义文件末尾，
保留已有数字 ID。

格式验证使用仓库要求的 clang-format 20。Windows 的 pre-commit 无法直接执行
`/bin/bash`，C++ 格式脚本通过 Git Bash 单独执行；其他适用检查通过 pre-commit
执行。原有大型 CMake 文件全文件格式化会重排无关 SPDK 代码，因此保留最小改动，
不把全文件 cmake-format 通过作为交付结论。

### 评分算法微基准

旧程序使用基线中的原始 `policy_strategies.cpp`；新旧使用同一测试驱动、同一
编译选项和合成数据。其余核心代码一致。5 轮交替运行次序，下表为中位数；新版
耗时包含构建两个索引与评分。这里只测评分相关 CPU 成本，不测网络或服务 QPS。

| key 数 | 旧版总耗时 | 新版索引 + 评分 |
| ---: | ---: | ---: |
| 1000 | 1.274 ms | 0.177 ms |
| 10000 | 112.559 ms | 1.991 ms |
| 100000 | 11243.319 ms | 26.619 ms |

原始结果位于工作区 `mooncake-study/io-pattern-results/policy-comparison.json`。
该结果支持“移除平方级查找有效”，不能推导服务整体提升相同倍数。

## 复现独立测试与微基准

以下命令在仓库根目录的 Linux shell 执行，需要 C++20 编译器和 CMake。
无需 Mooncake 服务、网络硬件或外部数据库。

```bash
cmake -S mooncake-store/tests/io_pattern_standalone -B build/io-pattern-core \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS_RELEASE='-O2 -DNDEBUG'
cmake --build build/io-pattern-core -j
ctest --test-dir build/io-pattern-core --output-on-failure

# CPU 队列对照。参数依次为线程数、全局事件数/秒、秒数、批大小、
# uniform/hot/single、种子、可选的逐 key 输出路径。
build/io-pattern-core/recorder_bench 8 300000 10 1 uniform 42
build/io-pattern-core/recorder_bench 8 873000 10 32 hot 42 /tmp/iop-hot.csv

git show 95d8ef07:mooncake-store/src/io_pattern/policy_strategies.cpp \
  > /tmp/mooncake-old-policy.cpp
cmake -S mooncake-store/tests/io_pattern_standalone -B build/io-pattern-old-score \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS_RELEASE='-O2 -DNDEBUG' \
  -DIO_PATTERN_SCORER_SOURCE=/tmp/mooncake-old-policy.cpp
cmake --build build/io-pattern-old-score -j
python3 mooncake-store/tests/io_pattern_standalone/compare_policy.py \
  --old build/io-pattern-old-score/io_pattern_core_test \
  --new build/io-pattern-core/io_pattern_core_test --runs 5 \
  --output /tmp/io-pattern-comparison.json
```

完整 Linux 构建使用团队现有的配置和依赖，不用独立测试替身：

```bash
cmake --build build --target mooncake_master io_pattern_framework_test io_pattern_core_test -j
ctest --test-dir build -R 'io_pattern_(framework|core)_test' --output-on-failure
```

独立目录另建两个构建用于 ASan/UBSan 与 TSan，不能把两者混在同一构建中：

```bash
cmake -S mooncake-store/tests/io_pattern_standalone -B build/io-pattern-asan \
  -DCMAKE_CXX_FLAGS='-O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer' \
  -DCMAKE_EXE_LINKER_FLAGS='-fsanitize=address,undefined'
cmake --build build/io-pattern-asan -j
ctest --test-dir build/io-pattern-asan --output-on-failure

cmake -S mooncake-store/tests/io_pattern_standalone -B build/io-pattern-tsan \
  -DCMAKE_CXX_FLAGS='-O1 -g -fsanitize=thread' \
  -DCMAKE_EXE_LINKER_FLAGS='-fsanitize=thread'
cmake --build build/io-pattern-tsan -j
ctest --test-dir build/io-pattern-tsan --output-on-failure
```

本机尚未执行完整 Linux 构建和上述 sanitizer 检查，运行示例不表示已通过。

## 新旧服务版本必须怎样对比

至少保留三组，另两组用于归因。保持客户端、服务器参数、租约、水位、HA、日志
级别、打点采样率、NUMA/CPU 绑定、网络协议、数据大小完全一致。

| 组别 | 代码/配置 | 证明什么 |
| --- | --- | --- |
| A0 | 原始 `95d8ef07` | 当前部分禁用采集的实际性能基线；单 GET/PUT 不记录，batch GET 仍记录 |
| A1 | 原始基线 + 本目录 `baseline-enable-recording.patch` | 恢复全部记录的旧实现，比较同等功能的代价 |
| B | 新版，`--io_pattern_access_mode=async` | 主要验收对象：恢复功能且降低请求成本 |
| B-sync | 新版，`--io_pattern_access_mode=sync` | 隔离异步队列的收益；还包含其他算法与锁范围优化 |
| B-off | 新版，`--io_pattern_access_mode=disabled` | 估算新版前台采集附加成本，不代表所有策略关闭 |

只在独立基线目录应用恢复补丁，不能应用到新版：

```bash
git worktree add --detach ../Mooncake-io-baseline-enabled 95d8ef07
git -C ../Mooncake-io-baseline-enabled apply \
  "$PWD/mooncake-store/tests/io_pattern_standalone/baseline-enable-recording.patch"
```

每组按同样数据重建服务初始状态、预热 60 秒、测量至少 180 秒，重复至少 5 次并
交替组别顺序。先禁用独立 CFM 客户端上报以隔离 Master 采集，再单独开启 CFM
做混合测试。重启用于控制实验初态，不等于允许连续运行测试依赖重启。

| 测试 | 旧版与新版都做的输入 | 必须收集/检查 |
| --- | --- | --- |
| 请求开销 | 单 GET、batch 16/64/256、PUT、Upsert、读写 9:1/1:1；并发 1/8/32/64 | 成功 QPS、带宽、P50/P95/P99/P99.9、超时/错误率、Master CPU、RSS、上下文切换 |
| 规模敏感性 | 活跃 key 1k/10k/100k；均匀访问与 90% 请求集中在 1% key；同名 key 不同 tenant | 尾延迟是否随 key 数恶化，热点与租户隔离，冷热排序 |
| 后台竞争 | 不发生驱逐、达到高水位、报告驱动分析、并发准入、快照同时运行 | collector/策略锁等待与持有、元数据分片锁等待与持有，策略周期耗时 |
| 满载退化 | 队列容量 1/16/4096/16384，流量高于消费能力，再恢复低负载 | 有界内存、前台仍能完成、丢弃可见、积压能排空、无静默回退同步处理 |
| 功能质量 | 固定冷热访问轨迹、内存容量小于工作集、LOCAL_DISK 热点晋升、空闲降层 | 实际命中率、重复驱逐/晋升次数、读放大、迁移字节、候选正确性；不能只看 QPS |
| 数据安全 | 读取未完成时驱逐、有效租约、hard pin/soft pin、并发删除重建、上/下层迁移 | 校验和与返回值、租约/引用计数保护、旧排队观测被拒绝，不错误释放在用副本 |
| 持续运行 | 同一个服务连续 30 轮测试，另做至少 1 小时读写/删除/重建；含 key 集合轮换 | 不靠重启恢复，进程存活、内存/线程不持续增长、错误率和统计丢弃趋势 |
| 边界 | NoF-only、VSegment、无 LOCAL_DISK、关闭 promotion、无预取反馈、配置非法、停止时有积压 | 不产生不可执行晋升，不误把缺失反馈当低准确率，不因统计回调异常退出 |

### 观测口径与验收建议

- 每 30 秒的 `[IO-ACCESS]` 日志包含 `accepted/processed/dropped/failed/pending`。
  `accepted` 按成功预留的槽位累计。`pending` 包含尚在发布和正在回调的事件。
  `dropped = contended + full + stopped`，分别为预留重试耗尽、分片满和停止。
  `processed` 表示回调正常返回，包含被 epoch 校验拒绝的观测，不能证明全部写入统计。
  `report_drops` 包含 collector 的丢弃及队列拒绝/异常，不能与 `dropped` 再相加。
- 生产者停止、队列排空后，应满足 `accepted = processed + failed`，`pending = 0`。
  运行中快照是多个独立原子读，不要求瞬间等式严格成立。
- 普通负载建议队列拒绝率 `Δdropped / (Δaccepted + Δdropped)` 小于 1%，`failed = 0`；
  这是初始验收建议，不是算法保证。过载时可以丢统计，但必须同时检查命中率和
  策略质量，不能通过大量丢统计换取看起来更好的 QPS。
- 比较 B 与 A1 的 P99/P99.9 和 CPU；建议先以 P99 至少改善 20%、成功吞吐不下降
  为目标。若硬件传输已是瓶颈，吞吐不变也可能合理，需看 Master CPU 与尾延迟。
  对照 B-off，建议正常负载吞吐差不超过 5%。这些目标要按团队业务 SLO 调整。
- `MASTER_IO_ACCESS_SUBMIT` 覆盖单条提交，不含构造事件和异步批量入口。全部前台开销应比较等到达率下 B 与 B-off 的端到端尾延迟及 Master CPU。原 `MASTER_IO_*`
  采集/反馈点在 async 模式跑在后台，不能再从单次 GET 总耗时里相减。
  `MASTER_GET_IO_RECORD` 现在覆盖一次 batch 提交，旧版按分片记录；比较时按 key
  数和 RPC 数归一化，不能直接比较两个版本该点的平均值。
- 候选/统计等价性先在无丢弃、固定时钟、固定轨迹下验证；高负载采样允许近似，
  实际数据完整性、租约保护和错误码行为不允许放宽。

## 自审后保留的边界

- Collector 复制快照和重新计算窗口仍持有采集锁；同步 CFM 报告及权威层级事件
  仍可能等待它。本次主要隔离 Master 访问采集，没有宣称整个模块无锁。
- 索引增加 O(N) 额外内存，快照与分析历史的复制也仍有成本；必须同时比较 RSS，
  不能只用评分耗时判断总资源收益。
- epoch 是保守失效机制；已经聚合的历史热度不会因删除立即清空，同名 key 重建
  仍可能继承窗口内历史。这不是精确的对象世代统计。实际动作仍须重新检查权威
  元数据。未来若需要严格世代隔离，应接入对象版本，而非扩大无限 tombstone 表。
- 默认 collector 的 100k key 容量和既有淘汰/老化行为没有改写。长期 key 集合轮换
  可能触发容量丢弃/降级，必须在持续运行测试中报告，不能将其掩盖为队列问题。
- 队列满或分片预留竞争可能造成采样偏差。上面的 recorder_bench 只在消费端按 key
  计数，不含 Collector、策略执行或 RPC。hot 使 90% 访问落在前 200 个 key，
  single 仅访问一个 key。比较拒绝前先核对实际发送率和迟发超过 100 µs 的批次占比。
- 队列关闭需先停止生产者；同一 recorder 不支持多个线程同时调用 `Stop`，也不能
  在自己的回调里等待 `WaitIdle`。runtime 按先停采集、再停策略工作线程的顺序退出。
- 独立测试通过不能替代完整 Linux Master/Store 编译、既有框架测试和真实压测。
