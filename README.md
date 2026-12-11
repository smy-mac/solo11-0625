# Basis Window Patch

用于离线制品更新的二进制差分组件。生成补丁时按窗口查找基础文件中可复用的数据，并对当前目标窗内的重复数据编码。应用端重建一个窗、验证该窗后交付，再继续处理后面的输入。格式详见 [FORMAT.md](FORMAT.md)。

## 命令行

使用 POSIX 环境和 Python 3.11 标准库。无需安装依赖。

```sh
python3 -B -m basis_window_patch encode --basis old.bin --target new.bin --output update.bwp
python3 -B -m basis_window_patch apply --basis old.bin --patch update.bwp --output restored.bin
cat update.bwp | python3 -B -m basis_window_patch apply --basis old.bin --patch - --output restored.bin
python3 -B -m basis_window_patch convert --basis old.bin --patch update.bwp --output station.bwp
cat update.bwp | python3 -B -m basis_window_patch convert --basis old.bin --patch - --output station.bwp
```

`convert` 服务于冻结工位。来件先按默认规则完整验收（逐窗 CRC、尾摘要与真实 EOF 全部核验），已满足工位配置的来件逐字节直通，其余合法来件按工位配置重建。工位配置在默认限额之上收紧为组深度 0、每个目标窗最多 3 条命令、每个目标窗命令区最多 4096 字节。重建结果与默认配置应用原来件逐字节一致，基础文件保持不变；发布前会把待发布文件在工位限额下完整应用一次，确认能恢复完整结果。无法在工位限额内交付的合法来件返回 `station_limit`，畸形来件仍按 `apply` 的错误类别和零基字节偏移报告。

基础必须是普通文件，`--target` 和 `--patch` 可用 `-` 从非寻址 stdin 分块读取。调用方在读取期间需保持输入稳定。基础会被分块复制到会话私有快照。编码时先暂存目标并记录总长度和 SHA-256，再逐窗编码。成功的标准输出为 JSON，包含 `size`、`sha256` 和 `windows`。失败返回非零，标准错误的 JSON 包含 `error` 与 `offset`，无对应补丁位置时 `offset` 为 `null`。

输出须为普通文件路径，父目录由调用方控制并存在。符号链接、与打开的输入指向同一 inode 的已有输出、以 `.bwp-` 开头的输出名均会被拒绝。协作进程使用每路径的非阻塞文件锁，争用返回 `busy`。锁及暂存在输出父目录下的 `.bwp-state/输出文件名/`，由文件系统识别文件名的等价写法。锁文件持续存在，避免并发进程锁住不同 inode。重试获得锁后会回收该路径上未发布的旧暂存。

编码写完后，从暂存走正式应用路径，比较重建结果与读取输入时记录的长度和摘要。应用写完后，重新读取暂存并核对长度和摘要。随后同步暂存文件、同一文件系统内原子替换、同步输出父目录。发布前失败或被强杀时，已有输出保持原样。替换后同步失败会返回 `commit_uncertain`。此时可读取当前文件核验长度与 SHA-256，补丁可通过正式 `apply` 验证完整性，再根据所需持久性重跑发布。崩溃持久性依赖文件系统对 `flock`、同文件系统原子重命名、文件与目录 `fsync` 的实现。

## Python 接口

```python
from basis_window_patch import ApplySession, Limits, apply, convert, encode

with open('old.bin', 'rb') as basis, open('new.bin', 'rb') as target:
    with open('update.bwp', 'wb') as patch:
        metadata = encode(basis, target, patch)

with open('old.bin', 'rb') as basis, open('update.bwp', 'rb') as incoming, \
        open('station.bwp', 'wb') as released:
    # Validates the incoming stream under default limits, then releases a
    # depth-0, <=3 commands/window, <=4096 command-area bytes/window patch.
    convert(basis, incoming, released)

with open('old.bin', 'rb') as basis, open('update.bwp', 'rb') as patch:
    with open('restored.tmp', 'wb') as target:
        metadata = apply(basis, patch, target.write, Limits(block=8192))
```

`encode` 接受两个二进制读取器和一个二进制写入器，写入器可以短写，需要返回写入字节数。`apply` 接受基础、补丁读取器和同步窗接收器。要自行驱动输入，构建 `ApplySession(basis, receiver, limits)`，每次收到字节后调用 `feed(data)`，确认输入 EOF 后调用 `finish()`。两种应用入口均在窗的结构、长度和 CRC32 校验通过后同步传递不可变的窗字节。接收器的执行时间形成背压，应用端没有窗口队列。只有 `finish` 验证完整尾标识且调用方已确认 EOF 时，整个流才算成功。库的读取器、写入器和接收器由调用方关闭，库写入器可能已收到部分结果，直接使用库时由调用方决定如何暂存及提交。`convert` 同样接受基础读取器、来件读取器（可以是非寻址的标准输入）和二进制写入器，内部在临时文件中完成验收、重建与工位复验后才把发布字节写入目标写入器。

`ApplySession` 可在 `finish`、失败或 `close` 释放基础快照后，以 `reset(basis, receiver, limits)` 显式开启新流。错误状态下调用 `feed`、`finish` 会返回 `state`。多个会话可交错运行。单个会话由一个调用方串行驱动，回调期间不重入，`feed` 返回前需保持传入缓冲稳定。接口错误使用 `PatchError.category` 与 `PatchError.offset`。

## 限额与资源

| `Limits` 字段 | 默认最大值 |
| --- | ---: |
| `basis`、`target` | 各 32 MiB |
| `patch` | 40 MiB |
| `windows` | 512 |
| `command_bytes` | 每窗 128 KiB |
| `window_commands` | 每窗 4096 条，含组 |
| `commands` | 全流 262144 条，含组 |
| `depth` | 4 个活动组 |
| `block` | 64 KiB |
| `seconds` | 每操作 60 秒 |

CLI 通过 `--max-*` 收紧相同上限，例如 `--max-command-bytes 65536`。`block` 和 `seconds` 必须为正，其他限额可以为零。应用以实际收到的补丁字节计费，按输出窗长度检查扩张后才复制。非可信的长度字段不用于预分配整个输入。应用端在解析过程中只保有一个目标窗和其基础窗，以及单块输入、复制和窗交付的短期副本。编码端另有当前窗的命令和候选索引，排除对象、索引和调用方持有的缓冲后，编解码的工作字节缓冲各在 1 MiB 内。索引各最多 16384 个四字节键、16384 个候选位置，两个索引合计最多 32768 个位置。对象占用随 Python 实现变化。

库编码私有磁盘用量最多为基础加目标上限，应用最多为基础上限。CLI 编码验收时顺序复用基础快照预算，额外最多一个补丁暂存，合计最多 104 MiB。CLI 应用最多 64 MiB，含基础快照和目标暂存。提交完成的文件和其他进程的独立会话另计。私有快照使用系统临时目录，发布暂存与输出同文件系统。

绝对期限使用单调钟，从操作开始计算，在分块 I/O、解析和匹配单元之间检查。库调用方应约束阻塞读取器和接收器。CLI 在主线程使用 POSIX 定时信号，等待 stdin EOF 时也有期限。故障测试和基线控制器在进程外监督，超时发送终止信号并回收子进程。

## 验证

```sh
python3 -B -m unittest discover -s tests
python3 -B tools/verify_baseline.py --report-dir /tmp/bwp-evidence
python3 -B tools/verify_station.py --report-dir /tmp/bwp-station-evidence
```

基线先离线编译并运行全量测试，再执行固定种子的两个独立进程负载。最后一行 JSON 包含独立逐字节验收、实际吞吐、工作 PID 由控制器直接 `wait4` 取得的峰值 RSS，以及完整测试 stdout/stderr。指定 `--report-dir` 可额外保留报告、SHA-256 摘要和测试日志。实际运行平台、镜像和资源信息随报告记录。未知标识保留为 `unknown`，异机实测值只用于对应运行环境。

工位回归 `verify_station.py` 在两个独立进程、各自全新目录中运行固定种子的三份来件（制品一的纯字面量来件、制品一的两层嵌套组来件、制品二的全字面量来件）。先预热一轮，再实测三轮；每个子进程通过 POSIX rlimit 限定 128 PID、2048 MiB 地址空间和 120 秒 CPU 时间，控制器以 `wait4` 直接取得峰值 RSS。报告直接统计发布件每个目标窗的实际命令数与命令区字节数，按所有实测窗的最大值判定是否落在 3 条命令、4096 字节以内，并确认每个窗都没有组；同时核验工位限额下的逐字节重建、安全拒绝和失败后重跑。
