# Basis Window Patch

用于离线制品更新的二进制差分组件。生成补丁时按窗口查找基础文件中可复用的数据，并对当前目标窗内的重复数据编码。应用端重建一个窗、验证该窗后交付，再继续处理后面的输入。格式详见 [FORMAT.md](FORMAT.md)。

## 命令行

使用 POSIX 环境和 Python 3.11 标准库。无需安装依赖。

```sh
python3 -B -m basis_window_patch encode --basis old.bin --target new.bin --output update.bwp
python3 -B -m basis_window_patch apply --basis old.bin --patch update.bwp --output restored.bin
cat update.bwp | python3 -B -m basis_window_patch apply --basis old.bin --patch - --output restored.bin
```

基础必须是普通文件，`--target` 和 `--patch` 可用 `-` 从非寻址 stdin 分块读取。调用方在读取期间需保持输入稳定。基础会被分块复制到会话私有快照。编码时先暂存目标并记录总长度和 SHA-256，再逐窗编码。成功的标准输出为 JSON，包含 `size`、`sha256` 和 `windows`。失败返回非零，标准错误的 JSON 包含 `error` 与 `offset`，无对应补丁位置时 `offset` 为 `null`。

输出须为普通文件路径，父目录由调用方控制并存在。符号链接、与打开的输入指向同一 inode 的已有输出、以 `.bwp-` 开头的输出名均会被拒绝。协作进程使用每路径的非阻塞文件锁，争用返回 `busy`。锁及暂存在输出父目录下的 `.bwp-state/输出文件名/`，由文件系统识别文件名的等价写法。锁文件持续存在，避免并发进程锁住不同 inode。重试获得锁后会回收该路径上未发布的旧暂存。

编码写完后，从暂存走正式应用路径，比较重建结果与读取输入时记录的长度和摘要。应用写完后，重新读取暂存并核对长度和摘要。随后同步暂存文件、同一文件系统内原子替换、同步输出父目录。发布前失败或被强杀时，已有输出保持原样。替换后同步失败会返回 `commit_uncertain`。此时可读取当前文件核验长度与 SHA-256，补丁可通过正式 `apply` 验证完整性，再根据所需持久性重跑发布。崩溃持久性依赖文件系统对 `flock`、同文件系统原子重命名、文件与目录 `fsync` 的实现。

## 原地安装与恢复（`install` / `recover`）

工位在维护窗口内用标准 BWP v1 补丁直接更新现有普通制品。与 `apply` 的独立输出不同，`install` 对同一规范路径做**原地 `pwrite`**：不重命名、不替换 inode，因此成功后原路径、既有硬链接以及安装前已打开的描述符从头重读都得到同一新版字节，`st_dev`/`st_ino` 不变。

```sh
python3 -B -m basis_window_patch install --artifact artifacts/firmware.bin --patch updates/69731.bwp
python3 -B -m basis_window_patch install artifacts/firmware.bin updates/69731.bwp   # 位置参数等价
python3 -B -m basis_window_patch recover --artifact artifacts/firmware.bin
bin/bwp-install artifacts/firmware.bin updates/69731.bwp   # 随仓库提供的可执行包装，任意 cwd 可用
bin/bwp-recover artifacts/firmware.bin
```

`--artifact` 也接受 `--basis`/`--path` 别名；`install` 同样接受 `--max-*` 收紧既有页额。输入补丁必须是安装期间保持稳定的普通文件（不支持 stdin）。制品本身就是补丁基础：头中的基础长度与 SHA-256 必须与当前制品一致，且**重建总长度必须等于制品长度**，否则在修改任何制品字节前以 `length_mismatch` 拒绝（偏移定位到补丁内目标长度整数字节）。

成功的标准输出为 JSON：`{"status":"installed","version":"new","size":...,"sha256":"<新版 SHA-256>","dev":...,"ino":...,"changed_windows":[...],"state_phase":"committed"}`。失败仍在标准错误输出 `{"error":<类别>,"offset":<零基补丁偏移或 null>}` 并返回 1；偏移语义与 [FORMAT.md](FORMAT.md) 的错误偏移规则一致。

### 验收、暂存预算与提交边界

安装分两趟解析同一补丁：第一趟用库存 `ApplySession` 完整验收至 EOF（每个窗 CRC、补丁摘要、目标摘要全部通过），并逐窗与当前制品比较得到实际变化的窗；**完整验收前不写制品字节**。随后按变化窗生成撤销日志，再做第二趟解析，把每个已校验的新窗 `pwrite` 到原偏移并回读核对，最后整文件 SHA-256 复核。

每个制品的私有状态位于 `<制品父目录>/.bwp-state/<制品名>/`（与既有 `apply`/`encode` 的每路径锁同一目录、同一 `lock` 文件和同一把非阻塞 `flock`）：

- `lock`：持久锁文件（逻辑长度 0），`install` 与 `recover` 互斥；活动操作未退出时，竞争调用立即返回 `{"error":"busy","offset":null}`（退出码 1），不触碰制品字节。
- `state.json`：原子替换的小状态记录，阶段为 `accepted` → `committed`（安装）或 `resolved`（恢复）。
- `journal`：撤销日志，每条记录为 `BWPJ1` + 序号/长度/CRC32 + 该变化窗的**旧字节**（每窗至多 64 KiB），记录先落盘并 `fsync` 后才覆盖对应制品窗。

每个制品的安装与恢复合计私有普通文件逻辑长度峰值硬上限为 **1 MiB（1048576 字节）**，按状态目录内文件与子进程仍打开的状态/已删除文件的 `(dev,inode)` 并集计量；不含调用方补丁、原制品和外部日志。计划中的日志加上状态开销超过预算时，在写 `state.json`/日志和任何制品字节之前以 `staging_limit` 拒绝。所有读写缓冲按 `--max-block`（默认 64 KiB）分块，不随输入总长度增长；第二趟解析的基础视图对已记录旧窗从日志提供旧字节、其余窗读活制品，因此合法的跨窗基础选择（含任意合法嵌套、重叠回拷、不足一窗的末尾）仍按旧制品语义重建。

**可观测的新版承诺边界**：所有新窗写入并回读、制品 `fsync`、整文件摘要与验收目标摘要一致之后，安装进程把 `state.json` 以原子 `rename` 替换为 `phase:"committed"` 并 `fsync` 状态目录——这一步是工位承诺新版的唯一边界。在此之前崩溃，状态为 `accepted` 且日志完整，`recover` 把所有日志窗幂等回写为旧版、核对旧摘要后记录 `resolved`/`version:"old"`；在该边界之后崩溃，`recover` 核对 `committed` 记录的新摘要并报告 `version:"new"`，不回滚。安装进程成功打印 JSON（退出 0）是对外确认；若在承诺边界之后、打印之前被强杀，恢复仍遵守该承诺。

### 恢复入口（新进程、不依赖原补丁）

```sh
python3 -B -m basis_window_patch recover --artifact artifacts/firmware.bin
```

- 未完成完整验收的补丁被强杀：不会产生 `accepted` 计划或制品写入，制品保持旧版。
- 已完整验收但安装未确认成功：恢复按上述日志回到**完整旧版**（本实现选择回退；规范允许旧/新任一）。第一次实际修改制品后强杀安装、以及恢复开始修正后再次强杀，都可再次运行 `recover` 继续（日志与 `accepted` 状态在回退完成前保留，回写幂等）。
- 恢复成功输出明确版本：`{"status":"recovered","version":"old","noop":false,"sha256":"<旧版摘要>",...}`；已处于 `resolved`/`committed` 终态时输出 `{"status":"ok","version":"old"|"new","noop":true,...}`，再次恢复为无操作。工位据 `version` 与 `sha256` 选择绑定该版本的下一份补丁；下一次 `install` 的头基础校验也会独立确认绑定正确。
- 已确认成功（`committed`）的安装永远保留新版：恢复只核对并清理残留日志。
- 存在未解决的 `accepted` 状态时直接运行新的 `install` 会得到 `recovery_required`，应先运行 `recover`。
- 恢复不打开调用方补丁；补丁文件被删除后仍可恢复。

### 安装/恢复回归与固定负载验收

```sh
python3 -B -m unittest discover -s tests          # 含 tests/test_install.py：真实文件与子进程
python3 -B tools/verify_install.py --report-dir /tmp/bwp-install-evidence
```

`tests/test_install.py` 用真实子进程验证：发布后原路径/硬链接/安装前 FD 的读取与 `dev`/`ino` 不变；各类拒绝（magic/version/basis/长度/截断/CRC/尾随/错误尾部摘要/非法命令/非普通补丁）及其零基偏移；成功安装后错误尾部摘要被拒、制品原样保留、随后合法版本安装；安装与恢复双向 `busy` 竞争；首次写后杀安装、恢复中再杀后的两次中断恢复；承诺边界后杀进程恢复为新版；删除补丁后恢复；1 MiB 预算拒绝；恢复后下一次合法安装；可执行包装。

`tools/verify_install.py` 按工位固定来件复现：`random.Random(69731)` 与 `random.Random(69732)` 各先取 2 MiB 基础，再从同一实例依次取四份 65536 字节替换零基窗 1、7、16、29，用现有 `encode` 生成补丁；在独立目录中先预热一轮、再实测三轮，串行执行安装、错误尾部拒绝+合法续装、两次中断恢复和同制品竞争，并以 1 ms 采样加钩子点同步普查记录每次子进程的私有暂存峰值，最后输出一行 JSON（含 `measured_max_staging_peak_bytes` 与 234 项检查）。本仓库运行环境的 cgroup 即 `cpu.max=200000/100000`（2 CPU）、`memory.max=2147483648`（2048 MiB）、`pids.max=128`；实测最大峰值约 263 KB（预算的 25%）。

## Python 接口

```python
from basis_window_patch import ApplySession, Limits, apply, encode

with open('old.bin', 'rb') as basis, open('new.bin', 'rb') as target:
    with open('update.bwp', 'wb') as patch:
        metadata = encode(basis, target, patch)

with open('old.bin', 'rb') as basis, open('update.bwp', 'rb') as patch:
    with open('restored.tmp', 'wb') as target:
        metadata = apply(basis, patch, target.write, Limits(block=8192))
```

`encode` 接受两个二进制读取器和一个二进制写入器，写入器可以短写，需要返回写入字节数。`apply` 接受基础、补丁读取器和同步窗接收器。要自行驱动输入，构建 `ApplySession(basis, receiver, limits)`，每次收到字节后调用 `feed(data)`，确认输入 EOF 后调用 `finish()`。两种应用入口均在窗的结构、长度和 CRC32 校验通过后同步传递不可变的窗字节。接收器的执行时间形成背压，应用端没有窗口队列。只有 `finish` 验证完整尾标识且调用方已确认 EOF 时，整个流才算成功。库的读取器、写入器和接收器由调用方关闭，库写入器可能已收到部分结果，直接使用库时由调用方决定如何暂存及提交。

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
python3 -B tools/verify_install.py --report-dir /tmp/bwp-install-evidence
```

基线先离线编译并运行全量测试，再执行固定种子的两个独立进程负载。最后一行 JSON 包含独立逐字节验收、实际吞吐、工作 PID 由控制器直接 `wait4` 取得的峰值 RSS，以及完整测试 stdout/stderr。指定 `--report-dir` 可额外保留报告、SHA-256 摘要和测试日志。实际运行平台、镜像和资源信息随报告记录。未知标识保留为 `unknown`，异机实测值只用于对应运行环境。

`tools/verify_install.py` 是原地安装/恢复的固定种子验收与 1 MiB 私有暂存峰值测量（协议见上文“原地安装与恢复”）；`tests/test_install.py` 是随 `unittest discover` 一起离线运行的真实子进程回归。
