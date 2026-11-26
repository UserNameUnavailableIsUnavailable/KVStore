# KVStore

[English](README_en.md) | **中文**

## 当前基础服务重写

默认构建已切换到 `nbkv` 命名空间下的新服务，仅支持 `SET key value`、
`GET key` 和 `DEL key [key ...]`。每条记录只分配一次：头部之后紧跟键字节和值字节，
哈希桶直接链接记录，因此一次查找只有两次相互依赖的内存访问（桶、记录），键比较与
取值都落在桶已经带入的那条缓存行里。存储策略由 `CONFIG SET MAXMEMORY-POLICY` 选择：
默认的 `noeviction` 不维护任何顺序，记录里也没有链表指针，条目数不受限制、
`MAX_ENTRIES` 不生效；`allkeys-lru` 会在每条记录尾部追加两个顺序链表指针，
`GET` 和 `SET` 更新访问顺序，`MAX_ENTRIES` 非零时在达到上限后淘汰最久未使用的键
（为 0 时只跟踪顺序、不淘汰）。
每个服务持有 `Server&`，
每条连接由 `Session` 接收 RESP 对象并交给 `ExecuteService`。
命令名按 ASCII 不区分大小写；执行时借用已解码的参数，不改变键和值的原始字节。
服务器默认链接 jemalloc，构建需要 `pkg-config`；vcpkg 清单已包含 jemalloc 依赖。

```sh
cmake --preset Default
cmake --build build --config Debug
ctest --test-dir build -C Debug --output-on-failure
./build/applications/Debug/server --config configs/server.conf
```

RDB 保留原有 Redis 兼容格式。AOF 只追加原始 RESP 写命令，不含头部或校验尾部。
独立元数据文件记录 8 字节大端 CRC64 和 8 字节大端已提交长度；关闭校验时 CRC 为零。
恢复时仅重放已提交前缀，并截断尚未提交的尾部。旧 `NBKVAOF1` 文件不兼容。
复制、TTL 和其他命令留待后续实现，不参与当前构建。

命令由 `CommandParser` 直接从连接的 16 KiB 接收缓冲区中解析为指向该缓冲区的参数视图，
收包与执行都不复制、不分配。解析只会给出三种结果：完整（并给出命令长度）、不完整
（下次有新数据时从命令首字节重新解析）、非法；解析器在两次调用之间不保存状态，
因此连接可以把未完成的命令搬到缓冲区开头。单条命令放不进缓冲区时，
该连接以 `ERR request exceeds byte limit` 关闭；`CONFIG SET MAX_REQUEST_BYTES`
只能进一步收紧这一上限。需要跨调用保存游标、构造完整 RESP 对象的 `resp::Decoder`
只用于命令以外的消息（AOF 重放与快照）。

每条连接按顺序执行已完整缓冲的请求，并将回复直接编码到输出缓冲区。独立的连接协程
异步发送缓冲区，期间可继续将回复写入另一缓冲区；该缓冲区达到 64 KiB 软上限时等待。
上限在每条完整回复后检查，因此单条大回复可超过上限；短发送会按顺序补发完成。
等待更多输入时，刷写协程仍可发送已有回复。编码器也支持写入调用者提供的缓冲区：
空间不足返回 0，缓冲区可能包含部分编码；无效对象仍会抛出异常，目标不得与对象数据重叠。
普通命令错误不阻止后续命令。AOF 命令等待显式偏移的异步写入完成后再修改内存和回复，
但不等待持久化。常驻协程在后续调度批次合并发布元数据，无更新时挂起。
发送期间其他连接可执行命令，因此流水线不是事务。
关闭 AOF 时，写命令也不会构造 AOF 日志记录。
发送错误或零进度发送仅记录警告并结束该连接，不抛出发送异常或重试失败的发送；
`Session::Send` 通过布尔返回值报告发送是否成功。
发布顺序为同步 AOF、写入并同步备用元数据文件、通过 `renameat2(RENAME_EXCHANGE)`
交换两个文件名、同步目录。无需 mmap；元数据写入和同步目前仍阻塞调度线程。
崩溃可能丢失已回复但尚未发布的命令，暂不提供同步确认选项。写入或发布失败会停止服务，
但后台发布失败时命令可能已修改内存并得到回复。健康退出时发布剩余元数据。
启动命令使用相同写入路径。协议详见 [aof.md](pitfalls/aof.md)。
本地 NBIO 开发版本可通过 `-DNBIO_SOURCE_DIR=/path/to/NBIO` 接入。

配置文件按行包含 Redis 命令；设置先应用，随后恢复数据，再依次执行文件中的
SET/GET/DEL。命令行仅用于指定配置文件路径。详见
[配置说明](Documentation/CONFIG.md)和[基础服务说明](README_en.md#basic-server-rewrite)。
默认仅监听 `127.0.0.1:6666`，没有认证或 TLS。

## 历史实现（不参与当前构建）

基于 [NBIO](https://github.com/UserNameUnavailableIsUnavailable/NBIO) 构建的 KV 缓存引擎。兼容 Redis 的常用命令。

## 特性

- yieldable RESP 协议解析器：数据不完整时挂起（co_yield），补齐后继续解析，有效处理 TCP 粘包/拆包。

- 索引和淘汰策略：跳表、红黑树、哈希表可选作存储索引；支持 LRU / LFU 淘汰策略。

- 内存池：jemalloc 或定制的内存分配器，缓存频繁分配与释放的内存块，避免频繁内存分配。

- Slab 对象池：池化高频对象，避免频繁分配与释放的开销。

- 全量备份（即 Redis RDB）：在辅助线程中 fork，子进程完成序列化写盘，主线程协程通过条件等待/唤醒原语获知结果；启动时用 mmap 加载 RDB 并解析。加载备份文件时采用 mmap 策略。

- 增量备份（即 Redis AOF）：每条写命令编码为一条完整日志条目，命令协程等待该条 pwrite 完成后再应答，保证条目完整、有序、可回放；通道排队策略下吞吐良好。

- 主从复制：master 与 replica 通过 RDMA 通道通信，先经 RDMA 全量同步 RDB 文件，随后基于 backlog 策略进行实时增量同步。

历史架构提案见 [eBPF 辅助的有序变更复制设计](docs/replication-design.md)。
不代表当前实现已具备其中的保证。

实验性 C++ `repld` 通过 uprobe 观察显式逻辑日志函数，实现 TCP 增量复制；RDMA 仍负责全量同步。
通过 `--replication-daemon IPv4:port` 启用，省略该参数保留旧 RDMA 增量路径。
AOF 关闭且共享副本计数为零时跳过日志编码；独立 daemon 捕获并转发。构建需要支持 BPF 的 clang 和 libbpf，
运行需要 BPF 权限。目前受限环境尚未完成内核加载验证。
使用方法与限制见 [逻辑日志 uprobe 复制指南](docs/replication-uprobe.md)。

## 构建

### 第三方库

项目使用 vcpkg 进行包管理。若没有安装 vcpkg，可通过如下命令快速安装：

```bash
git clone https://github.com/microsoft/vcpkg.git /path/to/vcpkg --depth 1
cd /path/to/vcpkg
./bootstrap-vcpkg.sh
export VCPKG_ROOT=/path/to/vcpkg # 设置 vcpkg 根目录环境变量
```

可在 `vcpkg.json` 中调整 NBIO 的 io_uring 和 RDMA 特性支持：

```json
    {
      "name": "nbio",
      "features": [
        "io-uring",
        "rdma"
      ],
      "platform": "linux"
    }
```

<!-- 以下为通过系统 `pkg-config` 解析的 Linux 依赖（构建前需安装）：

| 系统包 | 用途 |
| --- | --- |
| `librdmacm` + `libibverbs`（`librdmacm-dev`、`libibverbs-dev`） | RDMA 复制与 wire 测试 |
-->

### RDMA 硬件

复制与 `RDMA*` 测试需要 RDMA 设备，可通过软件模拟：

```bash
sudo rdma link add siw0 type siw netdev {net_device}
```

### 构建流程

CMake 支持的 flags：

- `-DUSE_JEMALLOC`：使用 jemalloc 作为内存分配器。
- `-DCUSTOM_MEMORY_POOLING`：使用自定义内存池作为内存分配器。
- `-DUSE_ARRAY_MAP_INDEX`：使用数组映射作为存储索引。
- `-DUSE_RED_BLACK_TREE_INDEX`：使用红黑树作为存储索引。
- `-DUSE_SKIP_LIST_INDEX`：使用跳表作为存储索引。
- `-DUSE_HASH_MAP_INDEX`：使用哈希表作为存储索引。

```bash
export VCPKG_ROOT=/path/to/vcpkg
cmake -S . -B build -G "Ninja Multi-Config"
```

```bash
cmake --build build --config Release
```

## 测试

```bash
ctest --test-dir build --output-on-failure

export KVSTORE_RDMA_ADDRESS=192.168.0.201
ctest --test-dir build --output-on-failure
```

`KVSTORE_LOG_LEVEL=debug|info|warn` 控制日志级别；传输层在 `debug` 下会打印每个包与回执。

## 运行

项目目录：

- `include/`：应用依赖模块的头文件。
- `source/`：依赖模块实现、模块构建配置和测试。
- `applications/`：各应用的入口和 facade。`server.cpp` 负责配置并启动
  `source/server/` 中的服务实现。
- `repld/`：独立的写日志捕获守护进程（uprobe 程序、捕获、backlog、跟随传输），
  单独构建为 `repld` 可执行文件。

多配置构建的可执行文件位于 `build/applications/<config>/server`；
单配置构建位于 `build/applications/server`。启动脚本使用 Release 多配置路径。

Linux 下的 `repld` 目标使用 libbpf 和 NBIO，构建于 `repld/` 目录。

```bash
cmake --build build --config Release --target repld
./build/applications/Release/repld --help
```

master 启动时自动运行同目录的 `repld`（可用 `--repld PATH` 覆盖）；
使用 `--repld-manual` 则不自动启动，而是打印需要手动执行的 `sudo repld ...` 命令，
适用于只有守护进程具备 BPF 权限的环境。
传递共享内存描述符并挂载 `kvstore_write_log_v1`；不解析 C++ Command 对象内存布局。
双方通过 mmap 共享 `ReplicationInfo`：master 在快照同步前增加副本计数，
交接失败时由 master 减少；`repld` 只继承计数，不增加，副本断开时由它减少。
daemon 意外退出会使 master 显式停止，避免继续提供未经捕获的写入。
复制偏移改为命令计数；tuple hook 后立即 fork，期间不挂起。
副本接收 RDMA 快照时并行缓存 TCP 增量，确认 FULLSYNCED 后才按序执行。
连接 repld 失败则拒绝本次同步，不隐式回退到 INCREMENTAL。
网络服务使用 NBIO 协程，继承 master 的 `--multiplexer epoll|io_uring` 后端。
捕获丢失或 backlog 不足会显式触发重新全量同步。
配置与限制见 [逻辑日志 uprobe 复制指南](docs/replication-uprobe.md)。

```bash
# 启动 master，使用 epoll 多路复用器
./build/applications/Release/server --config ./configs/master.conf --multiplexer epoll
# 启动 slave，使用 io_uring 多路复用器
./build/applications/Release/server --config ./configs/slave.conf --multiplexer io_uring
```

配置文件在 `configs/` 下，参考样例：

```conf
CONFIG SET PORT 6666 # Master 服务端口
CONFIG SET RDMA_DEVICE siw0 # RDMA 设备
CONFIG SET REPLICATION_ADDRESS 192.168.4.146 6667 # replica 服务 IP 地址和端口
CONFIG SET APPENDONLY NO # 是否开启 AOF
CONFIG SET AOF_CHECKSUM NO # 是否开启 AOF 校验
CONFIG SAVE 100 1000 # 每隔 100 秒保存至少 1000 次修改，与 Redis 行为类似
```

## 基准测试

`benchmark/` 下包含基准测试脚本和结果。

| 基准 | 脚本 | 结果 |
| --- | --- | --- |
| 吞吐：`redis-benchmark`，含多路复用器对比、流水线深度（对照 Redis）、AOF、周期备份 | `benchmark/pipeline.sh` 等 | [`benchmark/RSP.md`](benchmark/RSP.md) |
| 内存：多轮插入/删除下的 RSS 与复用情况，对比无池化、自定义池化与 jemalloc | `benchmark/memory.py` | [`benchmark/memory.md`](benchmark/memory.md) |
