# vfs

`vfs` 是一个 Go 进程内使用的 POSIX-like 虚拟文件系统。它只处理文件存储和一致性，不包含用户、权限、配额、业务路径或版本控制。

- 统一 `vfs.Open` 创建实例，调用方只依赖 `vfs.FS`。
- `local`：使用一个真实本地目录，无外部服务依赖。
- `postgres`：PostgreSQL 保存强一致元数据，ObjectStore 保存不可变大对象。
- 所有路径都是 volume 内的虚拟绝对路径，例如 `/skills/demo/SKILL.md`；路径不接受反斜杠，避免其在 Windows 被解释为分隔符。
- 不因 PG 或对象存储故障自动降级到本地目录。

## 安装

```bash
go get github.com/veypi/vfs
```

## 本地模式

```go
filesystem, err := vfs.Open(ctx, vfs.Config{
    Backend: vfs.BackendLocal,
    Volume:  "example",
    Local: vfs.LocalConfig{
        Root: "/var/lib/example",
    },
})
if err != nil {
    panic(err)
}
defer filesystem.Close()

if err := filesystem.WriteFile("/notes/a.txt", []byte("hello"), 0o644); err != nil {
    panic(err)
}
```

暂存文件 Close 时总是执行文件 Sync。若还要求 Rename、Remove、MkdirAll 等元数据操作同步目录项，可设置 `Local.SyncDirectories=true`；默认保持普通 OS 元数据语义，避免每次目录操作增加一次或多次 fsync。Windows 目前不执行目录 Sync。

Local 会逐级拒绝路径中的 symlink；调用方仍应避免让外部进程并发改写 Local root 的目录结构，因为单次 `Lstat` 检查不能消除外部 TOCTOU 竞争。

## PostgreSQL 模式

要求 PostgreSQL 14 及以上：目录读取的自适应路径依赖 `pg_stat_get_mod_since_analyze` 判断目录统计是否滞后。

```go
db, err := sql.Open("pgx", dsn)
if err != nil {
    panic(err)
}

filesystem, err := vfs.Open(ctx, vfs.Config{
    Backend: vfs.BackendPostgres,
    Volume:  "example",
    Postgres: vfs.PostgresConfig{
        DB:        db,
        Objects:   objectStore,
        InlineMax: 256 * 1024,
        LeaseTTL:  time.Minute,
    },
})
if err != nil {
    panic(err)
}
defer filesystem.Close()
```

`DB` 必须指向 PG primary。`Objects` 必须是所有实例共享的 ObjectStore；`MemoryObjectStore` 仅用于测试和单进程开发。vfs 不关闭调用方注入的 DB 或 ObjectStore。

首次打开会创建 `vfs_` 前缀的元数据表。不同 volume 可以在同一数据库中隔离存储，但 volume 不是权限边界，权限应由调用方实现。

## ObjectStore

```go
type ObjectStore interface {
    Put(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string) error
    Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
    Delete(ctx context.Context, key string) error
}
```

约束：

- `Put` 返回前必须持久化，并验证声明的长度和 SHA-256。
- `Get` 的 `length < 0` 表示读到末尾；实现应支持真正的 Range 读取。
- 对象不可变，更新文件总是产生新对象。
- `Delete` 删除不存在的对象应视为成功。
- 不需要 `List`：目录和对象引用全部由 PG 管理。

仓库包含 S3 兼容实现，使用 MinIO Go SDK，可连接 AWS S3、Silo 及其他兼容服务：

```go
objects, err := vfs.NewS3ObjectStore(vfs.S3Config{
    Endpoint:  "127.0.0.1:19000",
    AccessKey: "test-access-key",
    SecretKey: "test-secret-key",
    Bucket:    "vfs-benchmark",
    Prefix:    "production",
    Secure:    false,
})
if err != nil {
    panic(err)
}
```

`Endpoint` 不带 URL scheme，`Secure` 决定是否使用 HTTPS；bucket 必须预先创建。上传同时由客户端和 S3 服务端校验 SHA-256，Range 读取直接映射为 HTTP Range。

## Close 与句柄

`FS.Close` 幂等，并阻止新的 FS 操作；已经打开的读写句柄保持有效，调用方仍须逐个关闭。旧写句柄可以继续完成 Close 发布。PG 的 read pin 和心跳会维持到最后一个远程读句柄关闭，因此调用方注入的 DB 与 ObjectStore 也必须在所有句柄关闭前保持可用。

## Context 取消

`ReadFileContext` 与 `WriteFileContext` 提供整文件操作的取消能力，原有 `ReadFile`/`WriteFile` 使用 `context.Background()`。PG 会把 ctx 贯穿路径解析、lease、事务和 ObjectStore 上传下载；取消后 pending 对象与 pin 仍按正常生命周期清理。Local 在操作开始前检查取消，`ReadFileContext` 还会在读取完成后检查；不承诺中断正在执行的内核调用。文件一旦成功发布，不会因随后的 ctx 取消而把成功改成假失败。

`Open/Create` 和流式 `File` 方法保持标准 `io` 语义；需要取消的原子整文件写入应使用 `WriteFileContext`。`vfs.Open` 与 `CollectGarbage` 拒绝 nil context；GC 也拒绝负的 `olderThan`，已取消的 context 会返回对应取消错误。

## 一致性语义

| 操作 | 保证 |
| --- | --- |
| `WriteFile` | 原子替换；读者看到旧版或新版，不看到半截内容 |
| `CreateExclusive` | 跨实例独占创建；已存在返回 `ErrExist` |
| `WriteFileIfHash` | 在同一原子操作中校验并替换，基准变化返回 `ErrConflict` |
| `Create` | 返回暂存写句柄，`Close` 成功后才发布内容 |
| `Open` | 句柄绑定打开时的 blob，之后替换不影响该句柄 |
| `Rename` | 元数据事务内原子完成，不复制内容 |
| `Remove` | 路径先消失，未引用内容之后由 GC 回收 |
| `ReadDir` | 从 PG 读取目录项 |
| `Sync` | 持久化暂存写句柄；最终发布仍发生在 `Close` |

PG 后端按路径持有写 lease，并带 fencing token。过期或被接管的写者不能提交。Close 期间的文件 Sync、哈希和对象上传都会持续续期；lease 失效会取消上传。已存在文件的写入按路径并行；创建、删除和 rename 等目录树结构变更在 volume 内串行。

`CreateExclusive` 会先保留一个空文件，再返回写句柄；这与普通 `Create` 的 Close 时发布语义不同，用于支持 Git lockfile 等场景。

## 小文件和大文件

- 小于等于 `InlineMax` 的内容直接保存在 PG 的 `bytea` 中。
- 大文件保存为一个不可变 ObjectStore 对象，读取支持 Range。
- 远程句柄检测到连续 `ReadAt` 后使用 256KiB 顺序预读；首次读取和随机跳转仍按原请求大小读取，避免随机读放大。
- 暂存写句柄使用调用方机器的临时文件。
- vfs 自身尚未提供可恢复分块上传和本地内容缓存；S3 SDK 可以在内部使用 multipart。

## 垃圾回收

```go
removed, err := filesystem.CollectGarbage(ctx, 24*time.Hour)
```

PG 后端每次最多处理 100 个未引用 blob。对象按 `uploading → ready → deleting` 状态流转：上传绑定写 lease，发布与 inode 更新在同一事务中完成；GC 在事务内认领为 `deleting` 后才删除对象，失败可重试，崩溃后的 `deleting` 记录也可恢复。

- 仍被 inode 引用的内容不会删除。
- 被活跃读句柄 pin 住的内容不会删除；Open 通过 blob 行锁与条件插 pin 和 GC 互斥。
- 崩溃读者的 pin 会在 lease 过期后回收。
- 上传成功但未发布的内容会在写 lease 失效后成为候选，活跃慢上传不会被回收。
- Local 后端没有独立 blob，正常调用固定返回 `(0, nil)`。

首版由调用方决定何时执行 GC，没有后台 GC worker。

## 错误

调用方使用 `errors.Is` 判断：

```go
errors.Is(err, vfs.ErrNotExist)
errors.Is(err, vfs.ErrExist)
errors.Is(err, vfs.ErrConflict)
errors.Is(err, vfs.ErrLeaseLost)
errors.Is(err, vfs.ErrReadOnly)
errors.Is(err, vfs.ErrClosed)
```

## 明确不支持

首版不支持 MySQL、SQLite、FUSE、mmap、symlink、hardlink、分布式 write-back、元数据分片和自动后端降级。它不是完整的内核 POSIX 实现，而是面向 fs 工具、vsh、编辑器和 go-git 的进程内 VFS。

## 测试

```bash
go test ./...
go vet ./...
```

PG 和双实例集成测试需要独立测试库：

```bash
VFS_TEST_PG_DSN='postgres://vfs_test:vfs_test@127.0.0.1:5432/vfs_test?sslmode=disable' go test -race ./...
```

未设置 DSN 时，PG 测试自动跳过。请勿将测试 DSN 指向业务数据库。

S3 集成测试需要预先存在的 bucket：

```bash
export VFS_TEST_S3_ENDPOINT=127.0.0.1:19000
export VFS_TEST_S3_ACCESS_KEY=vfs_test
export VFS_TEST_S3_SECRET_KEY=vfs_test_secret
export VFS_TEST_S3_BUCKET=vfs-benchmark
go test -run '^TestS3ObjectStore$' -v .
```

## 基准测试

基准包含四个后端：直接 OS、vfs Local、PG 全内嵌、PG 64KiB 内嵌 + S3 大对象。常规数据尺寸为 1KiB、64KiB、256KiB、1MiB、16MiB，另有 64KiB 与 64KiB+1 的 PG 对象存储边界组。场景覆盖创建、覆盖、完整读取、16MiB 文件上的 4KiB Range 读取、元数据操作，以及不同文件上的固定 1/8 worker 并发。目录读取覆盖 0/1/10/100/1000 项规模，以及持续写入下的混合负载（`readdir_1000_mixed_same_directory` 与 `readdir_1000_mixed_other_directory`）。

```bash
export VFS_BENCH_PG_DSN='postgres://vfs_test:vfs_test@127.0.0.1:5432/vfs_test?sslmode=disable'
go test -run '^$' -bench '^BenchmarkVFS$' -benchmem -benchtime=1s -count=8 -timeout=60m .

# 只运行指定后端；显式请求 PG/S3 但缺少配置时直接失败
export VFS_BENCH_DRIVERS=pg_inline,pg_hybrid_s3
go test -run '^$' -bench '^BenchmarkVFS/metadata/readdir_' -benchmem -benchtime=1s -count=1 .
```

PG 配置缺省时只运行 OS 和 Local；S3 环境变量缺省时跳过混合组。`VFS_BENCH_DRIVERS` 可选值为 `os`、`local`、`pg_inline`、`pg_hybrid_s3`。夹具创建、预热、清理和 GC 均不计时；只读夹具在同一子基准的 `b.N` 校准间复用，因此读取结果属于 warm-read 场景。默认 `readdir_1000` 保留新目录及可能滞后的 PG 统计信息，不手工 `ANALYZE`；`readdir_1000_analyzed` 是显式的 PG 稳态对照组，不能替代默认结果。混合负载组额外报告 `stale_pct`（采样点被判为统计信息滞后的比例）与 `writes/s`，用于确认持续写入下目录读取是否长期走回退路径；该组不报告 `B/op`，因为后台写入会污染分配统计。固定种子伪随机数据在计时前生成并做正确性检查，避免 PG TOAST 压缩扭曲结果。直接 OS 组不提供 vfs 的原子发布与 Sync 持久化语义，只是非持久化参照，不是严格同语义对照。版本对比应至少采集 8 组样本，并按场景在新旧版本间交替执行，避免固定运行顺序引入时段偏差。
