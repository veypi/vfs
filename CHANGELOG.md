# Changelog

版本号由 git tag `vX.Y.Z` 给出（本仓没有 `VERSION` 文件），遵循 SemVer：破坏性变更进位 minor。
本文只记录已完成变更；后续计划见 [TODO.md](TODO.md)。

## v0.1.2 — 2027-01-02

- **Local 错误源头单点成形 + 根句柄收容**：所有 OS 错误（含读写句柄、暂存发布 `Close`、`Rename` 的 `*os.LinkError`）在首次进入 `localError` 时剥掉路径型包装，只保留 errno/哨兵并以逻辑路径生成唯一一层 `*fs.PathError`，不再泄露宿主物理路径；`io.EOF` 保持原样直通。文件打开、读写、建目录、删除、重命名与原子暂存文件操作全部改由 `*os.Root` 相对路径执行，杜绝 TOCTOU symlink 交换逃逸出根目录；`checkNoSymlink` 保留原有禁 symlink 契约，`ReadDir` 保持按文件名排序；`lockPaths` 对重复路径键紧凑去重，避免解锁时键下标错位残留锁表项。

## v0.1.1 — 2026-12-19

- 新增 `vfs.Sub(fsys, prefix)` 子树视图：同一后端实例同时暴露整树与子树根，读写、暂存句柄、条件写、rename/remove 均映射到子树；子视图 Close 不关闭底层，非法路径不能逃逸。补双向数据共享、mutation、streaming、escape 与 Close 生命周期测试。

## v0.1.0 — 2026-12-17

首个版本。

### 后端与接口

- 统一入口 `vfs.Open(ctx, vfs.Config)`，调用方只依赖 `vfs.FS`。`local` 后端使用一个真实本地目录、无外部服务依赖；`postgres` 后端用 PostgreSQL 保存强一致元数据、ObjectStore 保存不可变大对象（仓库内含 S3 兼容实现）。
- 写入走暂存句柄：`CreateContext` 返回 `StagedFile`，`Close` 成功才发布内容，`Abort` 丢弃暂存内容；`WriteFile` 原子替换（读者只见旧版或新版）；`WriteOptions.Exclusive` 跨实例独占创建，发布失败或 `Abort` 回收占位；`WriteOptions.ExpectedHash` 与 `WriteFileIfHash` 条件写。
- 整文件操作可取消：`ReadFileContext` / `WriteFileContext`；PG 把 ctx 贯穿路径解析、lease、事务与 ObjectStore 上传下载。
- `FS.Close` 幂等并阻止新操作，已打开的读写句柄保持有效。
- Local 可选目录项持久化（`Local.SyncDirectories`，默认关闭；Windows 不执行目录 Sync）。
- PG 后端按路径持有写 lease 与 fencing token，过期或被接管的写者不能提交；对象按 `uploading → ready → deleting` 流转，`CollectGarbage` 由调用方触发（首版无后台 worker）。

### HTTP 与搜索

- `vfs.NewHTTPHandler(filesystem, opts...)` 返回标准 `http.Handler`，不依赖任何 Web 框架：GET/HEAD（Range、条件请求、内容哈希 ETag、`X-UFS-Dir`、目录 JSON 列表含 `mime`/`is_repo`/`branch` 且不列隐藏项）、PUT 流式写暂存句柄（`If-None-Match: *` / `If-Match` / `X-FS-Expected-Hash`，不满足返回 412）、DELETE、`POST` 与 `MKCOL` 建目录、`PATCH` rename、`WithReadOnly`。
- `vfs.NewSearcher(filesystem)`：glob / grep、隐藏项与依赖目录跳过、二进制跳过、文件数/深度/整读上限护栏、ctx 取消；非法正则 400、无命中 `[]`。搜索不进入 `vfs.FS` 接口，由 handler 经 `WithSearcher` 显式注入。

### 性能

- PG `ReadDir` 按目录统计自适应：统计信息健康时走单 JOIN，统计明显滞后（判据只看 `vfs_dentries.n_mod_since_analyze`）时走批量回退，冷统计窗口下 45–50ms 的慢态压到约 2.3ms；目录解析与统计合并为一次查询。
- 发布时复用暂存 inode、跳过已存在目录的事务、降低 IO 分配；多个大内容读取场景的 `B/op` 下降约 50%。

### 契约与边界

- `FS` 不嵌入标准 `fs.FS` / `fs.ReadDirFS` / `fs.StatFS`（vfs 用绝对路径且不允许 `Open` 目录，返回 `ErrIsDir`）；只保留可 `Abort` 的 `CreateContext`，删除 `Create` / `CreateExclusive`。
- 路径是 volume 内的虚拟绝对路径，不接受反斜杠，不做静默归一（含 `..`、`.`、空段直接报错，HTTP 层 400）。
- 不因 PG 或对象存储故障自动降级到本地目录；Local 逐级拒绝路径中的 symlink（不消除外部进程并发改写目录结构的 TOCTOU）。
- 明确不支持：MySQL、SQLite、FUSE、mmap、symlink、hardlink、分布式 write-back、元数据分片。
- 不包含用户、权限、配额、业务路径或版本控制；volume 不是权限边界。

### 修复与测试

- 加固 PG 对象生命周期与文件系统边界语义（独占创建发布失败时回收占位、读句柄不再带多余的 `Abort`、`ExpectedHash` 目标不存在返回 not-exist）。
- 保留 `Close` 后的已开句柄；补 PG 发布失败注入测试与 Local / PG 操作序列对照测试。
