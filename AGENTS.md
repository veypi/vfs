# vfs 工程约定

面向在本仓工作的开发者与 AI 代理。用户视角的说明见 [README.md](README.md)，后续计划见 [TODO.md](TODO.md)。

## 项目概览

`vfs` 是 Go 进程内使用的 POSIX-like 虚拟文件系统：只处理文件存储与一致性，不包含用户、权限、配额、业务路径或版本控制。模块路径 `github.com/veypi/vfs`，后端为 `local`（一个真实本地目录）与 `postgres`（PG 存强一致元数据 + ObjectStore 存不可变大对象，仓库内含 S3 兼容实现）。平台侧的路径授权、配额与审批由调用方（aic / aic-pod / vbase）用 FS 装饰层实现，vfs 不推导权限边界。

## 常用命令

```sh
go build ./...
go vet ./...
go test ./...
gofmt -l .
```

- PG 与双实例集成测试需要独立测试库：`VFS_TEST_PG_DSN='postgres://…' go test -race ./...`；未设置 DSN 时 PG 测试自动跳过。**不要把测试 DSN 指向业务数据库。**
- S3 集成测试需要预先存在的 bucket（`VFS_TEST_S3_ENDPOINT` / `VFS_TEST_S3_ACCESS_KEY` / `VFS_TEST_S3_SECRET_KEY` / `VFS_TEST_S3_BUCKET`）。
- 基准：`go test -run '^$' -bench '^BenchmarkVFS$' -benchmem -benchtime=1s -count=8 -timeout=60m .`；`VFS_BENCH_DRIVERS` 可选 `os` / `local` / `pg_inline` / `pg_hybrid_s3`（显式请求但缺配置时直接失败）。默认 `readdir_1000` 不手工 `ANALYZE`，`readdir_1000_analyzed` 只是显式稳态对照组，不能替代默认结果；版本对比至少 8 组样本并在新旧版本间交替执行。

## 不变式（未经明确决定不要改）

- **不做权限**：不出现用户、grant、审批、配额，也不出现 `/u/{uid}`、`/skills`、`/public` 之类业务路径；volume 不是权限边界。
- **不静默降级**：PG 或对象存储故障不自动回退到本地目录。
- **路径契约**：volume 内虚拟绝对路径；不接受反斜杠；不做静默归一（含 `..`、`.`、空段直接报错，HTTP 层 400）。
- **发布语义**：写内容只在 `StagedFile.Close` 成功时发布，`Abort` 丢弃；`WriteFile` 原子替换；`Exclusive` 占位在发布失败或 `Abort` 时回收；`ExpectedHash` / `WriteFileIfHash` 不匹配返回 `ErrConflict`，目标不存在返回 not-exist。
- **接口形状**：`FS` 不嵌入标准 `fs.FS` / `fs.ReadDirFS` / `fs.StatFS`；不允许 `Open` 目录（`ErrIsDir`）；只保留可 `Abort` 的 `CreateContext`，不再提供 `Create` / `CreateExclusive`。
- **句柄与 Close**：`FS.Close` 幂等并阻止新操作，已打开的句柄保持有效；调用方注入的 DB 与 ObjectStore 必须在所有句柄关闭前保持可用。
- **ObjectStore 契约**：`Put` 返回前必须持久化并校验声明的长度与 SHA-256；`Get` 支持真正的 Range（`length < 0` 读到末尾）；对象不可变，更新文件总是产生新对象；`Delete` 不存在视为成功；不需要 `List`。
- **搜索与 HTTP 不进 `FS` 接口**：`Searcher` 与 `NewHTTPHandler` 是显式注入的独立能力；handler 不依赖 vigo，不做认证、业务路径权限、配额或 SPA。
- **明确不支持**：MySQL、SQLite、FUSE、mmap、symlink、hardlink、分布式 write-back、元数据分片、自动后端降级。

## 文档约定

- 根目录只有 `README.md` / `CHANGELOG.md` / `AGENTS.md` / `TODO.md` / `LICENSE`；接口契约以 README 为准（安装、后端、句柄与 Close、Context 取消、一致性语义、小文件与大文件、垃圾回收、HTTP、错误、明确不支持、测试与基准）。
- 已完成变更写 `CHANGELOG.md`，未来计划只写 `TODO.md`；改接口或语义时同轮更新 README 与 CHANGELOG。

## 发布与版本

- 本仓没有 `VERSION` 文件，版本号即 git tag `vX.Y.Z`（附注 tag）；破坏性变更进位 minor。
- 发布前跑 `go vet ./...`、`go test -count=1 ./...`（有测试库时加 `-race`）与 `gofmt -l .`。
- 基准结果目录默认不入库：`benchmarks/2026-12-16/` 是已跟踪的基线留档，其余结果目录保持未跟踪（`.gitignore` 忽略 `.bench/`、`*.test`、`coverage.out`）。是否新增留档由用户决定。

## 分支与发版流程

- `main` 是主分支（稳定线），`dev` 是开发分支；日常改动在 `dev` 上进行，`main` 不直接接受提交。
- 发版流程：
  1. 在 `dev` 上跑通测试（`go vet ./...`、`go test -count=1 ./...`）
  2. 更新 CHANGELOG 版本节与相关文档
  3. 提交并推送 `dev`
  4. 合并 `dev` 到 `main`
  5. 在 `main` 上打版本 tag 并发版（版本号即 git tag `vX.Y.Z`）
  6. 切回 `dev` 继续开发
- `main` 与 `dev` 禁止 force push、禁止删除；已发布的 tag 不重写。
