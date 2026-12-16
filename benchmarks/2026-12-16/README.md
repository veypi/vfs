# 2026-12-16 Local / PostgreSQL / S3 基准

本目录保存首版 vfs 的完整基线。测试包含直接 OS、vfs Local、PG 全内嵌、PG 64KiB 内嵌 + S3 大对象四种后端，100 个叶测试各运行 5 轮，共 500 条结果，全部通过，总耗时 1795 秒。

- `results.txt`：Go benchmark 原始输出。
- `benchstat.txt`：benchstat 汇总。5 个样本只能作为点估计，不足以计算 95% 置信区间。
- `environment.txt`：硬件、Go、PostgreSQL、Silo、镜像 digest 和测试参数。

## 复现

```bash
export VFS_BENCH_PG_DSN='postgres://vfs_test:vfs_test@127.0.0.1:5432/vfs_test?sslmode=disable'
export VFS_TEST_S3_ENDPOINT=127.0.0.1:19000
export VFS_TEST_S3_ACCESS_KEY=vfs_test
export VFS_TEST_S3_SECRET_KEY=vfs_test_secret
export VFS_TEST_S3_BUCKET=vfs-benchmark
go test -run '^$' -bench '^BenchmarkVFS$' -benchmem -benchtime=1s -count=5 -timeout=28m .
```

夹具、预热、清理和 GC 不计时。文件内容为固定种子 42 的伪随机数据，避免 PG TOAST 压缩扭曲结果。直接 OS 组不提供 vfs 的原子发布和 Sync 持久化语义，只作为性能下限。

## 主要结果

### 数据路径

- 16MiB 创建：Local 7.60ms，PG-inline 58.63ms，S3 60.43ms。
- 16MiB 写入分配：PG-inline 69.85MB/op，S3 1.55MB/op。S3 的主要收益是降低内存与卸出 PG 内容，不是提高顺序写吞吐。
- 256KiB 整读：PG-inline 259µs，S3 1.774ms；1MiB：537µs 对 2.218ms；16MiB：9.190ms 对 7.254ms。中小文件内嵌更快，大文件 S3 开始占优。
- 16MiB 文件上的 4KiB ReadAt：Local 440ns，PG-inline 102ns（Open 已预载完整内容），S3 378µs、229 allocs/op。S3 小块 Range 是随机访问负载的首要瓶颈。

### 固定 1/8 worker，256KiB，不同文件

以下采用五轮中位数：

| 操作 | 后端 | 1 worker | 8 workers | 扩展 |
| --- | --- | ---: | ---: | ---: |
| 写 | Local | 4.472ms | 3.348ms | 1.34x |
| 写 | PG-inline | 12.751ms | 5.914ms | 2.16x |
| 写 | PG-hybrid-S3 | 13.618ms | 7.307ms | 1.86x |
| 读 | Local | 91.2µs | 20.1µs | 4.54x |
| 读 | PG-inline | 256µs | 95.6µs | 2.68x |
| 读 | PG-hybrid-S3 | 1.943ms | 622µs | 3.13x |

不同路径并行写有效，但共享 PG、磁盘 Sync 和 S3 服务使写扩展低于 8 倍。

### 元数据

| 操作 | Local | PG-inline | PG-hybrid-S3 |
| --- | ---: | ---: | ---: |
| Create | 4.39ms | 8.47ms | 约 9.0ms |
| Stat | 71.2µs | 78.8µs | 77.8µs |
| ReadDir 1000 | 381µs | 1.735ms | 1.774ms |
| Rename | 183µs | 1.811ms | 1.969ms |
| Remove | 101µs | 约 1.03ms | 1.006ms |

ReadDir 使用正常轮次中位数。S3 组首轮有 45.8ms 离群，其余为 1.72–1.86ms；该操作不访问对象存储，不能将离群归因于 S3。

## 后续优化顺序

1. S3 Range 缓存、合并或预读，同时避免随机小块读的数据放大。
2. PG-inline 读写内容拷贝与分配优化。
3. S3 multipart 小分配优化。
4. 64KiB、256KiB、1MiB 内嵌阈值对照。
5. ReadDir 与结构事务的分配和固定成本优化。

基准完成后，真实 PG + S3 的 `go test -race ./...`、`go vet ./...`、gofmt 和 go mod tidy 检查均通过；测试 volume 和对象均已清理。
