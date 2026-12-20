# 2026-12-17 readdir 1000 优化验证

本目录保存 vfs readdir 1000 优化（dentry 缓存 + 混合目录自适应）后的验证结果，
与 `../2026-12-16/` 的首版基线对照。

## 环境

- macOS / arm64 / Apple M5 Max；`GOWORK=off` 独立编译
- 后端两组：`pg_inline`（PG 全内嵌）与 `pg_hybrid_s3`（PG 64KiB 内嵌 + S3 大对象）
- 复现脚本见 `adaptive-run.sh`（其余为同族的专项运行）

## 主要结果

| 场景 | pg_inline | pg_hybrid_s3 |
| --- | --- | --- |
| `readdir_1000`（adaptive-validation） | ≈1.29 ms，783 KB，18177 allocs/op | ≈5.1 ms，783 KB，18177 allocs/op |
| `readdir_1000`（count=8 重跑） | ≈1.75–1.80 ms，782 KB，18155 allocs/op | — |
| `readdir_0`（空目录） | ≈0.25 ms，4527 B/op，118 allocs/op | — |

混合目录（`readdir_1000_mixed_same_directory` / `mixed_other_directory`，analyzed 变体）：

- stale 率 0 stale_pct
- 写吞吐 57–155 writes/s

`status.txt` 记录最终核对：size count4 / readdir_1000 count8 / full suite count4 / race / vet /
diffcheck 全部 exit=0。

## 文件

- `adaptive-validation.txt`：readdir_1000 自适应验证原始输出（count=4）
- `adaptive-run.sh`：该轮的完整复现命令
- `readdir1000-count8.txt`：readdir_1000 count=8 重跑
- `full-count4.txt`：整套基准 count=4
- `mixed.txt` / `mixed-analyzed.txt`：混合目录原始输出与带 stale、写吞吐指标的版本
- `final-sizes.txt`：最终体积核对
- `size-matrix.txt` / `size-matrix-baseline.txt`：尺寸矩阵结果与基线
- `row-drift.txt`：行漂移专项
- `p5-rerun-count1.txt`：写入路径（write_create / write_overwrite）单轮复跑
- `race.txt`、`status.txt`：竞态输出与最终核对状态

逐轮 scratch 输出留在工作区的 `benchmarks/2026-12-16-*` 与 `benchmarks/2026-12-17-*` 目录，
按 `.gitignore` 不入库。
