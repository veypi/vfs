#!/bin/bash
set -u
repo=/Users/veypi/ivec/vfs
out="${repo}/benchmarks/2026-12-17-readdir-adaptive-validation"
printf 'running\n' > "${out}/current.txt"
date '+start %Y-%m-%dT%H:%M:%S%z' > "${out}/timing.txt"
export GOWORK=off
export VFS_BENCH_DRIVERS=pg_inline,pg_hybrid_s3
export VFS_BENCH_PG_DSN='postgres://vfs_test:vfs_test@127.0.0.1:5432/vfs_test?sslmode=disable'
export VFS_TEST_S3_ENDPOINT=127.0.0.1:19000
export VFS_TEST_S3_ACCESS_KEY=vfs_test
export VFS_TEST_S3_SECRET_KEY=vfs_test_secret
export VFS_TEST_S3_BUCKET=vfs-benchmark
cd "${repo}" || exit 1
go test -run '^$' -bench '^BenchmarkVFS$/^metadata$/^readdir_1000(_analyzed)?$/' -benchmem -benchtime=1s -count=4 -timeout=10m . > "${out}/results.txt" 2>&1
status=$?
date '+end %Y-%m-%dT%H:%M:%S%z' >> "${out}/timing.txt"
printf '%d\n' "${status}" > "${out}/exit-status.txt"
if [ "${status}" -eq 0 ]; then printf 'done\n' > "${out}/current.txt"; else printf 'failed\n' > "${out}/current.txt"; fi
exit "${status}"
