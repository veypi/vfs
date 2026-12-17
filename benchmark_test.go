package vfs

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type benchmarkDriver struct {
	name       string
	writeFile  func(string, []byte) error
	readFile   func(string) ([]byte, error)
	create     func(string) (File, error)
	open       func(string) (File, error)
	mkdirAll   func(string) error
	stat       func(string) (fs.FileInfo, error)
	readDir    func(string) ([]fs.DirEntry, error)
	analyze    func() error
	statsStale func() (bool, error)
	rename     func(string, string) error
	remove     func(string) error
	removeAll  func(string) error
	collect    func() error
	close      func() error
}

func BenchmarkVFS(b *testing.B) {
	drivers := newBenchmarkDrivers(b)
	sizes := []int{1024, 64 * 1024, 256 * 1024, 1024 * 1024, 16 * 1024 * 1024}
	data := make(map[int][]byte, len(sizes))
	for _, size := range sizes {
		data[size] = newBenchmarkData(size)
	}

	for _, size := range sizes {
		b.Run(fmt.Sprintf("write_create/%s", benchmarkSizeName(size)), func(b *testing.B) {
			for _, driver := range drivers {
				b.Run(driver.name, func(b *testing.B) {
					benchmarkWriteCreate(b, driver, data[size])
				})
			}
		})
		b.Run(fmt.Sprintf("write_overwrite/%s", benchmarkSizeName(size)), func(b *testing.B) {
			for _, driver := range drivers {
				b.Run(driver.name, func(b *testing.B) {
					benchmarkWriteOverwrite(b, driver, data[size])
				})
			}
		})
		b.Run(fmt.Sprintf("read_open/%s", benchmarkSizeName(size)), func(b *testing.B) {
			for _, driver := range drivers {
				runReadOpenBenchmark(b, driver, data[size])
			}
		})
	}

	for _, driver := range drivers {
		b.Run("read_at_4KiB/file_16MiB", func(b *testing.B) {
			runReadAtBenchmark(b, driver, data[16*1024*1024], "strided")
		})
	}
	for _, pattern := range []string{"sequential", "random"} {
		for _, driver := range drivers {
			b.Run("read_at_"+pattern+"_4KiB/file_16MiB", func(b *testing.B) {
				runReadAtBenchmark(b, driver, data[16*1024*1024], pattern)
			})
		}
	}

	for _, size := range []int{64 * 1024, 64*1024 + 1} {
		data := newBenchmarkData(size)
		b.Run("object_threshold/"+benchmarkSizeName(size), func(b *testing.B) {
			b.Run("write_create", func(b *testing.B) {
				for _, driver := range drivers {
					if strings.HasPrefix(driver.name, "pg_") {
						b.Run(driver.name, func(b *testing.B) {
							benchmarkWriteCreate(b, driver, data)
						})
					}
				}
			})
			b.Run("read_open", func(b *testing.B) {
				for _, driver := range drivers {
					if strings.HasPrefix(driver.name, "pg_") {
						runReadOpenBenchmark(b, driver, data)
					}
				}
			})
		})
	}

	for _, operation := range []string{"create", "stat", "rename", "remove"} {
		b.Run("metadata/"+operation, func(b *testing.B) {
			for _, driver := range drivers {
				switch operation {
				case "create":
					b.Run(driver.name, func(b *testing.B) {
						benchmarkCreate(b, driver)
					})
				case "stat":
					runStatBenchmark(b, driver)
				case "rename":
					b.Run(driver.name, func(b *testing.B) {
						benchmarkRename(b, driver)
					})
				case "remove":
					b.Run(driver.name, func(b *testing.B) {
						benchmarkRemove(b, driver)
					})
				}
			}
		})
	}

	for _, entries := range []int{0, 1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("metadata/readdir_%d", entries), func(b *testing.B) {
			for _, driver := range drivers {
				runReadDirBenchmark(b, driver, entries, false)
			}
		})
		b.Run(fmt.Sprintf("metadata/readdir_%d_analyzed", entries), func(b *testing.B) {
			for _, driver := range drivers {
				if strings.HasPrefix(driver.name, "pg_") {
					runReadDirBenchmark(b, driver, entries, true)
				}
			}
		})
	}
	for _, location := range []string{"same_directory", "other_directory"} {
		b.Run("metadata/readdir_1000_mixed_"+location, func(b *testing.B) {
			for _, driver := range drivers {
				if strings.HasPrefix(driver.name, "pg_") {
					runReadDirMixedBenchmark(b, driver, location == "same_directory", false)
				}
			}
		})
		b.Run("metadata/readdir_1000_mixed_"+location+"_analyzed", func(b *testing.B) {
			for _, driver := range drivers {
				if strings.HasPrefix(driver.name, "pg_") {
					runReadDirMixedBenchmark(b, driver, location == "same_directory", true)
				}
			}
		})
	}

	for _, operation := range []string{"write", "read"} {
		for _, workers := range []int{1, 8} {
			b.Run(fmt.Sprintf("concurrent_%s/workers_%d/256KiB", operation, workers), func(b *testing.B) {
				for _, driver := range drivers {
					if operation == "write" {
						b.Run(driver.name, func(b *testing.B) {
							benchmarkConcurrentWrite(b, driver, data[256*1024], workers)
						})
					} else {
						runConcurrentReadBenchmark(b, driver, data[256*1024], workers)
					}
				}
			})
		}
	}
}

func benchmarkWriteCreate(b *testing.B, driver *benchmarkDriver, data []byte) {
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	root := "/bench/write_create"
	prepareBenchmarkDir(b, driver, root)
	paths := benchmarkPaths(root, b.N)
	warmup := root + "/warmup"
	if err := driver.writeFile(warmup, data); err != nil {
		b.Fatal(err)
	}
	assertBenchmarkRead(b, driver, warmup, data)
	if err := driver.remove(warmup); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := driver.writeFile(paths[i], data); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	assertBenchmarkRead(b, driver, paths[b.N-1], data)
	cleanupBenchmarkDir(b, driver, root)
}

func benchmarkWriteOverwrite(b *testing.B, driver *benchmarkDriver, data []byte) {
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	root := "/bench/write_overwrite"
	prepareBenchmarkDir(b, driver, root)
	path := root + "/file"
	if err := driver.writeFile(path, data); err != nil {
		b.Fatal(err)
	}
	assertBenchmarkRead(b, driver, path, data)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := driver.writeFile(path, data); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	assertBenchmarkRead(b, driver, path, data)
	cleanupBenchmarkDir(b, driver, root)
}

func runReadOpenBenchmark(b *testing.B, driver *benchmarkDriver, data []byte) {
	root := "/bench/read_open"
	prepareBenchmarkDir(b, driver, root)
	path := root + "/file"
	if err := driver.writeFile(path, data); err != nil {
		b.Fatal(err)
	}
	assertBenchmarkRead(b, driver, path, data)
	defer cleanupBenchmarkDir(b, driver, root)
	b.Run(driver.name, func(b *testing.B) {
		benchmarkReadOpen(b, driver, data, path)
	})
}

func benchmarkReadOpen(b *testing.B, driver *benchmarkDriver, data []byte, path string) {
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		content, err := driver.readFile(path)
		if err != nil {
			b.Fatal(err)
		}
		if len(content) != len(data) {
			b.Fatalf("read length = %d, want %d", len(content), len(data))
		}
	}
	b.StopTimer()
	assertBenchmarkRead(b, driver, path, data)
}

func runReadAtBenchmark(b *testing.B, driver *benchmarkDriver, data []byte, pattern string) {
	root := "/bench/read_at"
	prepareBenchmarkDir(b, driver, root)
	path := root + "/file"
	if err := driver.writeFile(path, data); err != nil {
		b.Fatal(err)
	}
	assertBenchmarkRead(b, driver, path, data)
	defer cleanupBenchmarkDir(b, driver, root)
	b.Run(driver.name, func(b *testing.B) {
		benchmarkReadAtPattern(b, driver, data, path, pattern)
	})
}

func benchmarkReadAtPattern(b *testing.B, driver *benchmarkDriver, data []byte, path, pattern string) {
	b.ReportAllocs()
	b.SetBytes(4096)
	file, err := driver.open(path)
	if err != nil {
		b.Fatal(err)
	}
	buffer := make([]byte, 4096)
	if _, err := file.ReadAt(buffer, 8192); err != nil {
		b.Fatal(err)
	}
	if !bytes.Equal(buffer, data[8192:12288]) {
		b.Fatal("read_at correctness check failed")
	}
	maxOffset := int64(len(data) - len(buffer))
	var randomOffsets []int64
	if pattern == "random" {
		randomOffsets = make([]int64, b.N)
		random := rand.New(rand.NewSource(42))
		for i := range randomOffsets {
			randomOffsets[i] = random.Int63n(int64(len(data)/len(buffer))) * int64(len(buffer))
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		offset := int64(i) * 4096 * 131 % (maxOffset + 1)
		switch pattern {
		case "sequential":
			offset = int64(i%(len(data)/len(buffer))) * int64(len(buffer))
		case "random":
			offset = randomOffsets[i]
		}
		n, err := file.ReadAt(buffer, offset)
		if err != nil && !errors.Is(err, io.EOF) {
			b.Fatal(err)
		}
		if n != len(buffer) {
			b.Fatalf("ReadAt length = %d", n)
		}
	}
	b.StopTimer()
	if err := file.Close(); err != nil {
		b.Fatal(err)
	}
}

func benchmarkCreate(b *testing.B, driver *benchmarkDriver) {
	b.ReportAllocs()
	root := "/bench/metadata_create"
	prepareBenchmarkDir(b, driver, root)
	paths := benchmarkPaths(root, b.N)
	file, err := driver.create(root + "/warmup")
	if err == nil {
		err = file.Close()
	}
	if err != nil {
		b.Fatal(err)
	}
	if err := driver.remove(root + "/warmup"); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		file, err := driver.create(paths[i])
		if err != nil {
			b.Fatal(err)
		}
		if err := file.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	assertBenchmarkRead(b, driver, paths[b.N-1], nil)
	cleanupBenchmarkDir(b, driver, root)
}

func runStatBenchmark(b *testing.B, driver *benchmarkDriver) {
	root := "/bench/metadata_stat"
	prepareBenchmarkDir(b, driver, root)
	path := root + "/file"
	if err := driver.writeFile(path, []byte("stat")); err != nil {
		b.Fatal(err)
	}
	if info, err := driver.stat(path); err != nil || info.Size() != 4 {
		b.Fatalf("stat correctness = %v, %v", info, err)
	}
	defer cleanupBenchmarkDir(b, driver, root)
	b.Run(driver.name, func(b *testing.B) {
		benchmarkStat(b, driver, path)
	})
}

func benchmarkStat(b *testing.B, driver *benchmarkDriver, path string) {
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := driver.stat(path); err != nil {
			b.Fatal(err)
		}
	}
}

func runReadDirBenchmark(b *testing.B, driver *benchmarkDriver, size int, analyzed bool) {
	root := prepareReadDirBenchmark(b, driver, size, analyzed)
	defer cleanupBenchmarkDir(b, driver, root)
	b.Run(driver.name, func(b *testing.B) {
		benchmarkReadDir(b, driver, root, size)
	})
}

func prepareReadDirBenchmark(b *testing.B, driver *benchmarkDriver, size int, analyzed bool) string {
	b.Helper()
	root := fmt.Sprintf("/bench/metadata_readdir_%d", size)
	prepareBenchmarkDir(b, driver, root)
	paths := benchmarkPaths(root, size)
	for _, path := range paths {
		if err := driver.writeFile(path, nil); err != nil {
			b.Fatal(err)
		}
	}
	entries, err := driver.readDir(root)
	if err != nil || len(entries) != len(paths) {
		b.Fatalf("readdir correctness = %d, %v", len(entries), err)
	}
	seen := make(map[string]bool, len(entries))
	for _, entry := range entries {
		seen[entry.Name()] = !entry.IsDir()
	}
	for _, path := range paths {
		name := strings.TrimPrefix(path, root+"/")
		if !seen[name] {
			b.Fatalf("readdir missing file %q", name)
		}
	}
	if analyzed && driver.analyze != nil {
		if err := driver.analyze(); err != nil {
			b.Fatal(err)
		}
	}
	return root
}

func benchmarkReadDir(b *testing.B, driver *benchmarkDriver, root string, size int) {
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entries, err := driver.readDir(root)
		if err != nil {
			b.Fatal(err)
		}
		if len(entries) != size {
			b.Fatalf("ReadDir length = %d, want %d", len(entries), size)
		}
	}
}

func runReadDirMixedBenchmark(b *testing.B, driver *benchmarkDriver, sameDirectory bool, analyzed bool) {
	root := prepareReadDirBenchmark(b, driver, 1000, false)
	defer cleanupBenchmarkDir(b, driver, root)
	if analyzed && driver.analyze != nil {
		if err := driver.analyze(); err != nil {
			b.Fatal(err)
		}
	}
	churnRoot := "/bench/metadata_readdir_other_churn"
	if sameDirectory {
		churnRoot = root
	} else {
		prepareBenchmarkDir(b, driver, churnRoot)
		defer cleanupBenchmarkDir(b, driver, churnRoot)
	}
	churn := churnRoot + "/churn"
	if sameDirectory {
		churn = root + "/00000000"
	} else if err := driver.writeFile(churn, nil); err != nil {
		b.Fatal(err)
	}
	b.Run(driver.name, func(b *testing.B) {
		benchmarkReadDirMixed(b, driver, root, churn)
	})
}

func benchmarkReadDirMixed(b *testing.B, driver *benchmarkDriver, root, churn string) {
	stop := make(chan struct{})
	errCh := make(chan error, 1)
	var writes atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if err := driver.writeFile(churn, []byte{byte(writes.Load())}); err != nil {
					errCh <- err
					return
				}
				writes.Add(1)
			}
		}
	}()
	var stopOnce sync.Once
	stopWriter := func() {
		stopOnce.Do(func() {
			close(stop)
			wg.Wait()
		})
	}
	defer stopWriter()

	var staleSamples, staleReads int
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i%64 == 0 {
			b.StopTimer()
			stale, err := driver.statsStale()
			if err != nil {
				stopWriter()
				b.Fatal(err)
			}
			staleSamples++
			if stale {
				staleReads++
			}
			b.StartTimer()
		}
		entries, err := driver.readDir(root)
		if err != nil {
			stopWriter()
			b.Fatal(err)
		}
		if len(entries) != 1000 {
			stopWriter()
			b.Fatalf("ReadDir length = %d, want 1000", len(entries))
		}
	}
	stopWriter()
	b.StopTimer()
	select {
	case err := <-errCh:
		b.Fatal(err)
	default:
	}
	b.ReportMetric(float64(writes.Load())/b.Elapsed().Seconds(), "writes/s")
	b.ReportMetric(100*float64(staleReads)/float64(staleSamples), "stale_pct")
}

func benchmarkRename(b *testing.B, driver *benchmarkDriver) {
	b.ReportAllocs()
	root := "/bench/metadata_rename"
	prepareBenchmarkDir(b, driver, root)
	left, right := root+"/left", root+"/right"
	if err := driver.writeFile(left, []byte("rename")); err != nil {
		b.Fatal(err)
	}
	if err := driver.rename(left, right); err != nil {
		b.Fatal(err)
	}
	if _, err := driver.stat(right); err != nil {
		b.Fatal(err)
	}
	if err := driver.rename(right, left); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		oldName, newName := left, right
		if i%2 == 1 {
			oldName, newName = right, left
		}
		if err := driver.rename(oldName, newName); err != nil {
			b.Fatal(err)
		}
	}
	cleanupBenchmarkDir(b, driver, root)
}

func benchmarkRemove(b *testing.B, driver *benchmarkDriver) {
	b.ReportAllocs()
	root := "/bench/metadata_remove"
	prepareBenchmarkDir(b, driver, root)
	paths := benchmarkPaths(root, b.N)
	for _, path := range paths {
		if err := driver.writeFile(path, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := driver.remove(paths[i]); err != nil {
			b.Fatal(err)
		}
	}
	cleanupBenchmarkDir(b, driver, root)
}

func benchmarkConcurrentWrite(b *testing.B, driver *benchmarkDriver, data []byte, workers int) {
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	root := "/bench/concurrent_write"
	prepareBenchmarkDir(b, driver, root)
	paths := benchmarkPaths(root, workers)
	for _, path := range paths {
		if err := driver.writeFile(path, data); err != nil {
			b.Fatal(err)
		}
	}
	assertBenchmarkRead(b, driver, paths[0], data)
	var next atomic.Uint64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, path := range paths {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				i := int(next.Add(1) - 1)
				if i >= b.N {
					return
				}
				if err := driver.writeFile(path, data); err != nil {
					b.Error(err)
					return
				}
			}
		}()
	}
	b.ResetTimer()
	close(start)
	wg.Wait()
	b.StopTimer()
	for _, path := range paths {
		assertBenchmarkRead(b, driver, path, data)
	}
	cleanupBenchmarkDir(b, driver, root)
}

func runConcurrentReadBenchmark(b *testing.B, driver *benchmarkDriver, data []byte, workers int) {
	root := "/bench/concurrent_read"
	prepareBenchmarkDir(b, driver, root)
	paths := benchmarkPaths(root, workers)
	for _, path := range paths {
		if err := driver.writeFile(path, data); err != nil {
			b.Fatal(err)
		}
	}
	assertBenchmarkRead(b, driver, paths[0], data)
	defer cleanupBenchmarkDir(b, driver, root)
	b.Run(driver.name, func(b *testing.B) {
		benchmarkConcurrentRead(b, driver, data, paths)
	})
}

func benchmarkConcurrentRead(b *testing.B, driver *benchmarkDriver, data []byte, paths []string) {
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	var next atomic.Uint64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, path := range paths {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				i := int(next.Add(1) - 1)
				if i >= b.N {
					return
				}
				content, err := driver.readFile(path)
				if err != nil {
					b.Error(err)
					return
				}
				if len(content) != len(data) {
					b.Errorf("read length = %d", len(content))
					return
				}
			}
		}()
	}
	b.ResetTimer()
	close(start)
	wg.Wait()
	b.StopTimer()
	assertBenchmarkRead(b, driver, paths[0], data)
}

func newBenchmarkDrivers(b *testing.B) []*benchmarkDriver {
	b.Helper()
	selected, explicit := benchmarkDriverSelection(b)
	drivers := make([]*benchmarkDriver, 0, 4)
	if selected("os") {
		drivers = append(drivers, newOSBenchmarkDriver(b))
	}
	if selected("local") {
		drivers = append(drivers, newVFSBenchmarkDriver(b, "local", BackendLocal, nil))
	}
	dsn := os.Getenv("VFS_BENCH_PG_DSN")
	if dsn == "" {
		dsn = os.Getenv("VFS_TEST_PG_DSN")
	}
	if dsn == "" {
		if explicit && (selected("pg_inline") || selected("pg_hybrid_s3")) {
			b.Fatal("PostgreSQL benchmark driver requested without VFS_BENCH_PG_DSN")
		}
		b.Log("VFS_BENCH_PG_DSN and VFS_TEST_PG_DSN are not set; skipping PostgreSQL drivers")
		return drivers
	}
	if selected("pg_inline") {
		drivers = append(drivers, newVFSBenchmarkDriver(b, "pg_inline", BackendPostgres, &benchmarkPostgresOptions{
			dsn: dsn, objects: NewMemoryObjectStore(), inlineMax: 64 * 1024 * 1024,
		}))
	}
	if selected("pg_hybrid_s3") {
		cfg, ok := testS3ConfigFromEnv()
		if !ok {
			if explicit {
				b.Fatal("S3 benchmark driver requested without VFS_TEST_S3_ENDPOINT")
			}
			b.Log("VFS_TEST_S3_ENDPOINT is not set; skipping pg_hybrid_s3")
			return drivers
		}
		cfg.Prefix = "bench"
		objects, err := NewS3ObjectStore(cfg)
		if err != nil {
			b.Fatal(err)
		}
		drivers = append(drivers, newVFSBenchmarkDriver(b, "pg_hybrid_s3", BackendPostgres, &benchmarkPostgresOptions{
			dsn: dsn, objects: objects, inlineMax: 64 * 1024,
		}))
	}
	return drivers
}

func benchmarkDriverSelection(b *testing.B) (func(string) bool, bool) {
	b.Helper()
	raw := strings.TrimSpace(os.Getenv("VFS_BENCH_DRIVERS"))
	selected := make(map[string]bool)
	if raw != "" {
		for _, name := range strings.Split(raw, ",") {
			name = strings.TrimSpace(name)
			switch name {
			case "os", "local", "pg_inline", "pg_hybrid_s3":
				selected[name] = true
			default:
				b.Fatalf("unknown VFS_BENCH_DRIVERS entry %q", name)
			}
		}
	}
	return func(name string) bool {
		return len(selected) == 0 || selected[name]
	}, raw != ""
}

// The os driver is a direct, non-durable reference. It does not provide the
// atomic publication and Sync semantics used by the VFS local driver.
func newOSBenchmarkDriver(b *testing.B) *benchmarkDriver {
	b.Helper()
	root := b.TempDir()
	path := func(name string) string {
		return filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(name, "/")))
	}
	return &benchmarkDriver{
		name:      "os",
		writeFile: func(name string, data []byte) error { return os.WriteFile(path(name), data, 0o600) },
		readFile:  func(name string) ([]byte, error) { return os.ReadFile(path(name)) },
		create:    func(name string) (File, error) { return os.Create(path(name)) },
		open:      func(name string) (File, error) { return os.Open(path(name)) },
		mkdirAll:  func(name string) error { return os.MkdirAll(path(name), 0o755) },
		stat:      func(name string) (fs.FileInfo, error) { return os.Stat(path(name)) },
		readDir:   func(name string) ([]fs.DirEntry, error) { return os.ReadDir(path(name)) },
		rename:    func(oldName, newName string) error { return os.Rename(path(oldName), path(newName)) },
		remove:    func(name string) error { return os.Remove(path(name)) },
		removeAll: func(name string) error { return os.RemoveAll(path(name)) },
		collect:   func() error { return nil },
		close:     func() error { return nil },
	}
}

type benchmarkPostgresOptions struct {
	dsn       string
	objects   ObjectStore
	inlineMax int
}

func newVFSBenchmarkDriver(b *testing.B, name string, backend Backend, postgres *benchmarkPostgresOptions) *benchmarkDriver {
	b.Helper()
	cfg := Config{Backend: backend, Volume: "benchmark"}
	var analyze func() error
	var statsStale func() (bool, error)
	if backend == BackendLocal {
		cfg.Local.Root = b.TempDir()
	} else {
		volume, err := newID("bench")
		if err != nil {
			b.Fatal(err)
		}
		cfg.Volume = volume
		db, err := sql.Open("pgx", postgres.dsn)
		if err != nil {
			b.Fatal(err)
		}
		db.SetMaxOpenConns(32)
		db.SetMaxIdleConns(32)
		cfg.Postgres = PostgresConfig{DB: db, Objects: postgres.objects, InlineMax: postgres.inlineMax, LeaseTTL: time.Minute}
		analyze = func() error {
			_, err := db.Exec(`ANALYZE vfs_dentries; ANALYZE vfs_inodes`)
			return err
		}
		statsStale = func() (bool, error) {
			return queryReadDirStatsStale(context.Background(), db)
		}
		b.Cleanup(func() {
			for _, table := range []string{"vfs_pins", "vfs_leases", "vfs_dentries", "vfs_inodes", "vfs_blobs"} {
				_, _ = db.Exec(`DELETE FROM `+table+` WHERE volume = $1`, volume)
			}
			_, _ = db.Exec(`DELETE FROM vfs_volumes WHERE id = $1`, volume)
			_ = db.Close()
		})
	}
	filesystem, err := Open(context.Background(), cfg)
	if err != nil {
		b.Fatal(err)
	}
	driver := &benchmarkDriver{
		name:      name,
		writeFile: func(name string, data []byte) error { return filesystem.WriteFile(name, data, 0o600) },
		readFile:  filesystem.ReadFile,
		create: func(name string) (File, error) {
			return filesystem.CreateContext(context.Background(), name, WriteOptions{})
		},
		open: func(name string) (File, error) {
			opened, err := filesystem.Open(name)
			if err != nil {
				return nil, err
			}
			return opened.(File), nil
		},
		mkdirAll:   func(name string) error { return filesystem.MkdirAll(name, 0o755) },
		stat:       filesystem.Stat,
		readDir:    filesystem.ReadDir,
		analyze:    analyze,
		statsStale: statsStale,
		rename:     filesystem.Rename,
		remove:     filesystem.Remove,
		removeAll:  filesystem.RemoveAll,
		collect: func() error {
			for {
				removed, err := filesystem.CollectGarbage(context.Background(), 0)
				if err != nil {
					return err
				}
				if removed == 0 {
					return nil
				}
			}
		},
		close: func() error {
			if err := filesystem.RemoveAll("/bench"); err != nil && !errors.Is(err, ErrNotExist) {
				_ = filesystem.Close()
				return err
			}
			return filesystem.Close()
		},
	}
	b.Cleanup(func() {
		if err := driver.close(); err != nil {
			b.Errorf("close %s: %v", name, err)
		}
	})
	return driver
}

func prepareBenchmarkDir(b *testing.B, driver *benchmarkDriver, root string) {
	b.Helper()
	if err := driver.removeAll(root); err != nil {
		b.Fatal(err)
	}
	if err := driver.mkdirAll(root); err != nil {
		b.Fatal(err)
	}
}

func cleanupBenchmarkDir(b *testing.B, driver *benchmarkDriver, root string) {
	b.Helper()
	b.StopTimer()
	if err := driver.removeAll(root); err != nil {
		b.Fatal(err)
	}
	if err := driver.collect(); err != nil {
		b.Fatal(err)
	}
}

func assertBenchmarkRead(b *testing.B, driver *benchmarkDriver, path string, expected []byte) {
	b.Helper()
	actual, err := driver.readFile(path)
	if err != nil {
		b.Fatal(err)
	}
	if !bytes.Equal(actual, expected) {
		b.Fatal("read correctness check failed")
	}
}

func benchmarkPaths(root string, count int) []string {
	paths := make([]string, count)
	for i := range paths {
		paths[i] = fmt.Sprintf("%s/%08d", root, i)
	}
	return paths
}

func newBenchmarkData(size int) []byte {
	data := make([]byte, size)
	random := rand.New(rand.NewSource(42))
	_, _ = random.Read(data)
	return data
}

func benchmarkSizeName(size int) string {
	if size >= 1024*1024 && size%(1024*1024) == 0 {
		return fmt.Sprintf("%dMiB", size/(1024*1024))
	}
	if size%1024 == 0 {
		return fmt.Sprintf("%dKiB", size/1024)
	}
	return fmt.Sprintf("%dB", size)
}
