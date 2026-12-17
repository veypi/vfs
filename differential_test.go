package vfs

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
)

type differentialOutcome struct {
	value string
	err   error
}

type differentialOperation struct {
	name    string
	wantErr error
	run     func(FS) differentialOutcome
}

func TestLocalPostgresDifferentialOperations(t *testing.T) {
	local, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = local.Close() })
	postgres := openTestPostgres(t)
	large := strings.Repeat("large-object-", 32)
	operations := []differentialOperation{
		{name: "mkdir", run: mutate(func(f FS) error { return f.MkdirAll("/a/b", 0o750) })},
		{name: "write-small", run: mutate(func(f FS) error { return f.WriteFile("/a/b/one", []byte("alpha"), 0o640) })},
		{name: "write-empty", run: mutate(func(f FS) error { return f.WriteFile("/a/empty", nil, 0o600) })},
		{name: "write-large", run: mutate(func(f FS) error { return f.WriteFile("/a/b/large", []byte(large), 0o600) })},
		{name: "read-small", run: read("/a/b/one")},
		{name: "stat-large", run: stat("/a/b/large")},
		{name: "list", run: list("/a/b")},
		{name: "staged-create", run: createAndWrite("/a/b/staged", "staged-data", false)},
		{name: "exclusive-create", run: createAndWrite("/a/b/exclusive", "exclusive-data", true)},
		{name: "exclusive-conflict", wantErr: ErrExist, run: createAndWrite("/a/b/exclusive", "other", true)},
		{name: "rename-file", run: mutate(func(f FS) error { return f.Rename("/a/b/one", "/a/renamed") })},
		{name: "rename-same-file", run: mutate(func(f FS) error { return f.Rename("/a/renamed", "/a/renamed") })},
		{name: "rename-same-missing", wantErr: ErrNotExist, run: mutate(func(f FS) error { return f.Rename("/same-missing", "/same-missing") })},
		{name: "rename-directory", run: mutate(func(f FS) error { return f.Rename("/a/b", "/tree") })},
		{name: "old-path", wantErr: ErrNotExist, run: read("/a/b/large")},
		{name: "new-path", run: read("/tree/large")},
		{name: "remove-nonempty", wantErr: ErrNotEmpty, run: mutate(func(f FS) error { return f.Remove("/tree") })},
		{name: "overwrite-staged", run: mutate(func(f FS) error { return f.WriteFile("/tree/staged", []byte("replacement"), 0o600) })},
		{name: "conditional-conflict", wantErr: ErrConflict, run: mutate(func(f FS) error {
			return f.WriteFileIfHash("/tree/staged", "sha256:"+strings.Repeat("0", 64), []byte("bad"), 0o600)
		})},
		{name: "conditional-missing", wantErr: ErrNotExist, run: mutate(func(f FS) error {
			return f.WriteFileIfHash("/missing", "sha256:"+strings.Repeat("0", 64), []byte("bad"), 0o600)
		})},
		{name: "remove-file", run: mutate(func(f FS) error { return f.Remove("/tree/staged") })},
		{name: "removed-file", wantErr: ErrNotExist, run: stat("/tree/staged")},
		{name: "remove-tree", run: mutate(func(f FS) error { return f.RemoveAll("/tree") })},
		{name: "remove-missing", run: mutate(func(f FS) error { return f.RemoveAll("/missing") })},
		{name: "write-blocker", run: mutate(func(f FS) error { return f.WriteFile("/a/blocker", []byte("file"), 0o600) })},
		{name: "mkdir-below-file", wantErr: ErrNotDir, run: mutate(func(f FS) error { return f.MkdirAll("/a/blocker/child", 0o755) })},
		{name: "read-directory", wantErr: ErrIsDir, run: read("/a")},
		{name: "write-directory", wantErr: ErrIsDir, run: mutate(func(f FS) error { return f.WriteFile("/a", []byte("bad"), 0o600) })},
		{name: "remove-root", wantErr: ErrInvalid, run: mutate(func(f FS) error { return f.Remove("/") })},
		{name: "rename-into-self", wantErr: ErrInvalid, run: mutate(func(f FS) error { return f.Rename("/a", "/a/nested") })},
		{name: "rename-missing", wantErr: ErrNotExist, run: mutate(func(f FS) error { return f.Rename("/absent", "/new/child") })},
		{name: "relative-path", wantErr: ErrInvalid, run: read("relative")},
		{name: "backslash-path", wantErr: ErrInvalid, run: read(`/..\outside`)},
		{name: "final-cleanup", run: mutate(func(f FS) error { return f.RemoveAll("/a") })},
		{name: "final-cleanup-new-parent", run: mutate(func(f FS) error { return f.RemoveAll("/new") })},
	}
	for index, operation := range operations {
		t.Run(fmt.Sprintf("%02d-%s", index, operation.name), func(t *testing.T) {
			localResult := operation.run(local)
			postgresResult := operation.run(postgres)
			localClass := differentialErrorClass(localResult.err)
			postgresClass := differentialErrorClass(postgresResult.err)
			if localClass != postgresClass || localResult.value != postgresResult.value {
				t.Fatalf("local = (%q, %s: %v), postgres = (%q, %s: %v)",
					localResult.value, localClass, localResult.err, postgresResult.value, postgresClass, postgresResult.err)
			}
			wantClass := differentialErrorClass(operation.wantErr)
			if localClass != wantClass {
				t.Fatalf("error = %s (%v), want %s", localClass, localResult.err, wantClass)
			}
			localSnapshot := differentialSnapshot(t, local)
			postgresSnapshot := differentialSnapshot(t, postgres)
			if !reflect.DeepEqual(localSnapshot, postgresSnapshot) {
				t.Fatalf("snapshot mismatch\nlocal:    %v\npostgres: %v", localSnapshot, postgresSnapshot)
			}
		})
	}
}

func mutate(operation func(FS) error) func(FS) differentialOutcome {
	return func(filesystem FS) differentialOutcome {
		return differentialOutcome{err: operation(filesystem)}
	}
}

func read(name string) func(FS) differentialOutcome {
	return func(filesystem FS) differentialOutcome {
		data, err := filesystem.ReadFile(name)
		return differentialOutcome{value: string(data), err: err}
	}
}

func stat(name string) func(FS) differentialOutcome {
	return func(filesystem FS) differentialOutcome {
		info, err := filesystem.Stat(name)
		if err != nil {
			return differentialOutcome{err: err}
		}
		return differentialOutcome{value: fmt.Sprintf("%s|%d|%v|%04o", info.Name(), info.Size(), info.IsDir(), info.Mode().Perm())}
	}
}

func list(name string) func(FS) differentialOutcome {
	return func(filesystem FS) differentialOutcome {
		entries, err := filesystem.ReadDir(name)
		if err != nil {
			return differentialOutcome{err: err}
		}
		parts := make([]string, 0, len(entries))
		for _, entry := range entries {
			parts = append(parts, fmt.Sprintf("%s|%v", entry.Name(), entry.IsDir()))
		}
		sort.Strings(parts)
		return differentialOutcome{value: strings.Join(parts, "\n")}
	}
}

func createAndWrite(name, data string, exclusive bool) func(FS) differentialOutcome {
	return func(filesystem FS) differentialOutcome {
		options := WriteOptions{}
		if exclusive {
			options = WriteOptions{Perm: 0o600, Exclusive: true}
		}
		file, err := filesystem.CreateContext(context.Background(), name, options)
		if err != nil {
			if file != nil {
				_ = file.Abort()
			}
			return differentialOutcome{err: err}
		}
		if _, err := file.Write([]byte(data)); err != nil {
			_ = file.Abort()
			return differentialOutcome{err: err}
		}
		return differentialOutcome{err: file.Close()}
	}
}

func differentialErrorClass(err error) string {
	if err == nil {
		return ""
	}
	classes := []struct {
		err  error
		name string
	}{
		{ErrNotExist, "not-exist"},
		{ErrExist, "exist"},
		{ErrInvalid, "invalid"},
		{ErrConflict, "conflict"},
		{ErrLeaseLost, "lease-lost"},
		{ErrReadOnly, "read-only"},
		{ErrClosed, "closed"},
		{ErrIsDir, "is-dir"},
		{ErrNotDir, "not-dir"},
		{ErrNotEmpty, "not-empty"},
	}
	for _, class := range classes {
		if errors.Is(err, class.err) {
			return class.name
		}
	}
	return fmt.Sprintf("other:%T:%v", err, err)
}

func differentialSnapshot(t *testing.T, filesystem FS) []string {
	t.Helper()
	var snapshot []string
	var walk func(string)
	walk = func(directory string) {
		entries, err := filesystem.ReadDir(directory)
		if err != nil {
			t.Fatalf("snapshot readdir %q: %v", directory, err)
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, entry := range entries {
			name := joinPath(directory, entry.Name())
			info, err := entry.Info()
			if err != nil {
				t.Fatalf("snapshot info %q: %v", name, err)
			}
			if entry.IsDir() {
				snapshot = append(snapshot, fmt.Sprintf("D|%s|%04o", name, info.Mode().Perm()))
				walk(name)
				continue
			}
			data, err := filesystem.ReadFile(name)
			if err != nil {
				t.Fatalf("snapshot read %q: %v", name, err)
			}
			digest := sha256.Sum256(data)
			snapshot = append(snapshot, fmt.Sprintf("F|%s|%04o|%d|%x", name, info.Mode().Perm(), len(data), digest))
		}
	}
	walk("/")
	return snapshot
}
