package vfs

import (
	"context"
	"io/fs"
	"reflect"
	"testing"
)

func TestReadDirStatsStale(t *testing.T) {
	tests := []struct {
		name     string
		dentries readDirTableStats
		want     bool
	}{
		{name: "no changes"},
		{name: "content updates only", dentries: readDirTableStats{rows: 1000, modifications: 0}},
		{name: "below absolute threshold", dentries: readDirTableStats{modifications: 49}},
		{name: "absolute threshold with zero rows", dentries: readDirTableStats{modifications: 50}, want: true},
		{name: "exactly ten percent", dentries: readDirTableStats{rows: 500, modifications: 50}},
		{name: "above ten percent", dentries: readDirTableStats{rows: 500, modifications: 51}, want: true},
		{name: "below relative threshold", dentries: readDirTableStats{rows: 10000, modifications: 100}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := readDirStatsStale(test.dentries); got != test.want {
				t.Fatalf("readDirStatsStale(%+v) = %v, want %v", test.dentries, got, test.want)
			}
		})
	}
}

func TestPostgresReadDirPathsMatch(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	if err := filesystem.WriteFile("/tree/z", []byte("z"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.MkdirAll("/tree/sub", 0o750); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.WriteFile("/tree/a", []byte("aaa"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.MkdirAll("/empty", 0o750); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	tree, err := pg.resolve(ctx, pg.db, "/tree")
	if err != nil {
		t.Fatal(err)
	}
	empty, err := pg.resolve(ctx, pg.db, "/empty")
	if err != nil {
		t.Fatal(err)
	}
	paths := map[string]func(context.Context, string, string) ([]fs.DirEntry, error){
		"join":  pg.readDirJoin,
		"batch": pg.readDirBatch,
	}
	for name, readDir := range paths {
		t.Run(name, func(t *testing.T) {
			for repeat := 0; repeat < 2; repeat++ {
				entries, err := readDir(ctx, "/tree", tree.id)
				if err != nil {
					t.Fatal(err)
				}
				var names []string
				var directories []bool
				for _, entry := range entries {
					names = append(names, entry.Name())
					directories = append(directories, entry.IsDir())
				}
				if !reflect.DeepEqual(names, []string{"a", "sub", "z"}) {
					t.Fatalf("names = %v", names)
				}
				if !reflect.DeepEqual(directories, []bool{false, true, false}) {
					t.Fatalf("directories = %v", directories)
				}
				first, err := entries[0].Info()
				if err != nil {
					t.Fatal(err)
				}
				last, err := entries[2].Info()
				if err != nil {
					t.Fatal(err)
				}
				if first.Size() != 3 || last.Size() != 1 {
					t.Fatalf("sizes = %d, %d", first.Size(), last.Size())
				}
			}
			entries, err := readDir(ctx, "/empty", empty.id)
			if err != nil || len(entries) != 0 {
				t.Fatalf("empty = %v, %v", entries, err)
			}
		})
	}

	var missing string
	if err := pg.db.QueryRow(`SELECT child FROM vfs_dentries WHERE volume = $1 AND parent = $2 AND name = 'z'`, pg.volume, tree.id).Scan(&missing); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.db.Exec(`DELETE FROM vfs_inodes WHERE volume = $1 AND id = $2`, pg.volume, missing); err != nil {
		t.Fatal(err)
	}
	for name, readDir := range paths {
		entries, err := readDir(ctx, "/tree", tree.id)
		if err != nil {
			t.Fatalf("%s missing inode: %v", name, err)
		}
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		if !reflect.DeepEqual(names, []string{"a", "sub"}) {
			t.Fatalf("%s missing inode names = %v", name, names)
		}
	}
}
