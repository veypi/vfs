package vfs

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

func syncLocalDirectories(root string, directories ...string) error {
	seen := map[string]bool{}
	for _, directory := range directories {
		current := directory
		for {
			rel, err := filepath.Rel(root, current)
			if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return ErrInvalid
			}
			if !seen[current] {
				if err := syncDirectory(current); err != nil {
					return err
				}
				seen[current] = true
			}
			if current == root {
				break
			}
			current = filepath.Dir(current)
		}
	}
	return nil
}

func syncDirectory(name string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	directory, err := os.Open(name)
	if err != nil {
		return err
	}
	if err := directory.Sync(); err != nil {
		directory.Close()
		return err
	}
	return directory.Close()
}
