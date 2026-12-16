package vfs

import (
	"errors"
	"reflect"
	"testing"
)

func TestCleanPath(t *testing.T) {
	valid := []struct {
		name  string
		clean string
		parts []string
	}{
		{name: "/", clean: "/"},
		{name: "/a/b.txt", clean: "/a/b.txt", parts: []string{"a", "b.txt"}},
		{name: "/目录/文件", clean: "/目录/文件", parts: []string{"目录", "文件"}},
	}
	for _, test := range valid {
		clean, parts, err := cleanPath(test.name)
		if err != nil || clean != test.clean || !reflect.DeepEqual(parts, test.parts) {
			t.Errorf("cleanPath(%q) = %q, %v, %v", test.name, clean, parts, err)
		}
	}
	invalid := []string{"", "relative", "/a//b", "/a/./b", "/a/../b", "/a/", `/..\outside`, `/a\b`, "/a\x00b"}
	for _, name := range invalid {
		if _, _, err := cleanPath(name); !errors.Is(err, ErrInvalid) {
			t.Errorf("cleanPath(%q) error = %v", name, err)
		}
	}
}
