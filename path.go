package vfs

import (
	"errors"
	"path"
	"strings"
	"unicode/utf8"
)

const maxPathDepth = 64

func validateVolume(volume string) error {
	if volume == "" || len(volume) > 64 {
		return errors.New("vfs: volume must contain 1 to 64 bytes")
	}
	for _, r := range volume {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.' {
			continue
		}
		return errors.New("vfs: volume may contain only letters, digits, dot, dash, and underscore")
	}
	return nil
}

// cleanPath returns the canonical absolute path and its segments. Public APIs
// deliberately accept absolute paths only, so a volume has one unambiguous /.
// Backslash is rejected so a segment cannot become a path separator on Windows.
func cleanPath(name string) (string, []string, error) {
	if name == "" || !utf8.ValidString(name) || strings.IndexByte(name, 0) >= 0 || strings.IndexByte(name, '\\') >= 0 || !strings.HasPrefix(name, "/") {
		return "", nil, pathError("path", name, ErrInvalid)
	}
	if name == "/" {
		return "/", nil, nil
	}
	parts := strings.Split(name[1:], "/")
	if len(parts) > maxPathDepth {
		return "", nil, pathError("path", name, ErrInvalid)
	}
	for _, part := range parts {
		if part == "" || part == "." || part == ".." || len(part) > 255 {
			return "", nil, pathError("path", name, ErrInvalid)
		}
	}
	clean := "/" + strings.Join(parts, "/")
	if path.Clean(name) != clean {
		return "", nil, pathError("path", name, ErrInvalid)
	}
	return clean, parts, nil
}

func parentOf(clean string) (string, string) {
	if clean == "/" {
		return "", ""
	}
	parent, name := path.Split(clean)
	if parent == "/" {
		return "/", name
	}
	return strings.TrimSuffix(parent, "/"), name
}

func joinPath(parent, name string) string {
	if parent == "/" {
		return "/" + name
	}
	return parent + "/" + name
}

func pathWithin(parent, child string) bool {
	return parent != child && (parent == "/" && strings.HasPrefix(child, "/") || strings.HasPrefix(child, parent+"/"))
}
