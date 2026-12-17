package vfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
)

var (
	ErrNotExist  = fs.ErrNotExist
	ErrExist     = fs.ErrExist
	ErrInvalid   = fs.ErrInvalid
	ErrConflict  = errors.New("vfs: conflict")
	ErrLeaseLost = errors.New("vfs: write lease lost")
	ErrReadOnly  = errors.New("vfs: read-only file")
	ErrClosed    = errors.New("vfs: file system is closed")
	ErrIsDir     = errors.New("vfs: is a directory")
	ErrNotDir    = errors.New("vfs: not a directory")
	ErrNotEmpty  = errors.New("vfs: directory not empty")
)

func pathError(op, name string, err error) error {
	if err == nil {
		return nil
	}
	return &fs.PathError{Op: op, Path: name, Err: err}
}

func conflict(op, name, message string) error {
	return pathError(op, name, fmt.Errorf("%w: %s", ErrConflict, message))
}

// contextError reports the cancellation state of a handle context. A nil
// context never fails.
func contextError(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}
