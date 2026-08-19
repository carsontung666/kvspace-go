package kvspace

import (
	"fmt"
	"strconv"
	"strings"
)

// ParseCounter: None is 0; only Char of digits [0-9]+.
func ParseCounter(v XValue) (int64, error) {
	if IsNone(v) {
		return 0, nil
	}
	if v.Kind() != KindString {
		return 0, fmt.Errorf("%w: kind=%s", ErrNotInteger, v.Kind())
	}
	s := v.String()
	if !digitCounter(s) {
		return 0, fmt.Errorf("%w: %q", ErrNotInteger, s)
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %q", ErrNotInteger, s)
	}
	return n, nil
}

func digitCounter(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func ValidAbsPath(path string) error {
	if path == "" || path[0] != PathSep[0] || strings.Contains(path, "//") {
		return fmt.Errorf("%w: %q", ErrInvalidPath, path)
	}
	for i := 0; i < len(path); i++ {
		if path[i] < 0x20 || path[i] == 0x7f {
			return fmt.Errorf("%w: %q", ErrInvalidPath, path)
		}
	}
	if path == PathSep {
		return nil
	}
	for _, part := range strings.Split(strings.Trim(path, PathSep), PathSep) {
		if part == "" || part == "." || part == ".." {
			return fmt.Errorf("%w: %q", ErrInvalidPath, path)
		}
	}
	return nil
}

func CounterChar(n int64) XValue {
	return NewChar(strconv.FormatInt(n, 10))
}
