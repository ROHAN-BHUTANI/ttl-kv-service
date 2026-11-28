//go:build !windows

package store

import "time"

func benchNow() int64 { return time.Now().UnixNano() }

func benchSince(start int64) time.Duration { return time.Duration(time.Now().UnixNano() - start) }
