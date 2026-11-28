//go:build windows

package store

import (
	"sync"
	"syscall"
	"time"
	"unsafe"
)

// Go's monotonic clock on Windows advances in timer ticks (typically 0.5 to
// 15 ms), which makes per-call latencies of fast operations read as zero. The
// benchmarks use the performance counter instead.
var (
	qpcOnce     sync.Once
	qpcFreq     int64
	procQPC     = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceCounter")
	procQPCFreq = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceFrequency")
)

func benchNow() int64 {
	qpcOnce.Do(func() { procQPCFreq.Call(uintptr(unsafe.Pointer(&qpcFreq))) })
	var c int64
	procQPC.Call(uintptr(unsafe.Pointer(&c)))
	return c
}

// benchSince converts a benchNow difference into a duration.
func benchSince(start int64) time.Duration {
	return time.Duration((benchNow() - start) * int64(time.Second) / qpcFreq)
}
