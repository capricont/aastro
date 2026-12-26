package ratelimit

import (
	"math"
	"strconv"
	"sync/atomic"
	"testing"
)

func BenchmarkRateLimiterParallel(b *testing.B) {
	for _, tc := range []struct {
		name  string
		keys  int
		limit int
	}{
		{name: "one_key_allow", keys: 1, limit: math.MaxInt},
		{name: "one_key_reject", keys: 1, limit: 1},
		{name: "1024_keys_allow", keys: 1024, limit: math.MaxInt},
	} {
		b.Run(tc.name, func(b *testing.B) {
			limiter := New(map[string]interface{}{"limit": tc.limit, "window": "1h"})
			keys := make([]string, tc.keys)

			for i := range keys {
				keys[i] = strconv.Itoa(i)
				limiter.Allow(keys[i])
			}

			var workers atomic.Uint64

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := workers.Add(1) - 1

				for pb.Next() {
					limiter.Allow(keys[i%uint64(len(keys))])
					i++
				}
			})
		})
	}
}
