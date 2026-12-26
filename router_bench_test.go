package aastro

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func BenchmarkRouterHTTP(b *testing.B) {
	for _, tc := range []struct {
		name    string
		count   int
		size    int
		partial bool
	}{
		{name: "proxy_1KiB", count: 1, size: 1 << 10},
		{name: "proxy_64KiB", count: 1, size: 64 << 10},
		{name: "fanout_2", count: 2, size: 1 << 10},
		{name: "fanout_8", count: 8, size: 1 << 10},
		{name: "fanout_2_partial", count: 2, size: 1 << 10, partial: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			upstreams := make([]upstream, tc.count)

			for i := range upstreams {
				status := http.StatusOK
				if tc.partial && i == tc.count-1 {
					status = http.StatusServiceUnavailable
				}

				u := newTestUpstream("http://upstream.test", withPath("/resource/{id}"), withForwardParams("id"))
				u.cfg.name = fmt.Sprintf("upstream_%d", i)
				u.client = &http.Client{Transport: benchmarkTransport{status: status, body: benchmarkJSON(i, tc.size)}}
				upstreams[i] = u
			}

			router := initMinimalRouter(1, testMetrics, zap.NewNop())
			router.flows = append(router.flows, flow{
				path: "/resource/{id}", method: http.MethodGet, upstreams: upstreams,
				aggregation: aggregation{strategy: strategyMerge, bestEffort: true, conflictPolicy: conflictPolicyOverwrite},
			})
			router.registerFlows()

			req := httptest.NewRequest(http.MethodGet, "/resource/42", nil)

			writer := &benchmarkResponseWriter{header: make(http.Header)}
			router.ServeHTTP(writer, req)
			require.Equal(b, http.StatusOK, writer.status)
			require.Positive(b, writer.bytesWritten)
			require.Equal(b, tc.partial, writer.Header().Get("Result-Partial") == "?1")

			b.ReportAllocs()
			for b.Loop() {
				clear(writer.header)
				writer.status = 0
				writer.bytesWritten = 0
				router.ServeHTTP(writer, req)
			}
		})
	}
}

type benchmarkTransport struct {
	status int
	body   string
}

func (t benchmarkTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: t.status, Request: req, ContentLength: int64(len(t.body)),
		Header: http.Header{"Content-Type": {"application/json"}},
		Body:   io.NopCloser(strings.NewReader(t.body)),
	}, nil
}

type benchmarkResponseWriter struct {
	header       http.Header
	status       int
	bytesWritten int
}

func (w *benchmarkResponseWriter) Header() http.Header  { return w.header }
func (w *benchmarkResponseWriter) WriteHeader(code int) { w.status = code }

func (w *benchmarkResponseWriter) Write(p []byte) (int, error) {
	w.bytesWritten += len(p)
	return len(p), nil
}
