package aastro

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/itchyny/gojq"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func BenchmarkAggregator(b *testing.B) {
	query, err := gojq.Parse(".")
	require.NoError(b, err)

	code, err := gojq.Compile(query)
	require.NoError(b, err)

	var (
		ctx        = context.Background()
		log        = zap.NewNop()
		upstreams  = mockUpstreams("profile", "orders")
		aggregator = &defaultAggregator{}
	)

	for _, size := range []int{1 << 10, 64 << 10} {
		profile := okResponse(benchmarkJSON(0, size))

		for _, scenario := range []struct {
			name   string
			orders upstreamResponse
		}{
			{name: "full", orders: okResponse(benchmarkJSON(1, size))},
			{name: "partial", orders: errResponse(upstreamBadStatus)},
		} {
			for _, strategy := range []aggregationStrategy{strategyMerge, strategyArray, strategyNamespace, strategyJQ} {
				b.Run(fmt.Sprintf("%s/%dKiB/%s", strategy, size>>10, scenario.name), func(b *testing.B) {
					responses := []upstreamResponse{profile, scenario.orders}
					partial := scenario.orders.err != nil
					options := aggregation{
						strategy: strategy, bestEffort: true, conflictPolicy: conflictPolicyOverwrite, jqCode: code,
					}
					result := aggregator.aggregate(ctx, upstreams, responses, options, log)
					require.NotEmpty(b, result.data)
					require.Equal(b, partial, result.partial)

					b.ReportAllocs()
					for b.Loop() {
						aggregator.aggregate(ctx, upstreams, responses, options, log)
					}
				})
			}
		}
	}
}

func benchmarkJSON(field, size int) string {
	prefix := fmt.Sprintf(`{"field_%d":"`, field)
	const suffix = `"}`

	return prefix + strings.Repeat("x", size-len(prefix)-len(suffix)) + suffix
}
