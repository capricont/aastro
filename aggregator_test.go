package aastro

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestAggregator_MergeStrategy(t *testing.T) {
	agg := &defaultAggregator{}
	responses := []upstreamResponse{
		okResponse(`{"a":1,"b":2}`),
		okResponse(`{"b":99,"c":4}`),
	}

	t.Run("conflict policies", func(t *testing.T) {
		tests := []struct {
			name     string
			policy   conflictPolicy
			expected string
		}{
			{"overwrite uses last value", conflictPolicyOverwrite, `{"a":1,"b":99,"c":4}`},
			{"first preserves earliest value", conflictPolicyFirst, `{"a":1,"b":2,"c":4}`},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				result := agg.aggregate(context.Background(), nil, responses, aggregation{
					strategy:       strategyMerge,
					conflictPolicy: tt.policy,
				}, zap.NewNop())

				assert.Empty(t, result.errors)
				jsonEqual(t, tt.expected, result.data)
			})
		}
	})

	t.Run("returns conflict error when policy is error", func(t *testing.T) {
		result := agg.aggregate(context.Background(), nil, responses, aggregation{
			strategy:       strategyMerge,
			conflictPolicy: conflictPolicyError,
		}, zap.NewNop())

		assert.Nil(t, result.data)
		assert.ElementsMatch(t, []ClientError{ClientErrValueConflict}, result.errors)
	})

	t.Run("returns partial result when best effort and one upstream fails", func(t *testing.T) {
		result := agg.aggregate(
			context.Background(),
			nil,
			[]upstreamResponse{
				okResponse(`{"a":1}`),
				errResponse(upstreamTimeout),
			},
			aggregation{
				strategy:       strategyMerge,
				bestEffort:     true,
				conflictPolicy: conflictPolicyOverwrite,
			},
			zap.NewNop(),
		)

		assert.True(t, result.partial)
		assert.ElementsMatch(t, []ClientError{ClientErrUpstreamUnavailable}, result.errors)
		jsonEqual(t, `{"a":1}`, result.data)
	})
}

func TestAggregator_ArrayStrategy(t *testing.T) {
	agg := &defaultAggregator{}

	t.Run("aggregates responses into an array", func(t *testing.T) {
		result := agg.aggregate(
			context.Background(),
			nil,
			[]upstreamResponse{
				okResponse(`{"x":1}`),
				okResponse(`{"y":2}`),
			},
			aggregation{strategy: strategyArray},
			zap.NewNop(),
		)

		assert.Empty(t, result.errors)
		assert.False(t, result.partial)
		jsonEqual(t, `[{"x":1},{"y":2}]`, result.data)
	})

	t.Run("skips failed upstream when best effort", func(t *testing.T) {
		result := agg.aggregate(
			context.Background(),
			nil,
			[]upstreamResponse{
				okResponse(`{"x":1}`),
				errResponse(upstreamBadStatus),
			},
			aggregation{strategy: strategyArray, bestEffort: true},
			zap.NewNop(),
		)

		assert.True(t, result.partial)
		assert.ElementsMatch(t, []ClientError{ClientErrUpstreamError}, result.errors)
		jsonEqual(t, `[{"x":1}]`, result.data)
	})
}

func TestAggregator_NamespaceStrategy(t *testing.T) {
	agg := &defaultAggregator{}

	t.Run("groups responses by upstream name", func(t *testing.T) {
		result := agg.aggregate(
			context.Background(),
			mockUpstreams("users", "orders"),
			[]upstreamResponse{
				okResponse(`{"id":1}`),
				okResponse(`{"total":99}`),
			},
			aggregation{strategy: strategyNamespace},
			zap.NewNop(),
		)

		assert.Empty(t, result.errors)
		jsonEqual(t, `{"users":{"id":1},"orders":{"total":99}}`, result.data)
	})

	t.Run("omits failed upstream when best effort", func(t *testing.T) {
		result := agg.aggregate(
			context.Background(),
			mockUpstreams("users", "orders"),
			[]upstreamResponse{
				okResponse(`{"id":1}`),
				errResponse(upstreamTimeout),
			},
			aggregation{strategy: strategyNamespace, bestEffort: true},
			zap.NewNop(),
		)

		assert.True(t, result.partial)
		assert.Len(t, result.errors, 1)

		var got map[string]any
		require.NoError(t, decodeJSONInto(result.data, &got))
		assert.Contains(t, got, "users")
		assert.NotContains(t, got, "orders")
	})
}

func TestAggregator_JQStrategy(t *testing.T) {
	cfg := jqTestConfig(`{customer: .profile.name} + (if has("orders") then {orders: .orders} else {} end)`, true)
	require.NoError(t, ValidateConfig(&cfg))

	upstreams := mockUpstreams("profile", "orders")
	agg, err := initAggregation(*cfg.Gateway.Routing.Flows[0].Aggregation, upstreams)
	require.NoError(t, err)

	profile := okResponse(`{"name":"Ada"}`)
	orders := okResponse(`[{"id":1}]`)

	failed := errResponse(upstreamBadStatus)
	failed.body = []byte(`{"error":"unavailable"}`)
	failed.headers = http.Header{"X-Upstream-Error": {"unavailable"}}

	for _, tc := range []struct {
		name       string
		responses  []upstreamResponse
		bestEffort bool
		body       string
		partial    bool
		errors     []ClientError
	}{
		{
			name: "transforms successful upstream bodies by name", responses: []upstreamResponse{profile, orders},
			body: `{"customer":"Ada","orders":[{"id":1}]}`,
		},
		{
			name: "excludes failed upstream data in best effort mode", responses: []upstreamResponse{profile, failed},
			bestEffort: true, body: `{"customer":"Ada"}`, partial: true, errors: []ClientError{ClientErrUpstreamError},
		},
		{
			name: "excludes malformed JSON in best effort mode", responses: []upstreamResponse{profile, okResponse(`{} {}`)},
			bestEffort: true, body: `{"customer":"Ada"}`, partial: true, errors: []ClientError{ClientErrUpstreamMalformed},
		},
		{
			name: "keeps an empty successful body as null", responses: []upstreamResponse{profile, okResponse("")},
			body: `{"customer":"Ada","orders":null}`,
		},
		{
			name: "returns an error when strict mode sees a failure", responses: []upstreamResponse{profile, failed},
			errors: []ClientError{ClientErrUpstreamError},
		},
		{
			name: "returns an error when all upstreams fail", responses: []upstreamResponse{failed, failed},
			bestEffort: true, errors: []ClientError{ClientErrUpstreamError},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := agg
			options.bestEffort = tc.bestEffort

			result := (&defaultAggregator{}).aggregate(context.Background(), upstreams, tc.responses, options, zap.NewNop())

			assert.Equal(t, tc.partial, result.partial)
			assert.ElementsMatch(t, tc.errors, result.errors)
			assert.Empty(t, result.headers.Get("X-Upstream-Error"))

			if tc.body == "" {
				assert.Nil(t, result.data)
			} else {
				jsonEqual(t, tc.body, result.data)
			}
		})
	}
}

func TestMapUpstreamError(t *testing.T) {
	tests := []struct {
		name string
		kind upstreamErrorKind
		want ClientError
	}{
		{"timeout → upstream unavailable", upstreamTimeout, ClientErrUpstreamUnavailable},
		{"connection → upstream unavailable", upstreamConnection, ClientErrUpstreamUnavailable},
		{"bad status → upstream error", upstreamBadStatus, ClientErrUpstreamError},
		{"body too large → upstream body too large", upstreamBodyTooLarge, ClientErrUpstreamBodyTooLarge},
		{"internal → internal", upstreamInternal, ClientErrInternal},
		{"read error → internal", upstreamReadError, ClientErrInternal},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mapUpstreamError(&upstreamError{
				kind: tt.kind,
				err:  errors.New("err"),
			})
			assert.Equal(t, tt.want, got)
		})
	}
}

func jqTestConfig(expression string, bestEffort bool) Config {
	profile, orders := newTestUpstreamConfig("7001"), newTestUpstreamConfig("7002")
	profile.Name, orders.Name = "profile", "orders"

	return minimalValidConfig(FlowConfig{
		Path: "/summary", Method: http.MethodGet, Upstreams: []UpstreamConfig{profile, orders},
		Aggregation: &AggregationConfig{Strategy: "jq", Expression: expression, BestEffort: bestEffort},
	})
}
