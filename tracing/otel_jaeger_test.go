package tracing

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	tracesdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestParseJaegerTags(t *testing.T) {
	os.Setenv("EXISTENT_ENV_KEY", "env_value")
	defer os.Unsetenv("EXISTENT_ENV_KEY")
	t.Run("valid tags", func(t *testing.T) {
		tests := []struct {
			input          string
			expectedOutput []attribute.KeyValue
			expectedError  error
		}{
			{
				input: "key1=value1,key2=value2",
				expectedOutput: []attribute.KeyValue{
					attribute.String("key1", "value1"),
					attribute.String("key2", "value2"),
				},
				expectedError: nil,
			},
			{
				input: "key1=${EXISTENT_ENV_KEY},key2=${NON_EXISTENT_ENV_KEY:default_value}",
				expectedOutput: []attribute.KeyValue{
					attribute.String("key1", "env_value"),
					attribute.String("key2", "default_value"),
				},
				expectedError: nil,
			},
		}

		for _, test := range tests {
			output, err := parseJaegerTags(test.input)
			require.Equal(t, test.expectedOutput, output)
			require.Equal(t, test.expectedError, err)
		}
	})

	t.Run("invalid tags", func(t *testing.T) {
		tests := []struct {
			input         string
			expectedError string
		}{
			{
				input:         "key1=value1,key2",
				expectedError: fmt.Sprintf("invalid tag \"%s\", expected key=value", "key2"),
			},
			{
				input:         "key1=value1,key2=",
				expectedError: fmt.Sprintf("invalid tag \"%s\", expected key=value", "key2="),
			},
		}

		for _, test := range tests {
			_, err := parseJaegerTags(test.input)
			require.Error(t, err, test.expectedError)
		}
	})
}

func TestOTelJaegerConfigNewSampler(t *testing.T) {
	for _, tc := range []struct {
		samplerType  string
		samplerParam float64
		wantDesc     string
	}{
		{samplerType: "", wantDesc: "AlwaysOnSampler"},
		{samplerType: "const", samplerParam: 0, wantDesc: "AlwaysOffSampler"},
		{samplerType: "const", samplerParam: 0.5, wantDesc: "AlwaysOnSampler"},
		{samplerType: "const", samplerParam: 1, wantDesc: "AlwaysOnSampler"},
		{samplerType: "probabilistic", samplerParam: 0.25, wantDesc: "TraceIDRatioBased{0.25}"},
	} {
		for _, probabilitySampling := range []bool{false, true} {
			t.Run(fmt.Sprintf("%q %g/probability sampling %t", tc.samplerType, tc.samplerParam, probabilitySampling), func(t *testing.T) {
				cfg := otelJaegerConfig{samplerType: tc.samplerType, samplerParam: tc.samplerParam}
				sampler, err := cfg.newSampler("test-service", probabilitySampling)
				require.NoError(t, err)
				require.Equal(t, wantSamplerDescription(tc.wantDesc, probabilitySampling), sampler.Description())
			})
		}
	}

	t.Run("unknown sampler type", func(t *testing.T) {
		_, err := otelJaegerConfig{samplerType: "unknown"}.newSampler("test-service", false)
		require.EqualError(t, err, `unknown sampler type "unknown"`)
	})
}

func TestJaegerDebugIDHandling(t *testing.T) {
	resultFromInnerPropagator := tracesdk.SamplingResult{
		Decision:   tracesdk.RecordOnly,
		Attributes: []attribute.KeyValue{attribute.String("some.key", "some_value")},
	}

	resultWithDebugID := tracesdk.SamplingResult{
		Decision: tracesdk.RecordAndSample,
		Attributes: []attribute.KeyValue{
			attribute.String("some.key", "some_value"),
			attribute.String("jaeger-debug-id", "the-debug-id"),
		},
	}

	testCases := map[string]struct {
		headers  http.Header
		expected tracesdk.SamplingResult
	}{
		"header not present": {
			headers: http.Header{
				"Content-Type": []string{"application/json"},
			},
			expected: resultFromInnerPropagator,
		},
		"header present": {
			headers: http.Header{
				"Content-Type":    []string{"application/json"},
				"Jaeger-Debug-Id": []string{"the-debug-id"},
			},
			expected: resultWithDebugID,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			propagator := JaegerDebuggingPropagator{}
			inner := mockSampler{resultFromInnerPropagator}
			sampler := JaegerDebuggingSampler{inner: inner}

			ctx := context.Background()
			carrier := propagation.HeaderCarrier(testCase.headers)
			ctx = propagator.Extract(ctx, carrier)

			params := tracesdk.SamplingParameters{
				ParentContext: ctx,
			}
			result := sampler.ShouldSample(params)
			require.Equal(t, testCase.expected, result)
		})
	}
}

func TestJaegerDebuggingSamplerThreshold(t *testing.T) {
	for _, tc := range []struct {
		name                string
		probabilitySampling bool
		debugID             bool
		parentTracestate    string // Tracestate of an unsampled remote parent; a root span when empty.
		wantTracestate      string
	}{
		{
			name:                "replaces threshold and keeps other keys",
			probabilitySampling: true,
			debugID:             true,
			parentTracestate:    "vendor=value,ot=rv:abcdef01234567;th:8",
			wantTracestate:      "ot=th:0;rv:abcdef01234567,vendor=value",
		},
		{
			name:                "adds threshold",
			probabilitySampling: true,
			debugID:             true,
			parentTracestate:    "ot=rv:abcdef01234567,vendor=value",
			wantTracestate:      "ot=th:0;rv:abcdef01234567,vendor=value",
		},
		{
			name:                "adds threshold to root span",
			probabilitySampling: true,
			debugID:             true,
			wantTracestate:      "ot=th:0",
		},
		{
			name:             "mode off replaces threshold",
			debugID:          true,
			parentTracestate: "ot=th:8,vendor=value",
			wantTracestate:   "ot=th:0,vendor=value",
		},
		{
			name:             "mode off adds no threshold",
			debugID:          true,
			parentTracestate: "ot=rv:abcdef01234567,vendor=value",
			wantTracestate:   "ot=rv:abcdef01234567,vendor=value",
		},
		{
			name:                "no debug id keeps threshold",
			probabilitySampling: true,
			parentTracestate:    "ot=th:8,vendor=value",
			wantTracestate:      "ot=th:8,vendor=value",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.parentTracestate != "" {
				parentTracestate, err := trace.ParseTraceState(tc.parentTracestate)
				require.NoError(t, err)
				ctx = trace.ContextWithRemoteSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
					TraceID:    trace.TraceID{1},
					SpanID:     trace.SpanID{1},
					TraceState: parentTracestate,
				}))
			}
			headers := http.Header{}
			if tc.debugID {
				headers.Set(jaegerDebugIdHeader, "the-debug-id")
			}
			ctx = JaegerDebuggingPropagator{}.Extract(ctx, propagation.HeaderCarrier(headers))

			// The inner sampler drops the span and returns the parent's tracestate.
			sampler := JaegerDebuggingSampler{inner: tracesdk.ParentBased(tracesdk.NeverSample()), probabilitySampling: tc.probabilitySampling}
			result := sampler.ShouldSample(tracesdk.SamplingParameters{ParentContext: ctx, TraceID: trace.TraceID{1}})

			wantDecision := tracesdk.Drop
			if tc.debugID {
				wantDecision = tracesdk.RecordAndSample
			}
			require.Equal(t, wantDecision, result.Decision)
			require.Equal(t, tc.wantTracestate, result.Tracestate.String())
		})
	}
}

type mockSampler struct {
	result tracesdk.SamplingResult
}

func (m mockSampler) ShouldSample(parameters tracesdk.SamplingParameters) tracesdk.SamplingResult {
	// Clone the result so that we don't share the attributes slice between invocations.
	return tracesdk.SamplingResult{
		Decision:   m.result.Decision,
		Attributes: slices.Clone(m.result.Attributes),
	}
}

func (m mockSampler) Description() string {
	return "mockSampler"
}
