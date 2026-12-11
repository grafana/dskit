package tracing

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/samplers/jaegerremote"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestExtractSampledTraceID(t *testing.T) {
	cases := []struct {
		desc  string
		ctx   func(*testing.T) (context.Context, func())
		empty bool
	}{
		{
			desc: "OpenTelemetry",
			ctx:  getContextWithOpenTelemetry,
		},
		{
			desc: "No tracer",
			ctx: func(_ *testing.T) (context.Context, func()) {
				return context.Background(), func() {}
			},
			empty: true,
		},
		{
			desc:  "OpenTelemetry with noop",
			ctx:   getContextWithOpenTelemetryNoop,
			empty: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			ctx, closer := tc.ctx(t)
			defer closer()
			sampledTraceID, sampled := ExtractSampledTraceID(ctx)
			traceID, ok := ExtractTraceID(ctx)

			assert.Equal(t, sampledTraceID, traceID, "Expected sampledTraceID to equal traceID")
			if tc.empty {
				assert.Empty(t, traceID, "Expected traceID to be empty")
				assert.False(t, sampled, "Expected sampled to be false")
				assert.False(t, ok, "Expected ok to be false")
			} else {
				assert.NotEmpty(t, traceID, "Expected traceID to be non-empty")
				assert.True(t, sampled, "Expected sampled to be true")
				assert.True(t, ok, "Expected ok to be true")
			}
		})
	}
}

func getContextWithOpenTelemetry(_ *testing.T) (context.Context, func()) {
	originTracerProvider := otel.GetTracerProvider()
	tp := sdktrace.NewTracerProvider()
	otel.SetTracerProvider(tp)
	tr := tp.Tracer("test")
	ctx, sp := tr.Start(context.Background(), "test")
	return ctx, func() {
		sp.End()
		otel.SetTracerProvider(originTracerProvider)
	}
}

func getContextWithOpenTelemetryNoop(t *testing.T) (context.Context, func()) {
	ctx, sp := noop.NewTracerProvider().Tracer("test").Start(context.Background(), "test")
	// sanity check
	require.False(t, sp.SpanContext().TraceID().IsValid())
	return ctx, func() {
		sp.End()
	}
}

func TestNewResource(t *testing.T) {
	res, err := NewResource("test-service", []attribute.KeyValue{
		attribute.String("test.key", "test.value"),
	})
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Contains(t, res.Attributes(), attribute.String("service.name", "test-service"))
	require.Contains(t, res.Attributes(), attribute.String("test.key", "test.value"))
}

func TestNewOTelFromEnv(t *testing.T) {
	t.Run("with none exporter", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_EXPORTER", envProbabilitySampling)()
		os.Unsetenv(envProbabilitySampling)

		// Set to none to avoid actual export
		os.Setenv("OTEL_TRACES_EXPORTER", "none")

		closer, err := NewOTelFromEnv("test-service", log.NewNopLogger())
		require.NoError(t, err)
		require.NotNil(t, closer)
		defer closer.Close()

		// Verify tracer provider is configured
		tp := otel.GetTracerProvider()
		require.NotNil(t, tp)

		// Verify we can create spans
		tr := tp.Tracer("test")
		_, span := tr.Start(context.Background(), "test-operation")
		defer span.End()

		require.True(t, span.SpanContext().IsValid())
	})

	t.Run("with custom resource attributes", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_EXPORTER", envProbabilitySampling)()
		os.Unsetenv(envProbabilitySampling)

		os.Setenv("OTEL_TRACES_EXPORTER", "none")

		closer, err := NewOTelFromEnv("test-service", log.NewNopLogger(),
			WithResourceAttributes(
				attribute.String("service.version", "1.0.0"),
				attribute.String("deployment.environment", "test"),
			),
		)
		require.NoError(t, err)
		require.NotNil(t, closer)
		defer closer.Close()
	})

	t.Run("with pyroscope disabled", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_EXPORTER", envProbabilitySampling)()
		os.Unsetenv(envProbabilitySampling)

		os.Setenv("OTEL_TRACES_EXPORTER", "none")

		closer, err := NewOTelFromEnv("test-service", log.NewNopLogger(), WithPyroscopeDisabled())
		require.NoError(t, err)
		require.NotNil(t, closer)
		defer closer.Close()
	})
}

func TestMaybeJaegerRemoteSamplerFromEnv(t *testing.T) {
	t.Run("no sampler configured", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

		os.Unsetenv("OTEL_TRACES_SAMPLER")
		os.Unsetenv("OTEL_TRACES_SAMPLER_ARG")

		sampler, ok, err := maybeJaegerRemoteSamplerFromEnv("test-service", false)
		require.NoError(t, err)
		require.False(t, ok)
		require.Nil(t, sampler)
	})

	t.Run("jaeger_remote sampler with valid args", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

		os.Setenv("OTEL_TRACES_SAMPLER", "jaeger_remote")
		os.Setenv("OTEL_TRACES_SAMPLER_ARG", "endpoint=http://localhost:14250,pollingIntervalMs=5000,initialSamplingRate=0.25")

		sampler, ok, err := maybeJaegerRemoteSamplerFromEnv("test-service", false)
		require.NoError(t, err)
		require.True(t, ok)
		require.NotNil(t, sampler)

		// Clean up sampler to avoid goroutine leak. Don't check the type, it should always be closeable.
		sampler.(interface{ Close() }).Close()

		// Verify that OTEL_TRACES_SAMPLER env was unset.
		_, found := os.LookupEnv("OTEL_TRACES_SAMPLER")
		require.False(t, found, "OTEL_TRACES_SAMPLER should not be set after creating sampler")
	})

	t.Run("parentbased_jaeger_remote sampler", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

		os.Setenv("OTEL_TRACES_SAMPLER", "parentbased_jaeger_remote")
		os.Setenv("OTEL_TRACES_SAMPLER_ARG", "endpoint=http://localhost:14250,pollingIntervalMs=5000")

		sampler, ok, err := maybeJaegerRemoteSamplerFromEnv("test-service", false)
		require.NoError(t, err)
		require.True(t, ok)
		require.NotNil(t, sampler)

		// Clean up sampler to avoid goroutine leak. Don't check the type, it should always be closeable.
		sampler.(interface{ Close() }).Close()
	})

	t.Run("missing sampler args", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

		os.Setenv("OTEL_TRACES_SAMPLER", "jaeger_remote")
		os.Unsetenv("OTEL_TRACES_SAMPLER_ARG")

		sampler, ok, err := maybeJaegerRemoteSamplerFromEnv("test-service", false)
		require.Error(t, err)
		require.False(t, ok)
		require.Nil(t, sampler)
		require.Contains(t, err.Error(), "OTEL_TRACES_SAMPLER_ARG is not set")
	})

	t.Run("missing endpoint in args", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

		os.Setenv("OTEL_TRACES_SAMPLER", "jaeger_remote")
		os.Setenv("OTEL_TRACES_SAMPLER_ARG", "pollingIntervalMs=5000,initialSamplingRate=0.25")

		sampler, ok, err := maybeJaegerRemoteSamplerFromEnv("test-service", false)
		require.Error(t, err)
		require.False(t, ok)
		require.Nil(t, sampler)
		require.Contains(t, err.Error(), "endpoint is not set")
	})

	t.Run("invalid polling interval", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

		os.Setenv("OTEL_TRACES_SAMPLER", "jaeger_remote")
		os.Setenv("OTEL_TRACES_SAMPLER_ARG", "endpoint=http://localhost:14250,pollingIntervalMs=invalid")

		sampler, ok, err := maybeJaegerRemoteSamplerFromEnv("test-service", false)
		require.Error(t, err)
		require.False(t, ok)
		require.Nil(t, sampler)
		require.Contains(t, err.Error(), "invalid pollingIntervalMs value")
	})

	t.Run("invalid initial sampling rate", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

		os.Setenv("OTEL_TRACES_SAMPLER", "jaeger_remote")
		os.Setenv("OTEL_TRACES_SAMPLER_ARG", "endpoint=http://localhost:14250,initialSamplingRate=2.0")

		sampler, ok, err := maybeJaegerRemoteSamplerFromEnv("test-service", false)
		require.Error(t, err)
		require.False(t, ok)
		require.Nil(t, sampler)
		require.Contains(t, err.Error(), "initialSamplingRate value set in OTEL_TRACES_SAMPLER_ARG must be between 0 and 1")
	})

	t.Run("other sampler type", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

		os.Setenv("OTEL_TRACES_SAMPLER", "always_on")

		sampler, ok, err := maybeJaegerRemoteSamplerFromEnv("test-service", false)
		require.NoError(t, err)
		require.False(t, ok)
		require.Nil(t, sampler)
	})
}

func TestOTelPropagatorsFromEnv(t *testing.T) {
	t.Run("default propagators when env not set", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_PROPAGATORS")()

		os.Unsetenv("OTEL_PROPAGATORS")

		propagators := OTelPropagatorsFromEnv()
		require.Len(t, propagators, 4)
	})

	// The "jaeger,tracecontext,baggage" order extracts TraceContext last, so it
	// is a regression check rather than a test of the Jaeger wrapper.
	for _, env := range []string{"", "tracecontext,baggage,jaeger", "jaeger,tracecontext,baggage"} {
		t.Run(fmt.Sprintf("propagators %q preserve tracestate", env), func(t *testing.T) {
			defer saveEnvAndRestoreDeferred("OTEL_PROPAGATORS")()

			os.Setenv("OTEL_PROPAGATORS", env)

			traceState, err := trace.ParseTraceState("ot=th:8")
			require.NoError(t, err)
			sc := trace.NewSpanContext(trace.SpanContextConfig{
				TraceID:    trace.TraceID{1},
				SpanID:     trace.SpanID{1},
				TraceFlags: trace.FlagsSampled,
				TraceState: traceState,
			})

			propagator := propagation.NewCompositeTextMapPropagator(OTelPropagatorsFromEnv()...)
			carrier := propagation.MapCarrier{}
			propagator.Inject(trace.ContextWithSpanContext(context.Background(), sc), carrier)
			// Both headers are injected, so Extract must not let the Jaeger
			// propagator replace the tracestate carried by traceparent.
			require.NotEmpty(t, carrier.Get("traceparent"))
			require.NotEmpty(t, carrier.Get("uber-trace-id"))

			got := trace.SpanContextFromContext(propagator.Extract(context.Background(), carrier))
			require.Equal(t, sc.WithRemote(true), got)
		})
	}

	jaegerSpanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{2},
		SpanID:     trace.SpanID{2},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})

	t.Run("default propagators prefer uber-trace-id when headers disagree", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_PROPAGATORS")()

		os.Unsetenv("OTEL_PROPAGATORS")

		propagator := propagation.NewCompositeTextMapPropagator(OTelPropagatorsFromEnv()...)
		carrier := propagation.MapCarrier{
			"traceparent":   "00-01000000000000000000000000000000-0100000000000000-00",
			"tracestate":    "ot=th:8",
			"uber-trace-id": "02000000000000000000000000000000:0200000000000000:0:1",
		}

		// The tracestate belongs to a different span, so it must not be copied.
		got := trace.SpanContextFromContext(propagator.Extract(context.Background(), carrier))
		require.Equal(t, jaegerSpanContext, got)
	})

	t.Run("default propagators keep traceparent and Jaeger debug flag when headers match", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_PROPAGATORS")()

		os.Unsetenv("OTEL_PROPAGATORS")

		propagator := propagation.NewCompositeTextMapPropagator(OTelPropagatorsFromEnv()...)
		carrier := propagation.MapCarrier{
			"traceparent":   "00-02000000000000000000000000000000-0200000000000000-03",
			"tracestate":    "ot=th:8",
			"uber-trace-id": "02000000000000000000000000000000:0200000000000000:0:3",
		}

		traceState, err := trace.ParseTraceState("ot=th:8")
		require.NoError(t, err)
		ctx := propagator.Extract(context.Background(), carrier)
		expected := jaegerSpanContext.WithTraceFlags(trace.FlagsSampled | trace.FlagsRandom).WithTraceState(traceState)
		require.Equal(t, expected, trace.SpanContextFromContext(ctx))

		// The debug flag from uber-trace-id is kept and propagated.
		out := propagation.MapCarrier{}
		propagator.Inject(ctx, out)
		require.Equal(t, "02000000000000000000000000000000:0200000000000000:0:3", out.Get("uber-trace-id"))
	})

	t.Run("default propagators extract uber-trace-id without traceparent", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_PROPAGATORS")()

		os.Unsetenv("OTEL_PROPAGATORS")

		propagator := propagation.NewCompositeTextMapPropagator(OTelPropagatorsFromEnv()...)
		carrier := propagation.MapCarrier{
			"uber-trace-id": "02000000000000000000000000000000:0200000000000000:0:1",
		}

		got := trace.SpanContextFromContext(propagator.Extract(context.Background(), carrier))
		require.Equal(t, jaegerSpanContext, got)
	})

	t.Run("custom propagators from env", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_PROPAGATORS")()

		os.Setenv("OTEL_PROPAGATORS", "tracecontext,baggage")

		propagators := OTelPropagatorsFromEnv()
		require.Len(t, propagators, 2)
	})

	t.Run("none propagator", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_PROPAGATORS")()

		os.Setenv("OTEL_PROPAGATORS", "none")

		propagators := OTelPropagatorsFromEnv()
		require.Nil(t, propagators)
	})

	t.Run("jaeger propagator", func(t *testing.T) {
		defer saveEnvAndRestoreDeferred("OTEL_PROPAGATORS")()

		os.Setenv("OTEL_PROPAGATORS", "jaeger")

		propagators := OTelPropagatorsFromEnv()
		require.Len(t, propagators, 2)
	})
}

func TestOtelSamplerFromEnv(t *testing.T) {
	tests := []struct {
		name     string
		sampler  string
		arg      string
		wantDesc string
	}{
		{
			name:     "unset defaults to ParentBased(AlwaysSample)",
			sampler:  "",
			arg:      "",
			wantDesc: "ParentBased{root:AlwaysOnSampler,remoteParentSampled:AlwaysOnSampler,remoteParentNotSampled:AlwaysOffSampler,localParentSampled:AlwaysOnSampler,localParentNotSampled:AlwaysOffSampler}",
		},
		{
			name:     "always_on",
			sampler:  "always_on",
			arg:      "",
			wantDesc: "AlwaysOnSampler",
		},
		{
			name:     "always_off",
			sampler:  "always_off",
			arg:      "",
			wantDesc: "AlwaysOffSampler",
		},
		{
			name:     "traceidratio with valid arg",
			sampler:  "traceidratio",
			arg:      "0.1",
			wantDesc: "TraceIDRatioBased{0.1}",
		},
		{
			name:     "traceidratio with no arg defaults to 1.0",
			sampler:  "traceidratio",
			arg:      "",
			wantDesc: "TraceIDRatioBased{1}",
		},
		{
			name:     "traceidratio with invalid arg defaults to 1.0",
			sampler:  "traceidratio",
			arg:      "not-a-number",
			wantDesc: "TraceIDRatioBased{1}",
		},
		{
			name:     "traceidratio with out-of-range arg defaults to 1.0",
			sampler:  "traceidratio",
			arg:      "2.5",
			wantDesc: "TraceIDRatioBased{1}",
		},
		{
			name:     "traceidratio with negative arg defaults to 1.0",
			sampler:  "traceidratio",
			arg:      "-0.5",
			wantDesc: "TraceIDRatioBased{1}",
		},
		{
			name:     "parentbased_always_on",
			sampler:  "parentbased_always_on",
			arg:      "",
			wantDesc: "ParentBased{root:AlwaysOnSampler,remoteParentSampled:AlwaysOnSampler,remoteParentNotSampled:AlwaysOffSampler,localParentSampled:AlwaysOnSampler,localParentNotSampled:AlwaysOffSampler}",
		},
		{
			name:     "parentbased_always_off",
			sampler:  "parentbased_always_off",
			arg:      "",
			wantDesc: "ParentBased{root:AlwaysOffSampler,remoteParentSampled:AlwaysOnSampler,remoteParentNotSampled:AlwaysOffSampler,localParentSampled:AlwaysOnSampler,localParentNotSampled:AlwaysOffSampler}",
		},
		{
			name:     "parentbased_traceidratio",
			sampler:  "parentbased_traceidratio",
			arg:      "0.5",
			wantDesc: "ParentBased{root:TraceIDRatioBased{0.5},remoteParentSampled:AlwaysOnSampler,remoteParentNotSampled:AlwaysOffSampler,localParentSampled:AlwaysOnSampler,localParentNotSampled:AlwaysOffSampler}",
		},
		{
			name:     "unknown sampler defaults to ParentBased(AlwaysSample)",
			sampler:  "some_unknown_sampler",
			arg:      "",
			wantDesc: "ParentBased{root:AlwaysOnSampler,remoteParentSampled:AlwaysOnSampler,remoteParentNotSampled:AlwaysOffSampler,localParentSampled:AlwaysOnSampler,localParentNotSampled:AlwaysOffSampler}",
		},
	}

	for _, tc := range tests {
		for _, probabilitySampling := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/probability sampling %t", tc.name, probabilitySampling), func(t *testing.T) {
				defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

				if tc.sampler == "" {
					os.Unsetenv("OTEL_TRACES_SAMPLER")
				} else {
					os.Setenv("OTEL_TRACES_SAMPLER", tc.sampler)
				}
				if tc.arg == "" {
					os.Unsetenv("OTEL_TRACES_SAMPLER_ARG")
				} else {
					os.Setenv("OTEL_TRACES_SAMPLER_ARG", tc.arg)
				}

				sampler := otelSamplerFromEnv(probabilitySampling)
				require.NotNil(t, sampler)
				assert.Equal(t, wantSamplerDescription(tc.wantDesc, probabilitySampling), sampler.Description())
			})
		}
	}
}

// wantSamplerDescription returns the description of the sampler that replaces the
// one described by desc when probability sampling is enabled.
func wantSamplerDescription(desc string, probabilitySampling bool) string {
	if probabilitySampling {
		return strings.ReplaceAll(desc, "TraceIDRatioBased", "ProbabilitySampler")
	}
	return desc
}

func TestParseRatioOrDefault(t *testing.T) {
	tests := []struct {
		input      string
		defaultVal float64
		want       float64
	}{
		{"0.5", 1.0, 0.5},
		{"0.0", 1.0, 0.0},
		{"1.0", 0.5, 1.0},
		{"", 0.75, 0.75},
		{"invalid", 0.75, 0.75},
		{"-0.1", 0.75, 0.75},
		{"1.1", 0.75, 0.75},
		{"NaN", 0.75, 0.75},
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			got := parseRatioOrDefault(tc.input, tc.defaultVal)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestNewOTelFromEnvRespectsSampler(t *testing.T) {
	// This test validates the core bug fix: when OTEL_TRACES_SAMPLER=traceidratio
	// is set with OTEL_TRACES_SAMPLER_ARG=0.1, the sampler should NOT be AlwaysSample.
	defer saveEnvAndRestoreDeferred("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG")()

	os.Setenv("OTEL_TRACES_SAMPLER", "traceidratio")
	os.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.1")

	sampler := otelSamplerFromEnv(false)

	// Must NOT be AlwaysSample — this is the exact bug we're fixing.
	alwaysOn := sdktrace.AlwaysSample()
	assert.NotEqual(t, alwaysOn.Description(), sampler.Description(),
		"sampler should NOT be AlwaysOnSampler when OTEL_TRACES_SAMPLER=traceidratio")

	assert.Equal(t, "TraceIDRatioBased{0.1}", sampler.Description())
}

func TestNewConfigProbabilitySampling(t *testing.T) {
	for _, tc := range []struct {
		name    string
		env     string // Unset when empty.
		opts    []OTelOption
		want    bool
		wantErr string
	}{
		{name: "default", want: true},
		{name: "env enables", env: "true", want: true},
		{name: "env disables", env: "false", want: false},
		{name: "option enables over env", env: "false", opts: []OTelOption{WithProbabilitySampling(true)}, want: true},
		{name: "option disables over env", env: "true", opts: []OTelOption{WithProbabilitySampling(false)}, want: false},
		{name: "last option wins", opts: []OTelOption{WithProbabilitySampling(true), WithProbabilitySampling(false)}, want: false},
		{name: "invalid env", env: "yes", wantErr: "cannot parse env var " + envProbabilitySampling + "=yes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer saveEnvAndRestoreDeferred(envProbabilitySampling)()
			if tc.env == "" {
				os.Unsetenv(envProbabilitySampling)
			} else {
				os.Setenv(envProbabilitySampling, tc.env)
			}

			cfg, err := newConfig(tc.opts...)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, cfg.probabilitySampling)
		})
	}
}

func TestJaegerRemoteSamplerProbabilitySampling(t *testing.T) {
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()
	alwaysSample := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"strategyType":"PROBABILISTIC","probabilisticSampling":{"samplingRate":1}}`)
	}))
	defer alwaysSample.Close()

	for _, tc := range []struct {
		name       string
		newSampler func(t *testing.T, url string, initialRate float64, probabilitySampling bool) *jaegerremote.Sampler
	}{
		{
			name: "OTEL_TRACES_SAMPLER=jaeger_remote",
			newSampler: func(t *testing.T, url string, initialRate float64, probabilitySampling bool) *jaegerremote.Sampler {
				defer saveEnvAndRestoreDeferred(tracesSamplerKey, tracesSamplerArgKey)()
				os.Setenv(tracesSamplerKey, "jaeger_remote")
				os.Setenv(tracesSamplerArgKey, fmt.Sprintf("endpoint=%s,initialSamplingRate=%g", url, initialRate))

				sampler, ok, err := maybeJaegerRemoteSamplerFromEnv("test-service", probabilitySampling)
				require.NoError(t, err)
				require.True(t, ok)
				return sampler.(*jaegerremote.Sampler)
			},
		},
		{
			name: "JAEGER_SAMPLER_TYPE=remote",
			newSampler: func(t *testing.T, url string, initialRate float64, probabilitySampling bool) *jaegerremote.Sampler {
				cfg := otelJaegerConfig{samplerType: "remote", samplingServerURL: url, samplerParam: initialRate}
				sampler, err := cfg.newSampler("test-service", probabilitySampling)
				require.NoError(t, err)
				return sampler.(*jaegerremote.Sampler)
			},
		},
	} {
		for _, probabilitySampling := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/probability sampling %t", tc.name, probabilitySampling), func(t *testing.T) {
				// Only probability sampling records a threshold: th:8 for rate 0.5 and th:0 for rate 1.
				wantInitialOT, wantFetchedOT := "", ""
				if probabilitySampling {
					wantInitialOT, wantFetchedOT = "th:8", "th:0"
				}

				t.Run("initial sampler", func(t *testing.T) {
					// Fetching the strategy fails, so the initial sampler stays in use.
					sampler := tc.newSampler(t, unavailable.URL, 0.5, probabilitySampling)
					defer sampler.Close()

					requireSampledRootSpan(t, sampler, wantInitialOT)
				})

				t.Run("fetched strategy", func(t *testing.T) {
					// The initial sampler drops every span, so only the fetched strategy can sample.
					sampler := tc.newSampler(t, alwaysSample.URL, 0, probabilitySampling)
					defer sampler.Close()
					sampler.UpdateSampler()

					requireSampledRootSpan(t, sampler, wantFetchedOT)
				})
			})
		}
	}
}

// requireSampledRootSpan checks that sampler samples a root span of a trace whose ID
// both TraceIDRatioBased and ProbabilitySampler sample at rate 0.5 but not at the
// jaegerremote default initial rate of 0.001.
func requireSampledRootSpan(t *testing.T, sampler sdktrace.Sampler, wantOT string) {
	t.Helper()
	result := sampler.ShouldSample(sdktrace.SamplingParameters{
		ParentContext: context.Background(),
		TraceID:       trace.TraceID{9: 0xff, 10: 0xff, 11: 0xff, 12: 0xff, 13: 0xff, 14: 0xff, 15: 0xff},
		Name:          "test",
	})
	require.Equal(t, sdktrace.RecordAndSample, result.Decision)
	require.Equal(t, wantOT, result.Tracestate.Get("ot"))
}

func TestNewOTelOrJaegerFromEnvProbabilitySampling(t *testing.T) {
	jaegerCollector := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer jaegerCollector.Close()

	envVars := []string{
		envProbabilitySampling, "OTEL_TRACES_EXPORTER", "OTEL_PROPAGATORS", tracesSamplerKey, tracesSamplerArgKey,
		envJaegerAgentHost, envJaegerEndpoint, envJaegerSamplerManagerHostPort, envJaegerSamplingEndpoint, envJaegerSamplerType, envJaegerSamplerParam,
	}
	setEnv := func(env map[string]string) {
		for _, v := range envVars {
			os.Unsetenv(v)
		}
		for k, v := range env {
			os.Setenv(k, v)
		}
	}

	for _, setup := range []struct {
		name string
		env  map[string]string
	}{
		{name: "OTEL env", env: map[string]string{"OTEL_TRACES_EXPORTER": "none", tracesSamplerKey: "parentbased_traceidratio", tracesSamplerArgKey: "1"}},
		{name: "JAEGER env", env: map[string]string{envJaegerEndpoint: jaegerCollector.URL, envJaegerSamplerType: "probabilistic", envJaegerSamplerParam: "1"}},
	} {
		t.Run(fmt.Sprintf("%s/invalid %s", setup.name, envProbabilitySampling), func(t *testing.T) {
			defer saveEnvAndRestoreDeferred(envVars...)()
			setEnv(setup.env)
			os.Setenv(envProbabilitySampling, "yes")

			_, err := NewOTelOrJaegerFromEnv("test-service", log.NewNopLogger())
			require.ErrorContains(t, err, "cannot parse env var "+envProbabilitySampling)
		})

		// An empty mode leaves the variable unset, so the default (on) applies.
		for _, mode := range []string{"", "false", "true"} {
			for _, propagators := range []string{"", "jaeger"} {
				t.Run(fmt.Sprintf("%s/%s=%q/propagators %q", setup.name, envProbabilitySampling, mode, propagators), func(t *testing.T) {
					defer saveEnvAndRestoreDeferred(envVars...)()
					setEnv(setup.env)
					probabilitySampling := true
					if mode != "" {
						os.Setenv(envProbabilitySampling, mode)
						probabilitySampling = mode == "true"
					}
					os.Setenv("OTEL_PROPAGATORS", propagators)

					prevTracerProvider, prevPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
					t.Cleanup(func() {
						otel.SetTracerProvider(prevTracerProvider)
						otel.SetTextMapPropagator(prevPropagator)
					})

					closer, err := NewOTelOrJaegerFromEnv("test-service", log.NewNopLogger(), WithPyroscopeDisabled())
					require.NoError(t, err)
					defer closer.Close()

					wantRootOT := ""
					if probabilitySampling {
						wantRootOT = "th:0"
					}
					// tracecontext carries tracestate to the remote child, but uber-trace-id does not.
					wantChildOT := wantRootOT
					if propagators == "jaeger" {
						wantChildOT = ""
					}

					tr := otel.Tracer("test")
					ctx, root := tr.Start(context.Background(), "root")
					defer root.End()
					require.Equal(t, wantRootOT, root.SpanContext().TraceState().Get("ot"))

					carrier := propagation.MapCarrier{}
					otel.GetTextMapPropagator().Inject(ctx, carrier)
					_, child := tr.Start(otel.GetTextMapPropagator().Extract(context.Background(), carrier), "child")
					defer child.End()

					require.Equal(t, root.SpanContext().TraceID(), child.SpanContext().TraceID())
					require.True(t, child.SpanContext().IsSampled())
					require.Equal(t, wantChildOT, child.SpanContext().TraceState().Get("ot"))
				})
			}
		}
	}
}

func TestNewOTelFromEnvJaegerDebugThreshold(t *testing.T) {
	for _, mode := range []string{"false", "true"} {
		t.Run(envProbabilitySampling+"="+mode, func(t *testing.T) {
			defer saveEnvAndRestoreDeferred("OTEL_TRACES_EXPORTER", "OTEL_PROPAGATORS", tracesSamplerKey, tracesSamplerArgKey, envProbabilitySampling)()
			os.Setenv("OTEL_TRACES_EXPORTER", "none")
			os.Unsetenv("OTEL_PROPAGATORS")
			// Rate 0 drops every root span, so only the debug ID keeps it.
			os.Setenv(tracesSamplerKey, "parentbased_traceidratio")
			os.Setenv(tracesSamplerArgKey, "0")
			os.Setenv(envProbabilitySampling, mode)

			prevTracerProvider, prevPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
			t.Cleanup(func() {
				otel.SetTracerProvider(prevTracerProvider)
				otel.SetTextMapPropagator(prevPropagator)
			})

			closer, err := NewOTelFromEnv("test-service", log.NewNopLogger(), WithPyroscopeDisabled())
			require.NoError(t, err)
			defer closer.Close()

			ctx := otel.GetTextMapPropagator().Extract(context.Background(), propagation.MapCarrier{jaegerDebugIdHeader: "the-debug-id"})
			_, span := otel.Tracer("test").Start(ctx, "root")
			defer span.End()

			wantOT := ""
			if mode == "true" {
				wantOT = "th:0"
			}
			require.True(t, span.SpanContext().IsSampled())
			require.Equal(t, wantOT, span.SpanContext().TraceState().Get("ot"))
		})
	}
}

func saveEnvAndRestoreDeferred(vars ...string) func() {
	originalValues := make(map[string]string)
	for _, v := range vars {
		originalValues[v] = os.Getenv(v)
	}

	return func() {
		for _, v := range vars {
			if originalValue, exists := originalValues[v]; exists {
				if originalValue == "" {
					os.Unsetenv(v)
				} else {
					os.Setenv(v, originalValue)
				}
			} else {
				os.Unsetenv(v)
			}
		}
	}
}
