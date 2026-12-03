package user

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func TestExtractFromGRPCRequest(t *testing.T) {
	t.Run("should return error if no org ID is set in the gRPC request context", func(t *testing.T) {
		inputCtx := context.Background()

		_, returnedCtx, err := ExtractFromGRPCRequest(inputCtx)
		assert.Equal(t, inputCtx, returnedCtx)
		assert.Equal(t, ErrNoOrgID, err)
	})

	t.Run("should return a context with org ID injected if org ID is set in the gRPC request context", func(t *testing.T) {
		inputCtx := metadata.NewIncomingContext(context.Background(), metadata.New(map[string]string{
			lowerOrgIDHeaderName: "user-1",
		}))

		// Pre-condition check: no org ID should be set in the input context.
		_, err := ExtractOrgID(inputCtx)
		assert.Equal(t, ErrNoOrgID, err)

		actualOrgID, returnedCtx, err := ExtractFromGRPCRequest(inputCtx)
		assert.NotEqual(t, inputCtx, returnedCtx)
		assert.NoError(t, err)
		assert.Equal(t, "user-1", actualOrgID)

		// Org ID should be set in the returned context.
		actualOrgID, err = ExtractOrgID(returnedCtx)
		assert.NoError(t, err)
		assert.Equal(t, "user-1", actualOrgID)
	})
}

func BenchmarkExtractFromGRPCRequest(b *testing.B) {
	// The following fixture has been generated looking at the actual metadata received by Grafana Mimir.
	ctx := metadata.NewIncomingContext(context.Background(), metadata.New(map[string]string{
		"authority":            "1.1.1.1",
		"content-type":         "application/grpc",
		"grpc-accept-encoding": "snappy,gzip",
		"uber-trace-id":        "xxx",
		"user-agent":           "grpc-go/1.61.1",
		lowerOrgIDHeaderName:   "user-1",
	}))

	for n := 0; n < b.N; n++ {
		orgID, _, err := ExtractFromGRPCRequest(ctx)
		if orgID != "user-1" {
			b.Fatalf("unexpected org ID: %s", orgID)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestInjectIntoGRPCRequest(t *testing.T) {
	const orgID = "user-1"

	tests := map[string]struct {
		outgoing      func(ctx context.Context) context.Context
		expectedErr   error
		expectedMD    metadata.MD
		expectSameCtx bool
	}{
		"no metadata": {
			outgoing:   func(ctx context.Context) context.Context { return ctx },
			expectedMD: metadata.Pairs(lowerOrgIDHeaderName, orgID),
		},
		"other metadata present": {
			outgoing: func(ctx context.Context) context.Context {
				return metadata.NewOutgoingContext(ctx, metadata.Pairs("uber-trace-id", "xxx", "x-cluster", "cluster-1"))
			},
			expectedMD: metadata.Pairs("uber-trace-id", "xxx", "x-cluster", "cluster-1", lowerOrgIDHeaderName, orgID),
		},
		"other metadata appended": {
			outgoing: func(ctx context.Context) context.Context {
				return metadata.AppendToOutgoingContext(ctx, "uber-trace-id", "xxx")
			},
			expectedMD: metadata.Pairs("uber-trace-id", "xxx", lowerOrgIDHeaderName, orgID),
		},
		"same org ID already present": {
			outgoing: func(ctx context.Context) context.Context {
				return metadata.NewOutgoingContext(ctx, metadata.Pairs(lowerOrgIDHeaderName, orgID))
			},
			expectedMD:    metadata.Pairs(lowerOrgIDHeaderName, orgID),
			expectSameCtx: true,
		},
		"different org ID present": {
			outgoing: func(ctx context.Context) context.Context {
				return metadata.NewOutgoingContext(ctx, metadata.Pairs(lowerOrgIDHeaderName, "user-2"))
			},
			expectedErr: ErrDifferentOrgIDPresent,
		},
		"more than one org ID present": {
			outgoing: func(ctx context.Context) context.Context {
				return metadata.NewOutgoingContext(ctx, metadata.Pairs(lowerOrgIDHeaderName, orgID, lowerOrgIDHeaderName, "user-2"))
			},
			expectedErr: ErrTooManyOrgIDs,
		},
		"same org ID set with a mixed-case key": {
			outgoing: func(ctx context.Context) context.Context {
				return metadata.NewOutgoingContext(ctx, metadata.MD{"X-Scope-OrgID": []string{orgID}})
			},
			expectedMD:    metadata.Pairs(lowerOrgIDHeaderName, orgID),
			expectSameCtx: true,
		},
		"different org ID set with a mixed-case key": {
			outgoing: func(ctx context.Context) context.Context {
				return metadata.NewOutgoingContext(ctx, metadata.MD{"X-Scope-OrgID": []string{"user-2"}})
			},
			expectedErr: ErrDifferentOrgIDPresent,
		},
		"same org ID appended": {
			outgoing: func(ctx context.Context) context.Context {
				return metadata.AppendToOutgoingContext(ctx, "X-Scope-OrgID", orgID)
			},
			expectedMD:    metadata.Pairs(lowerOrgIDHeaderName, orgID),
			expectSameCtx: true,
		},
		"different org ID appended": {
			outgoing: func(ctx context.Context) context.Context {
				return metadata.AppendToOutgoingContext(ctx, lowerOrgIDHeaderName, "user-2")
			},
			expectedErr: ErrDifferentOrgIDPresent,
		},
		"org ID both set and appended": {
			outgoing: func(ctx context.Context) context.Context {
				ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(lowerOrgIDHeaderName, orgID))
				return metadata.AppendToOutgoingContext(ctx, lowerOrgIDHeaderName, orgID)
			},
			expectedErr: ErrTooManyOrgIDs,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			inputCtx := tc.outgoing(InjectOrgID(context.Background(), orgID))

			returnedCtx, err := InjectIntoGRPCRequest(inputCtx)
			if tc.expectedErr != nil {
				require.ErrorIs(t, err, tc.expectedErr)
				assert.Same(t, inputCtx, returnedCtx)
				return
			}
			require.NoError(t, err)
			if tc.expectSameCtx {
				assert.Same(t, inputCtx, returnedCtx)
			}

			md, ok := metadata.FromOutgoingContext(returnedCtx)
			require.True(t, ok)
			assert.Equal(t, tc.expectedMD, md)

			// The server side must read back the injected org ID.
			actualOrgID, _, err := ExtractFromGRPCRequest(metadata.NewIncomingContext(context.Background(), md))
			require.NoError(t, err)
			assert.Equal(t, orgID, actualOrgID)
		})
	}

	t.Run("should return error if no org ID is set in the context", func(t *testing.T) {
		inputCtx := context.Background()

		returnedCtx, err := InjectIntoGRPCRequest(inputCtx)
		assert.Equal(t, ErrNoOrgID, err)
		assert.Equal(t, inputCtx, returnedCtx)
	})
}

func BenchmarkInjectIntoGRPCRequest(b *testing.B) {
	ctx := InjectOrgID(context.Background(), "user-1")

	for name, inputCtx := range map[string]context.Context{
		"no metadata": ctx,
		"2 metadata pairs": metadata.NewOutgoingContext(ctx, metadata.Pairs(
			"uber-trace-id", "xxx",
			"x-cluster", "cluster-1",
		)),
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for n := 0; n < b.N; n++ {
				if _, err := InjectIntoGRPCRequest(inputCtx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
