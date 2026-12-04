package httpgrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/gogo/status"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"
)

func TestAppendMessageSizeToOutgoingContext(t *testing.T) {
	ctx := context.Background()

	req := &HTTPRequest{
		Method: "GET",
		Url:    "/test",
	}

	ctx = AppendRequestMetadataToContext(ctx, req)

	md, exists := metadata.FromOutgoingContext(ctx)
	require.True(t, exists)

	require.Equal(t, []string{"GET"}, md.Get(MetadataMethod))
	require.Equal(t, []string{"/test"}, md.Get(MetadataURL))
}

func TestToHeader(t *testing.T) {
	grpcHeaders := []*Header{
		{Key: "X-Header", Values: []string{"a", "b", "c"}},
		{Key: "traceparent", Values: []string{"01234"}},
	}
	httpHeaders := http.Header{}
	ToHeader(grpcHeaders, httpHeaders)

	require.Equal(t, http.Header{
		"X-Header":    []string{"a", "b", "c"},
		"Traceparent": []string{"01234"},
	}, httpHeaders)
	require.Equal(t, "01234", httpHeaders.Get("traceparent"))
}

func TestErrorf(t *testing.T) {
	code := 400
	errMsg := "this is an error"
	expectedHTTPResponse := &HTTPResponse{
		Code: int32(code),
		Body: []byte(errMsg),
	}
	err := Error(code, errMsg)
	stat, ok := status.FromError(err)
	require.True(t, ok)
	require.Equal(t, code, int(stat.Code()))
	require.Equal(t, errMsg, stat.Message())
	checkDetailAsHTTPResponse(t, expectedHTTPResponse, stat)
}

func TestErrorFromHTTPResponse(t *testing.T) {
	var code int32 = 400
	errMsg := "this is an error"
	headers := []*Header{{Key: "X-Header", Values: []string{"a", "b", "c"}}}
	resp := &HTTPResponse{
		Code:    code,
		Headers: headers,
		Body:    []byte(errMsg),
	}
	err := ErrorFromHTTPResponse(resp)
	require.Error(t, err)
	stat, ok := status.FromError(err)
	require.True(t, ok)
	require.Equal(t, code, int32(stat.Code()))
	require.Equal(t, errMsg, stat.Message())
	checkDetailAsHTTPResponse(t, resp, stat)
}

func TestHTTPResponseFromError(t *testing.T) {
	msgErr := "this is an error"
	testCases := map[string]struct {
		err                  error
		isGRPCError          bool
		isHTTPGRCPError      bool
		expectedHTTPResponse *HTTPResponse
	}{
		"no error cannot be parsed to an HTTPResponse": {
			err: nil,
		},
		"a random error cannot be parsed to an HTTPResponse": {
			err: errors.New(msgErr),
		},
		"a gRPC error built by gogo/status cannot be parsed to an HTTPResponse": {
			err: status.Error(codes.Internal, msgErr),
		},
		"a gRPC error built by grpc/status cannot be parsed to an HTTPResponse": {
			err: grpcstatus.Error(codes.Internal, msgErr),
		},
		"a gRPC error built by httpgrpc can be parsed to an HTTPResponse": {
			err:                  Error(400, msgErr),
			expectedHTTPResponse: &HTTPResponse{Code: 400, Body: []byte(msgErr)},
		},
		"a wrapped gRPC error built by httpgrpc can be parsed to an HTTPResponse": {
			err:                  fmt.Errorf("wrapped: %w", Error(400, msgErr)),
			expectedHTTPResponse: &HTTPResponse{Code: 400, Body: []byte(msgErr)},
		},
	}
	for testName, testData := range testCases {
		t.Run(testName, func(t *testing.T) {
			resp, ok := HTTPResponseFromError(testData.err)
			if testData.expectedHTTPResponse == nil {
				require.False(t, ok)
				require.Nil(t, resp)
			} else {
				require.True(t, ok)

			}
		})
	}
}

func checkDetailAsHTTPResponse(t *testing.T, httpResponse *HTTPResponse, stat *status.Status) {
	details := stat.Details()
	require.Len(t, details, 1)
	respDetails, ok := details[0].(*HTTPResponse)
	require.True(t, ok)
	require.NotNil(t, respDetails)
	require.Equal(t, httpResponse.Code, respDetails.Code)
	require.Equal(t, httpResponse.Headers, respDetails.Headers)
	require.Equal(t, httpResponse.Body, respDetails.Body)
}

func TestToHTTPRequest(t *testing.T) {
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "value")

	tests := map[string]struct {
		req          *HTTPRequest
		expectedErr  bool
		expectedHost string
		expectedPath string
		expectedQry  string
	}{
		"path with query": {
			req: &HTTPRequest{
				Method:  http.MethodPost,
				Url:     "/api/v1/query?query=up&time=1",
				Body:    []byte("body"),
				Headers: []*Header{{Key: "content-type", Values: []string{"text/plain"}}, {Key: "X-Multi", Values: []string{"a", "b"}}},
			},
			expectedPath: "/api/v1/query",
			expectedQry:  "query=up&time=1",
		},
		"absolute URL": {
			req:          &HTTPRequest{Method: http.MethodGet, Url: "http://example.com:8080/foo?x=1"},
			expectedHost: "example.com:8080",
			expectedPath: "/foo",
			expectedQry:  "x=1",
		},
		"empty method defaults to GET": {
			req:          &HTTPRequest{Url: "/foo"},
			expectedPath: "/foo",
		},
		"invalid URL": {
			req:         &HTTPRequest{Method: http.MethodGet, Url: "http://[::1"},
			expectedErr: true,
		},
		"invalid method": {
			req:         &HTTPRequest{Method: "BAD METHOD", Url: "/foo"},
			expectedErr: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			req, err := ToHTTPRequest(ctx, tc.req)
			if tc.expectedErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)

			expectedMethod := tc.req.Method
			if expectedMethod == "" {
				expectedMethod = http.MethodGet
			}
			require.Equal(t, expectedMethod, req.Method)
			require.Equal(t, tc.req.Url, req.RequestURI)
			require.Equal(t, tc.expectedHost, req.Host)
			require.Equal(t, tc.expectedPath, req.URL.Path)
			require.Equal(t, tc.expectedQry, req.URL.RawQuery)
			require.Equal(t, "value", req.Context().Value(ctxKey{}))

			expectedHeaders := http.Header{}
			ToHeader(tc.req.Headers, expectedHeaders)
			require.Equal(t, expectedHeaders, req.Header)

			require.Equal(t, int64(len(tc.req.Body)), req.ContentLength)
			body, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			require.Equal(t, string(tc.req.Body), string(body))
		})
	}
}

func BenchmarkToHTTPRequest(b *testing.B) {
	ctx := context.Background()
	req := &HTTPRequest{
		Method:  http.MethodPost,
		Url:     "/prometheus/api/v1/query_range?query=up&start=0&end=3600&step=60",
		Body:    []byte("query=up"),
		Headers: []*Header{{Key: "Content-Type", Values: []string{"application/x-www-form-urlencoded"}}},
	}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := ToHTTPRequest(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}
