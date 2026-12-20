package resilient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultRetryPolicyPermanentErrors(t *testing.T) {
	testCases := []struct {
		name string
		err  error
	}{
		{name: "too many redirects", err: &url.Error{Op: "Get", URL: "http://x", Err: errors.New("stopped after 10 redirects")}},
		{name: "unsupported scheme", err: &url.Error{Op: "Get", URL: "ftp://x", Err: errors.New(`unsupported protocol scheme "ftp"`)}},
		{name: "invalid header field", err: errors.New(`net/http: invalid header field name "a b"`)},
		{name: "unknown authority", err: &url.Error{Op: "Get", URL: "https://x", Err: x509.UnknownAuthorityError{}}},
		{
			name: "certificate verification",
			err:  &url.Error{Op: "Get", URL: "https://x", Err: &tls.CertificateVerificationError{Err: errors.New("bad cert")}},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			retry, err := DefaultRetryPolicy(context.Background(), nil, tc.err)
			assert.False(t, retry)
			assert.Same(t, tc.err, err)
		})
	}
}

func TestDefaultRetryPolicyTransientError(t *testing.T) {
	retry, err := DefaultRetryPolicy(context.Background(), nil, errors.New("connection reset by peer"))
	require.NoError(t, err)
	require.True(t, retry)
}

func TestDefaultRetryPolicyContextDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	retry, err := DefaultRetryPolicy(ctx, nil, errors.New("x"))
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, retry)
}

func TestDefaultRetryPolicyStatusCodes(t *testing.T) {
	testCases := []struct {
		name          string
		statusCode    int
		expectedRetry bool
	}{
		{name: "0", statusCode: 0, expectedRetry: true},
		{name: "200", statusCode: 200, expectedRetry: false},
		{name: "304", statusCode: 304, expectedRetry: false},
		{name: "400", statusCode: 400, expectedRetry: false},
		{name: "404", statusCode: 404, expectedRetry: false},
		{name: "429", statusCode: 429, expectedRetry: true},
		{name: "500", statusCode: 500, expectedRetry: true},
		{name: "501", statusCode: 501, expectedRetry: false},
		{name: "502", statusCode: 502, expectedRetry: true},
		{name: "503", statusCode: 503, expectedRetry: true},
		{name: "504", statusCode: 504, expectedRetry: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			retry, err := DefaultRetryPolicy(context.Background(), &http.Response{StatusCode: tc.statusCode}, nil)
			assert.NoError(t, err)
			assert.Equal(t, tc.expectedRetry, retry)
		})
	}
}

func TestErrorPropagatedRetryPolicy(t *testing.T) {
	testCases := []struct {
		name                string
		resp                *http.Response
		err                 error
		expectedRetry       bool
		expectedErrContains string
	}{
		{
			name:                "500",
			resp:                &http.Response{StatusCode: 500},
			expectedRetry:       true,
			expectedErrContains: "unexpected HTTP status 500",
		},
		{name: "200", resp: &http.Response{StatusCode: 200}, expectedRetry: false},
		{name: "transport error", err: errors.New("reset"), expectedRetry: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			retry, err := ErrorPropagatedRetryPolicy(context.Background(), tc.resp, tc.err)
			assert.Equal(t, tc.expectedRetry, retry)

			if tc.expectedErrContains != "" {
				assert.ErrorContains(t, err, tc.expectedErrContains)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
