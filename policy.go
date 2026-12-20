package resilient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
)

// DefaultRetryPolicy retries connection errors (except ones that cannot succeed on retry, such as TLS verification
// failures, a request net/http can't send, such as one with no host, or a redirect CheckRedirect refused), 429s, and
// 5xx responses other than 501. It stops when the context is done.
func DefaultRetryPolicy(ctx context.Context, resp *http.Response, err error) (bool, error) {
	if ctx.Err() != nil {
		return false, ctx.Err()
	}

	return baseRetryPolicy(resp, err)
}

// ErrorPropagatedRetryPolicy behaves like DefaultRetryPolicy but, when retrying because of the status code, also
// returns an error describing it so the final RetryError carries the reason.
func ErrorPropagatedRetryPolicy(ctx context.Context, resp *http.Response, err error) (bool, error) {
	if ctx.Err() != nil {
		return false, ctx.Err()
	}

	retry, perr := baseRetryPolicy(resp, err)
	if retry && err == nil && resp != nil {
		return true, fmt.Errorf("unexpected HTTP status %d %s", resp.StatusCode, http.StatusText(resp.StatusCode))
	}

	return retry, perr
}

func baseRetryPolicy(resp *http.Response, err error) (bool, error) {
	if err != nil {
		if isPermanentError(err) {
			return false, err
		}

		return true, nil
	}

	if resp == nil {
		return true, nil
	}

	switch code := resp.StatusCode; {
	case code == 0, code == http.StatusTooManyRequests:
		return true, nil
	case code >= 500 && code != http.StatusNotImplemented:
		return true, nil
	}

	return false, nil
}

func isPermanentError(err error) bool {
	var (
		unknownAuthority x509.UnknownAuthorityError
		certVerification *tls.CertificateVerificationError
		refused          *redirectRefusedError
	)
	if errors.As(err, &unknownAuthority) || errors.As(err, &certVerification) || errors.As(err, &refused) ||
		errors.Is(err, ErrRedirectBlocked) ||
		errors.Is(err, ErrSSRFBlocked) || errors.Is(err, ErrBodyTooLarge) {
		return true
	}

	msg := err.Error()

	return redirectsErrorRe.MatchString(msg) ||
		schemeErrorRe.MatchString(msg) ||
		invalidHeaderErrorRe.MatchString(msg) ||
		invalidRequestErrorRe.MatchString(msg)
}
