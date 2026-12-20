package resilient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
)

// HTTPError is returned by DoJSON and JSON for a non-2xx response.
type HTTPError struct {
	Method string
	// URL is the request's URL, with any password redacted.
	URL string

	StatusCode int
	Status     string
	Header     http.Header
	// Body holds the first 64 KiB of the response body.
	Body []byte
}

// Error describes the request and the response status.
func (e *HTTPError) Error() string {
	return fmt.Sprintf("%s %s: %s", e.Method, e.URL, e.Status)
}

// JSON decodes the captured error body into v.
func (e *HTTPError) JSON(v any) error { return json.Unmarshal(e.Body, v) }

// NewJSONRequest creates a Request whose body is v encoded as JSON (no body when v is nil), with Content-Type and
// Accept set to application/json.
func NewJSONRequest(ctx context.Context, method, url string, v any) (*Request, error) {
	var body any

	if v != nil {
		b, err := json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("client: encoding request body: %w", err)
		}

		body = b
	}

	req, err := NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, err
	}

	if v != nil {
		req.Header.Set(HeaderContentType, "application/json")
	}

	req.Header.Set(HeaderAccept, "application/json")

	return req, nil
}

// DoJSON sends req and, for a 2xx response, decodes its JSON body into out (skipped when out is nil, for 204, or for an
// empty body). A non-2xx response yields an *HTTPError. The body is always closed; the response is returned so its
// headers can be read, alongside the error when there is one, except when no response arrived, or Do gave up on one
// for another reason (an error from req's own response handler, or retries exhausted on a non-2xx response without an
// ErrorHandler: see Do).
//
// The body is read as part of the attempt (see Request.SetResponseHandler), so a read that fails, such as a body cut
// off midway, is retried like a failed attempt, and out is restored to what it held before the failed read (a shallow
// copy: maps and pointers in it may keep partial data). When the last attempt's read fails, the error starts with
// "client: reading response:" and wraps the read error. A complete body that out can't hold (a syntax or type error,
// or anything but whitespace after the JSON value) is not retried: the error starts with "client: decoding response:" and wraps the decoder's. A response handler req already has runs first, and must leave the body unread. req is not modified.
//
//nolint:gocyclo
func (c *Client) DoJSON(req *Request, out any) (*http.Response, error) {
	var (
		herr      *HTTPError
		decodeErr error
		restore   func() // restores out to its value before the first run.
	)

	if v := reflect.ValueOf(out); out != nil && v.Kind() == reflect.Pointer && !v.IsNil() {
		orig := reflect.New(v.Elem().Type()).Elem()
		orig.Set(v.Elem())

		restore = func() { v.Elem().Set(orig) }
	}

	var (
		handled *http.Response // the response process last ran for.
		readErr error          // the error process returned for handled's body failing to arrive, or nil.
	)

	process := func(resp *http.Response) error {
		herr, decodeErr, handled, readErr = nil, nil, resp, nil
		if resp.Body == nil {
			resp.Body = http.NoBody
		}

		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))

			sent := req.Request
			if resp.Request != nil {
				sent = resp.Request
			}

			herr = &HTTPError{
				Method:     sent.Method,
				URL:        sent.URL.Redacted(),
				StatusCode: resp.StatusCode,
				Status:     resp.Status,
				Header:     resp.Header,
				Body:       body,
			}

			return nil
		}

		if out == nil || resp.StatusCode == http.StatusNoContent {
			return nil
		}

		if restore != nil {
			restore()
		}

		body := &readErrBody{r: resp.Body}
		dec := json.NewDecoder(body)

		err := dec.Decode(out)
		if err == nil {
			// The body must hold one value: only whitespace may follow it.
			if _, terr := dec.Token(); !errors.Is(terr, io.EOF) {
				err = errTrailingJSON
			}
		}

		if err != nil && !errors.Is(err, io.EOF) {
			if body.err != nil {
				// The body failed to arrive; retry it.
				readErr = fmt.Errorf("client: reading response: %w", body.err)
				return readErr
			}

			decodeErr = err
		}

		return nil
	}
	own := req.handler
	r := *req
	r.handler = func(resp *http.Response) error {
		if own != nil {
			if err := own(resp); err != nil {
				return err
			}
		}

		return process(resp)
	}

	resp, err := c.DoRequest(&r)
	if resp == nil && readErr != nil && errors.Is(err, readErr) {
		// Do drops (and closes) a response whose handler failed; give it back, so its headers can be read.
		resp = handled
	}

	if resp == nil {
		return nil, err
	}

	if resp.Body == nil { // an ErrorHandler's response may have none.
		resp.Body = http.NoBody
	}
	defer drainBody(resp.Body)

	if err == nil && resp != handled {
		// An ErrorHandler returned a response the handler never saw (e.g. the last 503 once retries ran out).
		err = process(resp)
	}

	switch {
	case err != nil:
		return resp, err
	case herr != nil:
		return resp, herr
	case decodeErr != nil:
		return resp, fmt.Errorf("client: decoding response: %w", decodeErr)
	}

	return resp, nil
}

// readErrBody records the error, other than [io.EOF], of a failed read, to tell a body that failed to arrive from one
// that isn't valid JSON.
type readErrBody struct {
	r   io.Reader
	err error
}

func (b *readErrBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && err != io.EOF {
		b.err = err
	}

	return n, err
}

// JSON sends in as a JSON request (no body if nil) to url and decodes a 2xx response into out; see DoJSON.
func (c *Client) JSON(ctx context.Context, method, url string, in, out any) (*http.Response, error) {
	req, err := NewJSONRequest(ctx, method, url, in)
	if err != nil {
		return nil, err
	}

	return c.DoJSON(req, out)
}
