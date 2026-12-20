package resilient

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBearerAuthUnresendable401RejectsToken(t *testing.T) {
	srv, seen := authServer(t, "new")
	src, _, fetches, _ := newTestTokenSource("old", "new")
	rt := BearerAuth(src)(http.DefaultTransport)

	for range 2 {
		req, err := http.NewRequest(http.MethodPost, srv.URL, io.MultiReader(strings.NewReader("once")))
		require.NoError(t, err)

		resp, err := rt.RoundTrip(req)
		require.NoError(t, err)
		resp.Body.Close()
	}

	auths, bodies := seen()

	require.Equal(t, []string{"Bearer old", "Bearer new"}, auths, "the second request should carry a fresh token")
	require.Equal(t, []string{"once", "once"}, bodies, "neither body is re-sent")
	require.EqualValues(t, 2, fetches.Load(), "fetches")
}
