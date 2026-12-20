package resilientotel

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedactURLSemconvKeys(t *testing.T) {
	u, err := url.Parse("https://bucket.s3.amazonaws.com/obj?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
		"&X-Amz-Credential=AKIA%2F20260101&X-Amz-Security-Token=STS&X-Amz-Signature=SIGV4" +
		"&AWSAccessKeyId=AKIA&Signature=S&sig=s&X-Goog-Signature=G&signature=lower&page=2")
	require.NoError(t, err)

	assert.Equal(t, "https://bucket.s3.amazonaws.com/obj?X-Amz-Algorithm=AWS4-HMAC-SHA256"+
		"&X-Amz-Credential=REDACTED&X-Amz-Security-Token=REDACTED&X-Amz-Signature=REDACTED"+
		"&AWSAccessKeyId=REDACTED&Signature=REDACTED&sig=REDACTED&X-Goog-Signature=REDACTED&signature=lower&page=2",
		redactURL(u))
}
