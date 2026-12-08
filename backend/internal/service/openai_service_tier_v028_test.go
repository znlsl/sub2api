package service

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// v0.2.28 accepts a JSON response mislabeled as SSE. Both hops must retain
// usage, return JSON and bill the actual tier rather than the OAuth placeholder.
func TestOpenAIServiceTierV028MislabeledJSON(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		for _, requested := range []string{"priority", "ultrafast", "flex", "default"} {
			t.Run(fmt.Sprintf("passthrough=%t/%s", passthrough, requested), func(t *testing.T) {
				resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(relayTierResponseBody("default")))}
				account, inner, rec := forwardServiceTierRelayFixture(t, AccountTypeOAuth, passthrough, false, requested, resp)
				require.Contains(t, rec.Header().Get("Content-Type"), "application/json")
				require.True(t, gjson.ValidBytes(rec.Body.Bytes()), rec.Body.String())
				require.Equal(t, "default", inner.UpstreamResponseServiceTier)
				outerAccount, outer, outerRec := forwardServiceTierRelayFixture(t, AccountTypeAPIKey, false, false, requested, rec.Result())
				require.Equal(t, inner.Usage, outer.Usage)
				require.Equal(t, 100, outer.Usage.InputTokens)
				require.Equal(t, 10, outer.Usage.OutputTokens)
				require.Equal(t, requested, ApplyOpenAIServiceTierBillingResolution(account, inner).Billing)
				require.Equal(t, requested, ApplyOpenAIServiceTierBillingResolution(outerAccount, outer).Billing)
				require.Equal(t, requested, gjson.GetBytes(outerRec.Body.Bytes(), "service_tier").String())
			})
		}
	}
}
