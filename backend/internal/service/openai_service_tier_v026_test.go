package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// The v0.2.26 Chat bridge now emits response.incomplete for length truncation.
// Relaying that terminal must retain status/reason/usage and never promote it
// to completed while fixing OAuth's non-authoritative tier declaration.
func TestOpenAIServiceTierV026IncompleteRelay(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("passthrough=%t/stream=%t", passthrough, stream), func(t *testing.T) {
				body := `{"type":"response.incomplete","response":{"id":"resp_incomplete","object":"response","model":"gpt-5.5","status":"incomplete","service_tier":"default","incomplete_details":{"reason":"max_output_tokens"},"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"partial"}]}],"usage":{"input_tokens":100,"output_tokens":10}}}`
				wire := "data: " + body + "\n\ndata: [DONE]\n\n"
				resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(wire))}
				innerAccount, inner, innerRec := forwardServiceTierRelayFixture(t, AccountTypeOAuth, passthrough, stream, "priority", resp)
				outerAccount, outer, outerRec := forwardServiceTierRelayFixture(t, AccountTypeAPIKey, false, stream, "priority", innerRec.Result())
				require.Equal(t, "default", inner.UpstreamResponseServiceTier)
				require.Equal(t, "priority", ApplyOpenAIServiceTierBillingResolution(innerAccount, inner).Billing)
				require.Equal(t, "priority", ApplyOpenAIServiceTierBillingResolution(outerAccount, outer).Billing)
				require.Equal(t, inner.Usage, outer.Usage)
				require.Equal(t, 100, outer.Usage.InputTokens)
				require.Equal(t, 10, outer.Usage.OutputTokens)
				got := outerRec.Body.Bytes()
				prefix := ""
				if stream {
					frames := relayTierSSEData(t, string(got))
					require.Len(t, frames, 1)
					got = frames[0]
					prefix = "response."
					require.Equal(t, "response.incomplete", gjson.GetBytes(got, "type").String())
				}
				require.Equal(t, "incomplete", gjson.GetBytes(got, prefix+"status").String())
				require.Equal(t, "max_output_tokens", gjson.GetBytes(got, prefix+"incomplete_details.reason").String())
				require.Equal(t, "priority", gjson.GetBytes(got, prefix+"service_tier").String())
			})
		}
	}
}

// Preserve the user's Free Fast contract with the catalog's GPT-6.2 Astra
// rates as well as the existing custom-price and loopback fixture matrices.
func TestOpenAIServiceTierV026FreeFastAstraActualCharge(t *testing.T) {
	for _, freeFast := range []bool{false, true} {
		t.Run(fmt.Sprint(freeFast), func(t *testing.T) {
			logs := &openAIRecordUsageLogRepoStub{inserted: true}
			users := &openAIRecordUsageUserRepoStub{}
			svc := newOpenAIRecordUsageServiceForTest(logs, users, &openAIRecordUsageSubRepoStub{}, nil)
			groupID := int64(77)
			tier := "priority"
			key := &APIKey{ID: 1, GroupID: &groupID, Group: &Group{ID: groupID, Platform: PlatformOpenAI, Status: StatusActive, Hydrated: true, RateMultiplier: 1, FreeOpenAIFast: freeFast}}
			result := &OpenAIForwardResult{RequestID: "resp_free_fast_astra", Model: "gpt-6.2-astra", ServiceTier: &tier, UpstreamResponseServiceTier: "priority", Usage: OpenAIUsage{InputTokens: 88260, OutputTokens: 1253, CacheReadInputTokens: 85504}}
			require.NoError(t, svc.RecordUsage(context.Background(), &OpenAIRecordUsageInput{Result: result, APIKey: key, User: &User{ID: 2}, Account: &Account{ID: 3, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}}))
			require.NotNil(t, logs.lastLog)
			require.Equal(t, "priority", *logs.lastLog.ServiceTier)
			require.Equal(t, 2756, logs.lastLog.InputTokens)
			require.InDelta(t, 0.21273920, logs.lastLog.TotalCost, 1e-10)
			expected := 0.21273920
			if freeFast {
				expected = 0.10636960
			}
			require.InDelta(t, expected, logs.lastLog.ActualCost, 1e-10)
			require.Equal(t, 1, users.deductCalls)
			require.InDelta(t, expected, users.lastAmount, 1e-10)
		})
	}
}
