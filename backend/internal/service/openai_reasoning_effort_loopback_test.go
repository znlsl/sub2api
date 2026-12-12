//go:build unit

package service

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// Exercise RecordUsage rather than merely copying the forwarding metadata.
// Repositories capture persistence and billing effects without production writes.
func recordForwardedReasoningUsage(t *testing.T, result *OpenAIForwardResult, account *Account, requested, sent string) {
	t.Helper()
	logs := &openAIRecordUsageLogRepoStub{inserted: true}
	users := &openAIRecordUsageUserRepoStub{}
	svc := newOpenAIRecordUsageServiceForTest(logs, users, &openAIRecordUsageSubRepoStub{}, nil)
	svc.resolver = NewModelPricingResolver(nil, svc.billingService)
	groupID := int64(77)
	key := &APIKey{ID: 1020, GroupID: &groupID, Group: &Group{
		ID: groupID, Platform: PlatformOpenAI, Status: StatusActive, Hydrated: true, RateMultiplier: 1,
		ModelPricing: []ChannelModelPricing{{
			Models: []string{result.Model}, BillingMode: BillingModeToken,
			InputPrice: f64p(1e-6), OutputPrice: f64p(2e-6),
			ReasoningEffortMultipliers: map[string]float64{"max": 3, "xhigh": 2},
		}},
	}}
	require.NoError(t, svc.RecordUsage(context.Background(), &OpenAIRecordUsageInput{
		Result: result, Account: account, APIKey: key, User: &User{ID: 2020},
	}))
	require.Equal(t, 1, logs.calls)
	require.Equal(t, 1, users.deductCalls)
	require.Equal(t, requested, optionalStringValue(logs.lastLog.RequestedReasoningEffort))
	require.Equal(t, sent, optionalStringValue(logs.lastLog.ReasoningEffort))
	multiplier := map[string]float64{"max": 3, "xhigh": 2}[sent]
	if multiplier == 0 {
		multiplier = 1
	}
	standard := float64(result.Usage.InputTokens)*1e-6 + float64(result.Usage.OutputTokens)*2e-6
	require.InDelta(t, standard*multiplier, logs.lastLog.ActualCost, 1e-12)
	require.InDelta(t, logs.lastLog.ActualCost, users.lastAmount, 1e-12)
}

// Two real loopback HTTP hops: API-key relay -> OAuth gateway -> provider fixture.
// The last server captures the bytes it received; no provider is contacted.
func TestForwardedReasoningLoopbackBothHops(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, model := range []string{"gpt-6.3-astra", "gpt-99-fixture"} {
		for _, stream := range []bool{false, true} {
			for _, passthrough := range []bool{false, true} {
				for _, downgrade := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/stream=%t/passthrough=%t/downgrade=%t", model, stream, passthrough, downgrade), func(t *testing.T) {
						outbound := make(chan []byte, 1)
						provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							body, err := io.ReadAll(r.Body)
							if err != nil {
								http.Error(w, err.Error(), 400)
								return
							}
							outbound <- body
							w.Header().Set("Content-Type", "text/event-stream")
							_, _ = fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_effort_loopback\",\"model\":%q,\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}}\n\ndata: [DONE]\n\n", model)
						}))
						defer provider.Close()
						innerAccount := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Concurrency: 1,
							Credentials: map[string]any{"access_token": "fixture-token", "chatgpt_account_id": "fixture-account"},
							Extra:       map[string]any{"openai_responses_supported": true, "openai_passthrough": passthrough}}
						innerSvc := newServiceTierLoopbackGateway(t, provider.URL)
						type outcome struct {
							result *OpenAIForwardResult
							err    error
						}
						finished := make(chan outcome, 1)
						relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							body, err := io.ReadAll(r.Body)
							if err != nil {
								finished <- outcome{err: err}
								return
							}
							c, _ := gin.CreateTestContext(w)
							c.Request = r
							result, err := innerSvc.Forward(r.Context(), c, innerAccount, body)
							finished <- outcome{result, err}
						}))
						defer relay.Close()
						outerAccount := &Account{ID: 2, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Concurrency: 1,
							Credentials: map[string]any{"api_key": "fixture-key"}, Extra: map[string]any{"openai_responses_supported": true}}
						outerSvc := newServiceTierLoopbackGateway(t, relay.URL)
						original := []byte(fmt.Sprintf(`{"model":%q,"stream":%t,"input":"fixture","reasoning":{"effort":"max"}}`, model, stream))
						body := original
						want := "max"
						if downgrade {
							var err error
							body, _, err = ApplyOpenAIReasoningEffortPolicy(original, "xhigh", nil, ReasoningEffortOverLimitDowngrade)
							require.NoError(t, err)
							want = "xhigh"
						}
						c, _ := gin.CreateTestContext(httptest.NewRecorder())
						c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
						outer, err := outerSvc.Forward(context.Background(), c, outerAccount, body)
						require.NoError(t, err)
						// The handler retains the pre-policy request separately from Forward.
						outer.RequestedReasoningEffort = CanonicalRequestedReasoningEffort(original, model)
						select {
						case got := <-finished:
							require.NoError(t, got.err)
							recordForwardedReasoningUsage(t, got.result, innerAccount, want, want)
						case <-time.After(time.Second):
							t.Fatal("inner forwarding did not finish")
						}
						select {
						case received := <-outbound:
							require.Equal(t, model, gjson.GetBytes(received, "model").String())
							require.Equal(t, want, gjson.GetBytes(received, "reasoning.effort").String())
						case <-time.After(time.Second):
							t.Fatal("provider fixture received no request")
						}
						recordForwardedReasoningUsage(t, outer, outerAccount, "max", want)
					})
				}
			}
		}
	}
}
