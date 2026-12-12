//go:build unit

package service

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// Match the two decisions independently: the v0.2.29 API-key billing option
// is not a reason to rewrite an API-key response or override a real flex tier.
func TestRelayV029TierSwitch(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, observed := range []string{"default", "flex"} {
			for _, requested := range []string{"priority", "ultrafast"} {
				t.Run(fmt.Sprintf("opt=%t/%s/%s", enabled, requested, observed), func(t *testing.T) {
					account := &Account{ID: 11, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Concurrency: 1,
						Credentials: map[string]any{"base_url": "https://relay.invalid/v1", "api_key": "fixture"},
						Extra:       map[string]any{OpenAIIgnoreDefaultServiceTierDowngradeExtraKey: enabled}}
					raw := fmt.Sprintf(`{"id":"resp_tier","model":"gpt-5.5","object":"response","status":"completed","service_tier":%q,"output":[],"usage":{"input_tokens":82497,"output_tokens":2176,"input_tokens_details":{"cached_tokens":81152}}}`, observed)
					upstream := &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(raw))}}
					svc := &OpenAIGatewayService{cfg: &config.Config{}, httpUpstream: upstream}
					body := []byte(fmt.Sprintf(`{"model":"gpt-5.5","input":"fixture","service_tier":%q}`, requested))
					rec := httptest.NewRecorder()
					c, _ := gin.CreateTestContext(rec)
					c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
					result, err := svc.Forward(context.Background(), c, account, body)
					require.NoError(t, err)
					require.Equal(t, requested, gjson.GetBytes(upstream.lastBody, "service_tier").String())
					require.Equal(t, observed, result.UpstreamResponseServiceTier)
					require.Equal(t, observed, gjson.GetBytes(rec.Body.Bytes(), "service_tier").String())
					want := observed
					if enabled && observed == "default" {
						want = requested
					}
					for _, free := range []bool{false, true} {
						clone := *result
						entry := recordServiceTierLoopbackUsage(t, &clone, account, 1, free)
						require.Equal(t, want, optionalStringValue(entry.ServiceTier))
						base := 1345*1e-6 + 81152*0.1e-6 + 2176*2e-6
						factor := map[string]float64{"flex": 0.5, "default": 1, "priority": 2, "ultrafast": 6}[want]
						require.InDelta(t, base*factor, entry.TotalCost, 1e-12)
						if free && want == "priority" {
							factor = 1
						}
						require.InDelta(t, base*factor, entry.ActualCost, 1e-12)
					}
				})
			}
		}
	}
}

// Verify bytes at the transport boundary, including the production-style zstd
// OAuth path. The model-specific compatibility converter is tested separately.
func TestRelayV029EffectiveEffort(t *testing.T) {
	for _, tc := range []struct{ name, model, top, update, cap, want string }{
		{"native", "gpt-6.3-astra", "max", "", "", "max"},
		{"update_to_max", "gpt-6.3-astra", "low", "max", "", "max"},
		{"update_to_low", "gpt-6.3-astra", "max", "low", "", "low"},
		{"persistent_capped", "gpt-6.3-astra", "low", "disabled", "high", "high"},
		{"unknown_model", "gpt-99-fixture", "medium", "max", "", "max"},
		{"explicit_legacy", "gpt-5.4", "max", "", "", "max"},
	} {
		for _, pass := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/pass=%t", tc.name, pass), func(t *testing.T) {
				account := codexCompressionEnabledAccount()
				account.Credentials = map[string]any{"access_token": "fixture", "chatgpt_account_id": "fixture"}
				account.Extra["openai_passthrough"] = pass
				account.Concurrency = 1
				input := `[{"type":"message","role":"user","content":"hi"}]`
				if tc.update != "" {
					input = fmt.Sprintf(`[{"type":"configuration_update","reasoning":{"effort":%q}},{"type":"message","role":"user","content":"hi"}]`, tc.update)
				}
				body := []byte(fmt.Sprintf(`{"model":%q,"stream":true,"instructions":"fixture","reasoning":{"effort":%q},"input":%s}`, tc.model, tc.top, input))
				sse := "data: " + fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_effort","model":%q,"status":"completed","output":[],"usage":{"input_tokens":3,"output_tokens":2}}}`, tc.model) + "\n\ndata: [DONE]\n\n"
				upstream := &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(sse))}}
				svc := &OpenAIGatewayService{cfg: &config.Config{}, httpUpstream: upstream, cache: &stubGatewayCache{}}
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
				SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
				ctx := WithOpenAIReasoningEffortPolicy(context.Background(), tc.cap, nil, ReasoningEffortOverLimitDowngrade)
				result, err := svc.Forward(ctx, c, account, body)
				require.NoError(t, err)
				require.NotNil(t, upstream.lastReq)
				require.Equal(t, "zstd", upstream.lastReq.Header.Get("Content-Encoding"))
				payload := decodeZstd(t, upstream.lastBody)
				wire := gjson.GetBytes(payload, "reasoning.effort").String()
				if tc.update != "" {
					wire = gjson.GetBytes(payload, `input.#(type=="configuration_update").reasoning.effort`).String()
				}
				require.Equal(t, tc.want, wire, "outbound bytes after policy and decompression")
				require.Equal(t, wire, optionalStringValue(result.ReasoningEffort), "usage must match the effort sent")
			})
		}
	}
}
