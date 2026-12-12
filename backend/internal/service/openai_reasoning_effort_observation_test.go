//go:build unit

package service

import (
	"context"
	"encoding/json"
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

// Record the outbound parameter, independently of built-in model names.
// The transport captures the real constructed request; no provider is called.
func TestForwardedReasoningMaxWireAndRecorded(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, model := range []string{"gpt-6.2-astra", "gpt-6.3-astra", "gpt-99-fixture"} {
		for _, kind := range []string{AccountTypeAPIKey, AccountTypeOAuth} {
			for _, stream := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/stream=%t", model, kind, stream), func(t *testing.T) {
					response := fmt.Sprintf(`{"id":"resp_fixture","model":%q,"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"fixture"}]}],"usage":{"input_tokens":1,"output_tokens":2}}`, model)
					contentType := "application/json"
					if stream || kind == AccountTypeOAuth {
						response = "data: {\"type\":\"response.completed\",\"response\":" + response + "}\n\ndata: [DONE]\n\n"
						contentType = "text/event-stream"
					}
					upstream := &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{contentType}}, Body: io.NopCloser(strings.NewReader(response))}}
					svc := &OpenAIGatewayService{cfg: &config.Config{}, httpUpstream: upstream}
					account := &Account{ID: 101, Platform: PlatformOpenAI, Type: kind, Status: StatusActive, Schedulable: true, Concurrency: 1,
						Credentials: map[string]any{"api_key": "fixture-key", "base_url": "https://relay.invalid/v1", "access_token": "fixture-oauth", "chatgpt_account_id": "fixture-account"}}
					yes := true
					account.SetUpstreamModelMetadataSnapshot(UpstreamModelMetadataSnapshot{Source: "upstream", Models: map[string]UpstreamModelMetadata{model: {ID: model, Reasoning: &yes, SupportedReasoningLevels: []string{"low", "max"}, DefaultReasoningLevel: "low", InputModalities: []string{"text"}, ContextWindow: 272000}}})
					body := []byte(fmt.Sprintf(`{"model":%q,"stream":%t,"instructions":"fixture","input":"fixture","reasoning":{"effort":"max"}}`, model, stream))
					c, _ := gin.CreateTestContext(httptest.NewRecorder())
					c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(string(body)))
					c.Request.Header.Set("User-Agent", "codex-tui/0.177.3")
					SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
					result, err := svc.Forward(context.Background(), c, account, body)
					require.NoError(t, err)
					require.NotNil(t, result)
					require.NotNil(t, upstream.lastReq)
					require.Equal(t, model, gjson.GetBytes(upstream.lastBody, "model").String())
					wire := gjson.GetBytes(upstream.lastBody, "reasoning.effort").String()
					require.Equal(t, "max", wire, "native Responses wire must be observed independently of usage metadata")
					require.NotNil(t, result.ReasoningEffort)
					expected := "max"
					require.Equal(t, expected, *result.ReasoningEffort)
					requested := CanonicalRequestedReasoningEffort(body, model)
					require.NotNil(t, requested)
					require.Equal(t, "max", *requested)
					t.Logf("OBSERVED model=%s kind=%s stream=%t request=max wire=%s recorded=%s upstream_metadata_advertises_max=true", model, kind, stream, wire, *result.ReasoningEffort)
				})
			}
		}
	}
}

func TestForwardedReasoningWSPassthroughMetadata(t *testing.T) {
	for _, model := range []string{"gpt-6.2-astra", "gpt-6.3-astra", "gpt-99-fixture"} {
		t.Run(model, func(t *testing.T) {
			body := []byte(fmt.Sprintf(`{"type":"response.create","model":%q,"reasoning":{"effort":"max"}}`, model))
			meta := newOpenAIWSPassthroughUsageMeta(model, body)
			meta.initFromFirstFrame(body, model)
			meta.captureRequestedReasoningEffort(body, model)
			require.NotNil(t, meta.reasoningEffort.Load())
			require.NotNil(t, meta.requestedReasoningEffort.Load())
			expected := "max"
			require.Equal(t, expected, *meta.reasoningEffort.Load())
			require.Equal(t, "max", *meta.requestedReasoningEffort.Load())
			require.Equal(t, "max", gjson.GetBytes(body, "reasoning.effort").String())
			t.Logf("OBSERVED WS_METADATA_ONLY model=%s requested=max recorded=%s; not a socket forwarding test", model, *meta.reasoningEffort.Load())
		})
	}
}

// All observation readers share value normalization; model-specific rewriting
// belongs to explicit protocol conversion, not to the usage data extractor.
func TestForwardedReasoningObservationFormats(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"nested max", `{"reasoning":{"effort":"max"}}`, "max"},
		{"flat max", `{"reasoning_effort":"MAX"}`, "max"},
		{"nested wins", `{"reasoning":{"effort":"max"},"reasoning_effort":"high"}`, "max"},
		{"xhigh alias", `{"reasoning":{"effort":" X-High "}}`, "xhigh"},
		{"none", `{"reasoning":{"effort":"none"}}`, "none"},
		{"minimal", `{"reasoning":{"effort":"minimal"}}`, "minimal"},
		{"unknown", `{"reasoning":{"effort":"not-a-real-effort"}}`, ""},
		{"missing", `{}`, ""},
		{"latest config max", `{"reasoning":{"effort":"medium"},"input":[{"type":"configuration_update","reasoning":{"effort":"low"}},{"type":"configuration_update","reasoning":{"effort":"max"}}]}`, "max"},
		{"latest config low", `{"reasoning":{"effort":"max"},"input":[{"type":"configuration_update","reasoning":{"effort":"max"}},{"type":"configuration_update","reasoning":{"effort":"low"}}]}`, "low"},
		{"trailing unknown ignored after recognized update", `{"reasoning":{"effort":"medium"},"input":[{"type":"configuration_update","reasoning":{"effort":"max"}},{"type":"configuration_update","reasoning":{"effort":"bogus"}}]}`, "max"},
		{"empty config ignored", `{"reasoning":{"effort":"max"},"input":[{"type":"configuration_update","reasoning":{"effort":""}}]}`, "max"},
		{"nested message is not config", `{"reasoning":{"effort":"low"},"input":[{"type":"message","content":"configuration_update","reasoning":{"effort":"max"}}]}`, "low"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.body)
			var decoded map[string]any
			require.NoError(t, json.Unmarshal(raw, &decoded))
			before, _ := json.Marshal(decoded)
			readers := map[string]*string{
				"body": extractOpenAIReasoningEffortFromBody(raw, "gpt-99-fixture"),
				"view": extractOpenAIReasoningEffortFromView(newOpenAIRequestView(raw), "gpt-99-fixture"),
				"map":  extractOpenAIReasoningEffort(decoded, "gpt-99-fixture"),
			}
			for name, got := range readers {
				if tc.want == "" {
					require.Nil(t, got, name)
				} else {
					require.NotNil(t, got, name)
					require.Equal(t, tc.want, *got, name)
				}
			}
			after, _ := json.Marshal(decoded)
			require.Equal(t, string(before), string(after), "observation must not mutate a request")
			require.Equal(t, tc.body, string(raw))
		})
	}
	for _, model := range []string{"gpt-6.3-astra", "gpt-99-fixture", "public-alias", "gpt-5.4"} {
		body := []byte(`{"reasoning":{"effort":"max"}}`)
		require.Equal(t, "max", *ExtractResponsesReasoningEffortFromBody(body, model))
		require.Equal(t, "max", *extractCCReasoningEffortFromBody(body, model))
		require.Equal(t, "max", *extractCCReasoningEffortFromBody([]byte(`{"reasoning_effort":"max"}`), model))
	}
}

func TestForwardedReasoningKeepsRealPolicyDowngrades(t *testing.T) {
	original := []byte(`{"model":"gpt-99-fixture","reasoning":{"effort":"max"}}`)
	out, changed, err := ApplyOpenAIReasoningEffortPolicy(original, "xhigh", nil, ReasoningEffortOverLimitDowngrade)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, "xhigh", gjson.GetBytes(out, "reasoning.effort").String())
	require.Equal(t, "max", *CanonicalRequestedReasoningEffort(original, "gpt-99-fixture"))
	require.Equal(t, "xhigh", *extractOpenAIReasoningEffortFromBody(out, "gpt-99-fixture"))
	_, _, err = ApplyOpenAIReasoningEffortPolicy(original, "high", nil, ReasoningEffortOverLimitDeny)
	require.True(t, IsReasoningEffortPolicyDenied(err))
}
