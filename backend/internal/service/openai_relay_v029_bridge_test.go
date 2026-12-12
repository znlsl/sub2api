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

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// An input update survives native Responses forwarding but it is not a field
// of the converted Chat Completions protocol. Audit the actual outgoing shape,
// without rewriting the conversion itself to make the two logs agree.
func TestRelayV029BridgeEffort(t *testing.T) {
	for _, stream := range []bool{false, true} {
		body := []byte(fmt.Sprintf(`{"model":"gpt-6.3-astra","stream":%t,"reasoning":{"effort":"low"},"input":[{"type":"configuration_update","reasoning":{"effort":"max"}},{"type":"message","role":"user","content":"hi"}]}`, stream))
		t.Run(fmt.Sprintf("responses_to_chat/stream=%t", stream), func(t *testing.T) {
			capture := &httpUpstreamRecorder{resp: chatObservationResponse(t, stream, "gpt-6.3-astra", false, false, false)}
			svc := &OpenAIGatewayService{cfg: rawChatCompletionsTestConfig(), httpUpstream: capture}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
			result, err := svc.Forward(context.Background(), c, forceChatResponsesFallbackAccount(), body)
			require.NoError(t, err)
			require.NotNil(t, result)
			require.Equal(t, "/v1/chat/completions", capture.lastReq.URL.Path)
			require.False(t, gjson.GetBytes(capture.lastBody, "input").Exists())
			wire := gjson.GetBytes(capture.lastBody, "reasoning_effort").String()
			require.Equal(t, "low", wire, "retain upstream's unmodified Chat conversion")
			require.Equal(t, wire, optionalStringValue(result.ReasoningEffort))
		})
		t.Run(fmt.Sprintf("responses_shape_on_chat/stream=%t", stream), func(t *testing.T) {
			sse := "data: " + `{"type":"response.completed","response":{"id":"resp_test","model":"gpt-6.3-astra","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":3,"output_tokens":1}}}` + "\n\ndata: [DONE]\n\n"
			capture := &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(sse))}}
			svc := &OpenAIGatewayService{cfg: rawChatCompletionsTestConfig(), httpUpstream: capture}
			account := rawChatCompletionsTestAccount()
			account.Extra = map[string]any{"openai_responses_supported": true}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
			result, err := svc.ForwardAsChatCompletions(context.Background(), c, account, body, "", "")
			require.NoError(t, err)
			require.NotNil(t, result)
			require.Equal(t, "/v1/responses", capture.lastReq.URL.Path)
			require.Equal(t, "low", gjson.GetBytes(capture.lastBody, "reasoning.effort").String())
			wire := gjson.GetBytes(capture.lastBody, "input.0.reasoning.effort").String()
			require.Equal(t, "max", wire)
			require.Equal(t, wire, optionalStringValue(result.ReasoningEffort))
		})
	}
}
