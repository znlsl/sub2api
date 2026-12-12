//go:build unit

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// Real client-side WebSocket; the upstream transport captures every frame.
// Turn gating prevents the fixture from emitting a response before its request.
func TestForwardedReasoningWSMultiTurn(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, model := range []string{"gpt-6.3-astra", "gpt-99-fixture"} {
		for _, kind := range []string{AccountTypeAPIKey, AccountTypeOAuth} {
			for _, passthrough := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/passthrough=%t", model, kind, passthrough), func(t *testing.T) {
					runForwardedReasoningWSTurns(t, model, kind, passthrough)
				})
			}
		}
	}
}

func runForwardedReasoningWSTurns(t *testing.T, model, kind string, passthrough bool) {
	t.Helper()
	efforts := []string{"max", "xhigh", "low", "", "max", "low"}
	upstream := &openAIWSTTFTModeConn{openAIWSCaptureConn: &openAIWSCaptureConn{}, requests: make(chan struct{}, 1), nextTurn: true}
	for i := range efforts {
		upstream.events = append(upstream.events, []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_effort_%d","model":%q,"usage":{"input_tokens":3,"output_tokens":2}}}`, i, model)))
	}
	dialer := &openAIWSSingleConnDialer{conn: upstream}
	cfg := &config.Config{}
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	cfg.Gateway.OpenAIWS.Enabled = true
	cfg.Gateway.OpenAIWS.OAuthEnabled = true
	cfg.Gateway.OpenAIWS.APIKeyEnabled = true
	cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 1
	cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 1
	cfg.Gateway.OpenAIWS.QueueLimitPerConn = 8
	cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3
	svc := &OpenAIGatewayService{cfg: cfg, httpUpstream: &httpUpstreamRecorder{}, cache: &stubGatewayCache{},
		openaiWSResolver: NewOpenAIWSProtocolResolver(cfg), toolCorrector: NewCodexToolCorrector()}
	extra := map[string]any{"responses_websockets_v2_enabled": true}
	if passthrough {
		cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
		cfg.Gateway.OpenAIWS.IngressModeDefault = OpenAIWSIngressModeCtxPool
		svc.openaiWSPassthroughDialer = dialer
		extra["openai_"+kind+"_responses_websockets_v2_mode"] = OpenAIWSIngressModePassthrough
	} else {
		pool := newOpenAIWSConnPool(cfg)
		pool.setClientDialerForTest(dialer)
		svc.openaiWSPool = pool
	}
	account := &Account{ID: 9601, Platform: PlatformOpenAI, Type: kind, Status: StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"api_key": "fixture-key", "access_token": "fixture-token", "chatgpt_account_id": "fixture-account"}, Extra: extra}
	type outcome struct {
		result *OpenAIForwardResult
		err    error
	}
	results := make(chan outcome, len(efforts))
	done := make(chan error, 1)
	hooks := &OpenAIWSIngressHooks{AfterTurn: func(_ int, result *OpenAIForwardResult, err error) { results <- outcome{result, err} }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			done <- err
			return
		}
		defer conn.CloseNow()
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = r
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		_, first, err := conn.Read(ctx)
		cancel()
		if err != nil {
			done <- err
			return
		}
		done <- svc.ProxyResponsesWebSocketFromClient(r.Context(), c, conn, account, "fixture-key", first, hooks)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	defer client.CloseNow()
	for i, effort := range efforts {
		request := map[string]any{"type": "response.create", "model": model, "input": "fixture"}
		if effort != "" {
			request["reasoning"] = map[string]any{"effort": effort}
		}
		if i >= 4 {
			request["reasoning"] = map[string]any{"effort": "medium"}
			request["input"] = []any{map[string]any{"type": "configuration_update", "reasoning": map[string]any{"effort": effort}}}
		}
		payload, err := json.Marshal(request)
		require.NoError(t, err)
		require.NoError(t, client.Write(ctx, coderws.MessageText, payload))
		for {
			_, event, err := client.Read(ctx)
			require.NoError(t, err)
			if gjson.GetBytes(event, "type").String() == "response.completed" {
				break
			}
		}
		select {
		case got := <-results:
			require.NoError(t, got.err)
			require.NotNil(t, got.result)
			upstream.mu.Lock()
			wire, err := json.Marshal(upstream.lastWrite)
			upstream.mu.Unlock()
			require.NoError(t, err)
			path := "reasoning.effort"
			if i >= 4 {
				path = "input.0.reasoning.effort"
			}
			require.Equal(t, effort, gjson.GetBytes(wire, path).String(), "turn %d actual outbound", i)
			recordForwardedReasoningUsage(t, got.result, account, effort, effort)
		case <-ctx.Done():
			t.Fatal("turn usage missing", ctx.Err())
		}
	}
	_ = client.Close(coderws.StatusNormalClosure, "done")
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("WS session failed to close")
	}
}
