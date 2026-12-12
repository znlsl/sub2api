//go:build unit

package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openaivideo"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// A normal client departure is not an operator abort. v0.2.30 moves the
// dispatched video turn onto a bounded billing drain: the account's force
// signal must still reach that request, even if the client cancelled first.
func TestRelayV030ForceVideoTurn(t *testing.T) {
	for _, clientFirst := range []bool{false, true} {
		name := "active"
		if clientFirst {
			name = "after_client_departure"
		}
		t.Run(name, func(t *testing.T) {
			const file = "file-00112233445566778899aaac"
			svc, repo, slots := disconnectService(t)
			svc.cfg.Gateway.CodexVideoReadBridgeEnabled = true
			svc.cfg.Gateway.StreamDataIntervalTimeout = 10
			client, cancel := context.WithCancel(context.Background())
			defer cancel()
			tracked, finish, err := svc.BeginAccountRequest(client, 1, AccountRequestHTTP, nil)
			require.NoError(t, err)
			defer finish()
			ctx := openaivideo.WithFile(tracked, file, testVideoMP4Bytes())
			body := testHostedVideoRequestJSON("gpt-5.4", file)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body)).WithContext(ctx)
			active := make(chan context.Context, 1)
			up := &scriptedVideoUpstream{handler: func(req *http.Request, _ []byte, _ int) (*http.Response, error) {
				switch req.URL.Path {
				case "/backend-api/files":
					return v030FixtureResponse(200, `{"status":"success","file_id":"file_local_video","upload_url":"https://upload.blob.core.windows.net/videos/clip.mp4?sig=fixture"}`), nil
				case "/videos/clip.mp4":
					return v030FixtureResponse(201, ""), nil
				case "/backend-api/files/file_local_video/uploaded":
					return v030FixtureResponse(200, `{"status":"success","download_url":"https://files.oaiusercontent.com/clip.mp4"}`), nil
				case "/backend-api/codex/responses":
					active <- req.Context()
					select {
					case <-req.Context().Done():
						return nil, req.Context().Err()
					case <-time.After(4 * time.Second):
						return nil, errors.New("operator signal did not reach detached inference")
					}
				}
				return nil, errors.New("unexpected upload or extra inference round")
			}}
			svc.httpUpstream = up
			slots.count.Store(1)
			done := make(chan error, 1)
			go func() {
				_, err := svc.Forward(ctx, c, newOAuthVideoAccount(1, nil), body)
				slots.count.Store(0)
				finish()
				done <- err
			}()
			var dispatched context.Context
			select {
			case dispatched = <-active:
			case err := <-done:
				t.Fatalf("video never reached inference: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("video inference not started")
			}
			repo.enabled.Store(false)
			require.ErrorIs(t, svc.CheckAccountScheduling(context.Background(), 1), ErrAccountSchedulingDisabled)
			if clientFirst {
				cancel()
			}
			require.NoError(t, dispatched.Err(), "ordinary disable or client departure must not abort the dispatched turn")
			result, err := svc.DisconnectAccount(context.Background(), 1, 2*time.Second)
			require.NoError(t, err)
			require.True(t, result.Drained)
			require.Equal(t, 1, result.CancellationRequested.HTTP)
			require.ErrorIs(t, dispatched.Err(), context.Canceled)
			require.ErrorIs(t, <-done, context.Canceled)
			require.Len(t, up.snapshot(), 4)
		})
	}
}

func v030FixtureResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}
}

// Check the new cacheable developer prefix and the active turn together.
// A Persistent marker must survive compression, not become an invented Max.
func TestRelayV030CacheablePrefixEffort(t *testing.T) {
	for _, tc := range []struct{ name, update, recorded string }{
		{"new_max", "max", "max"},
		{"persistent", "disabled", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acct := codexCompressionEnabledAccount()
			acct.Credentials = map[string]any{"access_token": "fixture", "chatgpt_account_id": "fixture"}
			acct.Concurrency = 1
			body := []byte(`{"model":"gpt-6.3-astra","stream":true,"reasoning":{"effort":"low"},"input":[{"type":"configuration_update","reasoning":{"effort":"` + tc.update + `"}},{"type":"message","role":"system","content":"fixed prefix"},{"type":"message","role":"user","content":"fixture"}]}`)
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(body))
			SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
			resp := v030FixtureResponse(200, "data: "+`{"type":"response.completed","response":{"id":"resp_030","model":"gpt-6.3-astra","status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":1}}}`+"\n\ndata: [DONE]\n\n")
			resp.Header.Set("Content-Type", "text/event-stream")
			transport := &httpUpstreamRecorder{resp: resp}
			svc := newServiceTierLoopbackGateway(t, "http://127.0.0.1")
			svc.httpUpstream = transport
			res, err := svc.Forward(context.Background(), c, acct, body)
			require.NoError(t, err)
			require.NotNil(t, res)
			require.Equal(t, "zstd", transport.lastReq.Header.Get("Content-Encoding"))
			wire := decodeZstd(t, transport.lastBody)
			require.Equal(t, "configuration_update", gjson.GetBytes(wire, "input.0.type").String())
			require.Equal(t, tc.update, gjson.GetBytes(wire, "input.0.reasoning.effort").String())
			require.Equal(t, "low", gjson.GetBytes(wire, "reasoning.effort").String())
			require.Equal(t, "developer", gjson.GetBytes(wire, "input.1.role").String())
			require.Contains(t, string(wire), "fixed prefix")
			require.Equal(t, tc.recorded, optionalStringValue(res.ReasoningEffort))
		})
	}
}
