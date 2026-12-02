package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	coderws "github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type v027ResetControlUpstream struct {
	*openAIResetRetryUpstream
	beforeFirst func()
}

func (u *v027ResetControlUpstream) Do(req *http.Request, proxy string, id int64, concurrency int) (*http.Response, error) {
	if len(u.requests) == 0 {
		u.beforeFirst()
	}
	return u.openAIResetRetryUpstream.Do(req, proxy, id, concurrency)
}

func (u *v027ResetControlUpstream) DoWithTLS(req *http.Request, proxy string, id int64, concurrency int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return u.Do(req, proxy, id, concurrency)
}

// A same-request reset retry may finish gracefully admitted work, but explicit
// account cancellation must veto the retry even when transport returns a reset.
func TestAccountDisconnectV027ResetRetryAndTier(t *testing.T) {
	for _, force := range []bool{false, true} {
		t.Run(fmt.Sprintf("force=%t", force), func(t *testing.T) {
			svc, repo, _ := disconnectService(t)
			ctx, finish, err := svc.BeginAccountRequest(context.Background(), 1, AccountRequestHTTP, nil)
			require.NoError(t, err)
			defer finish()
			wire := "data: {\"type\":\"response.completed\",\"response\":" + relayTierResponseBody("default") + "}\n\n"
			upstream := &v027ResetControlUpstream{openAIResetRetryUpstream: &openAIResetRetryUpstream{
				errors:    []error{syscall.ECONNRESET, nil},
				responses: []*http.Response{nil, openAIResetRetryStreamResponse("recovered", io.NopCloser(strings.NewReader(wire)))},
			}}
			upstream.beforeFirst = func() {
				if !force {
					require.NoError(t, repo.SetSchedulable(context.Background(), 1, false))
					return
				}
				receipt, stopErr := svc.DisconnectAccount(context.Background(), 1, 0)
				require.NoError(t, stopErr)
				require.False(t, receipt.Drained, "cancel request is not completion")
				require.Equal(t, 1, receipt.CancellationRequested.HTTP)
			}
			c, rec, body, _ := newOpenAIResetRetryForward(t, upstream, ctx)
			body, err = sjson.SetBytes(body, "service_tier", "priority")
			require.NoError(t, err)
			svc.httpUpstream = upstream
			account := newOpenAIResetRetryAccount()
			account.ID = 1
			result, forwardErr := svc.Forward(ctx, c, account, body)
			if force {
				require.Error(t, forwardErr)
				require.Len(t, upstream.requests, 1, "force disconnect must never replay a reset")
				require.ErrorIs(t, context.Cause(ctx), ErrAccountRequestsDisconnected)
				require.NotContains(t, rec.Body.String(), "response.completed")
			} else {
				require.NoError(t, forwardErr)
				require.Len(t, upstream.requests, 2, "keep upstream v0.2.27 recovery for the admitted request")
				require.Equal(t, upstream.bodies[0], upstream.bodies[1])
				require.NoError(t, ctx.Err())
				require.Equal(t, "default", result.UpstreamResponseServiceTier)
				require.Equal(t, "priority", ApplyOpenAIServiceTierBillingResolution(account, result).Billing)
				frames := relayTierSSEData(t, rec.Body.String())
				require.Len(t, frames, 1)
				require.Equal(t, "priority", gjson.GetBytes(frames[0], "response.service_tier").String())
			}
			require.ErrorIs(t, svc.CheckAccountScheduling(context.Background(), 1), ErrAccountSchedulingDisabled)
			finish()
			receipt, err := svc.DisconnectAccount(context.Background(), 1, time.Second)
			require.NoError(t, err)
			require.True(t, receipt.Drained, "%+v", receipt)
			require.Zero(t, receipt.CancellationRequested.HTTP)
		})
	}
}

// Exercise the exact merge boundary: privacy sanitization, Fast tier rewriting
// and model-catalog metadata rewriting must all survive on the same WS writer.
func TestOpenAIServiceTierV027WebSocketPrivacyAndETag(t *testing.T) {
	registry := newCodexModelsETagRegistry(4, time.Minute)
	now := time.Now()
	registry.record(27, []string{"upstream-etag"}, "served-etag", now)
	failed, err := sjson.Set(safetyReviewFailedFrame, "response.service_tier", "default")
	require.NoError(t, err)
	frames := []string{
		`{"type":"codex.response.metadata","headers":{"x-models-etag":"upstream-etag"}}`,
		failed,
	}
	serverDone := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, acceptErr := coderws.Accept(w, r, nil)
		if acceptErr != nil {
			serverDone <- acceptErr
			return
		}
		defer conn.CloseNow()
		writer := &openAIWSClientFrameConn{
			conn: conn, interTurnStarted: make(chan struct{}, 1),
			restoreServiceTier: func(payload []byte) []byte {
				return normalizeOpenAIResponseServiceTier(&Account{Platform: PlatformOpenAI, Type: AccountTypeOAuth}, "priority", payload)
			},
			rewriteModelsETag: func(payload []byte) []byte {
				return rewriteCodexResponseMetadataModelsETagWith(registry, 27, payload, now)
			},
		}
		for _, frame := range frames {
			if writeErr := writer.WriteFrame(r.Context(), coderws.MessageText, []byte(frame)); writeErr != nil {
				serverDone <- writeErr
				return
			}
		}
		serverDone <- nil
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	defer client.CloseNow()
	_, metadata, err := client.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "served-etag", gjson.GetBytes(metadata, "headers.x-models-etag").String())
	_, terminal, err := client.Read(ctx)
	require.NoError(t, err)
	requireSafetyReviewStripped(t, terminal)
	require.Equal(t, "priority", gjson.GetBytes(terminal, "response.service_tier").String())
	require.Equal(t, "default", gjson.Get(frames[1], "response.service_tier").String(), "raw upstream evidence must remain unchanged")
	require.NoError(t, <-serverDone)
}
