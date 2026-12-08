//go:build unit

package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	pkghttputil "github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func newV028PoolServer(t *testing.T, upstream string, generic bool) (*OpenAIGatewayHandler, *disconnectHandlerRepo, *disconnectHandlerCache, *httptest.Server) {
	t.Helper()
	openAI, repo, cache, _ := newDisconnectHandler(t, upstream, "")
	repo.account.Credentials["model_mapping"] = map[string]any{"my-model": "gpt-5.5"}
	repo.account.Extra["openai_responses_supported"] = true
	repo.account.AccountGroups = []service.AccountGroup{{AccountID: 9901, GroupID: 41011}}
	fixture := newCompositePoolMessagesHarness(t, []*service.Account{&repo.account}, service.NewConcurrencyService(cache))
	fixture.group.AllowMessagesDispatch = true
	fixture.handler.openAIGatewayService = openAI.gatewayService
	fixture.handler.openAIHandler = openAI
	fixture.handler.concurrencyHelper = openAI.concurrencyHelper
	key := &service.APIKey{ID: 41012, UserID: 41013, GroupID: &fixture.group.ID, Group: fixture.group,
		Status: service.StatusActive, User: &service.User{ID: 41013, Status: service.StatusActive, Balance: 100, Concurrency: 4}}
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 41013, Concurrency: 4})
		platforms := []string{service.PlatformOpenAI}
		if generic {
			platforms = append(platforms, service.PlatformAnthropic)
		}
		ctx := context.WithValue(c.Request.Context(), ctxkey.Group, fixture.group)
		c.Request = c.Request.WithContext(service.WithCompositeCandidatePlatforms(ctx, platforms))
		c.Next()
	})
	if generic {
		router.POST("/v1/responses", fixture.handler.Responses)
		router.POST("/v1/chat/completions", fixture.handler.ChatCompletions)
		router.POST("/v1/messages", fixture.handler.Messages)
	} else {
		router.POST("/v1/responses", openAI.Responses)
		router.POST("/v1/chat/completions", openAI.ChatCompletions)
		router.POST("/v1/messages", openAI.Messages)
	}
	server := httptest.NewServer(pkghttputil.WithWriteTimeout(router, 0))
	t.Cleanup(server.Close)
	return openAI, repo, cache, server
}

// Both the OpenAI-family pool and the new cross-family handler must propagate
// force cancellation, refuse stale admissions, and leave graceful work intact.
func TestAccountDisconnectV028CompositeHTTP(t *testing.T) {
	for _, generic := range []bool{false, true} {
		for _, path := range []string{"/v1/responses", "/v1/chat/completions", "/v1/messages"} {
			for _, action := range []string{"disabled_before", "graceful", "force"} {
				t.Run(fmt.Sprintf("generic=%t/%s/%s", generic, path, action), func(t *testing.T) {
					started, stopped, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
					var once sync.Once
					unblock := func() { once.Do(func() { close(release) }) }
					var calls atomic.Int32
					upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if calls.Add(1) != 1 {
							t.Error("disabled account forwarded again")
							return
						}
						defer close(stopped)
						_, _ = io.Copy(io.Discard, r.Body)
						w.Header().Set("Content-Type", "text/event-stream")
						w.WriteHeader(200)
						w.(http.Flusher).Flush()
						close(started)
						select {
						case <-r.Context().Done():
							return
						case <-release:
						}
						_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\",\"output_index\":0,\"content_index\":0}\n\n")
						_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_v028\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-5.5\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"hello\"}]}],\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\ndata: [DONE]\n\n")
					}))
					defer upstream.Close()
					defer unblock()
					h, repo, cache, server := newV028PoolServer(t, upstream.URL, generic)
					defer h.gatewayService.DisconnectAccount(context.Background(), 9901, 0)
					if action == "disabled_before" {
						require.NoError(t, repo.SetSchedulable(context.Background(), 9901, false))
					}
					ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
					defer cancel()
					request := func() (*http.Response, []byte, error) {
						body := `{"model":"my-model","stream":true,"input":"hello","max_tokens":32,"messages":[{"role":"user","content":"hello"}]}`
						req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+path, strings.NewReader(body))
						if err != nil {
							return nil, nil, err
						}
						req.Header.Set("Content-Type", "application/json")
						res, err := server.Client().Do(req)
						if err != nil {
							return nil, nil, err
						}
						defer res.Body.Close()
						payload, err := io.ReadAll(res.Body)
						return res, payload, err
					}
					if action == "disabled_before" {
						res, _, err := request()
						require.NoError(t, err)
						require.GreaterOrEqual(t, res.StatusCode, 400)
						require.Zero(t, calls.Load())
						return
					}
					type outcome struct {
						status int
						body   []byte
						err    error
					}
					done := make(chan outcome, 1)
					go func() {
						res, body, err := request()
						status := 0
						if res != nil {
							status = res.StatusCode
						}
						done <- outcome{status, body, err}
					}()
					awaitDisconnectSignal(t, started, "pool upstream admission")
					if action == "force" {
						receipt, err := h.gatewayService.DisconnectAccount(context.Background(), 9901, time.Second)
						require.NoError(t, err)
						require.Equal(t, 1, receipt.CancellationRequested.HTTP)
						require.True(t, receipt.Drained, "%+v", receipt)
						awaitDisconnectSignal(t, stopped, "pool upstream cancelled")
					} else {
						require.NoError(t, repo.SetSchedulable(ctx, 9901, false))
						counts, err := cache.GetAccountConcurrencyBatch(ctx, []int64{9901})
						require.NoError(t, err)
						require.Equal(t, 1, counts[9901])
						unblock()
					}
					var got outcome
					select {
					case got = <-done:
					case <-ctx.Done():
						t.Fatal("pool request did not finish")
					}
					if action == "force" {
						require.Error(t, got.err)
					} else {
						require.NoError(t, got.err)
						require.Equal(t, 200, got.status)
						require.Contains(t, string(got.body), "hello")
					}
					require.NoError(t, ctx.Err())
					res, _, err := request()
					require.NoError(t, err)
					require.GreaterOrEqual(t, res.StatusCode, 400)
					require.Equal(t, int32(1), calls.Load())
					cache.assertReleasedOnce(t)
					receipt, err := h.gatewayService.DisconnectAccount(context.Background(), 9901, time.Second)
					require.NoError(t, err)
					require.True(t, receipt.Drained)
				})
			}
		}
	}
}

func TestAccountDisconnectV028QueuedWSTurn(t *testing.T) {
	for _, mode := range []string{service.OpenAIWSIngressModeCtxPool, service.OpenAIWSIngressModeDedicated, service.OpenAIWSIngressModePassthrough, service.OpenAIWSIngressModeHTTPBridge} {
		for _, force := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/force=%t", mode, force), func(t *testing.T) {
				var turns, userAttempts atomic.Int32
				var userFree atomic.Bool
				completed := `{"type":"response.completed","response":{"id":"resp_queue_v028","model":"gpt-5.1","output":[],"usage":{"input_tokens":2,"output_tokens":1}}}`
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if mode == service.OpenAIWSIngressModeHTTPBridge {
						_, _ = io.Copy(io.Discard, r.Body)
						turns.Add(1)
						w.Header().Set("Content-Type", "text/event-stream")
						_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", completed)
						return
					}
					conn, err := coderws.Accept(w, r, nil)
					if err != nil {
						return
					}
					defer conn.CloseNow()
					for {
						if _, _, err = conn.Read(r.Context()); err != nil {
							return
						}
						turns.Add(1)
						if err = conn.Write(r.Context(), coderws.MessageText, []byte(completed)); err != nil {
							return
						}
					}
				}))
				defer upstream.Close()
				h, repo, cache, server := newDisconnectHandler(t, upstream.URL, mode)
				cache.acquireUserSlotFn = func(ctx context.Context, _ int64, _ int, _ string) (bool, error) {
					return userAttempts.Add(1) == 1 || userFree.Load(), ctx.Err()
				}
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				client, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/openai/v1/responses", nil)
				require.NoError(t, err)
				defer client.CloseNow()
				frame := []byte(`{"type":"response.create","model":"gpt-5.1","input":"hello"}`)
				require.NoError(t, client.Write(ctx, coderws.MessageText, frame))
				_, _, err = client.Read(ctx)
				require.NoError(t, err)
				require.NoError(t, client.Write(ctx, coderws.MessageText, frame))
				require.Eventually(t, func() bool { return userAttempts.Load() > 1 }, time.Second, time.Millisecond)
				if force {
					receipt, err := h.gatewayService.DisconnectAccount(context.Background(), 9901, time.Second)
					require.NoError(t, err)
					require.True(t, receipt.Drained, "%+v", receipt)
				} else {
					require.NoError(t, repo.SetSchedulable(ctx, 9901, false))
					userFree.Store(true)
				}
				_, _, err = client.Read(ctx)
				require.Error(t, err)
				require.NoError(t, ctx.Err())
				require.Equal(t, int32(1), turns.Load())
				if !force {
					require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err))
				}
				require.Eventually(t, func() bool { cache.mu.Lock(); defer cache.mu.Unlock(); return cache.acquisitions == cache.releases }, time.Second, time.Millisecond)
				cache.assertReleasedOnce(t)
			})
		}
	}
}
