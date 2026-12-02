//go:build unit

package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestAccountDisconnectV027BridgeLimitNotAccountFailure(t *testing.T) {
	for _, err := range []error{
		service.ErrAccountSchedulingDisabled,
		service.ErrAccountSchedulingCheckFailed,
		service.ErrResponsesWSBridgeHistoryLimit,
		fmt.Errorf("wrapped: %w", service.NewResponsesWSBridgeHistoryCloseError()),
	} {
		require.False(t, shouldReportOpenAIWSProxyAccountFailure(err), "%v", err)
	}
	require.True(t, shouldReportOpenAIWSProxyAccountFailure(errors.New("upstream failed")))
}

// Both count-token handlers must retain v0.2.27 selected-account moderation,
// refuse stale scheduler admissions, and finish the disconnect registry entry.
func TestAccountDisconnectV027CountTokensKeepsModeration(t *testing.T) {
	for _, path := range []string{"/v1/responses/input_tokens", "/v1/messages/count_tokens"} {
		for _, disabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/disabled=%t", path, disabled), func(t *testing.T) {
				var calls atomic.Int32
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					_, _ = w.Write([]byte(`{"input_tokens":2}`))
				}))
				defer upstream.Close()
				h, repo, _, _ := newDisconnectHandler(t, upstream.URL, "")
				repo.account.Credentials["base_url"] = "https://api.openai.com"
				if disabled {
					require.NoError(t, repo.SetSchedulable(context.Background(), 9901, false))
				}
				mod, coord := newDeferredModerationTestSuite(t, nil)
				h.contentModerationService = mod
				groupID := int64(7)
				key := &service.APIKey{ID: 11, GroupID: &groupID, User: &service.User{ID: 99, Status: service.StatusActive}, Group: &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive, AllowMessagesDispatch: true}}
				subject := middleware.AuthSubject{UserID: 99, Concurrency: 1}
				body := `{"model":"gpt-5.5","input":"risky-secret","messages":[{"role":"user","content":"risky-secret"}]}`
				rec := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(rec)
				c.Request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
				c.Set(string(middleware.ContextKeyAPIKey), key)
				c.Set(string(middleware.ContextKeyUser), subject)
				decision := runSecurityAudit(c, nil, coord, mod, key, subject, service.ContentModerationProtocolOpenAIResponses, "gpt-5.5", []byte(body), "http")
				require.NotNil(t, decision)
				require.True(t, decision.AllowNextStage)
				if path == "/v1/responses/input_tokens" {
					h.ResponsesInputTokens(c)
				} else {
					h.CountTokens(c)
				}
				expected := http.StatusForbidden
				if disabled {
					expected = http.StatusServiceUnavailable
				}
				require.Equal(t, expected, rec.Code, rec.Body.String())
				if !disabled {
					require.Contains(t, rec.Body.String(), "content_policy_violation")
				}
				require.Zero(t, calls.Load())
				receipt, err := h.gatewayService.DisconnectAccount(context.Background(), 9901, time.Second)
				require.NoError(t, err)
				require.True(t, receipt.Drained, "%+v", receipt)
				require.Zero(t, receipt.CancellationRequested.HTTP)
			})
		}
	}
}
