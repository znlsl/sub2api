//go:build unit

package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// v0.2.26 rejects Sol tools on Chat-only accounts before an upstream request.
// Admission still excludes a disabled account and all acquired slots/registry
// entries must be released on both the capability-reject and success paths.
func TestAccountDisconnectV026ToolsFailoverPreservesAdmission(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("disabled=%t", disabled), func(t *testing.T) {
			var calls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Header.Get("Authorization") != "Bearer sk-backup" {
					t.Error("disabled or incompatible account reached upstream")
				}
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, solToolsTestResponse)
			}))
			defer upstream.Close()
			h, repo, cache, server := newDisconnectHandler(t, upstream.URL, "", disconnectHandlerOptions{backup: true})
			repo.account.Extra["openai_responses_supported"] = false
			repo.other.Extra = map[string]any{"openai_responses_supported": true}
			if disabled {
				require.NoError(t, repo.SetSchedulable(context.Background(), 9901, false))
			}
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			body := `{"model":"gpt-6.1-sol","input":"hello","stream":false,"tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}]}`
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/responses", strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			res, err := server.Client().Do(req)
			require.NoError(t, err)
			defer res.Body.Close()
			payload, err := io.ReadAll(res.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, res.StatusCode, string(payload))
			require.Contains(t, string(payload), "function_call")
			require.Equal(t, int32(1), calls.Load())
			require.Equal(t, !disabled, repo.schedulingEnabled.Load(), "capability mismatch must not alter operator state")
			require.Eventually(t, func() bool {
				cache.mu.Lock()
				defer cache.mu.Unlock()
				return cache.acquisitions > 0 && cache.acquisitions == cache.releases
			}, time.Second, time.Millisecond)
			cache.assertReleasedOnce(t)
			receipt, err := h.gatewayService.DisconnectAccount(ctx, 9901, time.Second)
			require.NoError(t, err)
			require.True(t, receipt.Drained, "%+v", receipt)
			require.Zero(t, receipt.CancellationRequested.HTTP, "completed capability rejection must not leave tracked work")
		})
	}
}
