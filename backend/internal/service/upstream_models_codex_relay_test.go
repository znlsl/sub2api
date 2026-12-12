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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/stretchr/testify/require"
)

type codexRelayCatalogUpstream struct {
	do func(*http.Request) (*http.Response, error)
}

func (u codexRelayCatalogUpstream) Do(r *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	return u.do(r)
}
func (u codexRelayCatalogUpstream) DoWithTLS(r *http.Request, p string, id int64, n int, _ *tlsfingerprint.Profile) (*http.Response, error) {
	return u.Do(r, p, id, n)
}

func newCodexRelaySyncFixture(upstream HTTPUpstream) (*AccountTestService, *upstreamModelMetadataRepoStub) {
	repo := &upstreamModelMetadataRepoStub{}
	cfg := upstreamModelSyncTestConfig()
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	svc := &AccountTestService{accountRepo: repo, httpUpstream: upstream, cfg: cfg,
		modelMetadataRegistryAt: time.Now(), modelMetadataRegistry: map[string]modelsDevProvider{"unrelated": {ID: "unrelated", API: "https://unrelated.invalid/v1"}}}
	return svc, repo
}

func codexRelayTestAccount(base string) *Account {
	return &Account{ID: 101, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true,
		Credentials: map[string]any{"base_url": base, "api_key": "fixture-key"}}
}

// The model is intentionally unknown to the bundled model-name catalog.
const codexRelayFutureModel = "gpt-99-fixture"
const codexRelayRichManifest = `{"models":[{"slug":"gpt-99-fixture","default_reasoning_level":"high","supported_reasoning_levels":[{"effort":"low"},{"effort":"high"},{"effort":"persistent"}],"input_modalities":["text","image"],"context_window":256000,"max_context_window":512000,"supports_search_tool":true}]}`
const codexRelayStandardList = `{"object":"list","data":[{"id":"gpt-image-1","object":"model"},{"id":"gpt-99-fixture","object":"model"}]}`

func TestUpstreamCodexRelayCatalog(t *testing.T) {
	var served atomic.Value
	served.Store(codexRelayRichManifest)
	var mu sync.Mutex
	var calls []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-key" {
			t.Error("unexpected fixture authentication")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		calls = append(calls, r.URL.RequestURI())
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("format") == "codex" {
			_, _ = io.WriteString(w, served.Load().(string))
		} else {
			_, _ = io.WriteString(w, codexRelayStandardList)
		}
	}))
	defer server.Close()
	upstream := codexRelayCatalogUpstream{do: func(req *http.Request) (*http.Response, error) {
		require.True(t, strings.HasPrefix(req.URL.String(), server.URL+"/"), "no external test requests")
		return server.Client().Do(req)
	}}
	svc, repo := newCodexRelaySyncFixture(upstream)
	account := codexRelayTestAccount(server.URL)
	catalog, err := svc.SyncUpstreamModelCatalog(context.Background(), account)
	require.NoError(t, err)
	require.Empty(t, catalog.Warnings)
	require.ElementsMatch(t, []string{"gpt-image-1", codexRelayFutureModel}, catalog.Models, "keep standard-only media IDs")
	require.Equal(t, []string{"low", "high", "persistent"}, catalog.Metadata[codexRelayFutureModel].SupportedReasoningLevels)
	require.Equal(t, int64(512000), catalog.Metadata[codexRelayFutureModel].MaxContextWindow)
	require.Contains(t, repo.updates, UpstreamModelMetadataExtraKey)
	mu.Lock()
	firstCalls := append([]string(nil), calls...)
	mu.Unlock()
	require.Len(t, firstCalls, 2)
	require.Equal(t, "/v1/models", firstCalls[0], "ordinary discovery contract is unchanged")
	require.Contains(t, firstCalls[1], "format=codex")
	require.Contains(t, firstCalls[1], "client_version=")

	account.Credentials["model_mapping"] = map[string]any{"public-alias": codexRelayFutureModel}
	body, err := buildCodexModelsManifestForAccounts(PlatformOpenAI, []string{"public-alias"}, []Account{*account}, &Group{ID: 1, Platform: PlatformOpenAI}, nil, true)
	require.NoError(t, err)
	model := decodeCodexManifestModels(t, body)[0]
	require.Equal(t, "public-alias", model["slug"])
	require.Equal(t, "high", model["default_reasoning_level"])
	require.Equal(t, []string{"low", "high", "persistent"}, effortsFromManifestModel(t, model))
	require.Equal(t, true, model["supports_search_tool"])
	etag := CodexModelsManifestETag(body)

	// A third relay consumes the second relay's real generated catalog, not a template.
	served.Store(string(body))
	next, _ := newCodexRelaySyncFixture(upstream)
	third := codexRelayTestAccount(server.URL)
	nextCatalog, err := next.SyncUpstreamModelCatalog(context.Background(), third)
	require.NoError(t, err)
	require.Contains(t, nextCatalog.Models, "public-alias", "manifest-only IDs must be discovered too")
	require.Equal(t, []string{"low", "high", "persistent"}, nextCatalog.Metadata["public-alias"].SupportedReasoningLevels)

	// A later sync refreshes declarations and invalidates the generated catalog ETag.
	served.Store(strings.ReplaceAll(codexRelayRichManifest, `{"effort":"persistent"}`, `{"effort":"max"}`))
	_, err = svc.SyncUpstreamModelCatalog(context.Background(), account)
	require.NoError(t, err)
	updated, err := buildCodexModelsManifestForAccounts(PlatformOpenAI, []string{"public-alias"}, []Account{*account}, &Group{ID: 1, Platform: PlatformOpenAI}, nil, true)
	require.NoError(t, err)
	require.NotEqual(t, etag, CodexModelsManifestETag(updated))
	require.Equal(t, []string{"low", "high", "max"}, effortsFromManifestModel(t, decodeCodexManifestModels(t, updated)[0]))
}

func TestUpstreamCodexRelayNegotiationFailures(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404, 405, 422, 429, 500, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var calls []string
			upstream := codexRelayCatalogUpstream{do: func(req *http.Request) (*http.Response, error) {
				calls = append(calls, req.URL.RequestURI())
				code, body := 200, codexRelayStandardList
				if req.URL.Query().Get("format") == "codex" {
					code, body = status, `{"error":"fixture"}`
				}
				return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			}}
			svc, repo := newCodexRelaySyncFixture(upstream)
			account := codexRelayTestAccount("https://relay.invalid")
			account.SetUpstreamModelMetadataSnapshot(UpstreamModelMetadataSnapshot{Source: "upstream", Models: map[string]UpstreamModelMetadata{codexRelayFutureModel: {ID: codexRelayFutureModel, DisplayName: "saved snapshot"}}})
			catalog, err := svc.SyncUpstreamModelCatalog(context.Background(), account)
			require.NoError(t, err)
			require.Len(t, calls, 2)
			require.Empty(t, repo.updates, "failed capability discovery must not erase the snapshot")
			require.NotEmpty(t, catalog.Warnings, "missing capabilities must be explicit")
			require.Equal(t, UpstreamModelMetadataIncompleteCode, catalog.Warnings[len(catalog.Warnings)-1].Code)
			require.Equal(t, "saved snapshot", account.GetUpstreamModelMetadataSnapshot().Models[codexRelayFutureModel].DisplayName)
		})
	}
}

func TestUpstreamCodexRelaySourcePrecedence(t *testing.T) {
	var calls int
	upstream := codexRelayCatalogUpstream{do: func(req *http.Request) (*http.Response, error) {
		calls++
		body := `{"data":[{"id":"gpt-99-fixture","reasoning":false,"input_modalities":["text"],"context_window":64000}]}`
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	}}
	svc, _ := newCodexRelaySyncFixture(upstream)
	catalog, err := svc.SyncUpstreamModelCatalog(context.Background(), codexRelayTestAccount("https://relay.invalid"))
	require.NoError(t, err)
	require.Equal(t, 1, calls, "complete direct capabilities remain authoritative")
	require.NotNil(t, catalog.Metadata[codexRelayFutureModel].Reasoning)
	require.False(t, *catalog.Metadata[codexRelayFutureModel].Reasoning)
	_, err = json.Marshal(catalog)
	require.NoError(t, err)
}
func TestUpstreamCodexRelayInvalidDocuments(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"not_json", "upstream failure"}, {"empty_manifest", `{"models":[]}`},
		{"null_manifest", `{"models":null}`}, {"bad_entry", `{"models":[null]}`},
		{"missing_fields", `{"models":[{"slug":"gpt-99-fixture"}]}`},
		{"ignored_negotiation", codexRelayStandardList},
		{"oversize", strings.Repeat("x", 2049)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			count := 0
			upstream := codexRelayCatalogUpstream{do: func(req *http.Request) (*http.Response, error) {
				count++
				body := codexRelayStandardList
				if req.URL.Query().Get("format") == "codex" {
					body = tc.body
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			}}
			svc, repo := newCodexRelaySyncFixture(upstream)
			svc.cfg.Gateway.ModelsListReadMaxBytes = 2048
			catalog, err := svc.SyncUpstreamModelCatalog(context.Background(), codexRelayTestAccount("https://relay.invalid"))
			require.NoError(t, err)
			require.Equal(t, 2, count)
			require.Empty(t, repo.updates)
			require.NotEmpty(t, catalog.Warnings)
			require.Nil(t, catalog.Metadata[codexRelayFutureModel].Reasoning, "no guessed reasoning from names")
		})
	}
}

func TestUpstreamCodexRelayCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	upstream := codexRelayCatalogUpstream{do: func(req *http.Request) (*http.Response, error) {
		calls++
		if req.URL.Query().Get("format") == "codex" {
			cancel()
			return nil, req.Context().Err()
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(codexRelayStandardList))}, nil
	}}
	svc, repo := newCodexRelaySyncFixture(upstream)
	_, err := svc.SyncUpstreamModelCatalog(ctx, codexRelayTestAccount("https://relay.invalid"))
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, calls)
	require.Empty(t, repo.updates)
}

func TestUpstreamCodexRelayScope(t *testing.T) {
	for _, tc := range []struct{ name, platform, base string }{
		{"official_api", PlatformOpenAI, "https://api.openai.com/v1"},
		{"default_official_api", PlatformOpenAI, ""},
		{"other_platform", PlatformDeepseek, "https://deepseek.example/v1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var urls []string
			upstream := codexRelayCatalogUpstream{do: func(req *http.Request) (*http.Response, error) {
				urls = append(urls, req.URL.String())
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(codexRelayStandardList))}, nil
			}}
			svc, _ := newCodexRelaySyncFixture(upstream)
			account := codexRelayTestAccount(tc.base)
			account.Platform = tc.platform
			_, err := svc.SyncUpstreamModelCatalog(context.Background(), account)
			require.NoError(t, err)
			require.Len(t, urls, 1, "do not change official API or other providers' protocol")
			require.NotContains(t, urls[0], "format=codex")
		})
	}
}

func TestUpstreamCodexRelayPersistenceFailure(t *testing.T) {
	upstream := codexRelayCatalogUpstream{do: func(req *http.Request) (*http.Response, error) {
		body := codexRelayStandardList
		if req.URL.Query().Get("format") == "codex" {
			body = codexRelayRichManifest
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	}}
	svc, repo := newCodexRelaySyncFixture(upstream)
	repo.err = fmt.Errorf("fixture database failure")
	account := codexRelayTestAccount("https://relay.invalid")
	_, err := svc.SyncUpstreamModelCatalog(context.Background(), account)
	var syncErr *UpstreamModelSyncError
	require.ErrorAs(t, err, &syncErr)
	require.Equal(t, UpstreamModelSyncErrorInternal, syncErr.Kind)
	require.Nil(t, account.GetUpstreamModelMetadataSnapshot())
}

func TestUpstreamCodexRelayOrdinaryContract(t *testing.T) {
	account := codexRelayTestAccount("https://relay.invalid/proxy/v1")
	req, err := buildOpenAIAPIKeyModelsRequest(context.Background(), account, func(raw string) (string, error) { return raw, nil })
	require.NoError(t, err)
	require.Empty(t, req.URL.RawQuery, "the public model-list request builder remains ordinary")
	require.Empty(t, req.Header.Get("Version"))
	require.Equal(t, "/proxy/v1/models", req.URL.Path)
	raw, err := standardOpenAIModelsBody([]byte(codexRelayRichManifest), true)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "supported_reasoning_levels", "standard model lists stay minimal")
	// v0.2.30 publishes the window sizes but still omits Codex-only capabilities.
	require.JSONEq(t, `{"object":"list","data":[{
		"id":"gpt-99-fixture","object":"model","created":0,"owned_by":"openai",
		"context_window":256000,"max_context_window":512000
	}]}`, string(raw))
}

func TestUpstreamCodexRelayWindowOnlyListStillNeedsEfforts(t *testing.T) {
	ordinary, err := standardOpenAIModelsBody([]byte(codexRelayRichManifest), true)
	require.NoError(t, err)
	var formats []string
	upstream := codexRelayCatalogUpstream{do: func(req *http.Request) (*http.Response, error) {
		format := req.URL.Query().Get("format")
		formats = append(formats, format)
		body := string(ordinary)
		if format == "codex" {
			body = codexRelayRichManifest
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	}}
	svc, _ := newCodexRelaySyncFixture(upstream)
	account := codexRelayTestAccount("https://relay.invalid")
	catalog, err := svc.SyncUpstreamModelCatalog(context.Background(), account)
	require.NoError(t, err)
	require.Empty(t, catalog.Warnings)
	require.Equal(t, []string{"", "codex"}, formats)
	snapshot := account.GetUpstreamModelMetadataSnapshot()
	require.NotNil(t, snapshot)
	model := snapshot.Models[codexRelayFutureModel]
	require.Equal(t, int64(256000), model.ContextWindow)
	require.Equal(t, int64(512000), model.MaxContextWindow)
	require.Equal(t, []string{"low", "high", "persistent"}, model.SupportedReasoningLevels)
}
