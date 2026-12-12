package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
)

// Standard /models remains the discovery contract, including media IDs. When
// a custom OpenAI relay omits capabilities, negotiate its Codex catalog too.
// Read raw metadata: the client-facing adapter synthesizes defaults and must
// never become the authority for a persisted capability snapshot.
func (s *AccountTestService) enrichCodexRelayModelCatalog(ctx context.Context, account *Account, catalog *UpstreamModelCatalog) error {
	if account == nil || !account.IsOpenAIApiKey() || isOfficialOpenAIModelsBaseURL(account.GetOpenAIFormatBaseURL()) {
		return nil
	}
	modelIDs := append(append([]string(nil), catalog.Models...), configuredUpstreamModelsForCapabilitySync(account)...)
	if !upstreamCatalogNeedsRegistry(capabilitySyncModelIDs(modelIDs), catalog.Metadata) {
		return nil
	}
	models, metadata, err := s.fetchCodexRelayModelCatalog(ctx, account)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// An optional protocol negotiation must not turn successful standard
		// discovery into an outage. Existing final completeness warnings stay
		// authoritative; retain the reason here even if registry enrichment wins.
		slog.Warn("upstream_codex_model_capabilities_unavailable", "account_id", account.ID,
			"status_code", upstreamModelSyncStatusCode(err), "error", err)
		return nil
	}
	catalog.Models = dedupeAndSortModelIDs(append(catalog.Models, models...))
	for modelID, fallback := range metadata {
		current := catalog.Metadata[modelID]
		merged, _ := mergeUpstreamModelMetadata(current, fallback)
		// Both documents belong to the same authenticated upstream. Keep any
		// explicit standard-list capability; fill only absent tool declarations.
		capabilities := make(map[string]json.RawMessage)
		applyCodexToolCapabilities(capabilities, current.CodexToolCapabilities, true)
		applyCodexToolCapabilities(capabilities, fallback.CodexToolCapabilities, false)
		if len(capabilities) > 0 {
			merged.CodexToolCapabilities = capabilities
		}
		catalog.Metadata[modelID] = merged
	}
	return nil
}

func (s *AccountTestService) fetchCodexRelayModelCatalog(ctx context.Context, account *Account) ([]string, map[string]UpstreamModelMetadata, error) {
	ctx, cancel := context.WithTimeout(ctx, codexModelsManifestRequestTimeout)
	defer cancel()
	req, err := buildOpenAIAPIKeyModelsRequest(ctx, account, s.validateUpstreamBaseURL)
	if err != nil {
		return nil, nil, err
	}
	version := CodexCanonicalClientVersion()
	if s.settingService != nil {
		version = s.settingService.GetOpenAICodexClientVersion(ctx)
	}
	query := req.URL.Query()
	query.Set("format", "codex")
	query.Set("client_version", version)
	req.URL.RawQuery = query.Encode()
	req.Header.Set("Version", version)
	body, err := s.readUpstreamModelsResponse(req, account)
	if err != nil {
		return nil, nil, err
	}
	models, metadata, err := extractUpstreamModelCatalog(body, false)
	if err != nil {
		return nil, nil, fmt.Errorf("parse upstream Codex model capabilities: %w", err)
	}
	if len(models) == 0 {
		return nil, nil, fmt.Errorf("upstream Codex model catalog is empty")
	}
	return models, metadata, nil
}
