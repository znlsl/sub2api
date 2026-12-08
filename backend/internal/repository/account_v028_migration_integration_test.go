//go:build integration

package repository

import (
	"context"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/stretchr/testify/require"
)

// The only new SQL migration expands two CHECK constraints. Exercise it from
// the previous provider set and then twice, in a rollback-only local transaction.
func TestAccountV028MonitorMigrationIsAdditiveAndIdempotent(t *testing.T) {
	tx := testTx(t)
	ctx := context.Background()
	sql, err := migrations.FS.ReadFile("243_ollama_cloud_channel_monitor_provider.sql")
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, `ALTER TABLE channel_monitors DROP CONSTRAINT IF EXISTS channel_monitors_provider_check;
ALTER TABLE channel_monitors ADD CONSTRAINT channel_monitors_provider_check CHECK(provider IN ('openai','anthropic','gemini','grok','antigravity','kimi','zhipu','deepseek','minimax','opencode_go'));
ALTER TABLE channel_monitor_request_templates DROP CONSTRAINT IF EXISTS channel_monitor_request_templates_provider_check;
ALTER TABLE channel_monitor_request_templates ADD CONSTRAINT channel_monitor_request_templates_provider_check CHECK(provider IN ('openai','anthropic','gemini','grok','antigravity','kimi','zhipu','deepseek','minimax','opencode_go'));`)
	require.NoError(t, err)
	type constraint struct {
		oid        int64
		definition string
		valid      bool
	}
	read := func(name string) constraint {
		var c constraint
		require.NoError(t, tx.QueryRowContext(ctx, "SELECT oid::bigint, pg_get_constraintdef(oid), convalidated FROM pg_constraint WHERE conname=$1", name).Scan(&c.oid, &c.definition, &c.valid))
		return c
	}
	names := []string{"channel_monitors_provider_check", "channel_monitor_request_templates_provider_check"}
	for _, name := range names {
		require.NotContains(t, read(name).definition, "ollama_cloud")
	}
	_, err = tx.ExecContext(ctx, string(sql))
	require.NoError(t, err)
	after := make(map[string]constraint)
	for _, name := range names {
		c := read(name)
		require.True(t, c.valid)
		require.True(t, strings.Contains(c.definition, "ollama_cloud"))
		require.Contains(t, c.definition, "openai")
		after[name] = c
	}
	_, err = tx.ExecContext(ctx, string(sql))
	require.NoError(t, err)
	for _, name := range names {
		require.Equal(t, after[name], read(name), "second application must not replace an already-expanded constraint")
	}
}
