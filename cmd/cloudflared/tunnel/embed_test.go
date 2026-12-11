package tunnel

import (
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cloudflare/cloudflared/cmd/cloudflared/flags"
	"github.com/cloudflare/cloudflared/connection"
)

func TestEmbeddedTunnelUsesUpstreamProtocolDefault(t *testing.T) {
	t.Parallel()
	log := zerolog.Nop()
	cfg := Config{Logger: &log, QuickServiceURL: defaultQuickService}
	ctx, err := cfg.buildContext(t.Context(), "cfembed-mem:test")
	require.NoError(t, err)
	assert.False(t, ctx.IsSet(flags.Protocol))
	assert.Equal(t, connection.AutoSelectFlag, ctx.String(flags.Protocol))
}
