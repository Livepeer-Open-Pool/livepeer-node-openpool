package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func setRequired(t *testing.T) {
	t.Helper()
	for name, value := range map[string]string{
		"OPENPOOL_REGION_ID":        "us-east",
		"OPENPOOL_PUBLIC_URL":       "https://us-east.api.open-pool.com",
		"OPENPOOL_ORCHESTRATOR_URL": "https://orch.us-east.open-pool.com:8935",
		"OPENPOOL_POOL_SECRET":      "pool-secret",
		"OPENPOOL_SESSION_SECRET":   "a-session-signing-secret-of-enough-length",
		"OPENPOOL_ADMIN_EMAIL":      "ops@open-pool.com",
	} {
		t.Setenv(name, value)
	}
}

func TestFromEnvDefaults(t *testing.T) {
	setRequired(t)
	cfg, err := FromEnv()
	require.NoError(t, err)
	require.Equal(t, "us-east", cfg.RegionID)
	require.Equal(t, "us-east", cfg.RegionName, "the id stands in for a missing name")
	require.Equal(t, "http://127.0.0.1:7935", cfg.OrchestratorCLIURL)
	require.Equal(t, 42161, cfg.ChainID, "Arbitrum One")
	require.Equal(t, 12*time.Hour, cfg.SessionTTL)
	require.Equal(t, []string{"app.open-pool.com"}, cfg.SignInDomains)
	require.Equal(t, []string{"https://open-pool.com", "https://app.open-pool.com", "https://admin.open-pool.com"}, cfg.AllowedOrigins)
	require.False(t, cfg.MailConfigured())
}

func TestFromEnvReportsEveryProblemAtOnce(t *testing.T) {
	for _, name := range []string{"OPENPOOL_REGION_ID", "OPENPOOL_PUBLIC_URL", "OPENPOOL_ORCHESTRATOR_URL", "OPENPOOL_POOL_SECRET", "OPENPOOL_ADMIN_EMAIL"} {
		t.Setenv(name, "")
	}
	t.Setenv("OPENPOOL_SESSION_SECRET", "short")
	t.Setenv("OPENPOOL_CHAIN_ID", "arbitrum")
	t.Setenv("OPENPOOL_SESSION_TTL", "forever")
	_, err := FromEnv()
	require.Error(t, err)
	for _, want := range []string{
		"OPENPOOL_REGION_ID is required", "OPENPOOL_PUBLIC_URL is required", "OPENPOOL_ORCHESTRATOR_URL is required",
		"OPENPOOL_POOL_SECRET is required", "OPENPOOL_ADMIN_EMAIL is required",
		"OPENPOOL_SESSION_SECRET must be at least 32 characters", "OPENPOOL_CHAIN_ID must be a positive number",
		"OPENPOOL_SESSION_TTL must be a duration",
	} {
		require.ErrorContains(t, err, want)
	}
}

func TestSecretsCanComeFromFiles(t *testing.T) {
	setRequired(t)
	path := filepath.Join(t.TempDir(), "pool-secret")
	require.NoError(t, os.WriteFile(path, []byte("from-a-file\n"), 0o600))
	t.Setenv("OPENPOOL_POOL_SECRET", "")
	t.Setenv("OPENPOOL_POOL_SECRET_FILE", path)
	t.Setenv("OPENPOOL_RESEND_API_KEY", "re_123")
	t.Setenv("OPENPOOL_MAIL_FROM", "Open Pool <pool@open-pool.com>")
	t.Setenv("OPENPOOL_SIGN_IN_DOMAINS", "app.open-pool.com, localhost:5173")

	cfg, err := FromEnv()
	require.NoError(t, err)
	require.Equal(t, "from-a-file", cfg.PoolSecret)
	require.True(t, cfg.MailConfigured())
	require.Equal(t, []string{"app.open-pool.com", "localhost:5173"}, cfg.SignInDomains)

	t.Setenv("OPENPOOL_POOL_SECRET_FILE", filepath.Join(t.TempDir(), "missing"))
	_, err = FromEnv()
	require.ErrorContains(t, err, "OPENPOOL_POOL_SECRET_FILE")
}

func TestPayoutAndKafkaSettings(t *testing.T) {
	setRequired(t)
	cfg, err := FromEnv()
	require.NoError(t, err)
	require.False(t, cfg.PayoutsConfigured())
	require.Empty(t, cfg.KafkaBrokers)
	require.Equal(t, "openpool-us-east", cfg.KafkaGroup)
	require.Equal(t, 10*time.Minute, cfg.SettleDelay)
	require.Equal(t, 30*time.Second, cfg.PayoutInterval)
	require.Equal(t, 15*time.Second, cfg.ReconcileInterval)

	// An Ethereum node nothing uses is a mistake worth stopping for.
	t.Setenv("OPENPOOL_ETH_RPC_URL", "https://arb1.arbitrum.io/rpc")
	_, err = FromEnv()
	require.ErrorContains(t, err, "OPENPOOL_ETH_RPC_URL is set and nothing uses it")

	t.Setenv("OPENPOOL_PAYOUT_KEYSTORE", "/etc/openpool/payout.json")
	t.Setenv("OPENPOOL_PAYOUT_PASSWORD", "secret")
	t.Setenv("OPENPOOL_KAFKA_BROKERS", "kafka-1:9092, kafka-2:9092")
	t.Setenv("OPENPOOL_KAFKA_TOPIC", "orchestrator-events-us-east")
	cfg, err = FromEnv()
	require.NoError(t, err)
	require.True(t, cfg.PayoutsConfigured())
	require.Equal(t, []string{"kafka-1:9092", "kafka-2:9092"}, cfg.KafkaBrokers)
	require.Equal(t, "secret", cfg.PayoutPassword)
}

func TestAgentSettings(t *testing.T) {
	setRequired(t)
	cfg, err := FromEnv()
	require.NoError(t, err)
	require.False(t, cfg.AgentConfigured(), "without a tunnel image machines are not run by the agent")
	require.Equal(t, "tztcloud/openpool-agent:latest", cfg.AgentImage)
	require.Equal(t, "openpool-compose.key", cfg.ComposeKeyFile)

	const pinned = "tztcloud/livepeer-runner-tunnel@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	t.Setenv("OPENPOOL_TUNNEL_IMAGE", pinned)
	t.Setenv("OPENPOOL_AGENT_IMAGE", "registry.example.com/openpool-agent:1.2.0")
	cfg, err = FromEnv()
	require.NoError(t, err)
	require.True(t, cfg.AgentConfigured())
	require.Equal(t, pinned, cfg.TunnelImage)
	require.Equal(t, "registry.example.com/openpool-agent:1.2.0", cfg.AgentImage)

	t.Setenv("OPENPOOL_TUNNEL_IMAGE", "tztcloud/livepeer-runner-tunnel:latest")
	_, err = FromEnv()
	require.ErrorContains(t, err, "OPENPOOL_TUNNEL_IMAGE must be pinned by digest")

	t.Setenv("OPENPOOL_TUNNEL_IMAGE", "")
	t.Setenv("OPENPOOL_REGION_ID", "US East")
	_, err = FromEnv()
	require.ErrorContains(t, err, "OPENPOOL_REGION_ID must be lowercase letters, digits and dashes")
}

func TestThePotReadFromTheChain(t *testing.T) {
	setRequired(t)
	cfg, err := FromEnv()
	require.NoError(t, err)
	require.False(t, cfg.ChainPotConfigured(), "beside the go-livepeer fork the pot comes from its events")

	// The region's redemption wallet turns it on, and says what else it needs.
	t.Setenv("OPENPOOL_REDEMPTION_WALLET", "0x52cf000000000000000000000000000000005954")
	_, err = FromEnv()
	require.ErrorContains(t, err, "OPENPOOL_REDEMPTION_WALLET needs OPENPOOL_ETH_RPC_URL")
	require.ErrorContains(t, err, "OPENPOOL_REDEMPTION_WALLET needs OPENPOOL_ORCHESTRATOR_ADDRESS")

	// It needs an Ethereum node and no payout wallet.
	t.Setenv("OPENPOOL_ETH_RPC_URL", "https://arb1.arbitrum.io/rpc")
	t.Setenv("OPENPOOL_ORCHESTRATOR_ADDRESS", "0x526300000000000000000000000000000000b077")
	cfg, err = FromEnv()
	require.NoError(t, err)
	require.True(t, cfg.ChainPotConfigured())
	require.False(t, cfg.PayoutsConfigured())
	require.Equal(t, "0xD8E8328501E9645d16Cf49539efC04f734606ee4", cfg.ControllerAddress, "the Livepeer protocol on Arbitrum One")

	t.Setenv("OPENPOOL_ORCHESTRATOR_ADDRESS", "526300000000000000000000000000000000b077")
	_, err = FromEnv()
	require.ErrorContains(t, err, "OPENPOOL_ORCHESTRATOR_ADDRESS must be an Ethereum address")
	t.Setenv("OPENPOOL_ORCHESTRATOR_ADDRESS", "0x526300000000000000000000000000000000b077")

	// On any other chain the Controller has to be named.
	t.Setenv("OPENPOOL_CHAIN_ID", "1337")
	_, err = FromEnv()
	require.ErrorContains(t, err, "OPENPOOL_CONTROLLER_ADDRESS is required")
	t.Setenv("OPENPOOL_CONTROLLER_ADDRESS", "0x00000000000000000000000000000000000000c0")
	cfg, err = FromEnv()
	require.NoError(t, err)
	require.Equal(t, "0x00000000000000000000000000000000000000c0", cfg.ControllerAddress)

	// A payout keystore with no Ethereum node is still a mistake.
	t.Setenv("OPENPOOL_REDEMPTION_WALLET", "")
	t.Setenv("OPENPOOL_ETH_RPC_URL", "")
	t.Setenv("OPENPOOL_PAYOUT_KEYSTORE", "/etc/openpool/payout.json")
	_, err = FromEnv()
	require.ErrorContains(t, err, "OPENPOOL_PAYOUT_KEYSTORE needs OPENPOOL_ETH_RPC_URL")
}
