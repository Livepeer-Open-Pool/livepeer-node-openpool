package edge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTheWebhookIsSentTheRegistrationWithThePoolSecret(t *testing.T) {
	var gotAuth, gotContentType string
	var gotBody map[string]any
	pool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		gotAuth, gotContentType = req.Header.Get("Authorization"), req.Header.Get("Content-Type")
		require.Equal(t, http.MethodPost, req.Method)
		require.NoError(t, json.NewDecoder(req.Body).Decode(&gotBody))
		_, _ = w.Write([]byte(`{"allow":true,"member_id":"mbr_01","payout_address":"0x00000000000000000000000000000000000000Aa","max_runners":4,"state":"probation"}`))
	}))
	defer pool.Close()
	admitter, err := NewWebhookAdmitter(pool.URL+"/v1/orchestrator/admit", "pool-secret", 0)
	require.NoError(t, err)

	resp, err := admitter.Admit(AdmissionRequest{
		Event: "register", OrchAddress: "0x1234", RemoteAddr: "203.0.113.7", Credential: "credential-1",
		Runner: AdmissionRunner{RunnerID: "runner_abc", Tunnel: true, Version: "1.4.2", Status: "ready", Mode: ModeSingleShot, App: "vllm/qwen", Capacity: 2},
	})

	require.NoError(t, err)
	require.Equal(t, &AdmissionResponse{Allow: true, MemberID: "mbr_01", PayoutAddress: "0x00000000000000000000000000000000000000Aa", MaxRunners: 4, State: StateProbation}, resp)
	require.Equal(t, "Bearer pool-secret", gotAuth)
	require.Equal(t, "application/json", gotContentType)
	// The body the contract documents, field for field.
	require.Equal(t, map[string]any{
		"event": "register", "orch_address": "0x1234", "remote_addr": "203.0.113.7", "credential": "credential-1",
		"runner": map[string]any{
			"runner_id": "runner_abc", "tunnel": true, "label": "", "version": "1.4.2", "metadata": "",
			"status": "ready", "mode": "single-shot", "app": "vllm/qwen", "capacity": float64(2),
		},
	}, gotBody)
}

func TestAWebhookThatDoesNotDecideIsAnError(t *testing.T) {
	cases := map[string]http.HandlerFunc{
		"an error status": func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "down", http.StatusInternalServerError) },
		"not JSON":        func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) },
		"a redirect":      func(w http.ResponseWriter, req *http.Request) { http.Redirect(w, req, "/elsewhere", http.StatusFound) },
		"too slow":        func(http.ResponseWriter, *http.Request) { time.Sleep(200 * time.Millisecond) },
	}
	for name, handler := range cases {
		t.Run(name, func(t *testing.T) {
			pool := httptest.NewServer(handler)
			defer pool.Close()
			admitter, err := NewWebhookAdmitter(pool.URL, "pool-secret", 50*time.Millisecond)
			require.NoError(t, err)
			_, err = admitter.Admit(AdmissionRequest{Credential: "credential-1"})
			require.Error(t, err)
			require.NotContains(t, err.Error(), "credential-1", "the credential stays out of errors, which are logged")
		})
	}
}

func TestAWebhookNeedsAnAddressAndTheSecret(t *testing.T) {
	for _, bad := range []string{"", "openpool:8090/admit", "ftp://pool/admit", "/v1/orchestrator/admit"} {
		_, err := NewWebhookAdmitter(bad, "pool-secret", 0)
		require.Error(t, err, bad)
	}
	_, err := NewWebhookAdmitter("http://openpool:8090/v1/orchestrator/admit", "", 0)
	require.ErrorContains(t, err, "pool secret")
}

func TestConfigFromEnv(t *testing.T) {
	set := func(t *testing.T, values map[string]string) {
		for _, name := range []string{"LISTEN", "RUNNER_LISTEN", "PUBLIC_URL", "ADMIT_URL", "POOL_SECRET", "POOL_SECRET_FILE", "ADMIT_TIMEOUT", "ORCH_ADDRESS", "HEARTBEAT_INTERVAL", "HEARTBEAT_TTL", "NODE_URL", "NODE_PUBLIC_URL", "BOOTSTRAP_SECRET", "BOOTSTRAP_SECRET_FILE", "RUNNER_URL", "NODE_METRICS_URL", "ADMIN_LISTEN", "KAFKA_BROKERS", "KAFKA_TOPIC", "KAFKA_USER", "KAFKA_PASSWORD"} {
			t.Setenv("OPENPOOL_EDGE_"+name, values[name])
		}
	}

	t.Run("the least it needs", func(t *testing.T) {
		set(t, map[string]string{
			"PUBLIC_URL": "https://orch.example/", "ADMIT_URL": "http://openpool:8090/v1/orchestrator/admit", "POOL_SECRET": "s3cret",
			"NODE_URL": "http://orchestrator:8935", "BOOTSTRAP_SECRET": "b00t", "RUNNER_URL": "http://edge:8946/",
		})
		cfg, err := ConfigFromEnv()
		require.NoError(t, err)
		require.Equal(t, Config{
			Listen: "127.0.0.1:8945", RunnerListen: "127.0.0.1:8946", AdminListen: "127.0.0.1:8947",
			PublicURL: "https://orch.example", AdmitURL: "http://openpool:8090/v1/orchestrator/admit", PoolSecret: "s3cret",
			AdmitTimeout: 5 * time.Second, HeartbeatInterval: 5 * time.Second, HeartbeatTTL: 20 * time.Second,
			NodeURL: "http://orchestrator:8935", BootstrapSecret: "b00t", RunnerURL: "http://edge:8946",
		}, cfg)
	})

	t.Run("a secret from a file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "pool_secret")
		require.NoError(t, os.WriteFile(path, []byte("from-a-file\n"), 0o600))
		set(t, map[string]string{
			"PUBLIC_URL": "https://orch.example", "ADMIT_URL": "http://openpool:8090/admit", "POOL_SECRET_FILE": path,
			"NODE_URL": "http://orchestrator:8935", "BOOTSTRAP_SECRET": "b00t", "RUNNER_URL": "http://edge:8946",
		})
		cfg, err := ConfigFromEnv()
		require.NoError(t, err)
		require.Equal(t, "from-a-file", cfg.PoolSecret)
	})

	t.Run("the node's bootstrap secret, which the node reads byte for byte", func(t *testing.T) {
		values := map[string]string{
			"PUBLIC_URL": "https://orch.example", "ADMIT_URL": "http://openpool:8090/admit", "POOL_SECRET": "s3cret",
			"NODE_URL": "http://node:8935", "NODE_PUBLIC_URL": "https://orch.example/", "RUNNER_URL": "http://edge:8946",
		}
		values["BOOTSTRAP_SECRET_FILE"] = filepath.Join(t.TempDir(), "bootstrap_secret")
		require.NoError(t, os.WriteFile(values["BOOTSTRAP_SECRET_FILE"], []byte("b00t"), 0o600))
		set(t, values)
		cfg, err := ConfigFromEnv()
		require.NoError(t, err)
		require.Equal(t, "b00t", cfg.BootstrapSecret)
		require.Equal(t, "https://orch.example", cfg.NodePublicURL)

		// Written with a newline, as echo and most editors write it, the file
		// is one secret to the node and another to the edge.
		require.NoError(t, os.WriteFile(values["BOOTSTRAP_SECRET_FILE"], []byte("b00t\n"), 0o600))
		_, err = ConfigFromEnv()
		require.ErrorContains(t, err, "OPENPOOL_EDGE_BOOTSTRAP_SECRET_FILE begins or ends with a space or a newline")
	})

	t.Run("everything wrong is said at once", func(t *testing.T) {
		set(t, map[string]string{
			"LISTEN": "0.0.0.0:9000", "RUNNER_LISTEN": "0.0.0.0:9000", "PUBLIC_URL": "orch.example", "ORCH_ADDRESS": "0x12",
			"ADMIT_TIMEOUT": "soon", "HEARTBEAT_INTERVAL": "30s", "HEARTBEAT_TTL": "10s",
		})
		_, err := ConfigFromEnv()
		require.Error(t, err)
		for _, part := range []string{
			"OPENPOOL_EDGE_PUBLIC_URL must be", "OPENPOOL_EDGE_ADMIT_URL is required", "OPENPOOL_EDGE_POOL_SECRET is required",
			"OPENPOOL_EDGE_NODE_URL is required", "OPENPOOL_EDGE_BOOTSTRAP_SECRET is required", "OPENPOOL_EDGE_RUNNER_URL is required",
			"OPENPOOL_EDGE_ADMIT_TIMEOUT must be", "OPENPOOL_EDGE_ORCH_ADDRESS must be", "HEARTBEAT_TTL must be longer", "must differ",
		} {
			require.ErrorContains(t, err, part)
		}
	})
}
