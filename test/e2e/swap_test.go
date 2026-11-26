package e2e

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/stretchr/testify/require"
)

// The region that runs in production, as it runs there: these images, and
// the compose files in testdata/fork-region, which are the ones on the host
// byte for byte.
const (
	forkOrchestratorImage = "tztcloud/go-livepeer:v0.9.3-957d26f9"
	forkPoolImage         = "tztcloud/openpool:0.2.0"
	forkTunnelImage       = "tztcloud/livepeer-runner-tunnel@sha256:6fd4a244820fe7a977490bda90485c780b166c1a64e0d7c6e7662eb0f22d7507"
)

// TestSwapRehearsal is the swap of docs/swap-runbook.md, done on this
// machine: a region running the go-livepeer fork's orchestrator, as the one
// in production does, with a member's machine serving through it, is moved
// to livepeer/node and the edge in place, and then moved back.
//
// What it is for is what the swap alone can show, and no other run does:
//
//   - the new pool service takes over the database the old one made, with
//     the operator's catalog and the member in it;
//   - `docker compose up -d --remove-orphans` from the new directory removes
//     the old orchestrator, whose router otherwise takes the orchestrator's
//     name, and gives the node the inner address it had;
//   - a member's machine comes back with the new tunnel, by the credential
//     it already has;
//   - going back is starting the old files: the old pool service opens the
//     database the new one has added to, and the old machine serves again.
//
// It runs with no chain, so no money moves in it. It needs the fork's
// images, which are in the registry while the fork runs in production; once
// the swap is done and the fork retired, this run has nothing left to
// rehearse and goes with it.
//
//	./e2e.sh swap        (or: OPENPOOL_E2E_SWAP=1 go test ./test/e2e -run TestSwapRehearsal -v -timeout 30m)
func TestSwapRehearsal(t *testing.T) {
	if os.Getenv("OPENPOOL_E2E_SWAP") == "" {
		t.Skip("set OPENPOOL_E2E_SWAP=1, or run ./e2e.sh swap, to rehearse the swap on this machine")
	}
	h := newHarness(t)
	root := h.repoRoot()
	const appName = "echo"

	h.step("fetching the images production runs, and building the ones that replace them")
	for _, image := range []string{forkOrchestratorImage, forkPoolImage, forkTunnelImage, regionEchoImage} {
		h.docker("pull", "-q", image)
	}
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile"), "-t", "openpool:e2e-region", root)
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile.edge"), "-t", "openpool-edge:e2e-region", root)
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile.runner-tunnel"), "-t", "openpool-tunnel:e2e-region", root)
	signed := h.startTraefik()

	// The secrets both arrangements read are the same files, as on the host.
	kept := map[string]string{
		"pool_secret":    "the-pool-secret-of-the-swap-rehearsal",
		"session_secret": "a-session-signing-secret-for-the-swap-rehearsal",
		"resend_api_key": "", // no key: the sign-in code goes to the log
	}
	names := map[string]string{
		"REGION_ID": "e2eswap", "REGION_NAME": "Swap rehearsal", "ORCH_HOST": regionOrchHost, "POOL_API_HOST": regionAPIHost,
		"TRAEFIK_NETWORK": regionTraefikNetwork, "ADMIN_EMAIL": regionAdminEmail, "KAFKA_TOPIC": "openpool-e2eswap", "REDPANDA_IMAGE": redpandaImage,
	}

	// --- the old arrangement, as it runs in production ---
	h.step("starting the region as it runs today: the go-livepeer fork's orchestrator and the pool service of that day")
	oldSecrets := map[string]string{"orch_secret": "an-orch-secret-no-runner-uses", "orch_eth_password": "", "payout_keystore": "{}", "payout_password": ""}
	for name, content := range kept {
		oldSecrets[name] = content
	}
	oldEnv := `MARKETING_SITE_HOST=open-pool.com
MEMBER_SITE_HOST=app.open-pool.com
ADMIN_SITE_HOST=admin.open-pool.com
TRAEFIK_ENTRYPOINT=websecure
TRAEFIK_CERTRESOLVER=letsencrypt
MAIL_FROM=Open Pool <pool@open-pool.test>
RESEND_BASE_URL=
SECRETS_DIR=./secrets
ETH_RPC_URL=
ORCH_ETH_ADDRESS=0x0000000000000000000000000000000000000001
AGENT_IMAGE=tztcloud/openpool-agent:0.1.0
INNER_SUBNET=172.31.252.0/24
ORCH_INNER_IP=172.31.252.10
ORCHESTRATOR_IMAGE=` + forkOrchestratorImage + `
OPENPOOL_IMAGE=` + forkPoolImage + `
TUNNEL_IMAGE=` + forkTunnelImage + "\n"
	for name, value := range names {
		oldEnv += name + "=" + value + "\n"
	}
	fork := filepath.Join(root, "test/e2e/testdata/fork-region")
	before := h.newComposeDir("eu-central", []string{filepath.Join(fork, "docker-compose.yml"), filepath.Join(fork, "offchain.override.yml")}, oldEnv, oldSecrets)
	require.NoError(t, os.MkdirAll(filepath.Join(before.dir, "secrets", "orch_keystore"), 0o755))
	before.keepLogs("before", "orchestrator", "openpool")
	t.Cleanup(func() { _ = before.command("down", "--volumes", "--remove-orphans").Run() })
	before.run("up", "-d")
	pool := &poolClient{t: t, base: "https://" + regionAPIHost + "/v1"}
	h.eventually("the old pool service, by its name", 3*time.Minute, func() bool { return h.status("https://"+regionAPIHost+"/healthz") == 200 })

	h.step("the operator sets the pool up, a member joins, and the machine serves through the old orchestrator")
	admin := h.operatorSignIn(pool, func() string { return before.logs("openpool") })
	pool.call("PUT", "/admin/settings", admin, map[string]any{"test_interval_seconds": 30}, nil)
	var gpu, app struct{ ID string }
	pool.call("POST", "/admin/gpus", admin, map[string]any{"name": "NVIDIA GeForce RTX 4090", "vram_mb": 24564}, &gpu)
	pool.call("POST", "/admin/apps", admin, map[string]any{
		"name": appName, "mode": "single-shot", "price": map[string]string{"price": "0.02", "unit": "hour"}, "required_version": "1.0.0",
		"container":     map[string]any{"image": "mendhak/http-https-echo@sha256:" + strings.Repeat("0123456789abcdef", 4), "port": 8080, "health_path": "/", "no_gpu": true},
		"eligible_gpus": []string{gpu.ID}, "default_capacity": 2, "max_capacity": 2,
		"test":        map[string]any{"method": "GET", "path": "/are-you-there", "expect_status": 200, "expect_contains": []string{"/are-you-there"}, "timeout_ms": 10000},
		"description": "Answers with what it was asked.",
	}, &app)
	pool.call("POST", "/admin/terms", admin, map[string]string{"scope": "global", "body": "Be good."}, nil)
	member, err := crypto.GenerateKey()
	require.NoError(t, err)
	memberToken := pool.walletSignIn(member, "app.open-pool.com")
	draft := map[string]any{"display_name": "Alice", "machines": []map[string]any{{"label": "box-1", "gpus": []map[string]any{{"gpu_id": gpu.ID, "count": 1}}}}}
	var toSign struct{ Message string }
	pool.call("POST", "/applications/message", memberToken, draft, &toSign)
	draft["signature"] = personalSign(t, member, toSign.Message)
	var application struct{ ID string }
	pool.call("POST", "/applications", memberToken, draft, &application)
	pool.call("POST", "/admin/applications/"+application.ID+"/approve", admin, map[string]any{
		"machines": []map[string]any{{"machine": 0, "assignments": []map[string]any{{"app_id": app.ID}}}},
	}, nil)
	var machines struct{ Machines []struct{ ID string } }
	pool.call("GET", "/me/machines", memberToken, nil, &machines)
	var credential struct{ Secret string }
	pool.call("POST", "/me/machines/"+machines.Machines[0].ID+"/credential", memberToken, nil, &credential)
	// The old tunnel does not check the orchestrator's certificate, which is
	// the orchestrator's own: Traefik passes the connection through to it.
	h.memberMachine(forkTunnelImage, signed.caFile, credential.Secret, appName)
	oldRunner := h.activeRunner(pool, memberToken)
	h.logf("before the swap: runner %s serves through the go-livepeer orchestrator", oldRunner)

	// --- the swap, as docs/swap-runbook.md has it ---
	h.step("the swap: backing up, and counting the old orchestrator's unredeemed tickets")
	project := "openpool-e2eswap"
	backups := filepath.Join(h.dir, "before-swap")
	require.NoError(t, os.MkdirAll(backups, 0o777))
	require.NoError(t, os.Chmod(backups, 0o777)) //nolint:gosec // written by a container's user
	h.docker("run", "--rm", "-v", project+"_openpool:/data", "-v", backups+":/out", "alpine", "sh", "-c",
		`apk add -q sqlite && sqlite3 /data/openpool.db ".backup /out/before-swap.db" && cp /data/openpool-compose.key /out/`)
	members := h.dockerOutput("run", "--rm", "-v", backups+":/out", "alpine", "sh", "-c", `apk add -q sqlite && sqlite3 /out/before-swap.db "select count(*) from members"`)
	require.Equal(t, "1", members, "the backup holds the pool's books")
	tickets := h.dockerOutput("run", "--rm", "-v", project+"_orchestrator:/data", "alpine", "sh", "-c",
		`apk add -q sqlite && f="$(find /data -name lpdb.sqlite3 | head -1)" && if [ -n "$f" ]; then sqlite3 "$f" "SELECT count(*) FROM ticketQueue WHERE redeemedAt IS NULL AND txHash IS NULL"; else echo "no database"; fi`)
	h.logf("the old orchestrator's unredeemed tickets: %s", tickets)

	h.step("the swap: starting the new files from their own directory, removing what they replace")
	example, err := os.ReadFile(filepath.Join(root, "deploy/region/.env.example"))
	require.NoError(t, err)
	newValues := map[string]string{
		"EDGE_IMAGE": "openpool-edge:e2e-region", "OPENPOOL_IMAGE": "openpool:e2e-region",
		"TUNNEL_IMAGE": "tztcloud/livepeer-runner-tunnel@sha256:" + strings.Repeat("0123456789abcdef", 4),
	}
	for name, value := range names {
		newValues[name] = value
	}
	// The inner network is the old region's, kept: the node takes the address the old orchestrator had.
	newEnv := h.fillEnv(string(example), newValues) + "\nINNER_SUBNET=172.31.252.0/24\nNODE_INNER_IP=172.31.252.10\nEDGE_INNER_IP=172.31.252.11\n"
	newSecrets := map[string]string{"bootstrap_secret": "the-bootstrap-secret-of-the-swap-rehearsal"}
	for name, content := range kept {
		newSecrets[name] = content
	}
	after := h.newComposeDir("eu-central-node", []string{filepath.Join(root, "deploy/region/docker-compose.yml"), filepath.Join(root, "deploy/region/offchain.override.yml")}, newEnv, newSecrets)
	after.keepLogs("after", "node", "edge", "openpool")
	t.Cleanup(func() { _ = after.command("down", "--volumes", "--remove-orphans").Run() })
	after.run("up", "-d", "--remove-orphans")

	h.step("the swap: the runbook's checks")
	h.eventually("redpanda, the node, the edge and the pool service to be healthy", 3*time.Minute, func() bool { return after.healthy() == 4 })
	require.Error(t, exec.Command("docker", "inspect", project+"-orchestrator-1").Run(), "the old orchestrator's container is still there, and its router takes the orchestrator's name")
	h.eventually("the edge to be registered with the node", time.Minute, func() bool { return strings.Contains(after.logs("edge"), "registered with the node") })
	// With the certificate Traefik has for the name: the old orchestrator's own would be refused here.
	h.eventually("the node, by the orchestrator's name", time.Minute, func() bool { return h.status("https://"+regionOrchHost+"/discovery") == 200 })

	// The books are the ones the old service kept.
	var apps struct{ Apps []struct{ ID, Name string } }
	pool.call("GET", "/admin/apps", admin, nil, &apps)
	require.Len(t, apps.Apps, 1, "the operator's catalog came through the swap, and so did the operator's session")
	require.Equal(t, appName, apps.Apps[0].Name)
	pool.call("GET", "/me/machines", memberToken, nil, &machines)
	require.Len(t, machines.Machines, 1, "the member and the machine came through the swap")

	// The member's agent replaces the tunnel when the pool service names a
	// new image. Here that is done by hand: the same credential, the new
	// tunnel, which checks the certificate the orchestrator's name now has.
	h.step("the swap: the member's machine comes back with the new tunnel")
	h.memberMachine("openpool-tunnel:e2e-region", signed.caFile, credential.Secret, appName)
	newRunner := h.activeRunner(pool, memberToken, oldRunner)
	appURL := "https://" + regionOrchHost + "/apps/" + newRunner + "/app"
	h.eventually("the node to advertise the runner", time.Minute, func() bool {
		res, err := http.Get("https://" + regionOrchHost + "/discovery")
		if err != nil {
			return false
		}
		defer res.Body.Close()
		listed, _ := io.ReadAll(res.Body)
		return strings.Contains(string(listed), `"`+appURL+`"`)
	})
	res, err := http.Post(appURL+"/hello", "application/json", strings.NewReader(`{"prompt":"after the swap"}`))
	require.NoError(t, err)
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode, string(body))
	var answer struct {
		JSON map[string]string `json:"json"`
	}
	require.NoError(t, json.Unmarshal(body, &answer), string(body))
	require.Equal(t, "after the swap", answer.JSON["prompt"])
	h.logf("after the swap: runner %s serves through livepeer/node and the edge", newRunner)

	// --- the way back ---
	h.step("going back: stopping the new files, starting the old")
	after.run("down") // not --volumes: the books are the old arrangement's too
	before.run("up", "-d")
	h.eventually("the old pool service, on the database the new one added to", 3*time.Minute, func() bool { return h.status("https://"+regionAPIHost+"/healthz") == 200 })
	pool.call("GET", "/admin/apps", admin, nil, &apps)
	require.Len(t, apps.Apps, 1)
	h.memberMachine(forkTunnelImage, signed.caFile, credential.Secret, appName)
	back := h.activeRunner(pool, memberToken, oldRunner, newRunner)
	h.logf("after going back: runner %s serves through the go-livepeer orchestrator again", back)
	require.Empty(t, firstLines(before.logs("openpool"), "level=ERROR"), "the old pool service complained about the database it came back to")
}

// firstLines returns up to five of a log's lines that contain marker.
func firstLines(log, marker string) []string {
	var out []string
	for _, line := range strings.Split(log, "\n") {
		if strings.Contains(line, marker) && len(out) < 5 {
			out = append(out, fmt.Sprintf("%.300s", line))
		}
	}
	return out
}
