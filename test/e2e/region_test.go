package e2e

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/stretchr/testify/require"
)

// TestRegionFiles starts a region from the files an operator deploys,
// deploy/region, behind a Traefik as an operator runs one, and puts a
// member's machine and a customer through it. What it is for is everything
// the files say that no program checks: which flags the node is started
// with, who may read which secret, which address each service finds the
// others at, and which requests Traefik sends where.
//
// It runs the variant with no chain, so it shows no payment; TestOpenPool
// does that. Here:
//
//	Traefik                     with a certificate an authority made for the run signed
//	deploy/region               docker-compose.yml with offchain.override.yml: Redpanda, livepeer/node, the edge, the pool service
//	a member's machine          an app, and beside it this repository's tunnel image, which is given the orchestrator's name and checks its certificate
//	a customer                  asking the orchestrator's name for the app
//
// The region's names resolve nowhere but in the run: the member's machine
// finds Traefik by them on a Docker network, and the test's own calls, as a
// customer's and the sites', are sent to the port Traefik is published on.
//
// It needs Docker, and runs only when asked to:
//
//	./e2e.sh region        (or: OPENPOOL_E2E_REGION=1 go test ./test/e2e -run TestRegionFiles -v -timeout 30m)
func TestRegionFiles(t *testing.T) {
	if os.Getenv("OPENPOOL_E2E_REGION") == "" {
		t.Skip("set OPENPOOL_E2E_REGION=1, or run ./e2e.sh region, to start a region from deploy/region on this machine")
	}
	h := newHarness(t)
	root := h.repoRoot()
	const (
		orchHost, apiHost = "orch.region.test", "api.region.test"
		traefikImage      = "traefik:v3.6"
		traefikNetwork    = "openpool-e2e-traefik"
		traefikPort       = 18444
		echoImage         = "mendhak/http-https-echo:latest"
		adminEmail        = "ops@open-pool.test"
		appName           = "echo"
	)

	h.step("building the pool service's, the edge's and the tunnel's images")
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile"), "-t", "openpool:e2e-region", root)
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile.edge"), "-t", "openpool-edge:e2e-region", root)
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile.runner-tunnel"), "-t", "openpool-tunnel:e2e-region", root)
	h.docker("pull", "-q", echoImage)

	// Traefik, with a certificate for the region's two names. Everything
	// that calls them checks it: the tunnel command, the customer, and the
	// calls this test makes as the sites would.
	h.step("starting Traefik")
	signed := h.newAuthority(orchHost, apiHost)
	// The test's calls are a customer's and the sites': they ask for the
	// region's names, check the certificate, and are taken to Traefik.
	transport := http.DefaultTransport.(*http.Transport)
	transport.TLSClientConfig = &tls.Config{RootCAs: signed.roots, MinVersion: tls.VersionTLS12}
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, fmt.Sprintf("127.0.0.1:%d", traefikPort))
	}
	certificate, key := signed.pem(t)
	traefikDir := filepath.Join(h.dir, "traefik")
	require.NoError(t, os.MkdirAll(traefikDir, 0o755))
	for name, content := range map[string][]byte{
		"cert.pem": certificate, "key.pem": key,
		"dynamic.yml": []byte("tls:\n  stores:\n    default:\n      defaultCertificate:\n        certFile: /etc/traefik-run/cert.pem\n        keyFile: /etc/traefik-run/key.pem\n"),
	} {
		require.NoError(t, os.WriteFile(filepath.Join(traefikDir, name), content, 0o644)) //nolint:gosec // a certificate made for this run, read by Traefik's container
	}
	_ = exec.Command("docker", "network", "create", traefikNetwork).Run()
	t.Cleanup(func() { _ = exec.Command("docker", "network", "rm", traefikNetwork).Run() })
	socket := "/var/run/docker.sock"
	if path, ok := strings.CutPrefix(os.Getenv("DOCKER_HOST"), "unix://"); ok {
		socket = path
	}
	h.container("openpool-e2e-traefik", "--network", traefikNetwork, "--network-alias", orchHost, "--network-alias", apiHost,
		"-p", fmt.Sprintf("127.0.0.1:%d:443", traefikPort),
		"-v", socket+":/var/run/docker.sock:ro", "-v", traefikDir+":/etc/traefik-run:ro", traefikImage,
		"--providers.docker=true", "--providers.docker.exposedbydefault=false", "--providers.file.filename=/etc/traefik-run/dynamic.yml",
		"--entrypoints.websecure.address=:443", "--log.level=INFO")

	// The region's directory, as an operator makes it: the two compose
	// files as they are in the repository, .env.example filled in, and the
	// secrets.
	h.step("starting the region from deploy/region")
	region := filepath.Join(h.dir, "region")
	require.NoError(t, os.MkdirAll(filepath.Join(region, "secrets"), 0o755))
	for _, name := range []string{"docker-compose.yml", "offchain.override.yml"} {
		content, err := os.ReadFile(filepath.Join(root, "deploy/region", name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(region, name), content, 0o644)) //nolint:gosec // a copy of a file in the repository
	}
	example, err := os.ReadFile(filepath.Join(root, "deploy/region/.env.example"))
	require.NoError(t, err)
	env := string(example)
	set := func(name, value string) {
		t.Helper()
		line := regexp.MustCompile(`(?m)^` + name + `=.*$`)
		require.True(t, line.MatchString(env), ".env.example has no %s", name)
		env = line.ReplaceAllLiteralString(env, name+"="+value)
	}
	set("REGION_ID", "e2e")
	set("REGION_NAME", "End to end")
	set("EDGE_IMAGE", "openpool-edge:e2e-region")
	set("OPENPOOL_IMAGE", "openpool:e2e-region")
	set("REDPANDA_IMAGE", redpandaImage)
	// No machine in this run is told to pull it; it has only to be named by digest.
	set("TUNNEL_IMAGE", "tztcloud/livepeer-runner-tunnel@sha256:"+strings.Repeat("0123456789abcdef", 4))
	set("ORCH_HOST", orchHost)
	set("POOL_API_HOST", apiHost)
	set("TRAEFIK_NETWORK", traefikNetwork)
	set("ADMIN_EMAIL", adminEmail)
	set("KAFKA_TOPIC", "openpool-e2e")
	// Another range than the default, so the run cannot meet a region on this machine.
	env += "\nINNER_SUBNET=172.31.251.0/24\nNODE_INNER_IP=172.31.251.10\nEDGE_INNER_IP=172.31.251.11\n"
	require.NoError(t, os.WriteFile(filepath.Join(region, ".env"), []byte(env), 0o600))
	for name, content := range map[string]string{
		"pool_secret":      "the-pool-secret-of-the-region-run",
		"session_secret":   "a-session-signing-secret-for-the-region-run",
		"bootstrap_secret": "the-bootstrap-secret-of-the-region-run", // no newline: the node reads every byte
		"resend_api_key":   "",                                       // no key: the sign-in code goes to the log
	} {
		require.NoError(t, os.WriteFile(filepath.Join(region, "secrets", name), []byte(content), 0o644)) //nolint:gosec // readable by the containers' users, as deploy/README.md has it
	}
	compose := func(args ...string) *exec.Cmd {
		cmd := exec.Command("docker", append([]string{"compose", "-f", "docker-compose.yml", "-f", "offchain.override.yml"}, args...)...)
		cmd.Dir = region
		return cmd
	}
	logs := func(service string) string {
		out, _ := compose("logs", "--no-color", service).CombinedOutput()
		return string(out)
	}
	t.Cleanup(func() {
		for _, service := range []string{"node", "edge", "openpool", "redpanda"} {
			_ = os.WriteFile(filepath.Join(h.dir, "region-"+service+".log"), []byte(logs(service)), 0o644) //nolint:gosec // a log
			if t.Failed() && service != "redpanda" {
				t.Logf("the end of %s's log:\n%s", service, tail(filepath.Join(h.dir, "region-"+service+".log"), 30))
			}
		}
		_ = compose("down", "--volumes", "--remove-orphans").Run()
	})
	out, err := compose("up", "-d").CombinedOutput()
	require.NoError(t, err, "docker compose up:\n%s", out)
	h.eventually("every service to be healthy", 3*time.Minute, func() bool {
		listed, err := compose("ps", "--format", "{{.Service}} {{.Health}}").CombinedOutput()
		if err != nil {
			return false
		}
		healthy := 0
		for _, line := range strings.Split(strings.TrimSpace(string(listed)), "\n") {
			if strings.HasSuffix(line, " healthy") {
				healthy++
			}
		}
		return healthy == 4 // redpanda, node, edge, openpool
	})

	// Traefik sends each name where it belongs.
	h.step("asking Traefik for the region's two names")
	pool := &poolClient{t: t, base: "https://" + apiHost + "/v1"}
	h.eventually("the pool service, by its name", time.Minute, func() bool { return h.status("https://"+apiHost+"/healthz") == 200 })
	h.eventually("the node, by the orchestrator's name", time.Minute, func() bool { return h.status("https://"+orchHost+"/discovery") == 200 })
	// The node has a /runners/heartbeat of its own, which answers in JSON.
	// The orchestrator's name must give the edge's, which answers in words.
	res, err := http.Post("https://"+orchHost+"/runners/heartbeat", "application/json", strings.NewReader(`{"app":"echo","tunnel":true}`))
	require.NoError(t, err)
	refusal, _ := io.ReadAll(res.Body)
	res.Body.Close()
	require.Equal(t, http.StatusUnauthorized, res.StatusCode, string(refusal))
	require.NotContains(t, string(refusal), `"error"`, "this is the node's answer: /runners/ of the orchestrator's name must go to the edge")
	h.eventually("the edge to be registered with the node", time.Minute, func() bool { return strings.Contains(logs("edge"), "registered with the node") })

	h.step("the operator sets the pool up")
	pool.call("POST", "/auth/admin/code", "", map[string]string{"email": adminEmail}, nil)
	var code string
	h.eventually("the sign-in code", 30*time.Second, func() bool {
		match := regexp.MustCompile(`sign-in code written to the log instead.*code=(\d{6})`).FindStringSubmatch(logs("openpool"))
		if match != nil {
			code = match[1]
		}
		return match != nil
	})
	var session struct{ Token string }
	pool.call("POST", "/auth/admin/verify", "", map[string]string{"email": adminEmail, "code": code}, &session)
	admin := session.Token
	pool.call("PUT", "/admin/settings", admin, map[string]any{"test_interval_seconds": 30}, nil)
	var gpu, app struct{ ID string }
	pool.call("POST", "/admin/gpus", admin, map[string]any{"name": "NVIDIA GeForce RTX 4090", "vram_mb": 24564}, &gpu)
	pool.call("POST", "/admin/apps", admin, map[string]any{
		"name": appName, "mode": "single-shot", "price": map[string]string{"price": "0.01", "unit": "fixed"}, "required_version": "1.0.0",
		"container":     map[string]any{"image": "mendhak/http-https-echo@sha256:" + strings.Repeat("0123456789abcdef", 4), "port": 8080, "health_path": "/", "no_gpu": true},
		"eligible_gpus": []string{gpu.ID}, "default_capacity": 2, "max_capacity": 2,
		"test":        map[string]any{"method": "GET", "path": "/are-you-there", "expect_status": 200, "expect_contains": []string{"/are-you-there"}, "timeout_ms": 10000},
		"description": "Answers with what it was asked.",
	}, &app)
	pool.call("POST", "/admin/terms", admin, map[string]string{"scope": "global", "body": "Be good."}, nil)

	h.step("a member signs up, is approved, and starts the app and the tunnel beside it")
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

	// The member's machine: the app, and beside it the tunnel, started as
	// the pool service's compose file starts it. It is given the
	// orchestrator's name and nothing else of the region, and it is not told
	// to skip checking the certificate: its heartbeats and its tunnel go
	// through Traefik to the edge. The only thing added for the run is the
	// authority to trust, which a real machine has for a real certificate.
	require.NoError(t, os.Chmod(signed.caFile, 0o644)) //nolint:gosec // a certificate, not a key
	h.container("openpool-e2e-app", "--network", traefikNetwork, "--network-alias", "member-app", echoImage)
	h.container("openpool-e2e-tunnel", "--network", traefikNetwork, "-v", signed.caFile+":/ca.pem:ro", "-e", "SSL_CERT_FILE=/ca.pem",
		"--entrypoint", "/usr/local/bin/livepeer_runner_tunnel", "openpool-tunnel:e2e-region",
		"-orchestrator", "https://"+orchHost, "-credential", credential.Secret, "-target", "http://member-app:8080",
		"-app", appName, "-mode", "single-shot", "-capacity", "2", "-version", "1.0.0", "-health", "/")

	// The pool service tests the runner at the edge's inner address and lets
	// it serve; the edge tells the node, asking for the orchestrator's name
	// as the node requires.
	var runners struct {
		Runners []struct {
			RunnerID   string `json:"runner_id"`
			State      string
			LastTestOK bool `json:"last_test_ok"`
		}
	}
	h.eventually("the pool to test the runner and let it serve", 3*time.Minute, func() bool {
		if pool.try("GET", "/me/runners", memberToken, nil, &runners) != 200 || len(runners.Runners) != 1 {
			return false
		}
		return runners.Runners[0].State == "active" && runners.Runners[0].LastTestOK
	})

	h.step("a customer asks the orchestrator's name for the app")
	appURL := "https://" + orchHost + "/apps/" + runners.Runners[0].RunnerID + "/app"
	h.eventually("the node to advertise the runner at the orchestrator's name", time.Minute, func() bool {
		res, err := http.Get("https://" + orchHost + "/discovery")
		if err != nil {
			return false
		}
		defer res.Body.Close()
		listed, _ := io.ReadAll(res.Body)
		return strings.Contains(string(listed), `"`+appURL+`"`)
	})
	ask := func(what string) {
		t.Helper()
		res, err := http.Post(appURL+"/hello", "application/json", strings.NewReader(fmt.Sprintf(`{"prompt":%q}`, what)))
		require.NoError(t, err)
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		require.Equal(t, http.StatusOK, res.StatusCode, string(body))
		var answer struct {
			Path string
			JSON map[string]string `json:"json"`
		}
		require.NoError(t, json.Unmarshal(body, &answer), string(body))
		require.Equal(t, "/hello", answer.Path)
		require.Equal(t, what, answer.JSON["prompt"])
	}
	ask("through Traefik, the node, the edge and the tunnel")

	// A tunnel is one connection held open for as long as the machine runs.
	// Traefik's timeouts are a minute or so; the tunnel has to outlast them.
	h.step("the tunnel is still there after Traefik's timeouts have passed")
	time.Sleep(100 * time.Second)
	ask("and again, much later")
	require.Equal(t, 1, strings.Count(logs("edge"), "tunnel connected"), "the machine's tunnel was dropped and made again:\n%s", logs("edge"))

	for service, bad := range map[string]string{
		"edge":     `level=(WARN|ERROR)`,
		"node":     `level=ERROR`,
		"openpool": `level=ERROR|not pushed|not reconciled`,
	} {
		lines := regexp.MustCompile(`(?m)^.*(`+bad+`).*$`).FindAllString(logs(service), -1)
		var kept []string
		for _, line := range lines {
			// The pool service starts before the edge is listening, and says so.
			if !strings.Contains(line, "connection refused") && !strings.Contains(line, "prices not pushed to the orchestrator yet") {
				kept = append(kept, line)
			}
		}
		require.Empty(t, kept, "%s complained", service)
	}
}
