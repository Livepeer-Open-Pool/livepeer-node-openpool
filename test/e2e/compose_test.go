package e2e

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/stretchr/testify/require"
)

// What the runs that start a region with Docker Compose share: a Traefik as
// an operator runs one, and the region's two names.
const (
	regionOrchHost, regionAPIHost = "orch.region.test", "api.region.test"
	regionTraefikImage            = "traefik:v3.6"
	regionTraefikNetwork          = "openpool-e2e-traefik"
	regionTraefikPort             = 18444
	regionEchoImage               = "mendhak/http-https-echo:latest"
	regionAdminEmail              = "ops@open-pool.test"
)

// startTraefik starts Traefik with a certificate for the region's two names,
// signed by an authority made for the run. From then on the test's own
// calls, which are a customer's and the sites', ask for those names, check
// the certificate, and are taken to the port Traefik is published on.
func (h *harness) startTraefik() *authority {
	h.t.Helper()
	signed := h.newAuthority(regionOrchHost, regionAPIHost)
	transport := http.DefaultTransport.(*http.Transport)
	transport.TLSClientConfig = &tls.Config{RootCAs: signed.roots, MinVersion: tls.VersionTLS12}
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, fmt.Sprintf("127.0.0.1:%d", regionTraefikPort))
	}
	certificate, key := signed.pem(h.t)
	dir := filepath.Join(h.dir, "traefik")
	require.NoError(h.t, os.MkdirAll(dir, 0o755))
	for name, content := range map[string][]byte{
		"cert.pem": certificate, "key.pem": key,
		"dynamic.yml": []byte("tls:\n  stores:\n    default:\n      defaultCertificate:\n        certFile: /etc/traefik-run/cert.pem\n        keyFile: /etc/traefik-run/key.pem\n"),
	} {
		require.NoError(h.t, os.WriteFile(filepath.Join(dir, name), content, 0o644)) //nolint:gosec // a certificate made for this run, read by Traefik's container
	}
	// The member's machine is given the authority to trust, as a file.
	require.NoError(h.t, os.Chmod(signed.caFile, 0o644)) //nolint:gosec // a certificate, not a key
	_ = exec.Command("docker", "network", "create", regionTraefikNetwork).Run()
	h.t.Cleanup(func() { _ = exec.Command("docker", "network", "rm", regionTraefikNetwork).Run() })
	socket := "/var/run/docker.sock"
	if path, ok := strings.CutPrefix(os.Getenv("DOCKER_HOST"), "unix://"); ok {
		socket = path
	}
	h.container("openpool-e2e-traefik", "--network", regionTraefikNetwork, "--network-alias", regionOrchHost, "--network-alias", regionAPIHost,
		"-p", fmt.Sprintf("127.0.0.1:%d:443", regionTraefikPort),
		"-v", socket+":/var/run/docker.sock:ro", "-v", dir+":/etc/traefik-run:ro", regionTraefikImage,
		"--providers.docker=true", "--providers.docker.exposedbydefault=false", "--providers.file.filename=/etc/traefik-run/dynamic.yml",
		"--entrypoints.websecure.address=:443", "--log.level=INFO")
	return signed
}

// composeDir is a directory a region is started from: compose files, .env
// and secrets, as an operator has them on a host.
type composeDir struct {
	h     *harness
	dir   string
	files []string
}

// newComposeDir makes the directory. files are copied in under their own
// names; secrets are written readable by the containers' users, as
// deploy/README.md has them.
func (h *harness) newComposeDir(name string, files []string, env string, secrets map[string]string) *composeDir {
	h.t.Helper()
	dir := filepath.Join(h.dir, name)
	require.NoError(h.t, os.MkdirAll(filepath.Join(dir, "secrets"), 0o755))
	c := &composeDir{h: h, dir: dir}
	for _, file := range files {
		content, err := os.ReadFile(file)
		require.NoError(h.t, err)
		require.NoError(h.t, os.WriteFile(filepath.Join(dir, filepath.Base(file)), content, 0o644)) //nolint:gosec // a copy of a file in the repository
		c.files = append(c.files, filepath.Base(file))
	}
	require.NoError(h.t, os.WriteFile(filepath.Join(dir, ".env"), []byte(env), 0o600))
	for secret, content := range secrets {
		require.NoError(h.t, os.WriteFile(filepath.Join(dir, "secrets", secret), []byte(content), 0o644)) //nolint:gosec // see above
	}
	return c
}

func (c *composeDir) command(args ...string) *exec.Cmd {
	all := []string{"compose"}
	for _, file := range c.files {
		all = append(all, "-f", file)
	}
	cmd := exec.Command("docker", append(all, args...)...)
	cmd.Dir = c.dir
	return cmd
}

// run runs docker compose with the arguments and requires it to succeed.
func (c *composeDir) run(args ...string) string {
	c.h.t.Helper()
	out, err := c.command(args...).CombinedOutput()
	require.NoError(c.h.t, err, "docker compose %s:\n%s", strings.Join(args, " "), out)
	return string(out)
}

func (c *composeDir) logs(service string) string {
	out, _ := c.command("logs", "--no-color", service).CombinedOutput()
	return string(out)
}

// healthy counts the services whose health check passes.
func (c *composeDir) healthy() int {
	listed, err := c.command("ps", "--format", "{{.Service}} {{.Health}}").CombinedOutput()
	if err != nil {
		return 0
	}
	healthy := 0
	for _, line := range strings.Split(strings.TrimSpace(string(listed)), "\n") {
		if strings.HasSuffix(line, " healthy") {
			healthy++
		}
	}
	return healthy
}

// keepLogs saves each service's log when the test ends, and shows the end
// of it if the test failed.
func (c *composeDir) keepLogs(prefix string, services ...string) {
	c.h.t.Cleanup(func() {
		for _, service := range services {
			path := filepath.Join(c.h.dir, prefix+"-"+service+".log")
			_ = os.WriteFile(path, []byte(c.logs(service)), 0o644) //nolint:gosec // a log
			if c.h.t.Failed() && service != "redpanda" {
				c.h.t.Logf("the end of %s's log:\n%s", service, tail(path, 30))
			}
		}
	})
}

// fillEnv sets settings in the text of an .env file, each of which the text
// must already have.
func (h *harness) fillEnv(env string, values map[string]string) string {
	h.t.Helper()
	for name, value := range values {
		line := regexp.MustCompile(`(?m)^` + name + `=.*$`)
		require.True(h.t, line.MatchString(env), "the .env has no %s", name)
		env = line.ReplaceAllLiteralString(env, name+"="+value)
	}
	return env
}

// operatorSignIn signs the operator in with the emailed code, which a pool
// service with no email configured writes to its log.
func (h *harness) operatorSignIn(pool *poolClient, log func() string) string {
	h.t.Helper()
	pool.call("POST", "/auth/admin/code", "", map[string]string{"email": regionAdminEmail}, nil)
	var code string
	h.eventually("the sign-in code", 30*time.Second, func() bool {
		matches := regexp.MustCompile(`sign-in code written to the log instead.*code=(\d{6})`).FindAllStringSubmatch(log(), -1)
		if len(matches) > 0 {
			code = matches[len(matches)-1][1]
		}
		return len(matches) > 0
	})
	var session struct{ Token string }
	pool.call("POST", "/auth/admin/verify", "", map[string]string{"email": regionAdminEmail, "code": code}, &session)
	return session.Token
}

// memberMachine starts a member's machine: an app, and beside it a tunnel
// image, started as the pool service's compose file starts it. It is given
// the orchestrator's name and nothing else of the region. more is added to
// the tunnel's arguments.
func (h *harness) memberMachine(tunnelImage, caFile, credential, app string, more ...string) {
	h.t.Helper()
	_ = exec.Command("docker", "rm", "-f", "openpool-e2e-tunnel").Run()
	if exec.Command("docker", "inspect", "openpool-e2e-app").Run() != nil {
		h.container("openpool-e2e-app", "--network", regionTraefikNetwork, "--network-alias", "member-app", regionEchoImage)
	}
	args := []string{"--network", regionTraefikNetwork, "-v", caFile + ":/ca.pem:ro", "-e", "SSL_CERT_FILE=/ca.pem",
		"--entrypoint", "/usr/local/bin/livepeer_runner_tunnel", tunnelImage,
		"-orchestrator", "https://" + regionOrchHost, "-credential", credential, "-target", "http://member-app:8080",
		"-app", app, "-mode", "single-shot", "-capacity", "2", "-version", "1.0.0", "-health", "/"}
	h.container("openpool-e2e-tunnel", append(args, more...)...)
}

// activeRunner waits until the pool service has tested a runner of the
// member's and let it serve, and returns its id. A runner named in not is
// passed over: one the member had before.
func (h *harness) activeRunner(pool *poolClient, memberToken string, not ...string) string {
	h.t.Helper()
	var runners struct {
		Runners []struct {
			RunnerID   string `json:"runner_id"`
			State      string
			LastTestOK bool `json:"last_test_ok"`
		}
	}
	h.eventually("the pool to test the runner and let it serve", 3*time.Minute, func() bool {
		if pool.try("GET", "/me/runners", memberToken, nil, &runners) != 200 {
			return false
		}
		for _, runner := range runners.Runners {
			if runner.State == "active" && runner.LastTestOK && !slices.Contains(not, runner.RunnerID) {
				runners.Runners = runners.Runners[:1]
				runners.Runners[0] = runner
				return true
			}
		}
		return false
	})
	return runners.Runners[0].RunnerID
}
