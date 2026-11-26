package e2e

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/stretchr/testify/require"
)

// harness runs the programs and containers of the end-to-end pool and keeps
// their logs.
type harness struct {
	t     *testing.T
	dir   string
	start time.Time
}

func newHarness(t *testing.T) *harness {
	dir := os.Getenv("OPENPOOL_E2E_DIR")
	if dir == "" {
		dir = t.TempDir()
	} else {
		require.NoError(t, os.MkdirAll(dir, 0o755))
	}
	return &harness{t: t, dir: dir, start: time.Now()}
}

func (h *harness) logf(format string, args ...any) {
	h.t.Helper()
	h.t.Logf("[%4.0fs] %s", time.Since(h.start).Seconds(), fmt.Sprintf(format, args...))
}

func (h *harness) step(what string) { h.t.Helper(); h.logf("== %s", what) }

func (h *harness) repoRoot() string {
	root, err := filepath.Abs("../..")
	require.NoError(h.t, err)
	return root
}

// run runs a command to its end and fails the test with its output if it fails.
func (h *harness) run(dir, name string, args ...string) string {
	h.t.Helper()
	return h.runWith(nil, dir, name, args...)
}

// runWith is run with more in the command's environment. It returns what
// the command wrote to its standard output; what it wrote to its standard
// error is shown only if it fails.
func (h *harness) runWith(env []string, dir, name string, args ...string) string {
	h.t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(h.t, err, "%s %s:\n%s%s", name, strings.Join(args, " "), out, stderr.String())
	return strings.TrimSpace(string(out))
}

// authority is a certificate authority made for the run, and one certificate
// it signed. Its own certificate is in a file, for the programs that are to
// trust it: nothing in the run skips certificate checks.
type authority struct {
	caFile  string
	roots   *x509.CertPool
	leafDER []byte
	leafKey *ecdsa.PrivateKey
}

// newAuthority signs a certificate for the hosts, which are names or addresses.
func (h *harness) newAuthority(hosts ...string) *authority {
	h.t.Helper()
	newKey := func() *ecdsa.PrivateKey {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(h.t, err)
		return key
	}
	caKey, leafKey := newKey(), newKey()
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Open Pool end-to-end run"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(h.t, err)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: hosts[0]},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, host := range hosts {
		if ip := net.ParseIP(host); ip != nil {
			leaf.IPAddresses = append(leaf.IPAddresses, ip)
		} else {
			leaf.DNSNames = append(leaf.DNSNames, host)
		}
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, caTemplate, &leafKey.PublicKey, caKey)
	require.NoError(h.t, err)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	a := &authority{caFile: h.file("secrets/ca.pem", string(caPEM)), roots: x509.NewCertPool(), leafDER: leafDER, leafKey: leafKey}
	require.True(h.t, a.roots.AppendCertsFromPEM(caPEM))
	return a
}

// pem is the signed certificate and its key, as a reverse proxy reads them.
func (a *authority) pem(t *testing.T) (certificate, key []byte) {
	t.Helper()
	keyDER, err := x509.MarshalECPrivateKey(a.leafKey)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.leafDER}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// tlsFront is the reverse proxy an operator puts in front of the node: it
// serves HTTPS on the address customers use and passes each request on with
// the host it was asked for, as Traefik does.
func (h *harness) tlsFront(host string, port int, upstream string) (caFile string, roots *x509.CertPool) {
	h.t.Helper()
	signed := h.newAuthority(host)
	target, err := url.Parse(upstream)
	require.NoError(h.t, err)
	proxy := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(target)
		r.Out.Host = r.In.Host
		r.SetXForwarded()
	}}
	listener, err := tls.Listen("tcp", fmt.Sprintf("%s:%d", host, port), &tls.Config{
		MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{signed.leafDER}, PrivateKey: signed.leafKey}},
	})
	require.NoError(h.t, err)
	server := &http.Server{Handler: proxy, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = server.Serve(listener) }()
	h.t.Cleanup(func() { _ = server.Close() })
	return signed.caFile, signed.roots
}

func (h *harness) docker(args ...string) { h.t.Helper(); h.run(h.dir, "docker", args...) }

func (h *harness) dockerOutput(args ...string) string {
	h.t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	require.NoError(h.t, err, "docker %s:\n%s", strings.Join(args, " "), out)
	return strings.TrimSpace(string(out))
}

// container starts a container that lives as long as the test.
func (h *harness) container(name string, args ...string) {
	h.t.Helper()
	_ = exec.Command("docker", "rm", "-f", name).Run()
	h.docker(append([]string{"run", "-d", "--name", name}, args...)...)
	h.t.Cleanup(func() {
		h.saveOutput(name, "docker", "logs", name)
		_ = exec.Command("docker", "rm", "-f", name).Run()
	})
}

// digestOf is the image as its repository names it by digest.
func (h *harness) digestOf(image, repository string) string {
	h.t.Helper()
	for _, digest := range strings.Fields(h.dockerOutput("image", "inspect", "--format", `{{join .RepoDigests " "}}`, image)) {
		if strings.HasPrefix(digest, repository+"@sha256:") {
			return digest
		}
	}
	h.t.Fatalf("%s has no digest in %s", image, repository)
	return ""
}

// saveOutput keeps a command's output beside the processes' logs.
func (h *harness) saveOutput(name, command string, args ...string) {
	out, _ := exec.Command(command, args...).CombinedOutput()
	_ = os.WriteFile(filepath.Join(h.dir, name+".log"), out, 0o644)
}

// file writes a file only its owner can read, as livepeer/node requires of
// its secrets, and returns its path. The content is written as it is: the
// node reads a secret's exact bytes, a trailing newline included.
func (h *harness) file(name, content string) string {
	h.t.Helper()
	path := filepath.Join(h.dir, name)
	require.NoError(h.t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(h.t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

// process starts a program that lives as long as the test, with its output
// in a log file. It returns a function that reads the log so far.
func (h *harness) process(name string, env []string, bin string, args ...string) func() string {
	h.t.Helper()
	logPath := filepath.Join(h.dir, name+".log")
	logFile, err := os.Create(logPath)
	require.NoError(h.t, err)
	cmd := exec.Command(bin, args...)
	cmd.Dir = h.dir
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if env != nil {
		cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}, env...)
	}
	require.NoError(h.t, cmd.Start(), name)
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	h.t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-exited:
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
		}
		logFile.Close()
		if h.t.Failed() {
			h.t.Logf("the end of %s:\n%s", logPath, tail(logPath, 40))
		}
	})
	return func() string {
		data, _ := os.ReadFile(logPath)
		return string(data)
	}
}

func tail(path string, lines int) string {
	data, _ := os.ReadFile(path)
	all := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(all) > lines {
		all = all[len(all)-lines:]
	}
	return strings.Join(all, "\n")
}

// eventually waits until check holds.
func (h *harness) eventually(what string, limit time.Duration, check func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(limit)
	for !check() {
		if time.Now().After(deadline) {
			h.t.Fatalf("waited %s for %s", limit, what)
		}
		time.Sleep(time.Second)
	}
	h.logf("%s: ok", what)
}

func (h *harness) status(url string) int {
	res, err := http.Get(url)
	if err != nil {
		return 0
	}
	res.Body.Close()
	return res.StatusCode
}

// agentProject is the Compose project the agent keeps this pool's containers in.
func (h *harness) agentProject() string {
	h.t.Helper()
	var project string
	h.eventually("the agent's containers", 3*time.Minute, func() bool {
		for _, name := range strings.Fields(h.dockerOutput("ps", "--all", "--format", `{{.Label "com.docker.compose.project"}}`)) {
			if strings.HasPrefix(name, "openpool-") {
				project = name
			}
		}
		return project != ""
	})
	return project
}

// localIP returns an address of this machine that containers can reach: the
// agent and the tunnel run in containers and call the pool service and the
// edge on the host.
func localIP() string {
	addrs, err := net.InterfaceAddrs()
	if err == nil {
		for _, a := range addrs {
			if ipn, ok := a.(*net.IPNet); ok && !ipn.IP.IsLoopback() && ipn.IP.To4() != nil {
				return ipn.IP.String()
			}
		}
	}
	return "127.0.0.1"
}

// poolClient calls the pool service's API as a site would.
type poolClient struct {
	t    *testing.T
	base string
}

// try makes a call and returns the status; a 2xx answer is decoded into out.
func (p *poolClient) try(method, path, token string, body, out any) int {
	p.t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		require.NoError(p.t, err)
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, p.base+path, reader)
	require.NoError(p.t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	require.NoError(p.t, err)
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	require.NoError(p.t, err)
	if res.StatusCode/100 == 2 && out != nil && len(data) > 0 {
		require.NoError(p.t, json.Unmarshal(data, out), "%s %s: %s", method, path, data)
	}
	if res.StatusCode/100 != 2 {
		p.t.Logf("%s %s answered %d: %s", method, path, res.StatusCode, data)
	}
	return res.StatusCode
}

// call is try that requires success.
func (p *poolClient) call(method, path, token string, body, out any) {
	p.t.Helper()
	status := p.try(method, path, token, body, out)
	require.Equal(p.t, 2, status/100, "%s %s answered %d", method, path, status)
}

// personalSign signs a text the way a wallet's personal_sign does.
func personalSign(t *testing.T, key *ecdsa.PrivateKey, message string) string {
	t.Helper()
	signature, err := crypto.Sign(accounts.TextHash([]byte(message)), key)
	require.NoError(t, err)
	signature[64] += 27
	return hexutil.Encode(signature)
}

// walletSignIn signs in as the member site does: a one-time value from the
// service, in an EIP-4361 message the wallet signs.
func (p *poolClient) walletSignIn(key *ecdsa.PrivateKey, domain string) string {
	p.t.Helper()
	var challenge struct {
		Nonce  string
		SignIn struct {
			ChainID int `json:"chain_id"`
		} `json:"sign_in"`
	}
	p.call("POST", "/auth/wallet/nonce", "", nil, &challenge)
	message := fmt.Sprintf("%s wants you to sign in with your Ethereum account:\n%s\n\nSign in to Open Pool.\n\nURI: https://%s\nVersion: 1\nChain ID: %d\nNonce: %s\nIssued At: %s",
		domain, crypto.PubkeyToAddress(key.PublicKey).Hex(), domain, challenge.SignIn.ChainID, challenge.Nonce, time.Now().UTC().Format(time.RFC3339))
	var session struct{ Token string }
	p.call("POST", "/auth/wallet/verify", "", map[string]string{"message": message, "signature": personalSign(p.t, key, message)}, &session)
	return session.Token
}
