package edge

import (
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"
)

// Config is where and beside what this edge runs. It comes from
// OPENPOOL_EDGE_* environment variables; any of them can be given as
// <NAME>_FILE, naming a file that holds the value.
type Config struct {
	// Listen is where members' machines reach the edge, through the reverse
	// proxy: the heartbeat, unregister and tunnel routes.
	Listen string
	// RunnerListen is where livepeer/node reaches runners through the edge.
	// It must not be reachable from outside: see RunnerHandler.
	RunnerListen string
	// PublicURL is the address members' machines are given for the edge.
	PublicURL string
	// AdmitURL is the pool service's admission webhook, and PoolSecret the
	// secret the two share.
	AdmitURL     string
	PoolSecret   string
	AdmitTimeout time.Duration
	// OrchAddress is the orchestrator's on-chain address, which the pool
	// service is told with each registration. Empty off-chain.
	OrchAddress       string
	HeartbeatInterval time.Duration
	HeartbeatTTL      time.Duration

	// NodeURL is livepeer/node's listener on the network the edge shares with
	// it, and BootstrapSecret the node's BootstrapSecretFile.
	NodeURL         string
	BootstrapSecret string
	// NodePublicURL is the node's ServiceURL, when customers reach it at
	// another address than NodeURL: behind a reverse proxy, always. The node
	// then answers only requests for that host.
	NodePublicURL string
	// RunnerURL is RunnerListen as the node reaches it. The node must be
	// allowed to call it: its RunnerGrants names this address.
	RunnerURL string
	// NodeMetricsURL is the node's MetricsListen, where the edge reads the
	// round from. Empty for a region with no chain.
	NodeMetricsURL string

	// AdminListen is where the pool service drives the edge. Its endpoints
	// carry no authentication: only the pool service may reach it.
	AdminListen string

	// Kafka is where events go: the topic the region's pool service reads.
	// Without it events are written to the log and nowhere else.
	Kafka KafkaOptions
}

// ConfigFromEnv reads the configuration and reports everything wrong with it
// at once.
func ConfigFromEnv() (Config, error) {
	var problems []string
	get := func(name, fallback string, required bool) string {
		full := "OPENPOOL_EDGE_" + name
		v, err := envValue(full)
		if err != nil {
			problems = append(problems, err.Error())
			return fallback
		}
		if v == "" {
			if required {
				problems = append(problems, full+" is required")
			}
			return fallback
		}
		return v
	}
	duration := func(name string, fallback time.Duration) time.Duration {
		v := get(name, "", false)
		if v == "" {
			return fallback
		}
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			problems = append(problems, "OPENPOOL_EDGE_"+name+" must be a positive duration such as 5s")
			return fallback
		}
		return d
	}
	httpURL := func(name string, required bool) string {
		v := get(name, "", required)
		if v == "" {
			return ""
		}
		u, err := url.ParseRequestURI(v)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			problems = append(problems, "OPENPOOL_EDGE_"+name+" must be an absolute http or https URL")
			return ""
		}
		return strings.TrimRight(v, "/")
	}

	cfg := Config{
		Listen:            get("LISTEN", "127.0.0.1:8945", false),
		RunnerListen:      get("RUNNER_LISTEN", "127.0.0.1:8946", false),
		PublicURL:         httpURL("PUBLIC_URL", true),
		AdmitURL:          httpURL("ADMIT_URL", true),
		PoolSecret:        get("POOL_SECRET", "", true),
		AdmitTimeout:      duration("ADMIT_TIMEOUT", defaultAdmissionTimeout),
		OrchAddress:       get("ORCH_ADDRESS", "", false),
		HeartbeatInterval: duration("HEARTBEAT_INTERVAL", defaultHeartbeatInterval),
		HeartbeatTTL:      duration("HEARTBEAT_TTL", defaultHeartbeatTTL),
		NodeURL:           httpURL("NODE_URL", true),
		NodePublicURL:     httpURL("NODE_PUBLIC_URL", false),
		BootstrapSecret:   get("BOOTSTRAP_SECRET", "", true),
		RunnerURL:         httpURL("RUNNER_URL", true),
		NodeMetricsURL:    httpURL("NODE_METRICS_URL", false),
		AdminListen:       get("ADMIN_LISTEN", "127.0.0.1:8947", false),
		Kafka: KafkaOptions{
			Brokers:  splitList(get("KAFKA_BROKERS", "", false)),
			Topic:    get("KAFKA_TOPIC", "", false),
			User:     get("KAFKA_USER", "", false),
			Password: get("KAFKA_PASSWORD", "", false),
		},
	}
	if (len(cfg.Kafka.Brokers) == 0) != (cfg.Kafka.Topic == "") {
		problems = append(problems, "OPENPOOL_EDGE_KAFKA_BROKERS and OPENPOOL_EDGE_KAFKA_TOPIC go together: set both to publish events, or neither")
	}
	if (cfg.Kafka.User == "") != (cfg.Kafka.Password == "") {
		problems = append(problems, "OPENPOOL_EDGE_KAFKA_USER and OPENPOOL_EDGE_KAFKA_PASSWORD go together")
	}
	// The node reads its copy of this file byte for byte; here it is trimmed.
	// A newline at its end therefore makes two different secrets of one file,
	// and the node's cannot be sent in a header at all.
	if path := os.Getenv("OPENPOOL_EDGE_BOOTSTRAP_SECRET_FILE"); path != "" {
		if raw, err := os.ReadFile(path); err == nil && strings.TrimSpace(string(raw)) != string(raw) {
			problems = append(problems, "OPENPOOL_EDGE_BOOTSTRAP_SECRET_FILE begins or ends with a space or a newline, which livepeer/node takes as part of the secret and the edge cannot send: write the file without one, as `printf %s` does")
		}
	}
	if cfg.OrchAddress != "" && !hexAddress.MatchString(cfg.OrchAddress) {
		problems = append(problems, "OPENPOOL_EDGE_ORCH_ADDRESS must be an address: 0x and 40 hex digits")
	}
	if cfg.HeartbeatTTL <= cfg.HeartbeatInterval {
		problems = append(problems, "OPENPOOL_EDGE_HEARTBEAT_TTL must be longer than OPENPOOL_EDGE_HEARTBEAT_INTERVAL")
	}
	if cfg.Listen == cfg.RunnerListen || cfg.Listen == cfg.AdminListen || cfg.RunnerListen == cfg.AdminListen {
		problems = append(problems, "OPENPOOL_EDGE_LISTEN, OPENPOOL_EDGE_RUNNER_LISTEN and OPENPOOL_EDGE_ADMIN_LISTEN must differ: one is for members' machines, one for the node alone, one for the pool service alone")
	}
	if len(problems) > 0 {
		return Config{}, fmt.Errorf("configuration:\n  %s", strings.Join(problems, "\n  "))
	}
	return cfg, nil
}

func splitList(s string) []string {
	var out []string
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// envValue reads a setting from the environment, or from the file named by
// name_FILE, so that secrets can come from mounted files.
func envValue(name string) (string, error) {
	if path := os.Getenv(name + "_FILE"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("%s_FILE: %w", name, err)
		}
		return strings.TrimSpace(string(data)), nil
	}
	return strings.TrimSpace(os.Getenv(name)), nil
}
