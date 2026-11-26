package edge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const (
	defaultAdmissionTimeout = 5 * time.Second
	maxAdmissionBody        = 64 << 10
)

// Admitter decides whether a runner may join the pool. A returned error means
// no decision could be reached; the registration is then refused.
type Admitter interface {
	Admit(req AdmissionRequest) (*AdmissionResponse, error)
}

// AdmissionRequest is what the pool service is asked.
type AdmissionRequest struct {
	Event       string          `json:"event"`
	OrchAddress string          `json:"orch_address"`
	RemoteAddr  string          `json:"remote_addr"`
	Credential  string          `json:"credential"`
	Runner      AdmissionRunner `json:"runner"`
}

// AdmissionRunner describes the runner asking to register, after its
// heartbeat was normalized and its id assigned.
type AdmissionRunner struct {
	RunnerID string `json:"runner_id"`
	Tunnel   bool   `json:"tunnel"`
	Label    string `json:"label"`
	Version  string `json:"version"`
	Metadata string `json:"metadata"`
	Status   string `json:"status"`
	Mode     string `json:"mode"`
	GPU      *GPU   `json:"gpu,omitempty"`
	App      string `json:"app"`
	Capacity int    `json:"capacity"`
}

// AdmissionResponse is the pool service's answer.
type AdmissionResponse struct {
	Allow         bool   `json:"allow"`
	Reason        string `json:"reason,omitempty"`
	MemberID      string `json:"member_id,omitempty"`
	PayoutAddress string `json:"payout_address,omitempty"`
	MaxRunners    int    `json:"max_runners,omitempty"`
	State         string `json:"state,omitempty"`
}

// member is what the pool service said about a runner's owner.
type member struct {
	id            string
	payoutAddress string
	maxRunners    int
	state         string // the state the runner starts in
}

// WebhookAdmitter asks an HTTP endpoint for the admission decision.
type WebhookAdmitter struct {
	url    string
	secret string
	client *http.Client
}

// NewWebhookAdmitter returns an admitter that posts each registration to
// rawURL, with secret as a bearer token so the pool service can tell the edge
// from anyone else.
func NewWebhookAdmitter(rawURL, secret string, timeout time.Duration) (*WebhookAdmitter, error) {
	u, err := url.ParseRequestURI(strings.TrimSpace(rawURL))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("the admission webhook must be an absolute http or https URL")
	}
	if secret == "" {
		return nil, fmt.Errorf("the pool secret is required: the webhook is sent members' credentials")
	}
	if timeout <= 0 {
		timeout = defaultAdmissionTimeout
	}
	return &WebhookAdmitter{
		url:    u.String(),
		secret: secret,
		// The webhook's answer is the decision: a redirect is not followed.
		client: &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}, nil
}

// Admit posts the request and returns the decision.
func (a *WebhookAdmitter) Admit(req AdmissionRequest) (*AdmissionResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequest(http.MethodPost, a.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+a.secret)
	res, err := a.client.Do(httpReq)
	if err != nil {
		// The error of a failed request names the URL and never the body, so
		// the credential stays out of the logs.
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("admission webhook answered %d", res.StatusCode)
	}
	var out AdmissionResponse
	if err := json.NewDecoder(io.LimitReader(res.Body, maxAdmissionBody)).Decode(&out); err != nil {
		return nil, fmt.Errorf("admission webhook response: %w", err)
	}
	return &out, nil
}

// admit asks the admitter about a registration. It fails closed: whatever is
// not a clear "allow" with a member refuses the runner. The credential is
// never logged.
func (r *Registry) admit(req HeartbeatRequest, credential, remoteAddr string) (*member, error) {
	resp, err := r.admitter.Admit(AdmissionRequest{
		Event:       "register",
		OrchAddress: r.orchAddress,
		RemoteAddr:  remoteAddr,
		Credential:  credential,
		Runner: AdmissionRunner{
			RunnerID: req.RunnerID,
			Tunnel:   req.Tunnel,
			Label:    req.Label,
			Version:  req.Version,
			Metadata: req.Metadata,
			Status:   req.Status,
			Mode:     req.Mode,
			GPU:      cloneGPU(req.GPU),
			App:      req.App,
			Capacity: req.Capacity,
		},
	})
	if err != nil || resp == nil {
		r.log.Error("admission unavailable", "runner_id", req.RunnerID, "app", req.App, "remote_addr", remoteAddr, "err", err)
		return nil, refuse(http.StatusServiceUnavailable, "admission unavailable")
	}
	if !resp.Allow {
		reason := strings.TrimSpace(resp.Reason)
		if reason == "" {
			reason = "registration denied"
		}
		r.log.Info("registration denied", "runner_id", req.RunnerID, "app", req.App, "remote_addr", remoteAddr, "reason", reason)
		return nil, refuse(http.StatusForbidden, "%s", reason)
	}
	m, err := memberFromAdmission(resp)
	if err != nil {
		r.log.Error("admission response is malformed", "runner_id", req.RunnerID, "app", req.App, "remote_addr", remoteAddr, "err", err)
		return nil, refuse(http.StatusServiceUnavailable, "admission unavailable")
	}
	return m, nil
}

var hexAddress = regexp.MustCompile(`^0x[0-9a-fA-F]{40}$`)

func memberFromAdmission(resp *AdmissionResponse) (*member, error) {
	m := &member{
		id:            strings.TrimSpace(resp.MemberID),
		payoutAddress: strings.TrimSpace(resp.PayoutAddress),
		maxRunners:    resp.MaxRunners,
		state:         strings.TrimSpace(resp.State),
	}
	if m.id == "" {
		return nil, fmt.Errorf("member_id is required")
	}
	if len(m.id) > maxMemberIDBytes {
		return nil, fmt.Errorf("member_id is longer than %d bytes", maxMemberIDBytes)
	}
	if m.payoutAddress != "" && !hexAddress.MatchString(m.payoutAddress) {
		return nil, fmt.Errorf("payout_address is not an address")
	}
	if m.maxRunners < 0 {
		return nil, fmt.Errorf("max_runners must not be negative")
	}
	if m.maxRunners == 0 {
		m.maxRunners = 1
	}
	if m.state == "" {
		m.state = StateProbation
	}
	if !ValidState(m.state) {
		return nil, fmt.Errorf("state %q is not one of probation, active, suspended", m.state)
	}
	return m, nil
}

// ValidState says whether state is one of the three a runner can be in.
func ValidState(state string) bool {
	switch state {
	case StateProbation, StateActive, StateSuspended:
		return true
	}
	return false
}
