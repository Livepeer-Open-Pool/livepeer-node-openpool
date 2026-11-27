package core

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"
	"unicode/utf8"
)

// A runner's declaration is what it tells gateways about itself: a string
// the orchestrator's discovery passes on unchanged, as the runner's
// metadata. The pool writes it, from the app's discovery text, so that a
// gateway reads what the pool says a machine runs and not what the machine
// says. A gateway that approves runners by what they declare, as some do
// before paying one, approves the image and the revision named here.

// MaxDeclarationBytes is the most metadata the edge and the node take.
const MaxDeclarationBytes = 1024

// The two things a discovery text may leave for the pool to fill in.
const (
	placeholderImage    = "{{image}}"
	placeholderRevision = "{{revision}}"
)

var placeholderPattern = regexp.MustCompile(`\{\{[^{}]*\}\}`)

// Revision names one release of an app: "sha256:" and the SHA-256 of the
// app's name, the version and the container, as the JSON object
// {"app":…,"version":…,"container":…}. An app's container changes only
// together with its version, so the revision changes when a version is
// released and at no other time, and machines running the same release
// share it. Gateways keep the value: changing how it is computed changes it
// for every app of every pool.
func Revision(app, version string, c Container) string {
	sum := sha256.Sum256([]byte(mustJSON(struct {
		App       string    `json:"app"`
		Version   string    `json:"version"`
		Container Container `json:"container"`
	}{app, version, c})))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// Declaration is the discovery text of an app, filled in for a runner of
// the given version and container: {{image}} becomes the container's image
// and {{revision}} the release's revision.
func Declaration(text, app, version string, c Container) string {
	if text == "" {
		return ""
	}
	return strings.NewReplacer(placeholderImage, c.Image, placeholderRevision, Revision(app, version, c)).Replace(text)
}

// validateDiscovery checks a discovery text against the release it would be
// filled in for.
func validateDiscovery(text, app, version string, c Container) error {
	if !utf8.ValidString(text) || strings.ContainsRune(text, utf8.RuneError) {
		return invalidf("discovery text must be valid UTF-8")
	}
	if strings.HasPrefix(text, "@") {
		return invalidf("discovery text must not start with @: the tunnel reads that as the name of a file")
	}
	for _, found := range placeholderPattern.FindAllString(text, -1) {
		if found != placeholderImage && found != placeholderRevision {
			return invalidf("discovery text has %s, which is not a placeholder: there are %s and %s", found, placeholderImage, placeholderRevision)
		}
	}
	if n := len(Declaration(text, app, version, c)); n > MaxDeclarationBytes {
		return invalidf("discovery text is %d bytes once filled in; the orchestrator takes at most %d", n, MaxDeclarationBytes)
	}
	return nil
}
