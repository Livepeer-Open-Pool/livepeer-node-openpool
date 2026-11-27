package core_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Livepeer-Open-Pool/pool/internal/core"
	"github.com/Livepeer-Open-Pool/pool/internal/testkit"
)

// declared is a discovery text with both placeholders, as a gateway that
// approves runners by what they declare would ask for it.
const declared = `{"runner_id":"openpool-speech-kokoro","runtime":{"image":"{{image}}","name":"proxy"},"deployment_revision":"{{revision}}"}`

func withDiscovery(text string) func(*core.AppInput) {
	return func(in *core.AppInput) { in.Discovery = text }
}

// declaration is what the machine's agent is told to have its runner declare.
func (f *fixture) declaration(credential string) string {
	f.t.Helper()
	deployment, err := f.svc.Deployment(f.ctx, credential)
	require.NoError(f.t, err)
	require.Len(f.t, deployment.Apps, 1)
	return deployment.Apps[0].Declaration
}

func TestARunnerIsToldToDeclareTheImageAndRevisionItRuns(t *testing.T) {
	f := newFixture(t)
	app := f.testedApp("speech/kokoro")
	app, err := f.svc.UpdateApp(f.ctx, operator, app.ID, core.AppInput{
		Mode: app.Mode, Price: app.Price, DefaultCapacity: 2, MaxCapacity: 4, Test: app.Test, Discovery: "  " + declared + "\n",
	})
	require.NoError(t, err)
	require.Equal(t, declared, app.Discovery, "the text is kept without the space around it")
	boxes := f.fleet(app, 2)

	// The revision is pinned here on purpose: a gateway approves this exact
	// value, so a change to how it is computed takes every runner of every
	// pool out of that gateway's use. It is the SHA-256 of
	// {"app":…,"version":…,"container":…} as the pool writes a container.
	const revision = "sha256:5077e1125ae8b88bf0d3df057ed3c2a460849ec621bfc4f03be35f77d72e3bc2"
	require.Equal(t, revision, core.Revision("speech/kokoro", "1.0.0", app.Container))
	first := `{"runner_id":"openpool-speech-kokoro","runtime":{"image":"` + testkit.PinnedImage + `","name":"proxy"},"deployment_revision":"` + revision + `"}`
	require.Equal(t, first, f.declaration(boxes[0].credential))
	require.Equal(t, first, f.declaration(boxes[1].credential), "machines running the same thing declare the same thing")

	// What does not change the answers does not change the declaration.
	_, err = f.svc.UpdateApp(f.ctx, operator, app.ID, core.AppInput{
		Mode: app.Mode, Price: core.Price{Amount: "0.02", Unit: "hour"}, DefaultCapacity: 1, MaxCapacity: 8, Test: app.Test,
		Discovery: declared, Description: "Text to speech.",
	})
	require.NoError(t, err)
	require.Equal(t, first, f.declaration(boxes[0].credential))

	// A new version changes it, for each machine when that machine is moved:
	// a machine waiting its turn still declares what it still runs.
	container := app.Container
	container.Image = newImage
	updated, err := f.svc.SetAppVersion(f.ctx, operator, app.ID, "1.1.0", &container, nil)
	require.NoError(t, err)
	require.Equal(t, first, f.declaration(boxes[0].credential))
	for pass := 0; pass < 40; pass++ {
		require.NoError(t, f.svc.Reconcile(f.ctx))
		for _, b := range boxes {
			f.follow(b, updated)
		}
	}
	second := `{"runner_id":"openpool-speech-kokoro","runtime":{"image":"` + newImage + `","name":"proxy"},"deployment_revision":"` +
		core.Revision("speech/kokoro", "1.1.0", container) + `"}`
	require.NotEqual(t, first, second)
	require.Equal(t, second, f.declaration(boxes[0].credential))
	require.Equal(t, second, f.declaration(boxes[1].credential))

	// The same container under another version, or another app, is another revision.
	require.NotEqual(t, core.Revision("speech/kokoro", "1.0.0", app.Container), core.Revision("speech/kokoro", "1.0.1", app.Container))
	require.NotEqual(t, core.Revision("speech/kokoro", "1.0.0", app.Container), core.Revision("speech/other", "1.0.0", app.Container))
}

func TestAnAppWithNoDiscoveryTextDeclaresNothing(t *testing.T) {
	f := newFixture(t)
	app := f.testedApp("echo")
	boxes := f.fleet(app, 1)
	require.Empty(t, f.declaration(boxes[0].credential))
}

func TestDiscoveryTextIsValidated(t *testing.T) {
	f := newFixture(t)
	long := `{"runtime":"{{image}}","pad":"` + strings.Repeat("x", 950) + `"}`
	invalid := map[string]struct {
		text    string
		message string
	}{
		"a placeholder the pool does not have": {`{"model":"{{model}}"}`,
			"discovery text has {{model}}, which is not a placeholder: there are {{image}} and {{revision}}"},
		"what the tunnel would read as a file's name": {"@/etc/hostname",
			"discovery text must not start with @: the tunnel reads that as the name of a file"},
		"more than the orchestrator takes, once filled in": {long,
			"discovery text is 1061 bytes once filled in; the orchestrator takes at most 1024"},
		"bytes that are not text": {"caf\xe9", "discovery text must be valid UTF-8"},
	}
	for name, tc := range invalid {
		t.Run(name, func(t *testing.T) {
			_, err := f.svc.CreateApp(f.ctx, operator, func() core.AppInput {
				in := appInput("app " + name)
				in.Discovery = tc.text
				return in
			}())
			requireKind(t, err, core.Invalid, tc.message)
		})
	}

	// A text that fits with today's image is refused with a version whose
	// image would make it too long, before any machine is told of it.
	fits := `{"runtime":"{{image}}","pad":"` + strings.Repeat("x", 900) + `"}`
	app := f.app("fits", withDiscovery(fits))
	container := app.Container
	container.Image = "registry.example.com/" + strings.Repeat("team/", 20) + "app@sha256:" + strings.Repeat("ab", 32)
	_, err := f.svc.SetAppVersion(f.ctx, operator, app.ID, "2.0.0", &container, nil)
	requireKind(t, err, core.Invalid, "")
	require.ErrorContains(t, err, "once filled in")
	same, err := f.svc.App(f.ctx, app.ID)
	require.NoError(t, err)
	require.Equal(t, "1.0.0", same.RequiredVersion)
}

func TestARunnerMayDeclareOnlyWhatThePoolToldItTo(t *testing.T) {
	f := newFixture(t)
	gpu := f.gpu("NVIDIA RTX 4090", 24564)
	app := f.app("speech/kokoro", withDiscovery(declared))
	f.publishTerms()
	member, machine := f.member(testkit.NewWallet(t), "Alice", gpu, app)
	credential := f.credential(member, machine)
	told := f.declaration(credential)
	require.NotEmpty(t, told)

	declaring := func(text string) func(*core.AdmissionRunner) {
		return func(r *core.AdmissionRunner) { r.Metadata = text }
	}
	require.True(t, f.admit(credential, "runner_aaaa", app, declaring(told)).Allow)

	// A tunnel started before the text was set declares nothing, and stays
	// admitted: gateways that ask for a declaration pass it by.
	require.True(t, f.admit(credential, "runner_bbbb", app).Allow)

	// Anything else would have gateways trust what the pool did not say.
	other := strings.Replace(told, testkit.PinnedImage, newImage, 1)
	require.Equal(t, core.AdmissionResponse{Allow: false,
		Reason: "speech/kokoro takes the pool's own metadata for version 1.0.0, or none"},
		f.admit(credential, "runner_cccc", app, declaring(other)))

	// An app with no discovery text takes no declaration at all.
	echo := f.app("echo")
	_, err := f.svc.SetAssignments(f.ctx, operator, machine.ID, []core.AssignmentInput{{AppID: echo.ID}})
	require.NoError(t, err)
	require.False(t, f.admit(credential, "runner_dddd", echo, declaring(`{"anything":1}`)).Allow)
	require.True(t, f.admit(credential, "runner_dddd", echo).Allow)
}
