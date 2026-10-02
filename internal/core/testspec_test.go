package core_test

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Livepeer-Open-Pool/pool/internal/core"
)

func TestATestSaysWhatIsWrongWithAnAnswer(t *testing.T) {
	json := func(body string) core.TestAnswer {
		return core.TestAnswer{Status: 200, ContentType: "application/json; charset=utf-8", Body: []byte(body), Size: int64(len(body))}
	}
	mp3 := append([]byte("ID3\x04\x00"), bytes.Repeat([]byte{0xff, 0xfb, 0x90}, 4000)...)
	audio := core.TestAnswer{Status: 200, ContentType: "audio/mpeg", Body: mp3, Size: int64(len(mp3))}
	stream := func(body string) core.TestAnswer {
		return core.TestAnswer{Status: 200, ContentType: "text/event-stream", Body: []byte(body), Size: int64(len(body))}
	}
	chat := "data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\ndata: [DONE]\n\n"

	base := core.Test{Method: "POST", Path: "/x", ExpectStatus: 200, TimeoutMs: 1000}
	with := func(adjust func(*core.Test)) core.Test {
		test := base
		adjust(&test)
		return test
	}
	cases := map[string]struct {
		test   core.Test
		answer core.TestAnswer
		wrong  string
	}{
		"status alone":      {base, json(`{}`), ""},
		"wrong status":      {base, core.TestAnswer{Status: 500, Body: []byte("CUDA out of memory"), Size: 18}, "answered 500, expected 200: CUDA out of memory"},
		"nothing came back": {base, core.TestAnswer{Status: 402}, "answered 402, expected 200: an empty answer"},

		"the type it should be":   {with(func(t *core.Test) { t.ExpectContentType = "audio/" }), audio, ""},
		"another type":            {with(func(t *core.Test) { t.ExpectContentType = "audio/" }), json(`{"error":"no voice"}`), "answer is application/json, expected audio/"},
		"long enough":             {with(func(t *core.Test) { t.ExpectMinBytes = 10000 }), audio, ""},
		"too short":               {with(func(t *core.Test) { t.ExpectMinBytes = 50000 }), audio, "answer is 12.0 kB, expected at least 50.0 kB"},
		"sound is not shown raw":  {with(func(t *core.Test) { t.ExpectContains = []string{"words"} }), audio, `answer does not contain "words": audio/mpeg, 12.0 kB`},
		"sound has its signature": {with(func(t *core.Test) { t.ExpectContains = []string{"ID3"} }), audio, ""},

		"a value is there":   {with(func(t *core.Test) { t.ExpectJSON = []core.JSONCheck{{Path: "text", Is: core.JSONNotEmpty}} }), json(`{"text":"Open Pool pays."}`), ""},
		"a value is empty":   {with(func(t *core.Test) { t.ExpectJSON = []core.JSONCheck{{Path: "text", Is: core.JSONNotEmpty}} }), json(`{"text":"  "}`), `answer's text is empty: {"text":"  "}`},
		"a value is missing": {with(func(t *core.Test) { t.ExpectJSON = []core.JSONCheck{{Path: "text", Is: core.JSONPresent}} }), json(`{"error":"x"}`), `answer has no text: {"error":"x"}`},
		"null is missing":    {with(func(t *core.Test) { t.ExpectJSON = []core.JSONCheck{{Path: "text", Is: core.JSONPresent}} }), json(`{"text":null}`), `answer has no text: {"text":null}`},
		"inside a list": {with(func(t *core.Test) {
			t.ExpectJSON = []core.JSONCheck{{Path: "data[0].embedding", Is: core.JSONNotEmpty}, {Path: "data.0.index", Is: core.JSONEqual, Value: "0"}, {Path: "object", Is: core.JSONEqual, Value: "list"}}
		}), json(`{"object":"list","data":[{"index":0,"embedding":[0.1,0.2]}]}`), ""},
		"past the end of a list": {with(func(t *core.Test) { t.ExpectJSON = []core.JSONCheck{{Path: "data[1]", Is: core.JSONPresent}} }), json(`{"data":[1]}`), `answer has no data[1]: {"data":[1]}`},
		"another value":          {with(func(t *core.Test) { t.ExpectJSON = []core.JSONCheck{{Path: "done", Is: core.JSONEqual, Value: "true"}} }), json(`{"done":false}`), `answer's done is "false", expected "true": {"done":false}`},
		"not JSON at all":        {with(func(t *core.Test) { t.ExpectJSON = []core.JSONCheck{{Path: "text", Is: core.JSONPresent}} }), audio, "answer is not JSON: audio/mpeg, 12.0 kB"},

		"a stream that ended": {with(func(t *core.Test) { t.ExpectStream = &core.StreamCheck{MinEvents: 2, LastContains: "[DONE]"} }), stream(chat), ""},
		"a stream cut off": {with(func(t *core.Test) { t.ExpectStream = &core.StreamCheck{MinEvents: 1, LastContains: "[DONE]"} }),
			stream("data: {\"a\":1}\n\ndata: {\"a\":2}\n\n"), `the stream's last event does not contain "[DONE]": {"a":2}`},
		"too few events": {with(func(t *core.Test) { t.ExpectStream = &core.StreamCheck{MinEvents: 5} }), stream(chat), "the stream had 3 events, expected at least 5"},
		"not a stream":   {with(func(t *core.Test) { t.ExpectStream = &core.StreamCheck{MinEvents: 1} }), json(`{"choices":[]}`), `answer is not a stream of events: {"choices":[]}`},
		"a long stream is judged by its end": {with(func(t *core.Test) {
			t.ExpectStream = &core.StreamCheck{MinEvents: 1, LastContains: "response.completed"}
		}),
			core.TestAnswer{Status: 200, ContentType: "text/event-stream", Body: []byte("data: {\"type\":\"response.created\"}\n\ndata: {\"type\":\"resp"),
				Tail: []byte("ta\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\"}\n\n"), Size: 1 << 25}, ""},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.wrong, tc.test.Check(tc.answer))
		})
	}
}

func TestATestsRequestAndChecksAreValidated(t *testing.T) {
	f := newFixture(t)
	file, err := f.svc.SaveTestFile(f.ctx, operator, "clip.mp3", "audio/mpeg", []byte("ID3 a clip"))
	require.NoError(t, err)

	test := func(adjust func(*core.Test)) func(*core.AppInput) {
		return func(in *core.AppInput) {
			in.Test = core.Test{Method: "POST", Path: "/v1/audio/translations", ExpectStatus: 200, TimeoutMs: 30000}
			adjust(&in.Test)
		}
	}
	bad := map[string]func(*core.AppInput){
		"unknown method":       test(func(t *core.Test) { t.Method = "TRACE" }),
		"unknown body kind":    test(func(t *core.Test) { t.BodyKind = "xml" }),
		"JSON that is not":     test(func(t *core.Test) { t.BodyKind, t.Body = core.BodyJSON, `{"model": ` }),
		"an upload of nothing": test(func(t *core.Test) { t.BodyKind = core.BodyForm }),
		"a field with no name": test(func(t *core.Test) { t.BodyKind, t.Parts = core.BodyForm, []core.TestPart{{Value: "x"}} }),
		"a field that is both": test(func(t *core.Test) {
			t.BodyKind, t.Parts = core.BodyForm, []core.TestPart{{Name: "file", Value: "x", File: file.ID}}
		}),
		"a file not stored here": test(func(t *core.Test) {
			t.BodyKind, t.Parts = core.BodyForm, []core.TestPart{{Name: "file", File: "sha256:" + strings.Repeat("0", 64)}}
		}),
		"a path that is not one": test(func(t *core.Test) { t.ExpectJSON = []core.JSONCheck{{Path: "data[x]", Is: core.JSONPresent}} }),
		"an unknown JSON check":  test(func(t *core.Test) { t.ExpectJSON = []core.JSONCheck{{Path: "text", Is: "matches"}} }),
		"a negative size":        test(func(t *core.Test) { t.ExpectMinBytes = -1 }),
	}
	for name, adjust := range bad {
		t.Run(name, func(t *testing.T) {
			in := appInput("whisper/large-v3")
			adjust(&in)
			_, err := f.svc.CreateApp(f.ctx, operator, in)
			requireKind(t, err, core.Invalid, "")
		})
	}

	app := f.app("whisper/large-v3", test(func(t *core.Test) {
		t.BodyKind = core.BodyForm
		t.Body = "left over from a JSON test"
		t.Parts = []core.TestPart{{Name: " file ", File: file.ID}, {Name: "model", Value: "whisper-1"}, {Name: "clip", File: "sample:speech.wav"}}
		t.ExpectContentType = " Application/JSON "
		t.ExpectJSON = []core.JSONCheck{{Path: " text ", Is: core.JSONNotEmpty, Value: "ignored"}}
		t.ExpectStream = &core.StreamCheck{}
	}))
	require.Equal(t, core.BodyForm, app.Test.BodyKind)
	require.Empty(t, app.Test.Body)
	require.Equal(t, []core.TestPart{{Name: "file", File: file.ID}, {Name: "model", Value: "whisper-1"}, {Name: "clip", File: "sample:speech.wav"}}, app.Test.Parts)
	require.Equal(t, "application/json", app.Test.ExpectContentType)
	require.Equal(t, []core.JSONCheck{{Path: "text", Is: core.JSONNotEmpty}}, app.Test.ExpectJSON)
	require.Equal(t, 1, app.Test.ExpectStream.MinEvents)

	// A test written before uploads existed has no kind; its body is sent as it is.
	old := f.app("vllm/qwen2.5-7b-instruct", func(in *core.AppInput) {
		in.Test = core.Test{Method: "POST", Path: "/v1/chat/completions", Body: `{"model":"m"}`, ExpectStatus: 200, TimeoutMs: 1000}
	})
	require.Equal(t, core.BodyText, old.Test.BodyKind)
	none := f.testedApp("flux/schnell")
	require.Equal(t, core.BodyNone, none.Test.BodyKind)
}

func TestTestFilesAreKeptByTheirContent(t *testing.T) {
	f := newFixture(t)

	files, err := f.svc.TestFiles(f.ctx)
	require.NoError(t, err)
	require.Len(t, files, 2, "a region starts with the samples")
	require.Equal(t, "sample:speech.wav", files[0].ID)
	require.True(t, files[0].Sample)
	require.Greater(t, files[0].Size, int64(50_000))
	speech, err := f.svc.TestFileContent(f.ctx, "sample:speech.wav")
	require.NoError(t, err)
	require.Equal(t, "RIFF", string(speech.Data[:4]))
	picture, err := f.svc.TestFileContent(f.ctx, "sample:image.png")
	require.NoError(t, err)
	require.Equal(t, "\x89PNG", string(picture.Data[:4]))

	clip, err := f.svc.SaveTestFile(f.ctx, operator, `C:\clips\spanish.mp3`, "audio/mpeg; rate=1", []byte("ID3 hola"))
	require.NoError(t, err)
	require.Regexp(t, `^sha256:[0-9a-f]{64}$`, clip.ID)
	require.Equal(t, "spanish.mp3", clip.Name, "only the file's own name is kept")
	require.Equal(t, "audio/mpeg", clip.ContentType)
	require.EqualValues(t, 8, clip.Size)
	require.True(t, core.IsTestFileID(clip.ID))

	// The same content is the same file, whatever it is called the second time.
	again, err := f.svc.SaveTestFile(f.ctx, operator, "other-name.mp3", "audio/mpeg", []byte("ID3 hola"))
	require.NoError(t, err)
	require.Equal(t, clip.ID, again.ID)
	require.Equal(t, "spanish.mp3", again.Name)
	content, err := f.svc.TestFileContent(f.ctx, clip.ID)
	require.NoError(t, err)
	require.Equal(t, "ID3 hola", string(content.Data))

	_, err = f.svc.SaveTestFile(f.ctx, operator, "empty.wav", "audio/wav", nil)
	requireKind(t, err, core.Invalid, "the file is empty")
	_, err = f.svc.SaveTestFile(f.ctx, operator, "big.wav", "audio/wav", make([]byte, core.MaxTestFileBytes+1))
	requireKind(t, err, core.Invalid, "")
	_, err = f.svc.SaveTestFile(f.ctx, operator, " ", "audio/wav", []byte("x"))
	requireKind(t, err, core.Invalid, "")
	_, err = f.svc.TestFile(f.ctx, "sha256:"+strings.Repeat("0", 64))
	requireKind(t, err, core.NotFound, "")

	// A file a test names is kept; one that no test names goes once it is a day old.
	used, err := f.svc.SaveTestFile(f.ctx, operator, "used.png", "image/png", []byte("\x89PNG used"))
	require.NoError(t, err)
	f.app("flux/edit", func(in *core.AppInput) {
		in.Test = core.Test{Method: "POST", Path: "/v1/images/edits", BodyKind: core.BodyForm, Parts: []core.TestPart{{Name: "image", File: used.ID}}, ExpectStatus: 200, TimeoutMs: 1000}
	})
	f.clock.Advance(25 * time.Hour)
	fresh, err := f.svc.SaveTestFile(f.ctx, operator, "fresh.png", "image/png", []byte("\x89PNG fresh"))
	require.NoError(t, err)
	files, err = f.svc.TestFiles(f.ctx)
	require.NoError(t, err)
	ids := []string{}
	for _, file := range files {
		ids = append(ids, file.ID)
	}
	require.ElementsMatch(t, []string{"sample:speech.wav", "sample:image.png", used.ID, fresh.ID}, ids)
}

func TestARunnersTestIsSentWithItsFiles(t *testing.T) {
	f := newFixture(t)
	clip, err := f.svc.SaveTestFile(f.ctx, operator, "clip.mp3", "audio/mpeg", []byte("ID3 a clip"))
	require.NoError(t, err)
	app := f.app("whisper/large-v3", func(in *core.AppInput) {
		in.Test = core.Test{Method: "POST", Path: "/v1/audio/translations", BodyKind: core.BodyForm, ExpectStatus: 200, TimeoutMs: 1000,
			Parts: []core.TestPart{{Name: "file", File: clip.ID}, {Name: "model", Value: "whisper-1"}}}
	})
	member, _, credential := f.pooled(app)
	f.runner(member, credential, "runner_aaaa", app)

	result, err := f.svc.TestRunnerNow(f.ctx, operator, "runner_aaaa")
	require.NoError(t, err)
	require.True(t, result.OK, result.Detail)
	sent := f.prober.Last()
	require.Len(t, sent.Parts, 2)
	require.Equal(t, "clip.mp3", sent.Parts[0].Content.Name)
	require.Equal(t, "ID3 a clip", string(sent.Parts[0].Content.Data))
	require.Nil(t, sent.Parts[1].Content)
}
