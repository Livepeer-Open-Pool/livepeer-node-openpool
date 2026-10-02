package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// What a test's request carries.
const (
	// BodyNone sends no body.
	BodyNone = "none"
	// BodyJSON sends Body, which is JSON, as application/json.
	BodyJSON = "json"
	// BodyText sends Body as it is; its type is whatever Headers say.
	BodyText = "text"
	// BodyForm sends Parts as multipart/form-data: an upload.
	BodyForm = "form"
)

// TestPart is one field of an upload: a text value or a file.
type TestPart struct {
	Name  string `json:"name"`
	Value string `json:"value,omitempty"`
	// File names a stored test file by its id; empty for a text field.
	File string `json:"file,omitempty"`
	// Content is the file, read from the store just before a test is sent.
	Content *TestFileContent `json:"-"`
}

// What a JSONCheck asks of the value at its path.
const (
	// JSONPresent: the value is there and not null.
	JSONPresent = "present"
	// JSONNotEmpty: it is there and is not null, "", [] or {}.
	JSONNotEmpty = "not_empty"
	// JSONEqual: it is the text, number or true/false given as Value.
	JSONEqual = "equal"
)

// JSONCheck asks something of one value in a JSON answer.
type JSONCheck struct {
	// Path leads to the value: names joined by dots, positions in brackets,
	// as in data[0].embedding.
	Path  string `json:"path"`
	Is    string `json:"is"`
	Value string `json:"value,omitempty"`
}

// StreamCheck asks that the answer is a stream of server-sent events that
// ran to its end.
type StreamCheck struct {
	// MinEvents is how many events the stream must have at least.
	MinEvents int `json:"min_events"`
	// LastContains is text the stream's last event must contain, such as
	// [DONE]; empty asks nothing of it.
	LastContains string `json:"last_contains,omitempty"`
}

// Kind is what the test's request carries. A test stored before uploads
// existed has no kind of its own: its body, if any, is sent as it is.
func (t Test) Kind() string {
	switch {
	case t.BodyKind != "":
		return t.BodyKind
	case t.Body != "":
		return BodyText
	default:
		return BodyNone
	}
}

// Limits on a test's size, so a test is always something a person can read.
const (
	maxTestBody   = 256 << 10
	maxTestParts  = 20
	maxTestChecks = 20
)

var testMethods = map[string]bool{"GET": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true}

// validateTest checks a test and puts it in its stored form.
func (s *Service) validateTest(ctx context.Context, t Test) (Test, error) {
	if !t.Defined() {
		return Test{}, nil
	}
	t.Method = strings.ToUpper(strings.TrimSpace(t.Method))
	if t.Method == "" {
		t.Method = "GET"
	}
	if !testMethods[t.Method] {
		return t, invalidf("test method must be GET, POST, PUT, PATCH or DELETE")
	}
	if !strings.HasPrefix(t.Path, "/") {
		return t, invalidf("test path must start with /")
	}
	if t.ExpectStatus < 100 || t.ExpectStatus > 599 {
		return t, invalidf("test must expect an HTTP status between 100 and 599")
	}
	if t.TimeoutMs <= 0 {
		return t, invalidf("test time limit must be positive")
	}

	t.BodyKind = t.Kind()
	switch t.BodyKind {
	case BodyNone:
		t.Body, t.Parts = "", nil
	case BodyJSON:
		t.Parts = nil
		if len(t.Body) > maxTestBody {
			return t, invalidf("test body must be at most %d kB", maxTestBody>>10)
		}
		if !json.Valid([]byte(t.Body)) {
			return t, invalidf("test body is not valid JSON")
		}
	case BodyText:
		t.Parts = nil
		if len(t.Body) > maxTestBody {
			return t, invalidf("test body must be at most %d kB", maxTestBody>>10)
		}
	case BodyForm:
		t.Body = ""
		if len(t.Parts) == 0 {
			return t, invalidf("an upload needs at least one field")
		}
		if len(t.Parts) > maxTestParts {
			return t, invalidf("an upload has at most %d fields", maxTestParts)
		}
		for i := range t.Parts {
			p := &t.Parts[i]
			p.Name, p.File = strings.TrimSpace(p.Name), strings.TrimSpace(p.File)
			if p.Name == "" || strings.IndexFunc(p.Name, unicode.IsControl) >= 0 {
				return t, invalidf("every field of an upload needs a name")
			}
			if p.File != "" {
				if p.Value != "" {
					return t, invalidf("upload field %q is a file or a text, not both", p.Name)
				}
				if _, err := s.TestFile(ctx, p.File); err != nil {
					return t, invalidf("upload field %q names a file this region does not have; upload it again", p.Name)
				}
			}
		}
	default:
		return t, invalidf("test body must be none, json, text or form")
	}

	t.ExpectContentType = strings.ToLower(strings.TrimSpace(t.ExpectContentType))
	if t.ExpectMinBytes < 0 {
		return t, invalidf("the answer's least size must not be negative")
	}
	if len(t.ExpectJSON) > maxTestChecks || len(t.ExpectContains) > maxTestChecks {
		return t, invalidf("a test has at most %d checks of a kind", maxTestChecks)
	}
	for i := range t.ExpectJSON {
		c := &t.ExpectJSON[i]
		c.Path = strings.TrimSpace(c.Path)
		if _, err := parseJSONPath(c.Path); err != nil {
			return t, invalidf("JSON check %q: %v", c.Path, err)
		}
		switch c.Is {
		case JSONPresent, JSONNotEmpty:
			c.Value = ""
		case JSONEqual:
		default:
			return t, invalidf("JSON check %q must ask for present, not_empty or equal", c.Path)
		}
	}
	if t.ExpectStream != nil {
		if t.ExpectStream.MinEvents < 1 {
			t.ExpectStream.MinEvents = 1
		}
	}
	return t, nil
}

// prepareTest reads the files a test uploads, so the test can be sent.
func (s *Service) prepareTest(ctx context.Context, t Test) (Test, error) {
	if t.Kind() != BodyForm {
		return t, nil
	}
	parts := make([]TestPart, len(t.Parts))
	copy(parts, t.Parts)
	for i := range parts {
		if parts[i].File == "" {
			continue
		}
		content, err := s.TestFileContent(ctx, parts[i].File)
		if err != nil {
			return t, fmt.Errorf("the file of upload field %q is not in this region; open the app and upload it again", parts[i].Name)
		}
		parts[i].Content = content
	}
	t.Parts = parts
	return t, nil
}

// TestAnswer is what a runner answered a test with.
type TestAnswer struct {
	Status      int
	ContentType string
	// Body is the answer, or its start when the answer was longer than a
	// test reads.
	Body []byte
	// Tail is the answer's end when Body is only its start.
	Tail []byte
	// Size is the whole answer's length.
	Size int64
}

// Check holds an answer against what the test expects. It returns what is
// wrong with the answer, or nothing when it passes.
func (t Test) Check(a TestAnswer) string {
	if a.Status != t.ExpectStatus {
		return fmt.Sprintf("answered %d, expected %d: %s", a.Status, t.ExpectStatus, a.describe())
	}
	if t.ExpectContentType != "" {
		got := a.mediaType()
		if !strings.HasPrefix(got, t.ExpectContentType) {
			if got == "" {
				got = "no type"
			}
			return fmt.Sprintf("answer is %s, expected %s", got, t.ExpectContentType)
		}
	}
	if a.Size < t.ExpectMinBytes {
		return fmt.Sprintf("answer is %s, expected at least %s", formatBytes(a.Size), formatBytes(t.ExpectMinBytes))
	}
	for _, want := range t.ExpectContains {
		if !bytes.Contains(a.Body, []byte(want)) {
			return fmt.Sprintf("answer does not contain %q: %s", want, a.describe())
		}
	}
	if len(t.ExpectJSON) > 0 {
		if a.Size > int64(len(a.Body)) {
			return fmt.Sprintf("answer is %s, too long to read as JSON", formatBytes(a.Size))
		}
		decoder := json.NewDecoder(bytes.NewReader(a.Body))
		decoder.UseNumber()
		var doc any
		if err := decoder.Decode(&doc); err != nil {
			return fmt.Sprintf("answer is not JSON: %s", a.describe())
		}
		for _, check := range t.ExpectJSON {
			if problem := check.problem(doc); problem != "" {
				return problem + ": " + a.describe()
			}
		}
	}
	if t.ExpectStream != nil {
		if problem := t.ExpectStream.problem(a); problem != "" {
			return problem
		}
	}
	return ""
}

func (a TestAnswer) mediaType() string {
	media, _, err := mime.ParseMediaType(a.ContentType)
	if err != nil {
		return strings.ToLower(strings.TrimSpace(a.ContentType))
	}
	return media
}

// describe is the start of an answer a person can read, or what kind of
// thing the answer is when it is not text.
func (a TestAnswer) describe() string {
	if a.Size == 0 {
		return "an empty answer"
	}
	start := a.Body
	if len(start) > 600 {
		start = start[:600]
		// The cut can land inside a character; that alone does not make it binary.
		for trimmed := 0; trimmed < utf8.UTFMax && !utf8.Valid(start); trimmed++ {
			start = start[:len(start)-1]
		}
	}
	if utf8.Valid(start) && bytes.IndexFunc(start, func(r rune) bool { return unicode.IsControl(r) && !unicode.IsSpace(r) }) < 0 {
		text := strings.TrimSpace(string(start))
		if utf8.RuneCountInString(text) > 200 {
			text = string([]rune(text)[:200]) + "…"
		}
		return text
	}
	kind := a.mediaType()
	if kind == "" {
		kind = "data that is not text"
	}
	return fmt.Sprintf("%s, %s", kind, formatBytes(a.Size))
}

func formatBytes(n int64) string {
	switch {
	case n < 1000:
		return fmt.Sprintf("%d bytes", n)
	case n < 1000*1000:
		return fmt.Sprintf("%.1f kB", float64(n)/1000)
	default:
		return fmt.Sprintf("%.1f MB", float64(n)/(1000*1000))
	}
}

// A step of a JSON path: a name in an object or a position in a list.
type pathStep struct {
	name  string
	index int
	list  bool
}

// parseJSONPath reads a path such as data[0].embedding or choices.0.message.
func parseJSONPath(path string) ([]pathStep, error) {
	if path == "" {
		return nil, fmt.Errorf("a path is needed, such as text or data[0].embedding")
	}
	var steps []pathStep
	for _, segment := range strings.Split(path, ".") {
		name, rest, _ := strings.Cut(segment, "[")
		if name != "" {
			if n, err := strconv.Atoi(name); err == nil && n >= 0 {
				steps = append(steps, pathStep{index: n, list: true})
			} else {
				steps = append(steps, pathStep{name: name})
			}
		} else if rest == "" {
			return nil, fmt.Errorf("the path has an empty step")
		}
		for rest != "" {
			number, after, closed := strings.Cut(rest, "]")
			n, err := strconv.Atoi(number)
			if !closed || err != nil || n < 0 {
				return nil, fmt.Errorf("a position is a number in brackets, as in [0]")
			}
			steps = append(steps, pathStep{index: n, list: true})
			if after == "" {
				break
			}
			if !strings.HasPrefix(after, "[") {
				return nil, fmt.Errorf("after a position comes a dot or another position")
			}
			rest = after[1:]
		}
	}
	return steps, nil
}

// at follows the path into doc.
func at(doc any, steps []pathStep) (any, bool) {
	for _, step := range steps {
		switch node := doc.(type) {
		case map[string]any:
			key := step.name
			if step.list {
				key = strconv.Itoa(step.index)
			}
			next, ok := node[key]
			if !ok {
				return nil, false
			}
			doc = next
		case []any:
			if !step.list || step.index >= len(node) {
				return nil, false
			}
			doc = node[step.index]
		default:
			return nil, false
		}
	}
	return doc, true
}

func (c JSONCheck) problem(doc any) string {
	steps, err := parseJSONPath(c.Path)
	if err != nil {
		return fmt.Sprintf("JSON check %q cannot be read", c.Path)
	}
	value, found := at(doc, steps)
	if !found || value == nil {
		return fmt.Sprintf("answer has no %s", c.Path)
	}
	switch c.Is {
	case JSONNotEmpty:
		empty := false
		switch v := value.(type) {
		case string:
			empty = strings.TrimSpace(v) == ""
		case []any:
			empty = len(v) == 0
		case map[string]any:
			empty = len(v) == 0
		}
		if empty {
			return fmt.Sprintf("answer's %s is empty", c.Path)
		}
	case JSONEqual:
		var got string
		switch v := value.(type) {
		case string:
			got = v
		case json.Number:
			got = v.String()
		case bool:
			got = strconv.FormatBool(v)
		default:
			return fmt.Sprintf("answer's %s is not a text, a number or true/false", c.Path)
		}
		if got != c.Value {
			return fmt.Sprintf("answer's %s is %q, expected %q", c.Path, got, c.Value)
		}
	}
	return ""
}

// streamEvents returns the data of each server-sent event in text.
func streamEvents(text []byte) []string {
	var events []string
	var data []string
	flush := func() {
		if len(data) > 0 {
			events = append(events, strings.Join(data, "\n"))
			data = nil
		}
	}
	for _, line := range strings.Split(strings.ReplaceAll(string(text), "\r\n", "\n"), "\n") {
		if line == "" {
			flush()
			continue
		}
		if value, ok := strings.CutPrefix(line, "data:"); ok {
			data = append(data, strings.TrimPrefix(value, " "))
		}
	}
	flush()
	return events
}

func (c StreamCheck) problem(a TestAnswer) string {
	events := streamEvents(a.Body)
	if len(events) < c.MinEvents {
		if len(events) == 0 {
			return "answer is not a stream of events: " + a.describe()
		}
		return fmt.Sprintf("the stream had %d events, expected at least %d", len(events), c.MinEvents)
	}
	if c.LastContains == "" {
		return ""
	}
	last := events[len(events)-1]
	if a.Size > int64(len(a.Body)) {
		// Only the stream's start was kept whole; its end is in the tail.
		ending := streamEvents(a.Tail)
		if len(ending) == 0 {
			return "the stream's last event could not be read"
		}
		last = ending[len(ending)-1]
	}
	if !strings.Contains(last, c.LastContains) {
		if utf8.RuneCountInString(last) > 120 {
			last = string([]rune(last)[:120]) + "…"
		}
		return fmt.Sprintf("the stream's last event does not contain %q: %s", c.LastContains, last)
	}
	return ""
}
