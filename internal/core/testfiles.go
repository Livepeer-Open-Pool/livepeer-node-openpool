package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"errors"
	"mime"
	"path"
	"regexp"
	"strings"
	"time"
	"unicode"
)

// A test that uploads something needs a file to upload. A region holds two
// kinds: samples that come with the pool service, and files the operator
// uploaded. A file is named by its content, so the same file has the same
// id in every region and a test copied to another region still names it.

// MaxTestFileBytes is the largest file a test may upload.
const MaxTestFileBytes = 5 << 20

// unusedTestFileAge is how long an uploaded file no test names is kept: long
// enough to finish the app it was uploaded for.
const unusedTestFileAge = 24 * time.Hour

const (
	samplePrefix = "sample:"
	uploadPrefix = "sha256:"
)

//go:embed samples
var sampleFiles embed.FS

// samples are the files that come with the pool service, in the order they
// are listed.
var samples = []TestFile{
	{ID: samplePrefix + "speech.wav", Name: "speech.wav", ContentType: "audio/wav", Sample: true, About: "A spoken sentence in English, four seconds long"},
	{ID: samplePrefix + "image.png", Name: "image.png", ContentType: "image/png", Sample: true, About: "A 256 × 256 picture"},
}

// TestFile describes a file a test can upload.
type TestFile struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
	// Sample is true for a file that comes with the pool service.
	Sample bool `json:"sample"`
	// About says what a sample is.
	About     string     `json:"about,omitempty"`
	CreatedAt *time.Time `json:"created_at,omitempty"`
}

// TestFileContent is a file with what is in it.
type TestFileContent struct {
	TestFile
	Data []byte `json:"data"`
}

func sample(id string) (*TestFileContent, bool) {
	for _, s := range samples {
		if s.ID != id {
			continue
		}
		data, err := sampleFiles.ReadFile(path.Join("samples", s.Name))
		if err != nil {
			return nil, false
		}
		s.Size = int64(len(data))
		return &TestFileContent{TestFile: s, Data: data}, true
	}
	return nil, false
}

var uploadIDPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// TestFiles lists the files a test in this region can upload: the samples,
// then what the operator uploaded, newest first.
func (s *Service) TestFiles(ctx context.Context) ([]TestFile, error) {
	files := []TestFile{}
	for _, f := range samples {
		if content, ok := sample(f.ID); ok {
			files = append(files, content.TestFile)
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, name, content_type, size, created_at FROM test_files ORDER BY created_at DESC, id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var f TestFile
		var created int64
		if err := rows.Scan(&f.ID, &f.Name, &f.ContentType, &f.Size, &created); err != nil {
			return nil, err
		}
		f.CreatedAt = optionalTime(created)
		files = append(files, f)
	}
	return files, rows.Err()
}

// TestFile describes one file.
func (s *Service) TestFile(ctx context.Context, id string) (*TestFile, error) {
	if content, ok := sample(id); ok {
		return &content.TestFile, nil
	}
	var f TestFile
	var created int64
	err := s.db.QueryRowContext(ctx, `SELECT id, name, content_type, size, created_at FROM test_files WHERE id = ?`, id).
		Scan(&f.ID, &f.Name, &f.ContentType, &f.Size, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, notFoundf("this region has no test file %s", id)
	}
	if err != nil {
		return nil, err
	}
	f.CreatedAt = optionalTime(created)
	return &f, nil
}

// TestFileContent returns one file with what is in it.
func (s *Service) TestFileContent(ctx context.Context, id string) (*TestFileContent, error) {
	if content, ok := sample(id); ok {
		return content, nil
	}
	f, err := s.TestFile(ctx, id)
	if err != nil {
		return nil, err
	}
	content := &TestFileContent{TestFile: *f}
	if err := s.db.QueryRowContext(ctx, `SELECT data FROM test_files WHERE id = ?`, id).Scan(&content.Data); err != nil {
		return nil, err
	}
	return content, nil
}

// SaveTestFile stores a file for tests to upload and returns its
// description. Storing a file the region already has changes nothing and
// returns the one it has.
func (s *Service) SaveTestFile(ctx context.Context, actor, name, contentType string, data []byte) (*TestFile, error) {
	name = path.Base(strings.ReplaceAll(strings.TrimSpace(name), `\`, "/"))
	if name == "" || name == "." || name == "/" || len(name) > 200 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return nil, invalidf("a test file needs a name of 1 to 200 printable characters")
	}
	if len(data) == 0 {
		return nil, invalidf("the file is empty")
	}
	if len(data) > MaxTestFileBytes {
		return nil, invalidf("a test file is at most %d MB; %s is %s", MaxTestFileBytes>>20, name, formatBytes(int64(len(data))))
	}
	media, _, err := mime.ParseMediaType(contentType)
	if err != nil || media == "" {
		media = "application/octet-stream"
	}
	sum := sha256.Sum256(data)
	id := uploadPrefix + hex.EncodeToString(sum[:])

	now := s.nowMs()
	res, err := s.db.ExecContext(ctx, `INSERT INTO test_files (id, name, content_type, size, data, created_at) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO NOTHING`, id, name, media, len(data), data, now)
	if err != nil {
		return nil, err
	}
	if added, _ := res.RowsAffected(); added > 0 {
		if err := s.audit(ctx, s.db, actor, "testfile.upload", id, name); err != nil {
			return nil, err
		}
	}
	if err := s.dropUnusedTestFiles(ctx, id); err != nil {
		s.log.Warn("removing test files no app uses", "err", err)
	}
	return s.TestFile(ctx, id)
}

// dropUnusedTestFiles removes uploaded files that no app's test names and
// that are old enough for their app to have been saved. keep is never removed.
func (s *Service) dropUnusedTestFiles(ctx context.Context, keep string) error {
	cutoff := s.now().Add(-unusedTestFileAge).UnixMilli()
	_, err := s.db.ExecContext(ctx, `DELETE FROM test_files WHERE id != ? AND created_at < ?
		AND NOT EXISTS (SELECT 1 FROM apps WHERE instr(apps.test, test_files.id) > 0)`, keep, cutoff)
	return err
}

// IsTestFileID says whether id has the form of a file's id.
func IsTestFileID(id string) bool {
	return strings.HasPrefix(id, samplePrefix) || uploadIDPattern.MatchString(id)
}
