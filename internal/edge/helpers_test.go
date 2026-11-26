package edge

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Livepeer-Open-Pool/pool/internal/ledger"
	"github.com/Livepeer-Open-Pool/pool/internal/store"
)

func textLogger(w io.Writer) *slog.Logger { return slog.New(slog.NewTextHandler(w, nil)) }

func newServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

// books is the pool service's own ledger over a database of its own, for
// putting the edge's events through the reader they are written for.
type books struct {
	db     *store.DB
	ledger *ledger.Ledger
}

func newLedger(t *testing.T) *books {
	t.Helper()
	db, err := store.Open(filepath.Join(t.TempDir(), "openpool.db"))
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return &books{db: db, ledger: ledger.New(db, nil, quiet())}
}

func (b *books) apply(raw []byte) error { return b.ledger.Apply(context.Background(), raw) }

// earned is what the ledger has booked to a member for an app in a round.
func (b *books) earned(t *testing.T, memberID, app string, round int64) (feeWei string, sessions int64) {
	t.Helper()
	err := b.db.Tx(context.Background(), func(tx *sql.Tx) error {
		return tx.QueryRow(`SELECT fee_wei, sessions FROM earnings WHERE member_id = ? AND app = ? AND round = ?`, memberID, app, round).Scan(&feeWei, &sessions)
	})
	require.NoError(t, err)
	return feeWei, sessions
}
