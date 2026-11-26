package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum"
	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rpc"

	"github.com/Livepeer-Open-Pool/pool/internal/store"
)

// The pot, read from the chain.
//
// The go-livepeer fork published an event for each ticket it redeemed.
// livepeer/node says nothing, so the pool service reads the chain itself:
// TicketBroker logs every winning ticket it pays out, with the orchestrator
// it paid as an indexed field. An orchestrator may run several regions, each
// with a pool of its own, so a region counts only the redemptions its own
// node sent: those whose transaction came from the region's redemption
// wallet, which no other region uses.
//
// What is counted is the amount TicketBroker moved (WinningTicketTransfer),
// not the ticket's face value: a customer whose deposit and reserve ran short
// pays less than the face value, and a pool must not pay out money the
// orchestrator did not get.
//
// Only finalized blocks are read, so nothing counted is ever taken back. The
// round a redemption is booked in is the round of its block, taken from
// RoundsManager's NewRound logs in the same span of blocks: TicketBroker
// redeems only in an initialized round, so the last NewRound before a
// redemption names its round, and no archive node is needed to know it.

// Chain is the Ethereum node the pot is read from. *ethclient.Client is one.
type Chain interface {
	ChainID(ctx context.Context) (*big.Int, error)
	HeaderByNumber(ctx context.Context, number *big.Int) (*types.Header, error)
	FilterLogs(ctx context.Context, q ethereum.FilterQuery) ([]types.Log, error)
	TransactionByHash(ctx context.Context, hash ethcommon.Hash) (tx *types.Transaction, isPending bool, err error)
	CallContract(ctx context.Context, msg ethereum.CallMsg, blockNumber *big.Int) ([]byte, error)
}

// ChainConfig says whose redemptions to count and where.
type ChainConfig struct {
	ChainID int64
	// Controller is the Livepeer protocol's Controller contract, which names
	// the TicketBroker and the RoundsManager.
	Controller ethcommon.Address
	// Orchestrator is the on-chain orchestrator the tickets pay.
	Orchestrator ethcommon.Address
	// Wallet is the account this region's node redeems with.
	Wallet ethcommon.Address
}

const (
	// maxSpan is the most blocks asked for in one query; Ethereum nodes limit
	// how many they will search.
	maxSpan = 10_000
	// queriesPerPass bounds one pass, so catching up after a long stop does
	// not hold up whatever else waits on the pass.
	queriesPerPass = 50
)

var (
	topicTicketTransfer = crypto.Keccak256Hash([]byte("WinningTicketTransfer(address,address,uint256)"))
	topicNewRound       = crypto.Keccak256Hash([]byte("NewRound(uint256,bytes32)"))
	finalized           = big.NewInt(int64(rpc.FinalizedBlockNumber))
)

// ChainReader records the region's redemptions from the chain.
type ChainReader struct {
	ledger *Ledger
	db     *store.DB
	chain  Chain
	cfg    ChainConfig

	mu   sync.Mutex // one pass at a time
	span uint64

	lastMu      sync.Mutex // what the last pass came to
	lastErr     string
	lastErrFrom time.Time
	broker      ethcommon.Address
	rounds      ethcommon.Address
	checked     bool
	signer      types.Signer
}

// NewChainReader returns a reader that books what it finds in books.
func NewChainReader(books *Ledger, chain Chain, cfg ChainConfig) *ChainReader {
	return &ChainReader{ledger: books, db: books.db, chain: chain, cfg: cfg, span: maxSpan,
		signer: types.LatestSignerForChainID(big.NewInt(cfg.ChainID))}
}

// call reads a contract at a block; nil is the latest.
func (c *ChainReader) call(ctx context.Context, to ethcommon.Address, block *big.Int, signature string, args ...[]byte) ([]byte, error) {
	data := crypto.Keccak256([]byte(signature))[:4]
	for _, arg := range args {
		data = append(data, arg...)
	}
	out, err := c.chain.CallContract(ctx, ethereum.CallMsg{To: &to, Data: data}, block)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", signature, err)
	}
	if len(out) != 32 {
		return nil, fmt.Errorf("%s answered %d bytes, not a single value", signature, len(out))
	}
	return out, nil
}

// prepare checks the node is on the right chain and asks the Controller where
// the two contracts are. It is done once; the Controller names proxies, which
// stay where they are when the protocol is upgraded.
func (c *ChainReader) prepare(ctx context.Context) error {
	if c.checked {
		return nil
	}
	id, err := c.chain.ChainID(ctx)
	if err != nil {
		return fmt.Errorf("Ethereum node did not report its chain: %w", err)
	}
	if id.Cmp(big.NewInt(c.cfg.ChainID)) != 0 {
		return fmt.Errorf("Ethereum node is on chain %s, the pool is configured for chain %d", id, c.cfg.ChainID)
	}
	for name, to := range map[string]*ethcommon.Address{"TicketBroker": &c.broker, "RoundsManager": &c.rounds} {
		out, err := c.call(ctx, c.cfg.Controller, nil, "getContract(bytes32)", crypto.Keccak256([]byte(name)))
		if err != nil {
			return err
		}
		*to = ethcommon.BytesToAddress(out)
		if *to == (ethcommon.Address{}) {
			return fmt.Errorf("the Controller at %s names no %s: is OPENPOOL_CONTROLLER_ADDRESS right for this chain?", c.cfg.Controller.Hex(), name)
		}
	}
	c.checked = true
	return nil
}

type cursor struct {
	next  uint64 // the first block not yet read
	round int64  // the round as of the block before it
}

func (c *ChainReader) cursor(ctx context.Context) (cursor, bool, error) {
	var cur cursor
	err := c.db.QueryRowContext(ctx, `SELECT next_block, round FROM chain_scan WHERE id = 1`).Scan(&cur.next, &cur.round)
	if errors.Is(err, sql.ErrNoRows) {
		return cur, false, nil
	}
	return cur, err == nil, err
}

// ReadThrough is the round the chain has been read into: every redemption of
// an earlier round is in the books. It is false until the first pass.
func (c *ChainReader) ReadThrough(ctx context.Context) (round int64, ok bool, err error) {
	cur, ok, err := c.cursor(ctx)
	return cur.round, ok, err
}

// begin starts the reading at the finalized block. What was redeemed before
// is not looked for: until now redemptions were counted from the
// orchestrator's events.
func (c *ChainReader) begin(ctx context.Context, head *types.Header) (cursor, error) {
	out, err := c.call(ctx, c.rounds, head.Number, "lastInitializedRound()")
	if err != nil {
		return cursor{}, err
	}
	round := new(big.Int).SetBytes(out)
	if !round.IsInt64() || round.Sign() <= 0 {
		return cursor{}, fmt.Errorf("RoundsManager reports round %s", round)
	}
	cur := cursor{next: head.Number.Uint64() + 1, round: round.Int64()}
	_, err = c.db.ExecContext(ctx, `INSERT INTO chain_scan (id, next_block, round, updated_at) VALUES (1, ?, ?, ?) ON CONFLICT (id) DO NOTHING`,
		cur.next, cur.round, c.ledger.now().UnixMilli())
	if err != nil {
		return cursor{}, err
	}
	c.ledger.log.Info("the pot is read from the chain from here on", "block", cur.next, "round", cur.round,
		"orchestrator", c.cfg.Orchestrator.Hex(), "redemption_wallet", c.cfg.Wallet.Hex())
	return cur, nil
}

// ChainStatus is how far the chain has been read for redemptions, for an
// operator asking why a payout window has not closed.
type ChainStatus struct {
	// ReadThroughBlock is the last block read, and Round the round as of it:
	// every redemption up to there is in the books.
	ReadThroughBlock uint64 `json:"read_through_block"`
	Round            int64  `json:"round"`
	// ReadAt is when the reading last moved forward.
	ReadAt time.Time `json:"read_at"`
	// Error is why the last pass failed, and ErrorSince when passes began
	// to fail; empty while they succeed.
	Error      string     `json:"error,omitempty"`
	ErrorSince *time.Time `json:"error_since,omitempty"`
}

// Status reports how far the reading has got and whether it is stuck. It is
// false until the first pass has begun the reading.
func (c *ChainReader) Status(ctx context.Context) (ChainStatus, bool, error) {
	var status ChainStatus
	var next uint64
	var readAt int64
	err := c.db.QueryRowContext(ctx, `SELECT next_block, round, updated_at FROM chain_scan WHERE id = 1`).Scan(&next, &status.Round, &readAt)
	began := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return status, false, err
	}
	if began {
		status.ReadThroughBlock, status.ReadAt = next-1, time.UnixMilli(readAt).UTC()
	}
	c.lastMu.Lock()
	defer c.lastMu.Unlock()
	if c.lastErr != "" {
		since := c.lastErrFrom
		status.Error, status.ErrorSince = c.lastErr, &since
	}
	// A reader that has never managed a pass has something to say too.
	return status, began || status.Error != "", nil
}

// Scan is one pass: it reads the finalized blocks not yet read and records
// the region's redemptions in them. It can be called at any time and as
// often as wanted; a block is read once, and a pass that fails loses nothing.
func (c *ChainReader) Scan(ctx context.Context) error {
	err := c.scan(ctx)
	c.lastMu.Lock()
	defer c.lastMu.Unlock()
	switch {
	case err == nil:
		c.lastErr = ""
	case c.lastErr == "":
		c.lastErr, c.lastErrFrom = err.Error(), c.ledger.now().UTC()
	default:
		c.lastErr = err.Error() // still failing: since when is kept
	}
	return err
}

func (c *ChainReader) scan(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.prepare(ctx); err != nil {
		return err
	}
	head, err := c.chain.HeaderByNumber(ctx, finalized)
	if err != nil {
		return fmt.Errorf("finalized block: %w", err)
	}
	cur, ok, err := c.cursor(ctx)
	if err != nil {
		return err
	}
	if !ok {
		_, err := c.begin(ctx, head)
		return err
	}
	// A node that limits how many blocks it searches says so in words of its
	// own, so any refusal is answered by asking for half as many. Once a pass
	// has been refused it asks for no more than it settled on; a pass that is
	// not refused asks for twice as many each time, so a failure that was
	// something else does not narrow the reading for good.
	refused := false
	for queries := 0; cur.next <= head.Number.Uint64() && queries < queriesPerPass; queries++ {
		to := min(cur.next+c.span-1, head.Number.Uint64())
		next, err := c.read(ctx, cur, to)
		if err != nil {
			if to == cur.next || ctx.Err() != nil {
				return fmt.Errorf("blocks %d to %d: %w", cur.next, to, err)
			}
			c.span, refused = (to-cur.next+1)/2, true
			continue
		}
		cur = next
		if !refused {
			c.span = min(c.span*2, maxSpan)
		}
	}
	return nil
}

type redemption struct {
	log   types.Log
	round int64
	at    int64
}

// read records the redemptions in blocks cur.next to to and moves the cursor
// past them, in one transaction.
func (c *ChainReader) read(ctx context.Context, cur cursor, to uint64) (cursor, error) {
	from, last := new(big.Int).SetUint64(cur.next), new(big.Int).SetUint64(to)
	transfers, err := c.chain.FilterLogs(ctx, ethereum.FilterQuery{FromBlock: from, ToBlock: last, Addresses: []ethcommon.Address{c.broker},
		Topics: [][]ethcommon.Hash{{topicTicketTransfer}, nil, {ethcommon.BytesToHash(c.cfg.Orchestrator.Bytes())}}})
	if err != nil {
		return cur, fmt.Errorf("TicketBroker logs: %w", err)
	}
	rounds, err := c.chain.FilterLogs(ctx, ethereum.FilterQuery{FromBlock: from, ToBlock: last, Addresses: []ethcommon.Address{c.rounds},
		Topics: [][]ethcommon.Hash{{topicNewRound}}})
	if err != nil {
		return cur, fmt.Errorf("RoundsManager logs: %w", err)
	}
	logs := append(transfers, rounds...)
	sort.Slice(logs, func(i, j int) bool {
		if logs[i].BlockNumber != logs[j].BlockNumber {
			return logs[i].BlockNumber < logs[j].BlockNumber
		}
		return logs[i].Index < logs[j].Index
	})

	round := cur.round
	var found []redemption
	for _, entry := range logs {
		if entry.Removed || entry.BlockNumber < cur.next || entry.BlockNumber > to {
			continue
		}
		if entry.Address == c.rounds {
			if len(entry.Topics) != 2 || entry.Topics[0] != topicNewRound {
				return cur, fmt.Errorf("RoundsManager log %s:%d is not a NewRound", entry.TxHash.Hex(), entry.Index)
			}
			started := new(big.Int).SetBytes(entry.Topics[1].Bytes())
			if !started.IsInt64() || started.Sign() <= 0 {
				return cur, fmt.Errorf("RoundsManager log %s:%d starts round %s", entry.TxHash.Hex(), entry.Index, started)
			}
			round = started.Int64()
			continue
		}
		if len(entry.Topics) != 3 || entry.Topics[0] != topicTicketTransfer || len(entry.Data) != 32 ||
			ethcommon.BytesToAddress(entry.Topics[2].Bytes()) != c.cfg.Orchestrator {
			return cur, fmt.Errorf("TicketBroker log %s:%d is not a ticket paid to %s", entry.TxHash.Hex(), entry.Index, c.cfg.Orchestrator.Hex())
		}
		tx, _, err := c.chain.TransactionByHash(ctx, entry.TxHash)
		if err != nil {
			return cur, fmt.Errorf("transaction %s: %w", entry.TxHash.Hex(), err)
		}
		sender, err := types.Sender(c.signer, tx)
		if err != nil {
			return cur, fmt.Errorf("transaction %s: %w", entry.TxHash.Hex(), err)
		}
		if sender != c.cfg.Wallet {
			continue // another region's node redeemed this one
		}
		at := int64(entry.BlockTimestamp) * 1000
		if at == 0 {
			header, err := c.chain.HeaderByNumber(ctx, new(big.Int).SetUint64(entry.BlockNumber))
			if err != nil {
				return cur, fmt.Errorf("block %d: %w", entry.BlockNumber, err)
			}
			at = int64(header.Time) * 1000
		}
		found = append(found, redemption{log: entry, round: round, at: at})
	}

	next := cursor{next: to + 1, round: round}
	err = c.db.Tx(ctx, func(tx *sql.Tx) error {
		for _, r := range found {
			if err := c.record(ctx, tx, r); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, `UPDATE chain_scan SET next_block = ?, round = ?, updated_at = ? WHERE id = 1`,
			next.next, next.round, c.ledger.now().UnixMilli())
		return err
	})
	if err != nil {
		return cur, err
	}
	for _, r := range found {
		c.ledger.log.Info("redemption read from the chain", "tx", r.log.TxHash.Hex(), "wei", new(big.Int).SetBytes(r.log.Data), "round", r.round)
	}
	return next, nil
}

// chainEventPrefix marks a redemption read from the chain. Its id is the
// transaction and the log's place in the block, which nothing else shares.
const chainEventPrefix = "chain:"

func (c *ChainReader) record(ctx context.Context, tx *sql.Tx, r redemption) error {
	hash := strings.ToLower(r.log.TxHash.Hex())
	// An orchestrator that reports its own redemptions (the go-livepeer fork)
	// may already have reported this one.
	var reported int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM redemptions WHERE lower(tx_hash) = ? AND event_id NOT LIKE ?`,
		hash, chainEventPrefix+"%").Scan(&reported); err != nil {
		return err
	}
	if reported > 0 {
		return nil
	}
	round, err := bookRound(ctx, tx, r.round)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO redemptions (event_id, round, face_value_wei, sender, tx_hash, at) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (event_id) DO NOTHING`,
		fmt.Sprintf("%s%s:%d", chainEventPrefix, hash, r.log.Index), round, new(big.Int).SetBytes(r.log.Data).String(),
		strings.ToLower(ethcommon.BytesToAddress(r.log.Topics[1].Bytes()).Hex()), hash, r.at)
	return err
}
