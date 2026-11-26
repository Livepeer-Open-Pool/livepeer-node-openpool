package ledger_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum"
	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/stretchr/testify/require"

	"github.com/Livepeer-Open-Pool/pool/internal/ledger"
	"github.com/Livepeer-Open-Pool/pool/internal/store"
)

const potChainID = 1337

var (
	controllerAddress = ethcommon.HexToAddress("0x00000000000000000000000000000000000000c0")
	brokerAddress     = ethcommon.HexToAddress("0x00000000000000000000000000000000000000b0")
	roundsAddress     = ethcommon.HexToAddress("0x00000000000000000000000000000000000000a0")
	orchestrator      = ethcommon.HexToAddress("0x5263000000000000000000000000000000000077")
	otherOrchestrator = ethcommon.HexToAddress("0x9999000000000000000000000000000000000099")
	customer          = ethcommon.HexToAddress("0xc100000000000000000000000000000000000001")
)

// potChain is an Ethereum node in memory, enough of one to be read for
// redemptions: blocks, the logs in them, the transactions that made the
// logs, a finalized block, and the two views of the Livepeer protocol the
// reader calls. It answers log queries the way eth_getLogs does: an
// inclusive range of blocks, one address, and a topic matched by position.
type potChain struct {
	mu        sync.Mutex
	chainID   int64
	head      uint64 // the latest block
	finalized uint64
	logs      []types.Log
	txs       map[ethcommon.Hash]*types.Transaction
	nonces    map[ethcommon.Address]uint64
	// round is the last initialized round as of each block where it changed.
	rounds map[uint64]int64
	// maxSpan, when set, is the most blocks one log query may cover.
	maxSpan uint64
	// failing makes every request fail, as a node that is down does.
	failing error
	// logsFailing makes log queries alone fail.
	logsFailing error
	// refusals counts log queries that were not answered.
	refusals int
}

func newPotChain(round int64) *potChain {
	return &potChain{chainID: potChainID, txs: map[ethcommon.Hash]*types.Transaction{}, nonces: map[ethcommon.Address]uint64{},
		rounds: map[uint64]int64{0: round}}
}

// mine adds empty blocks.
func (c *potChain) mine(blocks uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.head += blocks
}

// finalize makes every block so far final.
func (c *potChain) finalize() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.finalized = c.head
}

func (c *potChain) set(change func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	change()
}

// transact mines one block holding a transaction signed by key, with the
// logs it produced, and returns the transaction's hash.
func (c *potChain) transact(t *testing.T, key *ecdsa.PrivateKey, logs ...types.Log) ethcommon.Hash {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	from := crypto.PubkeyToAddress(key.PublicKey)
	tx, err := types.SignNewTx(key, types.LatestSignerForChainID(big.NewInt(c.chainID)), &types.DynamicFeeTx{
		ChainID: big.NewInt(c.chainID), Nonce: c.nonces[from], To: &brokerAddress, Gas: 200_000, GasFeeCap: big.NewInt(1), GasTipCap: big.NewInt(1),
	})
	require.NoError(t, err)
	c.nonces[from]++
	c.head++
	c.txs[tx.Hash()] = tx
	for i, entry := range logs {
		entry.BlockNumber, entry.TxHash, entry.Index = c.head, tx.Hash(), uint(i)
		entry.BlockTimestamp = 1_700_000_000 + c.head
		c.logs = append(c.logs, entry)
	}
	return tx.Hash()
}

func word(n *big.Int) []byte { return ethcommon.LeftPadBytes(n.Bytes(), 32) }

// ticketPaid is the log TicketBroker writes when it pays a winning ticket.
func ticketPaid(recipient ethcommon.Address, amount int64) types.Log {
	return types.Log{Address: brokerAddress, Data: word(big.NewInt(amount)), Topics: []ethcommon.Hash{
		crypto.Keccak256Hash([]byte("WinningTicketTransfer(address,address,uint256)")),
		ethcommon.BytesToHash(customer.Bytes()), ethcommon.BytesToHash(recipient.Bytes())}}
}

// ticketRedeemed is the log TicketBroker writes beside it, with the ticket's
// face value; the reader must not take it for the money.
func ticketRedeemed(recipient ethcommon.Address, faceValue int64) types.Log {
	return types.Log{Address: brokerAddress, Data: bytes.Repeat(word(big.NewInt(faceValue)), 5), Topics: []ethcommon.Hash{
		crypto.Keccak256Hash([]byte("WinningTicketRedeemed(address,address,uint256,uint256,uint256,uint256,bytes)")),
		ethcommon.BytesToHash(customer.Bytes()), ethcommon.BytesToHash(recipient.Bytes())}}
}

// newRound mines the block that initializes a round.
func (c *potChain) newRound(t *testing.T, key *ecdsa.PrivateKey, round int64, more ...types.Log) {
	t.Helper()
	logs := append([]types.Log{{Address: roundsAddress, Data: word(big.NewInt(1)), Topics: []ethcommon.Hash{
		crypto.Keccak256Hash([]byte("NewRound(uint256,bytes32)")), ethcommon.BytesToHash(word(big.NewInt(round)))}}}, more...)
	c.transact(t, key, logs...)
	c.set(func() { c.rounds[c.head] = round })
}

func (c *potChain) ChainID(ctx context.Context) (*big.Int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return big.NewInt(c.chainID), c.failing
}

func (c *potChain) HeaderByNumber(ctx context.Context, number *big.Int) (*types.Header, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failing != nil {
		return nil, c.failing
	}
	n := c.head
	switch {
	case number == nil:
	case number.Int64() == int64(rpc.FinalizedBlockNumber):
		n = c.finalized
	case number.Sign() < 0 || number.Uint64() > c.head:
		return nil, ethereum.NotFound
	default:
		n = number.Uint64()
	}
	return &types.Header{Number: new(big.Int).SetUint64(n), Time: 1_700_000_000 + n}, nil
}

func (c *potChain) FilterLogs(ctx context.Context, q ethereum.FilterQuery) ([]types.Log, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failing != nil {
		return nil, c.failing
	}
	from, to := q.FromBlock.Uint64(), q.ToBlock.Uint64()
	if c.logsFailing != nil {
		c.refusals++
		return nil, c.logsFailing
	}
	if c.maxSpan > 0 && to-from+1 > c.maxSpan {
		c.refusals++
		return nil, fmt.Errorf("query exceeds max block range %d", c.maxSpan)
	}
	var out []types.Log
	for _, entry := range c.logs {
		if entry.BlockNumber < from || entry.BlockNumber > to || !contains(q.Addresses, entry.Address) {
			continue
		}
		matches := true
		for i, wanted := range q.Topics {
			if len(wanted) > 0 && (i >= len(entry.Topics) || !contains(wanted, entry.Topics[i])) {
				matches = false
			}
		}
		if matches {
			out = append(out, entry)
		}
	}
	return out, nil
}

func contains[T comparable](list []T, item T) bool {
	for _, v := range list {
		if v == item {
			return true
		}
	}
	return false
}

func (c *potChain) TransactionByHash(ctx context.Context, hash ethcommon.Hash) (*types.Transaction, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failing != nil {
		return nil, false, c.failing
	}
	tx, ok := c.txs[hash]
	if !ok {
		return nil, false, ethereum.NotFound
	}
	return tx, false, nil
}

func (c *potChain) CallContract(ctx context.Context, msg ethereum.CallMsg, block *big.Int) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failing != nil {
		return nil, c.failing
	}
	selector := func(signature string) []byte { return crypto.Keccak256([]byte(signature))[:4] }
	switch {
	case *msg.To == controllerAddress && bytes.HasPrefix(msg.Data, selector("getContract(bytes32)")):
		switch ethcommon.BytesToHash(msg.Data[4:]) {
		case crypto.Keccak256Hash([]byte("TicketBroker")):
			return ethcommon.LeftPadBytes(brokerAddress.Bytes(), 32), nil
		case crypto.Keccak256Hash([]byte("RoundsManager")):
			return ethcommon.LeftPadBytes(roundsAddress.Bytes(), 32), nil
		}
		return make([]byte, 32), nil
	case *msg.To == roundsAddress && bytes.Equal(msg.Data, selector("lastInitializedRound()")):
		at := c.head
		if block != nil {
			at = block.Uint64()
		}
		var latest uint64
		for changed := range c.rounds {
			if changed <= at && changed >= latest {
				latest = changed
			}
		}
		return word(big.NewInt(c.rounds[latest])), nil
	}
	return nil, errors.New("execution reverted")
}

// pot is a ledger read from a chain: a region whose node redeems with
// wallet, beside another region of the same orchestrator.
type pot struct {
	*books
	chain       *potChain
	wallet      *ecdsa.PrivateKey
	otherRegion *ecdsa.PrivateKey
	reader      *ledger.ChainReader
}

func newPot(t *testing.T) *pot {
	t.Helper()
	wallet, err := crypto.GenerateKey()
	require.NoError(t, err)
	other, err := crypto.GenerateKey()
	require.NoError(t, err)
	p := &pot{books: newBooks(t), chain: newPotChain(4100), wallet: wallet, otherRegion: other}
	p.chain.mine(1000)
	p.chain.finalize()
	p.reader = p.newReader(p.db)
	p.scan() // the first pass: reading starts here
	return p
}

// newReader builds a reader over a database, as a restart would.
func (p *pot) newReader(db *store.DB) *ledger.ChainReader {
	return ledger.NewChainReader(ledger.New(db, p.clock.Now, nil), p.chain, ledger.ChainConfig{
		ChainID: potChainID, Controller: controllerAddress, Orchestrator: orchestrator, Wallet: crypto.PubkeyToAddress(p.wallet.PublicKey),
	})
}

func (p *pot) scan() {
	p.t.Helper()
	require.NoError(p.t, p.reader.Scan(p.ctx))
}

// redeem mines the region's node redeeming a ticket that paid amount.
func (p *pot) redeem(amount int64) ethcommon.Hash {
	p.t.Helper()
	return p.chain.transact(p.t, p.wallet, ticketPaid(orchestrator, amount), ticketRedeemed(orchestrator, amount))
}

func (p *pot) redeemed(first, last int64) string {
	p.t.Helper()
	sum, err := p.ledger.Redeemed(p.ctx, first, last)
	require.NoError(p.t, err)
	return sum.String()
}

func (p *pot) readThrough() int64 {
	p.t.Helper()
	round, ok, err := p.reader.ReadThrough(p.ctx)
	require.NoError(p.t, err)
	require.True(p.t, ok)
	return round
}

func TestATicketTheRegionsNodeRedeemedIsInThePotOfItsRound(t *testing.T) {
	p := newPot(t)
	p.redeem(5000)
	p.chain.newRound(t, p.otherRegion, 4101)
	p.redeem(700)
	p.chain.finalize()
	p.scan()

	require.Equal(t, "5000", p.redeemed(4100, 4100))
	require.Equal(t, "700", p.redeemed(4101, 4101))
	require.EqualValues(t, 4101, p.readThrough())

	var sender, txHash string
	var at int64
	require.NoError(t, p.db.QueryRow(`SELECT sender, tx_hash, at FROM redemptions WHERE round = 4101`).Scan(&sender, &txHash, &at))
	require.Equal(t, "0xc100000000000000000000000000000000000001", sender)
	require.Len(t, txHash, 66)
	require.EqualValues(t, (1_700_000_000+1003)*1000, at, "the time of the block the ticket was redeemed in")
}

func TestARedemptionAnotherRegionSentIsNotThisRegionsMoney(t *testing.T) {
	p := newPot(t)
	p.redeem(5000)
	// The same orchestrator, redeemed by another region's node.
	p.chain.transact(t, p.otherRegion, ticketPaid(orchestrator, 9000))
	// This region's wallet, but a ticket that paid some other orchestrator.
	p.chain.transact(t, p.wallet, ticketPaid(otherOrchestrator, 800))
	p.chain.finalize()
	p.scan()

	require.Equal(t, "5000", p.redeemed(0, 1<<40))
}

func TestWhatIsCountedIsWhatWasPaidAndNotTheFaceValue(t *testing.T) {
	p := newPot(t)
	// The customer's deposit and reserve covered 300 of a 5000 ticket.
	p.chain.transact(t, p.wallet, ticketPaid(orchestrator, 300), ticketRedeemed(orchestrator, 5000))
	// And nothing at all of this one: TicketBroker writes no transfer.
	p.chain.transact(t, p.wallet, ticketRedeemed(orchestrator, 5000))
	p.chain.finalize()
	p.scan()

	require.Equal(t, "300", p.redeemed(0, 1<<40))
}

func TestOnlyFinalBlocksAreRead(t *testing.T) {
	p := newPot(t)
	p.redeem(5000)
	p.scan()
	require.Equal(t, "0", p.redeemed(0, 1<<40), "the block could still be taken back")

	p.chain.finalize()
	p.scan()
	require.Equal(t, "5000", p.redeemed(0, 1<<40))
}

func TestReadingStartsWhereTheServiceFirstLooked(t *testing.T) {
	// Redemptions before the pool service first read the chain were counted
	// from the orchestrator's events, or belong to no pool at all.
	wallet, err := crypto.GenerateKey()
	require.NoError(t, err)
	p := &pot{books: newBooks(t), chain: newPotChain(4100), wallet: wallet, otherRegion: wallet}
	p.redeem(111)
	p.chain.newRound(t, wallet, 4101)
	p.chain.finalize()
	p.reader = p.newReader(p.db)
	p.scan()
	require.EqualValues(t, 4101, p.readThrough(), "the round as of the block reading started at")

	p.redeem(222)
	p.chain.finalize()
	p.scan()
	require.Equal(t, "222", p.redeemed(0, 1<<40))
}

func TestReadingAgainOrAfterARestartCountsNothingTwice(t *testing.T) {
	p := newPot(t)
	p.redeem(5000)
	p.chain.finalize()
	p.scan()
	p.scan()

	p.reader = p.newReader(p.db) // the service restarts
	p.redeem(40)
	p.chain.finalize()
	p.scan()
	p.scan()
	require.Equal(t, "5040", p.redeemed(0, 1<<40))

	// Even were the same blocks read again from the start.
	_, err := p.db.Exec(`UPDATE chain_scan SET next_block = 1`)
	require.NoError(t, err)
	p.scan()
	require.Equal(t, "5040", p.redeemed(0, 1<<40))
}

func TestTwoTicketsRedeemedInOneTransactionAreBothCounted(t *testing.T) {
	p := newPot(t)
	p.chain.transact(t, p.wallet, ticketPaid(orchestrator, 5000), ticketPaid(orchestrator, 40))
	p.chain.finalize()
	p.scan()
	require.Equal(t, "5040", p.redeemed(0, 1<<40))
}

func TestARedemptionInTheBlockThatStartsARoundIsInThatRound(t *testing.T) {
	p := newPot(t)
	// TicketBroker redeems only in an initialized round, so a redemption in
	// the same block as the round's start came after it.
	p.chain.newRound(t, p.wallet, 4101, ticketPaid(orchestrator, 5000))
	p.chain.finalize()
	p.scan()
	require.Equal(t, "0", p.redeemed(4100, 4100))
	require.Equal(t, "5000", p.redeemed(4101, 4101))
}

func TestAnEthereumNodeThatFailsLosesNothing(t *testing.T) {
	p := newPot(t)
	p.redeem(5000)
	p.chain.finalize()
	status := func() ledger.ChainStatus {
		t.Helper()
		status, ok, err := p.reader.Status(p.ctx)
		require.NoError(t, err)
		require.True(t, ok)
		return status
	}
	require.EqualValues(t, 1000, status().ReadThroughBlock, "read through the block the reading began at")
	require.Empty(t, status().Error)

	p.chain.set(func() { p.chain.failing = errors.New("503 Service Unavailable") })
	stuckAt := p.clock.Now().UTC()
	require.ErrorContains(t, p.reader.Scan(p.ctx), "503 Service Unavailable")
	require.Equal(t, "0", p.redeemed(0, 1<<40))
	require.EqualValues(t, 4100, p.readThrough(), "nothing was read, and the reader does not claim otherwise")
	// The operator is told why, and since when: a later failure does not move the time.
	require.Contains(t, status().Error, "503 Service Unavailable")
	p.clock.Advance(time.Hour)
	require.Error(t, p.reader.Scan(p.ctx))
	require.Equal(t, stuckAt, *status().ErrorSince)
	require.EqualValues(t, 1000, status().ReadThroughBlock)

	p.chain.set(func() { p.chain.failing = nil })
	p.scan()
	require.Equal(t, "5000", p.redeemed(0, 1<<40))
	require.Empty(t, status().Error)
	require.Nil(t, status().ErrorSince)
	require.EqualValues(t, 1001, status().ReadThroughBlock)
	require.EqualValues(t, 4100, status().Round)
	require.Equal(t, p.clock.Now().UTC(), status().ReadAt)
}

func TestAnEthereumNodeThatSearchesFewBlocksAtATimeIsAskedForFewer(t *testing.T) {
	p := newPot(t)
	p.redeem(5000)
	p.chain.mine(3000)
	p.chain.newRound(t, p.otherRegion, 4101)
	p.chain.mine(3000)
	p.redeem(40)
	p.chain.finalize()
	p.chain.set(func() { p.chain.maxSpan = 500 })

	p.scan() // refused, halved and refused until the node answers, in one pass
	require.Equal(t, "5000", p.redeemed(4100, 4100))
	require.Equal(t, "40", p.redeemed(4101, 4101))

	// And the next pass, which tries for more again, is no worse off.
	p.chain.mine(3000)
	p.redeem(7)
	p.chain.finalize()
	p.scan()
	require.Equal(t, "47", p.redeemed(4101, 4101))
}

func TestANodeThatAnswersNoLogQueryIsAnErrorAndNotAnEndlessPass(t *testing.T) {
	p := newPot(t)
	p.chain.mine(5000)
	p.redeem(5000)
	p.chain.finalize()
	p.chain.set(func() { p.chain.logsFailing = errors.New("logs are not served here") })

	require.ErrorContains(t, p.reader.Scan(p.ctx), "logs are not served here")
	require.Less(t, p.chain.refusals, 20, "halving reaches one block, and there it stops")
	require.Equal(t, "0", p.redeemed(0, 1<<40))

	p.chain.set(func() { p.chain.logsFailing = nil })
	p.scan()
	require.Equal(t, "5000", p.redeemed(0, 1<<40))
}

func TestCatchingUpALongStopIsSpreadOverPasses(t *testing.T) {
	p := newPot(t)
	p.chain.mine(600_000) // about two days of Arbitrum
	p.redeem(5000)
	p.chain.finalize()

	p.scan()
	require.Equal(t, "0", p.redeemed(0, 1<<40), "one pass reads so far and no further")
	p.scan()
	require.Equal(t, "5000", p.redeemed(0, 1<<40))
}

func TestARedemptionTheOrchestratorAlsoReportedIsCountedOnce(t *testing.T) {
	// The go-livepeer fork reports its own redemptions. Were a region's node
	// ever to both report and be read, in either order, the money is one sum.
	t.Run("reported first", func(t *testing.T) {
		p := newPot(t)
		hash := p.redeem(5000)
		p.apply(ledger.EventTicketRedeemed, map[string]any{"face_value_wei": "5000", "tx_hash": hash.Hex(), "sender": "0xc1"})
		p.chain.finalize()
		p.scan()
		require.Equal(t, "5000", p.redeemed(0, 1<<40))
	})
	t.Run("read first", func(t *testing.T) {
		p := newPot(t)
		hash := p.redeem(5000)
		p.chain.finalize()
		p.scan()
		p.apply(ledger.EventTicketRedeemed, map[string]any{"face_value_wei": "5000", "tx_hash": hash.Hex(), "sender": "0xc1"})
		require.Equal(t, "5000", p.redeemed(0, 1<<40))
	})
	t.Run("another redemption altogether", func(t *testing.T) {
		p := newPot(t)
		p.redeem(5000)
		p.chain.finalize()
		p.scan()
		p.apply(ledger.EventTicketRedeemed, map[string]any{"face_value_wei": "70", "tx_hash": "0x01", "sender": "0xc1"})
		p.apply(ledger.EventTicketRedeemed, map[string]any{"face_value_wei": "3"})
		require.Equal(t, "5073", p.redeemed(0, 1<<40))
	})
}

func TestARedemptionReadForAWindowAlreadyClosedIsPaidInTheOpenOne(t *testing.T) {
	p := newPot(t)
	p.redeem(5000)
	p.chain.finalize()
	// The window of round 4100 closed before the block was read.
	_, err := p.db.Exec(`INSERT INTO batches (id, first_round, last_round, status, created_at) VALUES ('batch_4107', 4107, 4113, 'open', 0)`)
	require.NoError(t, err)
	p.scan()
	require.Equal(t, "5000", p.redeemed(4107, 4113))
}

func TestTheReaderRefusesAnotherChainOrAControllerThatIsNotOne(t *testing.T) {
	t.Run("another chain", func(t *testing.T) {
		p := newPot(t)
		p.chain.set(func() { p.chain.chainID = 1 })
		p.reader = p.newReader(p.db)
		require.ErrorContains(t, p.reader.Scan(p.ctx), "Ethereum node is on chain 1, the pool is configured for chain 1337")
	})
	t.Run("a controller that names no contracts", func(t *testing.T) {
		p := newPot(t)
		reader := ledger.NewChainReader(p.ledger, p.chain, ledger.ChainConfig{
			ChainID: potChainID, Controller: roundsAddress, Orchestrator: orchestrator, Wallet: orchestrator})
		require.ErrorContains(t, reader.Scan(p.ctx), "getContract(bytes32)")
	})
}

func TestBeforeTheFirstPassNothingIsSaidToBeRead(t *testing.T) {
	b := newBooks(t)
	chain := newPotChain(4100)
	reader := ledger.NewChainReader(b.ledger, chain, ledger.ChainConfig{ChainID: potChainID, Controller: controllerAddress})
	_, ok, err := reader.ReadThrough(b.ctx)
	require.NoError(t, err)
	require.False(t, ok)
	_, ok, err = reader.Status(b.ctx)
	require.NoError(t, err)
	require.False(t, ok)

	// A reader that cannot even begin still says why.
	chain.set(func() { chain.failing = errors.New("connection refused") })
	require.Error(t, reader.Scan(b.ctx))
	status, ok, err := reader.Status(b.ctx)
	require.NoError(t, err)
	require.True(t, ok)
	require.Contains(t, status.Error, "connection refused")
	require.Zero(t, status.ReadThroughBlock)
}
