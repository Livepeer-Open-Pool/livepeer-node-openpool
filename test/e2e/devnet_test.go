package e2e

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/keystore"
	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/stretchr/testify/require"
)

// The devnet is Livepeer's own image of a private chain with the protocol's
// contracts on it: the same one go-livepeer's tests use. Three things about
// it shape this file.
//
// Its Ethereum node is older than the "finalized" block tag, which
// livepeer/node and the pool service both ask for. finalityProxy stands in
// front of it and answers "finalized" with the latest block, which on a
// chain of one sealer that never reorganizes is the truth.
//
// Nobody starts its rounds. On a real network someone always does; here
// keepRounds does.
//
// Its contracts are older than some of what `livepeer chain` reads when it
// registers an orchestrator, so the orchestrator is registered by calling
// the contracts directly.

const (
	devnetImage = "livepeer/geth-with-livepeer-protocol:confluence"
	// keystorePassword unlocks every keystore the run makes.
	keystorePassword = "end-to-end"
)

// finalityProxy serves the devnet's JSON-RPC with the block tags it lacks.
func finalityProxy(t *testing.T, upstream string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, tag := range []string{`"finalized"`, `"safe"`} {
			body = bytes.ReplaceAll(body, []byte(tag), []byte(`"latest"`))
		}
		res, err := http.Post(upstream, "application/json", bytes.NewReader(body))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer res.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(res.StatusCode)
		_, _ = io.Copy(w, res.Body)
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return "http://" + listener.Addr().String()
}

// chainClient reads the devnet and sends to it.
type chainClient struct {
	t     *testing.T
	rpc   *rpc.Client
	eth   *ethclient.Client
	miner ethcommon.Address // the devnet's own account, which its node holds unlocked
	id    *big.Int

	controller, rounds, broker, bonding, token, faucet ethcommon.Address
}

func ether(n int64) *big.Int { return new(big.Int).Mul(big.NewInt(n), big.NewInt(1e18)) }

func selector(signature string) []byte { return crypto.Keccak256([]byte(signature))[:4] }

func word(n *big.Int) []byte { return ethcommon.LeftPadBytes(n.Bytes(), 32) }

func addressWord(a ethcommon.Address) []byte { return ethcommon.LeftPadBytes(a.Bytes(), 32) }

// setContractInfo is the event the Controller writes when a contract is
// registered with it: the way to find the Controller on a chain.
var setContractInfo = ethcommon.HexToHash("0xf9a6cf519167d81bc5cb3d26c60c0c9a19704aa908c148e82a861b570f4cd2d7")

func (h *harness) dialChain(endpoint string) *chainClient {
	h.t.Helper()
	// With a transport of its own: a run that sends its other calls to a
	// reverse proxy does so by changing the default one.
	client, err := rpc.DialOptions(context.Background(), endpoint, rpc.WithHTTPClient(&http.Client{Transport: &http.Transport{}}))
	require.NoError(h.t, err)
	// The node takes a moment to answer after its container starts.
	var accounts []ethcommon.Address
	h.eventually("the devnet to answer", time.Minute, func() bool {
		return client.Call(&accounts, "eth_accounts") == nil && len(accounts) > 0
	})
	c := &chainClient{t: h.t, rpc: client, eth: ethclient.NewClient(client), miner: accounts[0]}
	ctx := context.Background()
	// It unlocks its own account a little after it starts answering.
	h.eventually("the devnet's own account to be unlocked", time.Minute, func() bool {
		var hash ethcommon.Hash
		return client.Call(&hash, "eth_sendTransaction", map[string]any{"from": c.miner, "to": c.miner, "value": (*hexutil.Big)(big.NewInt(0))}) == nil
	})
	c.id, err = c.eth.ChainID(ctx)
	require.NoError(h.t, err)
	logs, err := c.eth.FilterLogs(ctx, ethereum.FilterQuery{FromBlock: big.NewInt(0), Topics: [][]ethcommon.Hash{{setContractInfo}}})
	require.NoError(h.t, err)
	require.NotEmpty(h.t, logs, "the devnet has no Livepeer Controller")
	c.controller = logs[0].Address
	for name, to := range map[string]*ethcommon.Address{
		"RoundsManager": &c.rounds, "TicketBroker": &c.broker, "BondingManager": &c.bonding, "LivepeerToken": &c.token, "LivepeerTokenFaucet": &c.faucet,
	} {
		*to = ethcommon.BytesToAddress(c.call(c.controller, "getContract(bytes32)", crypto.Keccak256([]byte(name))))
		require.NotEqual(h.t, ethcommon.Address{}, *to, "the Controller names no %s", name)
	}
	return c
}

// call reads a contract.
func (c *chainClient) call(to ethcommon.Address, signature string, args ...[]byte) []byte {
	c.t.Helper()
	out, err := c.eth.CallContract(context.Background(), ethereum.CallMsg{To: &to, Data: bytes.Join(append([][]byte{selector(signature)}, args...), nil)}, nil)
	require.NoError(c.t, err, signature)
	return out
}

func (c *chainClient) number(to ethcommon.Address, signature string, args ...[]byte) int64 {
	c.t.Helper()
	return new(big.Int).SetBytes(c.call(to, signature, args...)).Int64()
}

func (c *chainClient) block() int64 {
	c.t.Helper()
	n, err := c.eth.BlockNumber(context.Background())
	require.NoError(c.t, err)
	return int64(n)
}

func (c *chainClient) balance(address ethcommon.Address) *big.Int {
	c.t.Helper()
	balance, err := c.eth.BalanceAt(context.Background(), address, nil)
	require.NoError(c.t, err)
	return balance
}

// mined waits for a transaction and says whether it succeeded.
func (c *chainClient) mined(hash ethcommon.Hash) bool {
	c.t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		receipt, err := c.eth.TransactionReceipt(context.Background(), hash)
		if err == nil {
			return receipt.Status == types.ReceiptStatusSuccessful
		}
		require.True(c.t, time.Now().Before(deadline), "transaction %s was not mined", hash.Hex())
		time.Sleep(500 * time.Millisecond)
	}
}

// send moves ETH from the devnet's own account.
func (c *chainClient) send(to ethcommon.Address, amount *big.Int) {
	c.t.Helper()
	var hash ethcommon.Hash
	require.NoError(c.t, c.rpc.Call(&hash, "eth_sendTransaction", map[string]any{"from": c.miner, "to": to, "value": (*hexutil.Big)(amount)}))
	require.True(c.t, c.mined(hash), "sending ETH to %s failed", to.Hex())
}

// invoke calls a contract in a transaction signed by key, and says whether
// it succeeded. A call the contract would refuse is not sent.
func (c *chainClient) invoke(key *ecdsa.PrivateKey, to ethcommon.Address, value *big.Int, signature string, args ...[]byte) bool {
	c.t.Helper()
	ctx := context.Background()
	from := crypto.PubkeyToAddress(key.PublicKey)
	data := bytes.Join(append([][]byte{selector(signature)}, args...), nil)
	if _, err := c.eth.CallContract(ctx, ethereum.CallMsg{From: from, To: &to, Value: value, Data: data}, nil); err != nil {
		c.t.Logf("%s would be refused: %v", signature, err)
		return false
	}
	nonce, err := c.eth.PendingNonceAt(ctx, from)
	require.NoError(c.t, err)
	tx, err := types.SignNewTx(key, types.LatestSignerForChainID(c.id), &types.DynamicFeeTx{
		ChainID: c.id, Nonce: nonce, To: &to, Value: value, Data: data, Gas: 1_000_000, GasFeeCap: big.NewInt(2e9), GasTipCap: big.NewInt(1e9),
	})
	require.NoError(c.t, err)
	require.NoError(c.t, c.eth.SendTransaction(ctx, tx), signature)
	return c.mined(tx.Hash())
}

// round is where the protocol's rounds stand.
type round struct {
	initialized int64 // the last round someone started
	started     int64 // the block the running round began at
	length      int64
	block       int64
}

func (c *chainClient) round() round {
	c.t.Helper()
	return round{
		initialized: c.number(c.rounds, "lastInitializedRound()"),
		started:     c.number(c.rounds, "currentRoundStartBlock()"),
		length:      c.number(c.rounds, "roundLength()"),
		block:       c.block(),
	}
}

// keepRounds starts each round as it comes, until the test ends.
func (c *chainClient) keepRounds(ctx context.Context) {
	initialize := hexutil.Bytes(selector("initializeRound()"))
	go func() {
		for ctx.Err() == nil {
			out, err := c.eth.CallContract(ctx, ethereum.CallMsg{To: &c.rounds, Data: selector("currentRoundInitialized()")}, nil)
			if err == nil && new(big.Int).SetBytes(out).Sign() == 0 {
				var hash ethcommon.Hash
				_ = c.rpc.CallContext(ctx, &hash, "eth_sendTransaction", map[string]any{"from": c.miner, "to": c.rounds, "data": initialize, "gas": hexutil.Uint64(1_000_000)})
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}()
}

// wallet is an account the run made: its key, for the transactions the test
// sends itself, and its keystore file, for the program that runs with it.
type wallet struct {
	key      *ecdsa.PrivateKey
	address  ethcommon.Address
	keystore string
}

// newWallet makes an account with a keystore file under the run's directory
// and gives it ETH from the devnet's own account.
func (h *harness) newWallet(chain *chainClient, name string, funds *big.Int) *wallet {
	h.t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(h.t, err)
	account, err := keystore.NewKeyStore(filepath.Join(h.dir, name), keystore.LightScryptN, keystore.LightScryptP).ImportECDSA(key, keystorePassword)
	require.NoError(h.t, err)
	w := &wallet{key: key, address: account.Address, keystore: account.URL.Path}
	if funds != nil && funds.Sign() > 0 {
		chain.send(w.address, funds)
	}
	return w
}

// registerOrchestrator makes the wallet an active orchestrator: LPT from the
// devnet's faucet, staked on itself. Staking is refused in the moment
// between a round beginning and its being started, so it is tried again.
func (h *harness) registerOrchestrator(chain *chainClient, orch *wallet) {
	h.t.Helper()
	require.True(h.t, chain.invoke(orch.key, chain.faucet, nil, "request()"), "the faucet gave no LPT")
	stake := new(big.Int).SetBytes(chain.call(chain.token, "balanceOf(address)", addressWord(orch.address)))
	require.Positive(h.t, stake.Sign(), "the faucet gave no LPT")
	require.True(h.t, chain.invoke(orch.key, chain.token, nil, "approve(address,uint256)", addressWord(chain.bonding), word(stake)))
	h.eventually("the orchestrator's stake", 2*time.Minute, func() bool {
		return chain.invoke(orch.key, chain.bonding, nil, "bond(uint256,address)", word(stake), addressWord(orch.address))
	})
	// It is in the active set from the round after the one it staked in.
	h.eventually("the orchestrator to be active on-chain", 3*time.Minute, func() bool {
		return chain.number(chain.bonding, "isActiveTranscoder(address)", addressWord(orch.address)) == 1
	})
}

// fundTickets gives the customer's signer what it pays tickets from: a
// deposit, and a reserve that covers a ticket the deposit cannot.
func (h *harness) fundTickets(chain *chainClient, signer *wallet, deposit, reserve *big.Int) {
	h.t.Helper()
	h.eventually("the signer's deposit and reserve", 2*time.Minute, func() bool {
		return chain.invoke(signer.key, chain.broker, new(big.Int).Add(deposit, reserve), "fundDepositAndReserve(uint256,uint256)", word(deposit), word(reserve))
	})
}

func (w *wallet) String() string { return fmt.Sprintf("%s (%s)", w.address.Hex(), w.keystore) }
