// 1. It has its own state      (no one else touches it)
// 2. It has a mailbox          (a channel — messages come in)
// 3. It processes one msg at a time  (a loop — no race conditions)
package main

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math/big"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
)
type MsgKind int
const (
	MsgTransfer MsgKind = iota
	MsgStop
)
type Message struct {
	Kind MsgKind
	Job *TransferJob
}
type TransferJob struct {
 NumWallets int
	Amount float64
}
type ChainWorker struct {
 Config ChainConfig
rootPriv *ecdsa.PrivateKey
 inbox chan Message
 client *ethclient.Client
 	once   sync.Once
 result chan <- Result
}
type Result struct {
 ChainName string
 Wallet []ChildWallet
 Error []error
}
func NewChainWorker(config ChainConfig, rootPriv *ecdsa.PrivateKey,results chan<- Result) *ChainWorker {
	 return &ChainWorker{
  Config: config,
  rootPriv: rootPriv,
  result: results,
  inbox: make(chan Message, 10), // buffered channel for messages
 }
}


func (w *ChainWorker) Start(wg *sync.WaitGroup) {
	wg.Add(1)
	go func() {
		defer wg.Done()

		client, err := ethclient.Dial(w.Config.RPC)
		if err != nil {
			log.Printf("[%s] ❌ connect failed: %v", w.Config.Name, err)
			return
		}
		w.client = client
		defer w.client.Close() // ✅ moved AFTER nil check — safe now
		fmt.Printf("[%s] ✅ connected\n", w.Config.Name)

		for msg := range w.inbox {
			switch msg.Kind {
			case MsgTransfer:
				results := w.handleTransfer(msg.Job)
				w.result <- *results
			case MsgStop:
				return
			}
		}
	}()
}

type ChildWallet struct {
	 Address string `json:"address"`
	 Private string}

func (cw *ChainWorker) handleTransfer(job *TransferJob) *Result {
 results := Result{ChainName: cw.Config.Name}
 chainIdBig := big.NewInt(cw.Config.ChainID)
 amountWei := ethToWei(job.Amount)
 fmt.Printf("[%s] 🚀 sending %.4f → %d wallets\n",
        cw.Config.Name, job.Amount, job.NumWallets)
for i:=0; i< job.NumWallets; i++ {
childPriv, _ := crypto.GenerateKey()
        childAddr := crypto.PubkeyToAddress(childPriv.PublicKey)
		err:=cw.sendNative(childAddr, amountWei, chainIdBig)
		if err != nil {
			  log.Printf("[%s] ❌ tx %d failed: %v", cw.Config.Name, i+1, err)
			results.Error = append(results.Error, fmt.Errorf("failed to send to %s: %v", childAddr.Hex(), err))
		} else {
		    wallet:=ChildWallet{
			    Address: childAddr.Hex(),
				Private: "0x" + hex.EncodeToString(crypto.FromECDSA(childPriv)),
			}
			results.Wallet = append(results.Wallet, wallet)
			 fmt.Printf("[%s] ✅ sent → %s\n", cw.Config.Name, childAddr.Hex())
		}
		if i<job.NumWallets-1{
			delay:= 5 + rand.Intn(6)
			fmt.Printf("[%s] ⏳ waiting %d seconds before next transfer\n", cw.Config.Name, delay)
			time.Sleep(time.Duration(delay)*time.Second)
		}

}
cw.saveWallets(results.Wallet)
return &results
}

func (w *ChainWorker) sendNative(to common.Address, amount, chainID *big.Int) error {
	ctx := context.Background()
	from := crypto.PubkeyToAddress(w.rootPriv.PublicKey)

	nonce, err := w.client.PendingNonceAt(ctx, from)
	if err != nil {
		return fmt.Errorf("nonce: %w", err)
	}

	gasTipCap, err := w.client.SuggestGasTipCap(ctx)
	if err != nil {
		// some chains don't support eth_maxPriorityFeePerGas — fall back to 0
		log.Printf("[%s] gas tip unsupported, using 0: %v", w.Config.Name, err)
		gasTipCap = big.NewInt(0)
	}

	header, err := w.client.HeaderByNumber(ctx, nil)
	if err != nil {
		return fmt.Errorf("header: %w", err)
	}
	if header == nil {
		return fmt.Errorf("header is nil")
	}

	baseFee := header.BaseFee
	if baseFee == nil {
		// pre-EIP1559 chain — no baseFee, use legacy-style gas
		baseFee = big.NewInt(0)
	}

	gasFeeCap := new(big.Int).Mul(
		new(big.Int).Add(baseFee, gasTipCap),
		big.NewInt(2),
	)

	// if both are zero, gasFeeCap ends up 0 — set a floor
	if gasFeeCap.Sign() == 0 {
		gasFeeCap = big.NewInt(1e9) // 1 gwei floor
	}

	tx := types.NewTx(&types.DynamicFeeTx{
		ChainID:   chainID,
		Nonce:     nonce,
		GasTipCap: gasTipCap,
		GasFeeCap: gasFeeCap,
		Gas:       21000,
		To:        &to,
		Value:     amount,
	})

	signed, err := types.SignTx(tx, types.LatestSignerForChainID(chainID), w.rootPriv)
	if err != nil {
		return fmt.Errorf("sign: %w", err)
	}

	if err := w.client.SendTransaction(ctx, signed); err != nil {
		return fmt.Errorf("send: %w", err)
	}

	fmt.Printf("[%s]    tx: %s%s\n", w.Config.Name, w.Config.Explorer, signed.Hash().Hex())
	return nil
}
type Supervisor struct {
    workers map[string]*ChainWorker
    results chan Result
    wg      sync.WaitGroup
}
func NewSupervisor(rootPriv *ecdsa.PrivateKey, chains map[string]ChainConfig) *Supervisor {
	results := make(chan Result, len(chains))  // buffered — one slot per chain
    workers := make(map[string]*ChainWorker, len(chains))
	for key, cfg :=range chains{
		workers[key] = NewChainWorker(cfg, rootPriv, results)
	
	}
	return &Supervisor{
		workers: workers,
		results: results,
	}
}
func (s *Supervisor) Start() {
for _, w := range s.workers {
		w.Start(&s.wg)
	}
}
func (s *Supervisor) Dispatch(chainName string, job *TransferJob)error {

	w,ok:= s.workers[chainName]
if !ok {
	return fmt.Errorf("no worker for chain %s", chainName)

}
w.Send(Message{Kind: MsgTransfer, Job: job})
return nil 
}
func (s *Supervisor) DispatchAll(job TransferJob) {
	for _,w:=range s.workers {
		w.Send(Message{Kind: MsgTransfer, Job: &job})
	}
}
func (s *Supervisor) StopAll() {
	for _, w := range s.workers {
		w.Stop()
	}	
	s.wg.Wait() // wait for all workers to finish
	close(s.results) // close results channel after all workers are done
}
func (w *ChainWorker) Stop() {
	w.Send(Message{Kind: MsgStop})
}
func (s *Supervisor) CollectResults() []Result {
  var allResults []Result
  for res := range s.results {
	allResults = append(allResults, res)
  }
  return allResults
}
func ethToWei(eth float64) *big.Int {
	wei := new(big.Int)
	wei.SetString(fmt.Sprintf("%.0f", eth*1e18), 10)
	return wei
}
 func (w *ChainWorker) saveWallets(wallets []ChildWallet) {
	if len(wallets) == 0 {
		return
	}
	name := strings.ToLower(strings.ReplaceAll(w.Config.Name, " ", ""))
	filename := fmt.Sprintf("children_%s.json", name)
	data, _ := json.MarshalIndent(wallets, "", "  ")
	if err := os.WriteFile(filename, data, 0o644); err != nil {
		log.Printf("[%s] failed to save wallets: %v", w.Config.Name, err)
		return
	}
	fmt.Printf("[%s] 💾 Saved → %s\n", w.Config.Name, filename)
}
func (w *ChainWorker) Send(msg Message) {
	w.inbox <- msg
}