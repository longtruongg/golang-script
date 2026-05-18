package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/ethereum/go-ethereum/crypto"
)

type ChainConfig struct {
	Name     string
	RPC      string
	ChainID  int64
	Explorer string
	Faucet   string
}

var supportedChains = map[string]ChainConfig{
	"robinhood": {
		Name:     "RobinHood Chain Testnet",
		RPC:      "https://rpc.testnet.chain.robinhood.com",
		ChainID:  46630,
		Explorer: "https://explorer.testnet.chain.robinhood.com/tx/",
		Faucet:   "https://faucet.testnet.chain.robinhood.com/",
	},
	"rise": {
		Name:     "RISE Testnet",
		RPC:      "https://testnet.riselabs.xyz",
		ChainID:  11155931,
		Explorer: "https://explorer.testnet.riselabs.xyz/tx/",
		Faucet:   "https://faucet.testnet.riselabs.xyz/",
	},
	"arc": {
		Name:     "Arc Testnet",
		RPC:      "https://rpc.testnet.arc.network",
		ChainID:  5042002,
		Explorer: "https://testnet.arcscan.app/tx/",
		Faucet:   "https://faucet.circle.com/",
	},
	"opn": {
		Name:     "OPN Testnet",
		RPC:      "https://testnet-rpc.iopn.tech",
		ChainID:  984,
		Explorer: "https://testnet.iopn.tech/tx/",
		Faucet:   "https://faucet.iopn.tech/",
	},
	"base-sepolia": {
		Name:     "Base Sepolia Testnet",
		RPC:      "https://sepolia.base.org",
		ChainID:  84532,
		Explorer: "https://sepolia.basescan.org/tx/",
		Faucet:   "https://faucets.chain.link/base-sepolia",
	},
	"dachain": {
		Name:     "DaChain (DAC Inception Testnet)",
		RPC:      "https://rpetest.dachain.tech",          // Public RPC
		ChainID:  21894,
		Explorer: "https://exptest.dachain.tech/tx/",
		Faucet:   "https://faucet.dachain.tech/",
	},
}
func main() {
	chainFlag := flag.String("chain", "", "Single chain: robinhood | rise | arc")
	allFlag := flag.Bool("all", false, "Run on ALL testnets sequentially")
	numWalletsFlag := flag.Int("num-wallets", 6, "Number of child wallets per chain")
	amountFlag := flag.Float64("amount", 0.001, "Amount per child")

	flag.Parse()

	if !*allFlag && *chainFlag == "" {
		log.Fatal("Usage:\n  Single: go run main.go --chain robinhood\n  All:    go run main.go --all")
	}

	rootPK := os.Getenv("ROOT_ETH_KEY")
	if rootPK == "" {
		log.Fatal("Set ROOT_PRIVATE_KEY in ~/.zshrc first")
	}

	rootPriv, err := crypto.HexToECDSA(strings.TrimPrefix(rootPK, "0x"))
	if err != nil {
		log.Fatal("Invalid root PK:", err)
	}
	rootAddr := crypto.PubkeyToAddress(rootPriv.PublicKey)
	fmt.Printf("🔑 Root wallet: %s\n\n", rootAddr.Hex())

	var chainsToRun map[string]ChainConfig
	if *allFlag {
		chainsToRun = supportedChains
		fmt.Println("🚀 Starting transfers on ALL chains (one by one)...\n")
	} else {
		c, ok := supportedChains[*chainFlag]
		if !ok {
			log.Fatal("Unknown chain")
		}
		chainsToRun = map[string]ChainConfig{*chainFlag: c}
	}

    job:=TransferJob{
		NumWallets: *numWalletsFlag,
		Amount: *amountFlag,
	}
	supervion := NewSupervisor(rootPriv, chainsToRun)
supervion.Start()
 if *allFlag {
        fmt.Printf("🚀 Dispatching to %d chains in parallel...\n\n", len(chainsToRun))
        supervion.DispatchAll(job)
    } else {
        supervion.Dispatch(*chainFlag, &job)
    }
	supervion.StopAll()
	results := supervion.CollectResults()
	
    // summary
    fmt.Println("\n========== SUMMARY ==========")
    for _, r := range results {
        fmt.Printf("%-30s  wallets=%-2d  errors=%d\n",
            r.ChainName, len(r.Wallet), len(r.Error))
    }
	fmt.Println("\n🎉 ALL CHAINS FINISHED!")
}
