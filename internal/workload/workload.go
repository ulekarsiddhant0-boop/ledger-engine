package workload

import (
	"fmt"
	"math/rand/v2"
	"strconv"

	"ledger-engine/internal/domain"
)

const (
	Currency           = "USD"
	Clearing           = "clearing"
	MaxAmount          = 100
	MaxAccountsPerKind = 4096
)

type Mix string

const (
	Transfers Mix = "transfers"
	Payouts   Mix = "payouts"
	Mixed     Mix = "mixed"
)

type Config struct {
	Mix       Mix
	Theta     float64
	Seed      uint64
	Wallets   int
	Merchants int
	Jobs      int
}

type Job struct {
	First  domain.Operation
	Follow domain.OperationKind
	Replay bool
}

func Wallet(rank int) string   { return "wallet." + strconv.Itoa(rank) }
func Merchant(rank int) string { return "merchant." + strconv.Itoa(rank) }

// Generate picks uniform wallets and Zipf-ranked merchants. A dependent request
// immediately follows its first request within a job on the same worker.
func Generate(config Config) ([]Job, error) {
	if config.Mix != Transfers && config.Mix != Payouts && config.Mix != Mixed {
		return nil, fmt.Errorf("invalid workload %q", config.Mix)
	}
	if config.Wallets < 2 || config.Wallets > MaxAccountsPerKind || config.Merchants < 1 ||
		config.Merchants > MaxAccountsPerKind || config.Jobs < 1 || config.Jobs > 500_000 {
		return nil, fmt.Errorf("invalid workload dimensions")
	}
	zipf, err := NewZipf(config.Merchants, config.Theta)
	if err != nil {
		return nil, err
	}
	random := rand.New(rand.NewPCG(config.Seed, config.Seed^0xd28ed1f5addf43cb))
	wallets := make([]string, config.Wallets)
	for rank := range wallets {
		wallets[rank] = Wallet(rank)
	}
	merchants := make([]string, config.Merchants)
	for rank := range merchants {
		merchants[rank] = Merchant(rank)
	}
	jobs := make([]Job, config.Jobs)
	for index := range jobs {
		wallet := random.IntN(len(wallets))
		payer := wallets[wallet]
		payee := merchants[zipf.Sample(random)]
		amount := int64(1 + random.IntN(MaxAmount))
		move := domain.Operation{Kind: domain.Move, Source: payer, Destination: payee, Amount: amount}
		job := Job{First: move}
		switch config.Mix {
		case Payouts:
			job.First.Source, job.First.Destination = payee, payer
		case Mixed:
			switch choice := random.IntN(100); {
			case choice < 40:
			case choice < 55:
				job.First.Kind, job.First.Source = domain.Deposit, Clearing
			case choice < 65:
				job.First.Kind, job.First.Destination = domain.Withdrawal, Clearing
			case choice < 75:
				otherWallet := wallets[(wallet+1)%len(wallets)]
				job.First = domain.Operation{Kind: domain.Journal, Entries: []domain.Entry{
					{AccountID: payer, Currency: Currency, Side: domain.Debit, Amount: amount + 1},
					{AccountID: payee, Currency: Currency, Side: domain.Credit, Amount: amount},
					{AccountID: otherWallet, Currency: Currency, Side: domain.Credit, Amount: 1},
				}}
			case choice < 85:
				job.First.Kind, job.First.TTLSeconds = domain.Reserve, 3600
				job.Follow = domain.PostPending
			case choice < 90:
				job.First.Kind, job.First.TTLSeconds = domain.Reserve, 3600
				job.Follow = domain.VoidPending
			case choice < 95:
				job.Follow = domain.Reverse
			default:
				job.Replay = true
			}
		}
		jobs[index] = job
	}
	return jobs, nil
}
