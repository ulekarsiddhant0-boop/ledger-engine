package bench

import (
	"encoding/csv"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"time"

	"ledger-engine/internal/domain"
)

type Environment struct {
	OS                string `json:"os"`
	Arch              string `json:"arch"`
	GoVersion         string `json:"go_version"`
	LogicalCPUs       int    `json:"logical_cpus"`
	GoMaxProcs        int    `json:"gomaxprocs"`
	DatabaseVersion   string `json:"database_version"`
	Fsync             string `json:"fsync"`
	SynchronousCommit string `json:"synchronous_commit"`
	FullPageWrites    string `json:"full_page_writes"`
}

func environment() Environment {
	return Environment{OS: runtime.GOOS, Arch: runtime.GOARCH, GoVersion: runtime.Version(),
		LogicalCPUs: runtime.NumCPU(), GoMaxProcs: runtime.GOMAXPROCS(0)}
}

type Summary struct {
	Version     int         `json:"version"`
	Config      Config      `json:"config"`
	Environment Environment `json:"environment"`
	StartedAt   time.Time   `json:"started_at"`
	FinishedAt  time.Time   `json:"finished_at"`
	Complete    bool        `json:"complete"`
	Failure     string      `json:"failure,omitempty"`
	Cases       []Result    `json:"cases"`
}

type Result struct {
	Case
	ElapsedNS          int64          `json:"elapsed_ns"`
	Requests           int            `json:"requests"`
	Successes          int            `json:"successes"`
	RequestsPerSecond  float64        `json:"requests_per_second"`
	SuccessesPerSecond float64        `json:"successes_per_second"`
	LatencyNS          Latency        `json:"latency_ns"`
	Outcomes           map[string]int `json:"outcomes"`
	Operations         map[string]int `json:"operations"`
	DB                 DatabaseStats  `json:"db"`
	Process            ProcessStats   `json:"process"`
	Correctness        Correctness    `json:"correctness"`
}

type Latency struct {
	P50 int64 `json:"p50"`
	P95 int64 `json:"p95"`
	P99 int64 `json:"p99"`
	Max int64 `json:"max"`
}

type DatabaseStats struct {
	Transactions         *uint64 `json:"transactions,omitempty"`
	TransactionNS        *uint64 `json:"transaction_ns,omitempty"`
	LockNS               *uint64 `json:"lock_ns,omitempty"`
	SerializationRetries *uint64 `json:"serialization_retries,omitempty"`
	Deadlocks            *uint64 `json:"deadlocks,omitempty"`
	DeadlockRetries      *uint64 `json:"deadlock_retries,omitempty"`
	RetryExhausted       *uint64 `json:"retry_exhausted,omitempty"`
	GroupBatches         *uint64 `json:"group_batches,omitempty"`
	GroupRequests        *uint64 `json:"group_requests,omitempty"`
	GroupQueueNS         *uint64 `json:"group_queue_ns,omitempty"`
	GroupCommitNS        *uint64 `json:"group_commit_ns,omitempty"`
	Acquisitions         int64   `json:"pool_acquisitions"`
	AcquisitionNS        int64   `json:"pool_acquisition_ns"`
	EmptyAcquisitions    int64   `json:"pool_empty_acquisitions"`
	CanceledAcquisitions int64   `json:"pool_canceled_acquisitions"`
	RelationBytesBefore  int64   `json:"relation_bytes_before"`
	RelationBytesAfter   int64   `json:"relation_bytes_after"`
}

type ProcessStats struct {
	HeapBytesBefore uint64 `json:"go_heap_bytes_before"`
	HeapBytesAfter  uint64 `json:"go_heap_bytes_after"`
	AllocatedBytes  uint64 `json:"go_allocated_bytes"`
	GCCycles        uint32 `json:"go_gc_cycles"`
	GCPauseNS       uint64 `json:"go_gc_pause_ns"`
}

type Correctness struct {
	OK                     bool     `json:"ok"`
	ReconciliationFindings int64    `json:"reconciliation_findings"`
	ReferenceMismatches    int      `json:"reference_mismatches"`
	ExpectedTransactions   int      `json:"expected_transactions"`
	ActualTransactions     int      `json:"actual_transactions"`
	Issues                 []string `json:"issues,omitempty"`
}

type sample struct {
	operation domain.Operation
	key       string
	latency   time.Duration
	outcome   string
	detail    string
	result    domain.Result
}

type execution struct {
	sequence int
	count    int
	samples  [2]sample
}

var rawHeader = []string{"case_id", "strategy", "workload", "theta", "workers", "repeat", "sequence", "step",
	"operation", "key", "source", "destination", "amount", "reference", "latency_ns", "outcome", "transaction_id", "replayed"}

func writeRaw(data *csv.Writer, c Case, executions []execution) error {
	theta := strconv.FormatFloat(c.Theta, 'g', -1, 64)
	workers, repeat := strconv.Itoa(c.Workers), strconv.Itoa(c.Repeat)
	for _, job := range executions {
		for index := range job.count {
			sample := job.samples[index]
			if err := data.Write([]string{c.ID, c.Strategy, string(c.Workload), theta, workers, repeat,
				strconv.Itoa(job.sequence), strconv.Itoa(index + 1), string(sample.operation.Kind),
				sample.key, sample.operation.Source, sample.operation.Destination, strconv.FormatInt(sample.operation.Amount, 10),
				sample.operation.Reference, strconv.FormatInt(sample.latency.Nanoseconds(), 10), sample.outcome,
				sample.result.TransactionID, strconv.FormatBool(sample.result.Replayed)}); err != nil {
				return err
			}
		}
	}
	data.Flush()
	return data.Error()
}

func writeSummary(dir string, summary Summary) error {
	file, err := os.CreateTemp(dir, ".summary-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(summary); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(dir, "summary.json"))
}

func openRaw(file io.Writer) (*csv.Writer, error) {
	data := csv.NewWriter(file)
	return data, data.Write(rawHeader)
}
