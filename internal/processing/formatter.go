package processing

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"log/slog"
	"runtime"
	"strconv"
	"sync"
	"time"

	ct "github.com/google/certificate-transparency-go"
	"github.com/google/certificate-transparency-go/tls"
	jsoniter "github.com/json-iterator/go"
	"github.com/tracertea/certflow/internal/network"
)

var json = jsoniter.ConfigCompatibleWithStandardLibrary

// entriesResponse is the structure of the JSON received from a get-entries endpoint.
type entriesResponse struct {
	Entries []struct {
		LeafInput string `json:"leaf_input"`
	} `json:"entries"`
}

// FormattedEntry holds a single line ready to be written to a batch file.
type FormattedEntry struct {
	LogIndex uint64
	Buffer   *bytes.Buffer
}

// bufferPool helps reuse buffers to reduce garbage collection pressure.
var bufferPool = sync.Pool{
	New: func() interface{} {
		return new(bytes.Buffer)
	},
}

var (
	ErrLogEntryUnsupported = errors.New("unsupported log entry type")
)

// extractCertificateFromLeaf uses the official CT library to parse the leaf.
func extractCertificateData(leafInput string) (derBytes []byte, entryType ct.LogEntryType, err error) {
	leafBytes, err := base64.StdEncoding.DecodeString(leafInput)
	if err != nil {
		return nil, 0, err
	}

	var leaf ct.MerkleTreeLeaf
	if _, err := tls.Unmarshal(leafBytes, &leaf); err != nil {
		return nil, 0, err
	}

	entryType = leaf.TimestampedEntry.EntryType
	switch entryType {
	case ct.X509LogEntryType:
		derBytes = leaf.TimestampedEntry.X509Entry.Data
	case ct.PrecertLogEntryType:
		derBytes = leaf.TimestampedEntry.PrecertEntry.TBSCertificate
	default:
		err = ErrLogEntryUnsupported
	}
	return
}

// getFinalCertificateDer correctly reconstructs the final certificate using the
// available library functions from the provided ct.go source.
func getFinalCertificateDer(entry ct.LeafEntry) ([]byte, error) {
	// First, we always need to parse the leaf_input to determine the entry type.
	var leaf ct.MerkleTreeLeaf
	if _, err := tls.Unmarshal(entry.LeafInput, &leaf); err != nil {
		return nil, err
	}

	switch leaf.TimestampedEntry.EntryType {
	case ct.X509LogEntryType:
		// For a standard certificate, the data is in the leaf input.
		return leaf.TimestampedEntry.X509Entry.Data, nil

	case ct.PrecertLogEntryType:
		// For a precertificate, the final "poisoned" cert is in the extra_data field.
		// We must unmarshal extra_data as a PrecertChainEntry.
		var chainEntry ct.PrecertChainEntry
		if _, err := tls.Unmarshal(entry.ExtraData, &chainEntry); err != nil {
			return nil, err
		}
		// The PreCertificate field contains the ASN1Cert we need.
		return chainEntry.PreCertificate.Data, nil

	default:
		return nil, ErrLogEntryUnsupported
	}
}

// FormattingWorkerPool manages a pool of goroutines that format raw download results.
type FormattingWorkerPool struct {
	logger                      *slog.Logger
	resultsChan                 <-chan *network.DownloadResult
	missingResultsChan          <-chan *network.DownloadResult
	formattedChan               chan<- *FormattedEntry
	missingFormattedEntriesChan chan<- *FormattedEntry
}

// NewFormattingWorkerPool creates a new formatter pool.
func NewFormattingWorkerPool(resultsChan <-chan *network.DownloadResult, missingResultsChan <-chan *network.DownloadResult, formattedChan chan<- *FormattedEntry, missingFormattedEntriesChan chan<- *FormattedEntry, logger *slog.Logger) *FormattingWorkerPool {
	return &FormattingWorkerPool{
		logger:                      logger.With("component", "formatter_pool"),
		resultsChan:                 resultsChan,
		missingResultsChan:          missingResultsChan,
		formattedChan:               formattedChan,
		missingFormattedEntriesChan: missingFormattedEntriesChan,
	}
}

// Run starts the formatting workers.
func (p *FormattingWorkerPool) Run(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	defer close(p.formattedChan)
	defer close(p.missingFormattedEntriesChan)

	numWorkers := runtime.NumCPU()
	if numWorkers < 2 {
		numWorkers = 2
	}
	
	// Reserve at least 2 workers for missing results to prevent deadlock
	numMissingWorkers := 2
	if numWorkers > 4 {
		numMissingWorkers = numWorkers / 4 // Use 25% of workers for missing results
	}
	numRegularWorkers := numWorkers - numMissingWorkers
	
	p.logger.Info("Starting formatting worker pool.", "regular_workers", numRegularWorkers, "missing_workers", numMissingWorkers)

	var workerWg sync.WaitGroup
	
	// Start dedicated workers for missing results
	for i := 0; i < numMissingWorkers; i++ {
		workerWg.Add(1)
		go p.missingWorker(ctx, &workerWg, i)
	}
	
	// Start regular workers
	for i := 0; i < numRegularWorkers; i++ {
		workerWg.Add(1)
		go p.worker(ctx, &workerWg, i + numMissingWorkers)
	}

	workerWg.Wait()
	p.logger.Info("Formatting worker pool shut down.")
}

// missingWorker is a dedicated worker for processing missing results only
func (p *FormattingWorkerPool) missingWorker(ctx context.Context, wg *sync.WaitGroup, id int) {
	defer wg.Done()
	p.logger.Info("Starting dedicated missing results formatter worker", "worker_id", id)

	for {
		select {
		case result, ok := <-p.missingResultsChan:
			if !ok {
				p.logger.Info("Missing results channel closed for dedicated worker", "worker_id", id)
				return
			}
			p.logger.Info("Dedicated missing worker received result", "start", result.Job.Start, "end", result.Job.End, "worker_id", id)
			p.processResult(ctx, result, true)
		case <-ctx.Done():
			return
		}
	}
}

func (p *FormattingWorkerPool) worker(ctx context.Context, wg *sync.WaitGroup, id int) {
	defer wg.Done()

	for {
		// Check for missing results first with non-blocking select to give them priority
		select {
		case result, ok := <-p.missingResultsChan:
			if !ok {
				p.logger.Info("Missing results channel closed for formatter worker", "worker_id", id)
				return
			}
			p.logger.Info("Formatter received missing result from download worker.", "start", result.Job.Start, "end", result.Job.End, "worker_id", id)
			p.processResult(ctx, result, true)
			continue
		default:
			// No missing result available, check other channels
		}

		// Now check both channels with blocking select
		select {
		case result, ok := <-p.missingResultsChan:
			if !ok {
				p.logger.Info("Missing results channel closed for formatter worker", "worker_id", id)
				return
			}
			p.logger.Info("Formatter received missing result from download worker (blocking select).", "start", result.Job.Start, "end", result.Job.End, "worker_id", id)
			p.processResult(ctx, result, true)
		case result, ok := <-p.resultsChan:
			if !ok {
				return
			}
			p.processResult(ctx, result, false)
		case <-ctx.Done():
			return
		}
	}
}

// processResult logic remains the same.
func (p *FormattingWorkerPool) processResult(ctx context.Context, result *network.DownloadResult, priority bool) {
	//p.logger.Debug("Formatter received result.", "start", result.Job.Start, "end", result.Job.End)
	var outChan chan<- *FormattedEntry
	channelName := "formattedChan"
	if priority {
		outChan = p.missingFormattedEntriesChan
		channelName = "missingFormattedEntriesChan"
		p.logger.Info("Formatter processing missing result", "start", result.Job.Start, "end", result.Job.End)
	} else {
		outChan = p.formattedChan
	}
	var response ct.GetEntriesResponse                             // Use the correct struct from the ct package
	if err := json.Unmarshal(result.Data, &response); err != nil { // <-- This now uses the faster library
		p.logger.Warn("Failed to unmarshal get-entries JSON.", "error", err, "start", result.Job.Start)
		return
	}

	// Check for certificate count mismatch between request and response
	expectedCount := (result.Job.End - result.Job.Start) + 1
	actualCount := uint64(len(response.Entries))
	if actualCount != expectedCount {
		p.logger.Warn("Certificate count mismatch detected.",
			"start", result.Job.Start,
			"end", result.Job.End,
			"expected_count", expectedCount,
			"actual_count", actualCount,
			"difference", int64(actualCount)-int64(expectedCount))
	}

	currentIndex := result.Job.Start
	for _, entry := range response.Entries {
		// Pass the entire entry struct, which contains both leaf_input and extra_data.
		derBytes, err := getFinalCertificateDer(entry)
		if err != nil {
			p.logger.Debug("Skipping entry: could not process leaf.", "index", currentIndex, "reason", err.Error())
			currentIndex++
			continue
		}

		buf := bufferPool.Get().(*bytes.Buffer)
		buf.Reset()
		buf.WriteString(strconv.FormatUint(currentIndex, 10))
		buf.WriteByte(' ')

		encoder := base64.NewEncoder(base64.StdEncoding, buf)
		encoder.Write(derBytes)
		encoder.Close()

		formatted := FormattedEntry{
			LogIndex: currentIndex,
			Buffer:   buf,
		}

		// Add a timeout to detect if we're blocked on sending
		sendTimer := time.NewTimer(5 * time.Second)
		defer sendTimer.Stop()
		
		select {
		case outChan <- &formatted:
			if priority {
				p.logger.Debug("Formatter sent missing formatted entry to aggregator", "index", currentIndex)
			}
		case <-sendTimer.C:
			p.logger.Warn("Formatter blocked trying to send to channel", "channel", channelName, "index", currentIndex, "priority", priority)
			// Don't return, just skip this entry and continue
			bufferPool.Put(buf)
		case <-ctx.Done():
			bufferPool.Put(buf)
			return
		}

		currentIndex++
	}
}
