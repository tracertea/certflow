package processing

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tracertea/certflow/internal/ctlog"
	"github.com/tracertea/certflow/internal/state"
)

// FileAggregator consumes formatted entries, re-orders them, and writes them to batch files.
type FileAggregator struct {
	logger               *slog.Logger
	stateMgr             *state.Manager
	formattedChan        <-chan *FormattedEntry
	missingFormattedChan <-chan *FormattedEntry // Channel for missing entries
	outputDir            string
	batchSize            uint64
	stateSaveInterval    time.Duration
	bufferHighWaterMark  int
	lastProcessedIndex   atomic.Uint64
	pendingBufferSize    atomic.Int64
	nextIndexToWrite     atomic.Uint64
	pendingEntries       map[uint64]*FormattedEntry
	gzipChan             chan<- string
	openFiles            map[string]*os.File
	missingRequests      map[uint64]struct{}
	missingChan          chan<- *ctlog.DownloadJob
	DownloadSize         uint64
	
	// New fields for non-blocking missing entry handling
	missingMutex         sync.Mutex
	pendingMissingJobs   []*ctlog.DownloadJob
	lastMissingCheck     time.Time
}

// NewFileAggregator creates a new file aggregator.
func NewFileAggregator(stateMgr *state.Manager, formattedChan <-chan *FormattedEntry, missingFormattedChan <-chan *FormattedEntry, missingChan chan<- *ctlog.DownloadJob, outputDir string, batchSize uint64, stateSaveInterval time.Duration, gzipChan chan<- string, bufferSize int, startIndex uint64, downloadSize uint64, logger *slog.Logger) (*FileAggregator, error) {
	certsDir := filepath.Join(outputDir, "certs")
	if err := os.MkdirAll(certsDir, 0755); err != nil {
		// If we can't create the directory, we can't continue. Return an error.
		return nil, fmt.Errorf("could not create certs output directory %s: %w", certsDir, err)
	}

	fa := &FileAggregator{
		logger:               logger.With("component", "aggregator"),
		stateMgr:             stateMgr,
		formattedChan:        formattedChan,
		missingFormattedChan: missingFormattedChan,
		outputDir:            certsDir,
		batchSize:            batchSize,
		stateSaveInterval:    stateSaveInterval,
		bufferHighWaterMark:  bufferSize,
		pendingEntries:       make(map[uint64]*FormattedEntry, bufferSize),
		gzipChan:             gzipChan,
		openFiles:            make(map[string]*os.File),
		missingRequests:      make(map[uint64]struct{}),
		missingChan:          missingChan,
		DownloadSize:         downloadSize,
		pendingMissingJobs:   make([]*ctlog.DownloadJob, 0),
		lastMissingCheck:     time.Now(),
	}
	fa.nextIndexToWrite.Store(startIndex)
	fa.lastProcessedIndex.Store(startIndex)
	return fa, nil
}

// Run starts the aggregator loop. This must be run in a single goroutine.
func (a *FileAggregator) Run(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	defer close(a.gzipChan)
	a.logger.Info("Starting file aggregator.", "start_index", a.nextIndexToWrite.Load(), "buffer_size", a.bufferHighWaterMark)

	stateSaveTicker := time.NewTicker(a.stateSaveInterval)
	defer stateSaveTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			a.shutdown()
			return

		case entry, ok := <-a.missingFormattedChan:
			if !ok {
				a.logger.Info("Missing formatted entries channel closed. Stopping aggregator.")
				a.shutdown()
				return
			}
			// Skip entries that are before our start point
			currentNextIndex := a.nextIndexToWrite.Load()
			if entry.LogIndex < currentNextIndex {
				a.logger.Debug("Skipping missing entry before start index",
					"entry_index", entry.LogIndex,
					"next_index_to_write", currentNextIndex)
				// Return the buffer to the pool to free memory
				bufferPool.Put(entry.Buffer)
				continue
			}
			a.logger.Debug("Received missing formatted entry", "index", entry.LogIndex)
			a.pendingEntries[entry.LogIndex] = entry
			a.pendingBufferSize.Store(int64(len(a.pendingEntries))) // <-- UPDATE atomic counter
			a.flushBuffer()

		case entry, ok := <-a.getReceiveChannel():
			if !ok {
				a.shutdown()
				return
			}

			// Skip entries that are before our start point
			// This happens when we download aligned pages but start from a misaligned index
			currentNextIndex := a.nextIndexToWrite.Load()
			if entry.LogIndex < currentNextIndex {
				a.logger.Debug("Skipping entry before start index",
					"entry_index", entry.LogIndex,
					"next_index_to_write", currentNextIndex)
				// Return the buffer to the pool to free memory
				bufferPool.Put(entry.Buffer)
				continue
			}

			a.pendingEntries[entry.LogIndex] = entry
			a.pendingBufferSize.Store(int64(len(a.pendingEntries))) // <-- UPDATE atomic counter

			a.flushBuffer()

		case <-stateSaveTicker.C:
			a.saveState()
		}
	}
}

func (a *FileAggregator) getReceiveChannel() <-chan *FormattedEntry {
	if len(a.pendingEntries) >= a.bufferHighWaterMark {
		a.logger.Warn("Aggregator buffer is full. Pausing consumption to apply backpressure.", "size", len(a.pendingEntries))
		return nil
	}
	return a.formattedChan
}

func (a *FileAggregator) flushBuffer() {
	for {
		nextIndex := a.nextIndexToWrite.Load()
		entry, found := a.pendingEntries[nextIndex]
		if !found {
			if a.pendingBufferSize.Load() > int64(float64(a.bufferHighWaterMark)*0.8) {
				start := (nextIndex / a.DownloadSize) * a.DownloadSize
				end := start + a.DownloadSize - 1
				if _, alreadyRequested := a.missingRequests[start]; !alreadyRequested {
					missingJob := &ctlog.DownloadJob{Start: start, End: end}
					select {
					case a.missingChan <- missingJob:
						a.missingRequests[start] = struct{}{}
						a.logger.Warn("Sent missing job for missing index", "index", nextIndex)
					default:
						a.logger.Error("missingChan is full, could not send missing job", "index", nextIndex)
						// Don't mark as requested if we couldn't send it, so we can retry later
					}
				}
			}
			break // The next sequential entry isn't available yet.
		}

		// Clear the missing request marker for this range since we now have the entry
		start := (entry.LogIndex / a.DownloadSize) * a.DownloadSize
		delete(a.missingRequests, start)

		batchStart := (entry.LogIndex / a.batchSize) * a.batchSize
		filePath := filepath.Join(a.outputDir, fmt.Sprintf("%d.batch", batchStart))

		file, isOpen := a.openFiles[filePath]
		if !isOpen {
			var err error
			file, err = os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
			if err != nil {
				a.logger.Error("FATAL: Failed to open batch file", "path", filePath, "error", err)
				return
			}
			a.openFiles[filePath] = file
		}

		entry.Buffer.WriteByte('\n')
		if _, err := file.Write(entry.Buffer.Bytes()); err != nil {
			a.logger.Error("Failed to write to batch file", "path", filePath, "error", err)
			return
		}

		// Update state and clean up the processed entry
		a.lastProcessedIndex.Store(entry.LogIndex)
		delete(a.pendingEntries, nextIndex)
		a.nextIndexToWrite.Store(nextIndex + 1)
		a.pendingBufferSize.Store(int64(len(a.pendingEntries)))

		// --- NEW: Check if this entry completes a batch file ---
		lastIndexInBatch := batchStart + a.batchSize - 1
		if entry.LogIndex == lastIndexInBatch {
			a.logger.Info("Completed batch file, queueing for compression", "path", filePath)
			if err := file.Close(); err != nil {
				a.logger.Error("Failed to close completed batch file", "path", filePath, "error", err)
			}
			delete(a.openFiles, filePath)
			a.gzipChan <- filePath
		}
	}
}

// Update shutdown to handle any remaining open, incomplete files.
func (a *FileAggregator) shutdown() {
	a.logger.Info("Aggregator shutting down. Flushing remaining buffer...")
	a.flushBuffer()

	// --- NEW: Close and queue any remaining open files for compression ---
	if len(a.openFiles) > 0 {
		a.logger.Info("Queueing remaining incomplete batch files for compression")
		for path, file := range a.openFiles {
			a.logger.Info("Closing and queueing incomplete batch file", "path", path)
			if err := file.Close(); err != nil {
				a.logger.Error("Failed to close batch file on shutdown", "path", path, "error", err)
			}
			a.gzipChan <- path
		}
	}

	a.saveState()
	if len(a.pendingEntries) > 0 {
		a.logger.Error("Aggregator shut down with pending entries in buffer, resulting in lost data", "count", len(a.pendingEntries), "next_needed", a.nextIndexToWrite.Load())
	}
	a.logger.Info("File aggregator shut down.")
}

func (a *FileAggregator) saveState() {
	indexToSave := a.lastProcessedIndex.Load()
	if indexToSave > 0 {
		if err := a.stateMgr.WriteState(indexToSave + 1); err != nil {
			a.logger.Error("Failed to save state.", "error", err)
		} else {
			//a.logger.Info("Successfully saved progress.", "next_index", indexToSave+1)
		}
	}
}

// LastSavedIndex returns the last index successfully written to disk.
func (a *FileAggregator) LastSavedIndex() uint64 {
	return a.lastProcessedIndex.Load()
}

// PendingBufferSize returns the current number of entries in the re-ordering buffer.
// It is safe to call from other goroutines.
func (a *FileAggregator) PendingBufferSize() int64 {
	return a.pendingBufferSize.Load()
}

// GetNextDownloadIndex returns the next index that should be downloaded.
// This accounts for the current processing position and any pending entries.
// It is safe to call from other goroutines.
func (a *FileAggregator) GetNextDownloadIndex() uint64 {
	return a.nextIndexToWrite.Load()
}

// CheckAndQueueMissingEntries checks if the buffer is getting full and queues missing entries.
// This is called periodically from an external goroutine and doesn't block.
func (a *FileAggregator) CheckAndQueueMissingEntries() {
	// Only check every 2 seconds to avoid too frequent checks
	a.missingMutex.Lock()
	defer a.missingMutex.Unlock()
	
	if time.Since(a.lastMissingCheck) < 2*time.Second {
		return
	}
	a.lastMissingCheck = time.Now()
	
	bufferSize := a.pendingBufferSize.Load()
	threshold := int64(float64(a.bufferHighWaterMark) * 0.8)
	
	if bufferSize < threshold {
		// Buffer is not full, clear any pending missing jobs
		if len(a.pendingMissingJobs) > 0 {
			a.logger.Debug("Buffer no longer full, clearing pending missing jobs", "count", len(a.pendingMissingJobs))
			a.pendingMissingJobs = a.pendingMissingJobs[:0]
		}
		return
	}
	
	// Buffer is getting full, identify missing entries
	nextIndex := a.nextIndexToWrite.Load()
	
	// Check the next few ranges for missing entries
	for i := 0; i < 5; i++ {
		checkIndex := nextIndex + uint64(i)*a.DownloadSize
		if _, exists := a.pendingEntries[checkIndex]; !exists {
			start := (checkIndex / a.DownloadSize) * a.DownloadSize
			end := start + a.DownloadSize - 1
			
			// Check if we already have this job queued or requested
			alreadyQueued := false
			for _, job := range a.pendingMissingJobs {
				if job.Start == start {
					alreadyQueued = true
					break
				}
			}
			
			if !alreadyQueued {
				if _, requested := a.missingRequests[start]; !requested {
					job := &ctlog.DownloadJob{Start: start, End: end}
					a.pendingMissingJobs = append(a.pendingMissingJobs, job)
					a.logger.Info("Queued missing job for buffer relief", "start", start, "end", end, "buffer_size", bufferSize)
				}
			}
		}
	}
}

// GetPendingMissingJobs returns any pending missing jobs that need to be processed.
// This is called by download workers to get jobs without going through channels.
func (a *FileAggregator) GetPendingMissingJobs() []*ctlog.DownloadJob {
	a.missingMutex.Lock()
	defer a.missingMutex.Unlock()
	
	if len(a.pendingMissingJobs) == 0 {
		return nil
	}
	
	// Return all pending jobs and mark them as requested
	jobs := make([]*ctlog.DownloadJob, len(a.pendingMissingJobs))
	copy(jobs, a.pendingMissingJobs)
	
	// Mark all jobs as requested
	for _, job := range jobs {
		a.missingRequests[job.Start] = struct{}{}
	}
	
	// Clear the pending list
	a.pendingMissingJobs = a.pendingMissingJobs[:0]
	
	return jobs
}
