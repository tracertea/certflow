package processing

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/tracertea/certflow/internal/network"
)

// MissingEntryCoordinator periodically checks the aggregator buffer and directly
// dispatches missing entry jobs to dedicated workers without using channels.
type MissingEntryCoordinator struct {
	logger               *slog.Logger
	aggregator          *FileAggregator
	logURL              string
	proxyManager        *network.ProxyManager
	missingResultsChan  chan<- *network.DownloadResult
	checkInterval       time.Duration
}

// NewMissingEntryCoordinator creates a new coordinator for handling missing entries.
func NewMissingEntryCoordinator(
	aggregator *FileAggregator,
	logURL string,
	proxyManager *network.ProxyManager,
	missingResultsChan chan<- *network.DownloadResult,
	logger *slog.Logger,
) *MissingEntryCoordinator {
	return &MissingEntryCoordinator{
		logger:             logger.With("component", "missing_coordinator"),
		aggregator:         aggregator,
		logURL:             logURL,
		proxyManager:       proxyManager,
		missingResultsChan: missingResultsChan,
		checkInterval:      1 * time.Second,
	}
}

// Run starts the coordinator loop that monitors and handles missing entries.
func (c *MissingEntryCoordinator) Run(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	c.logger.Info("Starting missing entry coordinator")
	
	ticker := time.NewTicker(c.checkInterval)
	defer ticker.Stop()
	
	// Start 2 dedicated workers for processing missing jobs
	var workerWg sync.WaitGroup
	for i := 0; i < 2; i++ {
		workerWg.Add(1)
		go c.missingWorker(ctx, &workerWg, i)
	}
	
	for {
		select {
		case <-ctx.Done():
			c.logger.Info("Shutting down missing entry coordinator")
			workerWg.Wait()
			return
		case <-ticker.C:
			c.checkAndDispatch()
		}
	}
}

// checkAndDispatch checks for missing entries and dispatches jobs.
func (c *MissingEntryCoordinator) checkAndDispatch() {
	// Tell aggregator to check its buffer state
	c.aggregator.CheckAndQueueMissingEntries()
}

// missingWorker is a dedicated worker that polls for and processes missing jobs.
func (c *MissingEntryCoordinator) missingWorker(ctx context.Context, wg *sync.WaitGroup, id int) {
	defer wg.Done()
	worker := network.NewDownloadWorker(
		100+id, // Use IDs 100+ for missing workers
		c.logURL,
		nil, // No regular job channel
		nil, // No missing job channel - we'll poll directly
		nil, // No regular results channel
		c.missingResultsChan,
		c.proxyManager,
		c.logger,
	)
	
	c.logger.Info("Starting dedicated missing entry worker", "worker_id", id)
	
	pollTicker := time.NewTicker(500 * time.Millisecond)
	defer pollTicker.Stop()
	
	for {
		select {
		case <-ctx.Done():
			return
		case <-pollTicker.C:
			// Poll for missing jobs from the aggregator
			jobs := c.aggregator.GetPendingMissingJobs()
			for _, job := range jobs {
				if ctx.Err() != nil {
					return
				}
				c.logger.Info("Missing worker processing job", "worker_id", id, "start", job.Start, "end", job.End)
				worker.ProcessJobDirect(ctx, job, true)
			}
		}
	}
}