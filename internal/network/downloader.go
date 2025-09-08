package network

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/tracertea/certflow/internal/ctlog"
)

const maxJobRetries = 10

type DownloadResult struct {
	Job  *ctlog.DownloadJob
	Data []byte
}

type DownloadWorker struct {
	id                 int
	logURL             string
	jobsChan           <-chan *ctlog.DownloadJob
	missingJobChan     <-chan *ctlog.DownloadJob
	resultsChan        chan<- *DownloadResult
	missingResultsChan chan<- *DownloadResult
	proxyManager       *ProxyManager
	logger             *slog.Logger
}

func NewDownloadWorker(id int, logURL string, jobsChan <-chan *ctlog.DownloadJob, missingJobChan <-chan *ctlog.DownloadJob, resultsChan chan<- *DownloadResult, missingResultsChan chan<- *DownloadResult, proxyMgr *ProxyManager, logger *slog.Logger) *DownloadWorker {
	return &DownloadWorker{
		id:                 id,
		logURL:             logURL,
		jobsChan:           jobsChan,
		resultsChan:        resultsChan,
		missingResultsChan: missingResultsChan,
		proxyManager:       proxyMgr,
		logger:             logger.With("worker_id", id),
		missingJobChan:     missingJobChan,
	}
}

func (w *DownloadWorker) Run(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	w.logger.Info("Download worker starting.")

	for {
		// Check for missing jobs first with a non-blocking select to give them priority
		select {
		case missingJob, ok := <-w.missingJobChan:
			if !ok {
				w.logger.Info("Missing Jobs channel closed, worker shutting down.")
				return
			}
			w.logger.Warn("Received missing job, forcing download.", "start", missingJob.Start, "end", missingJob.End)
			w.processJob(ctx, missingJob, true)
			continue
		default:
			// No missing job available, check other channels
		}

		select {
		case missingJob, ok := <-w.missingJobChan:
			if !ok {
				w.logger.Info("Missing Jobs channel closed, worker shutting down.")
				return
			}
			w.logger.Warn("Received missing job, forcing download.", "start", missingJob.Start, "end", missingJob.End)
			w.processJob(ctx, missingJob, true)
		case job, ok := <-w.jobsChan:
			if !ok {
				w.logger.Info("Jobs channel closed, worker shutting down.")
				return
			}
			w.processJob(ctx, job, false)
		case <-ctx.Done():
			w.logger.Info("Shutdown signal received, worker shutting down.")
			return
		}
	}
}

// ProcessJobDirect processes a job directly without reading from channels.
// This is used by the missing entry coordinator.
func (w *DownloadWorker) ProcessJobDirect(ctx context.Context, job *ctlog.DownloadJob, priority bool) {
	w.processJob(ctx, job, priority)
}

func (w *DownloadWorker) processJob(ctx context.Context, job *ctlog.DownloadJob, priority bool) {
	var outChan chan<- *DownloadResult
	if priority {
		outChan = w.missingResultsChan
	} else {
		outChan = w.resultsChan
	}

	getEntriesURL, err := url.Parse(w.logURL)
	if err != nil {
		w.logger.Error("Base log URL is invalid, dropping job.", "start", job.Start, "error", err)
		return
	}
	// Build the final URL once.
	getEntriesURL, _ = getEntriesURL.Parse("ct/v1/get-entries")
	q := getEntriesURL.Query()
	q.Set("start", fmt.Sprint(job.Start))
	q.Set("end", fmt.Sprint(job.End))
	getEntriesURL.RawQuery = q.Encode()
	finalURL := getEntriesURL.String()

	for attempt := 0; attempt < maxJobRetries; attempt++ {
		if ctx.Err() != nil {
			return // shutting down
		}

		if attempt > 0 {
			w.logger.Warn("Retrying job.", "start", job.Start, "attempt", attempt+1)
			time.Sleep(time.Duration(attempt) * 2 * time.Second)
		}
		if priority {
			w.logger.Debug("Download worker processing job.", "start", job.Start, "end", job.End, "worker_id", w.id)
		}

		// ---- Get a proxy client for *this* attempt ----
		proxy, err := w.proxyManager.GetClient()
		if err != nil {
			w.logger.Warn("Download attempt failed: could not get proxy.", "start", job.Start, "attempt", attempt+1, "error", err)
			continue
		}
		if priority {
			w.logger.Debug("Download worker obtained proxy client.", "start", job.Start, "end", job.End, "worker_id", w.id, "attempt", attempt+1, "proxy", proxy.URL)
		}

		// ---- Make the request ----
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, finalURL, nil)
		if reqErr != nil {
			w.logger.Warn("Download attempt failed: could not create request.", "start", job.Start, "attempt", attempt+1, "error", reqErr, "proxy", proxy.URL)
			w.proxyManager.ReleaseClient(proxy, false, 0, 0)
			continue
		}

		startTime := time.Now()
		resp, httpErr := proxy.client.Do(req)
		duration := time.Since(startTime)

		if httpErr != nil {
			w.logger.Warn("Download attempt failed: http request error.", "start", job.Start, "attempt", attempt+1, "proxy", proxy.URL, "error", httpErr, "duration", duration)
			w.proxyManager.ReleaseClient(proxy, false, 0, duration)
			continue
		}

		// Ensure body is closed on all paths from here.
		func() {
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				w.logger.Warn("Download attempt failed: non-200 status.", "start", job.Start, "attempt", attempt+1, "proxy", proxy.URL, "status", resp.StatusCode, "duration", duration)
				// Drain a little to be nice to keep-alive (optional):
				// io.CopyN(io.Discard, resp.Body, 512)
				w.proxyManager.ReleaseClient(proxy, false, 0, duration)
				proxy = nil
				return
			}

			body, readErr := io.ReadAll(resp.Body)
			if readErr != nil {
				w.logger.Warn("Download attempt failed: could not read body.", "start", job.Start, "attempt", attempt+1, "proxy", proxy.URL, "error", readErr, "duration", duration)
				w.proxyManager.ReleaseClient(proxy, false, 0, duration)
				proxy = nil
				return
			}

			// SUCCESS: release the proxy *before* sending on the channel.
			certCountInJob := (job.End - job.Start) + 1
			w.proxyManager.ReleaseClient(proxy, true, certCountInJob, duration)
			proxy = nil // ensure we don't accidentally use it below

			result := &DownloadResult{Job: job, Data: body}
			if priority {
				w.logger.Debug("Download worker sending missing result to channel.", "start", job.Start, "end", job.End, "worker_id", w.id, "channel", "missingResultsChan")
			}

			select {
			case outChan <- result:
				// delivered — we're done
				if priority {
					w.logger.Debug("Successfully sent missing result to formatter.", "start", job.Start, "end", job.End, "worker_id", w.id)
				}
				err = nil
			case <-ctx.Done():
				// context cancelled while trying to send
				w.logger.Error("Context cancelled while sending result.", "start", job.Start, "worker_id", w.id, "priority", priority)
				err = ctx.Err()
			}
		}()

		// If we succeeded (err == nil after the inner block), return.
		if err == nil {
			return
		}
		// Otherwise, continue to next attempt.
	}

	w.logger.Error("CRITICAL: Job failed permanently and was dropped.", "start", job.Start, "end", job.End)
}
