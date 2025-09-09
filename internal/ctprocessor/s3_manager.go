package ctprocessor

import (
    "bufio"
    "context"
    "fmt"
    "io"
    "log"
    "os"
    "path/filepath"
    "strings"
    "sync"
    "time"
    "encoding/base64"
    "crypto/x509"

    pgzip "github.com/klauspost/pgzip"
    "github.com/aws/aws-sdk-go-v2/aws"
    "github.com/aws/aws-sdk-go-v2/config"
)

// S3ManagerImpl implements the S3Manager interface
type S3ManagerImpl struct {
    fileDiscovery   FileDiscovery
    downloadManager DownloadManager
    stateTracker    StateTracker
    fileProcessor   FileProcessor
    fileManager     FileManager
    logger          *log.Logger
    stats           S3ProcessingStats
    s3Client        S3Client
}

// NewS3Manager creates a new S3Manager instance
func NewS3Manager(
    fileDiscovery FileDiscovery,
    downloadManager DownloadManager,
    stateTracker StateTracker,
    fileProcessor FileProcessor,
    fileManager FileManager,
    logger *log.Logger,
    s3Client S3Client,
) *S3ManagerImpl {
	if logger == nil {
		logger = log.Default()
	}

    return &S3ManagerImpl{
        fileDiscovery:   fileDiscovery,
        downloadManager: downloadManager,
        stateTracker:    stateTracker,
        fileProcessor:   fileProcessor,
        fileManager:     fileManager,
        logger:          logger,
        stats:           S3ProcessingStats{},
        s3Client:        s3Client,
    }
}

// ProcessS3Bucket orchestrates the complete S3 processing workflow
func (sm *S3ManagerImpl) ProcessS3Bucket(config S3Config) error {
	// Validate configuration
	if err := config.Validate(); err != nil {
		return fmt.Errorf("invalid S3 configuration: %w", err)
	}

	sm.logger.Printf("Starting S3 bucket processing: bucket=%s, prefix=%s", config.Bucket, config.Prefix)

	// Initialize state tracker
	if err := sm.stateTracker.LoadState(); err != nil {
		sm.logger.Printf("Warning: Failed to load state, starting fresh: %v", err)
	}

	// Create cache directory using FileManager
	if err := sm.fileManager.CreateCacheDirectory(config.CacheDir); err != nil {
		return fmt.Errorf("failed to create cache directory: %w", err)
	}

	// Start disk space monitoring if configured
	if config.FileManagerConfig.DiskSpaceThresholdBytes > 0 {
		err := sm.fileManager.MonitorDiskSpace(config.CacheDir, config.FileManagerConfig.DiskSpaceThresholdBytes,
			func(diskInfo DiskSpaceInfo) {
				sm.logger.Printf("WARNING: Low disk space detected: %s", diskInfo.String())
			})
		if err != nil {
			sm.logger.Printf("Warning: Failed to start disk space monitoring: %v", err)
		}
	}

	// Clean up old cache files if configured
	if config.FileManagerConfig.MaxCacheAge > 0 {
		if err := sm.fileManager.CleanupCacheDirectory(config.CacheDir, config.FileManagerConfig.MaxCacheAge); err != nil {
			sm.logger.Printf("Warning: Failed to cleanup old cache files: %v", err)
		}
	}

	// Phase 1: Discovery - List and filter files from S3
	sm.logger.Printf("Phase 1: Discovering files in S3 bucket")
	objects, err := sm.discoverFiles(config.Bucket, config.Prefix)
	if err != nil {
		return fmt.Errorf("file discovery failed: %w", err)
	}

	sm.logger.Printf("Discovered %d files in S3", len(objects))
	sm.stats.TotalFiles = int64(len(objects))

	// Phase 2: State Check - Filter out already processed files
	sm.logger.Printf("Phase 2: Checking processing state")
    pendingObjects := sm.filterPendingFiles(objects)
    sm.stats.SkippedFiles = sm.stats.TotalFiles - int64(len(pendingObjects))

    sm.logger.Printf("Found %d files to process (%d already processed)",
        len(pendingObjects), sm.stats.SkippedFiles)

    // Apply optional limit on number of files to process
    if config.MaxFiles > 0 && len(pendingObjects) > config.MaxFiles {
        sm.logger.Printf("Limiting to first %d files for this run (of %d pending)", config.MaxFiles, len(pendingObjects))
        pendingObjects = pendingObjects[:config.MaxFiles]
    }

    if len(pendingObjects) == 0 {
        sm.logger.Printf("No files to process")
        return nil
    }

    if config.StreamMode {
        sm.logger.Printf("Phase 3: Streaming %d files in-memory (workers: %d)", len(pendingObjects), config.StreamWorkers)
        if err := sm.streamProcessObjects(pendingObjects, config); err != nil {
            return fmt.Errorf("stream processing failed: %w", err)
        }
        // Persist final state once at the end (autosave disabled for performance)
        if err := sm.stateTracker.SaveState(); err != nil {
            sm.logger.Printf("Warning: Failed to save final state: %v", err)
        }
        // Log regCache effectiveness for this run
        if lookups, hits, misses := GetRegCacheStats(); lookups > 0 {
            hitRate := 100.0 * float64(hits) / float64(lookups)
            cap, sz := GetDomainCacheSize()
            sm.logger.Printf("regCache: lookups=%d hits=%d misses=%d hit_rate=%.2f%% size=%d cap=%d", lookups, hits, misses, hitRate, sz, cap)
        }
        sm.logger.Printf("Streaming processing completed")
        return nil
    }

    // Phase 3: Download - Download files in parallel (non-streaming mode)
    sm.logger.Printf("Phase 3: Downloading files")
    downloadConfig := DownloadConfig{
        WorkerCount:    config.WorkerCount,
        RetryLimit:     config.RetryLimit,
        TimeoutSeconds: config.TimeoutSeconds,
        CacheDir:       config.CacheDir,
        ShowProgress:   true,
    }

    _, err = sm.downloadFiles(pendingObjects, downloadConfig, config)
    if err != nil {
        return fmt.Errorf("download phase failed: %w", err)
    }

    // Phase 4: Processing - Files are now processed immediately after download
    sm.logger.Printf("Phase 4: Processing complete - files processed during download")

	// Phase 5: State Update - Save final state
	sm.logger.Printf("Phase 5: Updating processing state")
	if err := sm.stateTracker.SaveState(); err != nil {
		sm.logger.Printf("Warning: Failed to save state: %v", err)
	}

    sm.logger.Printf("S3 bucket processing completed: %s", sm.stats.String())
    // Log regCache effectiveness (non-streaming path)
    if lookups, hits, misses := GetRegCacheStats(); lookups > 0 {
        hitRate := 100.0 * float64(hits) / float64(lookups)
        cap, sz := GetDomainCacheSize()
        sm.logger.Printf("regCache: lookups=%d hits=%d misses=%d hit_rate=%.2f%% size=%d cap=%d", lookups, hits, misses, hitRate, sz, cap)
    }
    return nil
}

// ListFiles lists files from the S3 bucket with the given prefix
func (sm *S3ManagerImpl) ListFiles(bucket, prefix string) ([]S3Object, error) {
	if bucket == "" {
		return nil, fmt.Errorf("bucket name cannot be empty")
	}

	sm.logger.Printf("Listing files from S3: bucket=%s, prefix=%s", bucket, prefix)

	objects, err := sm.fileDiscovery.ListObjects(bucket, prefix)
	if err != nil {
		return nil, fmt.Errorf("failed to list S3 objects: %w", err)
	}

	// Apply default filtering for .gz files
	criteria := FilterCriteria{
		Extensions: []string{".gz"},
		SortByKey:  true,
	}

	filteredObjects := sm.fileDiscovery.FilterObjects(objects, criteria)
	sm.logger.Printf("Found %d .gz files after filtering", len(filteredObjects))

	return filteredObjects, nil
}

// GetProcessingStats returns the current processing statistics
func (sm *S3ManagerImpl) GetProcessingStats() S3ProcessingStats {
	return sm.stats
}

// SetProgressDisplayFunc sets a custom progress display function for downloads
func (sm *S3ManagerImpl) SetProgressDisplayFunc(displayFunc func(ProgressUpdate)) {
	if dm, ok := sm.downloadManager.(*DefaultDownloadManager); ok {
		dm.SetProgressDisplayFunc(displayFunc)
	}
}

// discoverFiles handles the file discovery phase
func (sm *S3ManagerImpl) discoverFiles(bucket, prefix string) ([]S3Object, error) {
	startTime := time.Now()

	objects, err := sm.ListFiles(bucket, prefix)
	if err != nil {
		return nil, err
	}

	discoveryDuration := time.Since(startTime)
	sm.logger.Printf("File discovery completed in %v", discoveryDuration)

	return objects, nil
}

// filterPendingFiles filters out files that have already been processed
func (sm *S3ManagerImpl) filterPendingFiles(objects []S3Object) []S3Object {
	var pendingObjects []S3Object

	for _, obj := range objects {
		if !sm.stateTracker.IsProcessed(obj.Key, obj.ETag) {
			pendingObjects = append(pendingObjects, obj)
		}
	}

	return pendingObjects
}

// downloadFiles handles the parallel download phase
func (sm *S3ManagerImpl) downloadFiles(objects []S3Object, config DownloadConfig, s3Config S3Config) ([]DownloadResult, error) {
	if len(objects) == 0 {
		return []DownloadResult{}, nil
	}

	startTime := time.Now()
	sm.logger.Printf("Starting download of %d files with %d workers", len(objects), config.WorkerCount)

	// Start download process
	resultsChan := sm.downloadManager.DownloadFiles(objects, config)

	// Collect results
	var results []DownloadResult
	var totalBytes int64

	// Create a concurrent processing pipeline
	// Queue capacity should accommodate both download and processing workers
	queueCapacity := max(config.WorkerCount, s3Config.ProcessingWorkerCount) * 2
	processingChan := make(chan DownloadResult, queueCapacity)

	// Track files sent to processing to ensure all are processed
	var processingWaitGroup sync.WaitGroup

	// Start processing workers
	var processingWg sync.WaitGroup
	processingWorkerCount := s3Config.ProcessingWorkerCount

	for i := 0; i < processingWorkerCount; i++ {
		processingWg.Add(1)
		go sm.processingWorker(processingChan, s3Config, &processingWg, &processingWaitGroup)
	}

	stopMonitoring := make(chan bool)
	go sm.monitorPipeline(processingChan, config.WorkerCount, processingWorkerCount, stopMonitoring)

	// Process download results and send successful ones to processing pipeline
	for result := range resultsChan {
		results = append(results, result)

        if result.Success {
            totalBytes += result.Object.Size

			// Increment wait group for each file sent to processing
			processingWaitGroup.Add(1)

			// Send to processing pipeline (non-blocking)
			select {
			case processingChan <- result:
				// File sent to processing pipeline
			default:
				sm.logger.Printf("WARNING: Processing pipeline full, processing %s synchronously", result.Object.Key)
				// Fallback to immediate processing if pipeline is full
				sm.processFileImmediatelyWithErrorHandling(result, s3Config)
				processingWaitGroup.Done() // Immediately mark as done since processed synchronously
			}
		} else {
			sm.logger.Printf("Download failed: %s - %v", result.Object.Key, result.Error)
			// Mark failed downloads in state tracker
			errorMsg := "download failed"
			if result.Error != nil {
				errorMsg = result.Error.Error()
			}
			if err := sm.stateTracker.MarkFailed(result.Object.Key, result.Object.ETag, errorMsg); err != nil {
				sm.logger.Printf("Warning: Failed to mark file as failed in state: %v", err)
			}
			sm.stats.AddFailedFile()
		}

		// Progress reporting
		if len(results)%10 == 0 {
			sm.logger.Printf("Download progress: %d/%d files completed", len(results), len(objects))
		}
	}

	close(processingChan)

	sm.logger.Printf("Waiting for all files to be processed...")
	processingWaitGroup.Wait()
	sm.logger.Printf("All files have been processed")

	processingWg.Wait()
	sm.logger.Printf("All processing workers completed cleanup")

	stopMonitoring <- true

	downloadDuration := time.Since(startTime)
	sm.stats.UpdateDownloadTime(downloadDuration)
	sm.stats.CalculateDownloadThroughput(totalBytes)

	sm.logger.Printf("Download phase completed: %d successful, %d failed in %v",
		sm.countSuccessfulDownloads(results), sm.countFailedDownloads(results), downloadDuration)

	return results, nil
}

// processFile processes a single downloaded file using concurrent processing
func (sm *S3ManagerImpl) processFile(result DownloadResult, config S3Config) (*ProcessingStats, error) {
	// Create output path based on the S3 key
	outputFileName := sm.generateOutputFileName(result.Object.Key, config.ProcessorConfig.OutputFormat)

	// If OutputPath is a directory (doesn't have an extension), use it as the directory
	// Otherwise, use its directory part
	var outputDir string
	if filepath.Ext(config.ProcessorConfig.OutputPath) == "" {
		// OutputPath is a directory
		outputDir = config.ProcessorConfig.OutputPath
	} else {
		// OutputPath is a file, use its directory
		outputDir = filepath.Dir(config.ProcessorConfig.OutputPath)
	}

	// If a prefix is specified, include it in the output path to organize files
	if config.Prefix != "" {
		// Clean the prefix to make it safe for filesystem paths
		// Convert S3-style prefix (e.g., "logs/2024/") to filesystem path
		prefixPath := strings.TrimSuffix(config.Prefix, "/")
		prefixPath = strings.ReplaceAll(prefixPath, "//", "/")
		outputDir = filepath.Join(outputDir, prefixPath)
	}

	outputPath := filepath.Join(outputDir, outputFileName)

    // (quiet) suppress noisy per-file start log; consolidated log printed after completion

    // Create a concurrent processor for this file
    concurrentProcessor := NewConcurrentProcessor(sm.logger)

	// Create processing config for this file
	processingConfig := config.ProcessorConfig
	processingConfig.InputPath = result.LocalPath
	processingConfig.OutputPath = outputPath

    // Use 4 workers per file for optimal file I/O parallelization
    processingConfig.WorkerCount = 4
    // Suppress per-file summary; we will log consolidated timings here
    processingConfig.SuppressSummary = true

    // Process the file with concurrent workers and collect stats
    stats, err := concurrentProcessor.ProcessFileWithWorkersStats(processingConfig)
    if err != nil {
        return nil, fmt.Errorf("concurrent file processing failed: %w", err)
    }

    return stats, nil
}

// generateOutputFileName generates an output filename based on the S3 key
func (sm *S3ManagerImpl) generateOutputFileName(s3Key, format string) string {
	// Extract base filename from S3 key and replace extension
	baseName := filepath.Base(s3Key)

	// Remove .gz extension if present
	if filepath.Ext(baseName) == ".gz" {
		baseName = baseName[:len(baseName)-3]
	}

	// Add appropriate extension based on format
	switch format {
	case "json":
		return baseName + ".json"
	case "jsonl":
		return baseName + ".jsonl"
	case "csv":
		return baseName + ".csv"
	case "txt":
		return baseName + ".txt"
	default:
		return baseName + ".json"
	}
}

// monitorPipeline monitors channel depths and sends pipeline metrics
func (sm *S3ManagerImpl) monitorPipeline(processingChan chan DownloadResult, downloadWorkers, processingWorkers int, stopChan <-chan bool) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stopChan:
			return
		case <-ticker.C:
		}
	}
}

// processingWorker processes files from the processing channel
func (sm *S3ManagerImpl) processingWorker(processingChan <-chan DownloadResult, s3Config S3Config, wg *sync.WaitGroup, fileWg *sync.WaitGroup) {
	defer wg.Done()

	for result := range processingChan {
		sm.processFileImmediatelyWithErrorHandling(result, s3Config)
		fileWg.Done()
	}
}

// processFileImmediatelyWithErrorHandling processes a file with full error handling and state tracking
func (sm *S3ManagerImpl) processFileImmediatelyWithErrorHandling(result DownloadResult, s3Config S3Config) {
	if err := sm.processFileImmediatelyAfterDownload(result, s3Config); err != nil {
		sm.logger.Printf("Processing failed for %s: %v", result.Object.Key, err)
		if stateErr := sm.stateTracker.MarkFailed(result.Object.Key, result.Object.ETag, err.Error()); stateErr != nil {
			sm.logger.Printf("Warning: Failed to mark file as failed in state: %v", stateErr)
		}
		sm.stats.AddFailedFile()
	} else {
		if err := sm.stateTracker.MarkProcessed(result.Object.Key, result.Object.ETag, result.Object.Size); err != nil {
			sm.logger.Printf("Warning: Failed to mark file as processed in state: %v", err)
		}

		// Processing completion message is now logged by the pipeline processor
		// with combined filename, size, and stats in compact format

		sm.stats.AddProcessedFile()
	}
}

// processFileImmediatelyAfterDownload processes a single file right after download
func (sm *S3ManagerImpl) processFileImmediatelyAfterDownload(result DownloadResult, s3Config S3Config) error {
    // Process the file and collect stats
    stats, err := sm.processFile(result, s3Config)
    if err != nil {
        return err
    }

    // Update total processing time
    sm.stats.UpdateProcessTime(stats.Duration)

	// Clean up downloaded file if configured
	if s3Config.CleanupAfterProcessing {
		if err := sm.fileManager.CleanupFile(result.LocalPath); err != nil {
			sm.logger.Printf("Warning: Failed to cleanup file %s: %v", result.LocalPath, err)
		}
	}

    // Consolidated per-file timings (download + processing phases)
    readDur := stats.Duration - stats.ParseDuration - stats.WriteDuration
    if readDur < 0 {
        readDur = 0
    }
    sizeMB := float64(result.Object.Size) / (1024 * 1024)
    dlSpeed := 0.0
    if result.Duration > 0 {
        dlSpeed = sizeMB / result.Duration.Seconds()
    }
    total := result.Duration + stats.Duration
    sm.logger.Printf("File complete: key=%s size=%.2f MB download=%v (%.2f MB/s) process=%v read=%v parse=%v write=%v total=%v",
        result.Object.Key, sizeMB, result.Duration, dlSpeed, stats.Duration, readDur, stats.ParseDuration, stats.WriteDuration, total)

    return nil
}

// countSuccessfulDownloads counts successful downloads in results
func (sm *S3ManagerImpl) countSuccessfulDownloads(results []DownloadResult) int {
	count := 0
	for _, result := range results {
		if result.Success {
			count++
		}
	}
	return count
}

// countFailedDownloads counts failed downloads in results
func (sm *S3ManagerImpl) countFailedDownloads(results []DownloadResult) int {
	count := 0
	for _, result := range results {
		if !result.Success {
			count++
		}
	}
	return count
}

// CreateS3ManagerFromConfig creates a new S3Manager with all dependencies from config
func CreateS3ManagerFromConfig(config S3Config) (*S3ManagerImpl, error) {
	// Create logger
	logger := log.New(os.Stdout, "[S3Manager] ", log.LstdFlags)
	return CreateS3ManagerFromConfigWithLogger(config, logger)
}

// CreateS3ManagerFromConfigWithLogger creates a new S3Manager with all dependencies from config and custom logger
func CreateS3ManagerFromConfigWithLogger(config S3Config, logger *log.Logger) (*S3ManagerImpl, error) {

	// Create AWS configuration
	ctx := context.Background()
	awsCfg, err := loadAWSConfig(ctx, config.Region, config.Profile)
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}

	// Create S3 client
	s3Client := NewAWSS3ClientWithConfig(awsCfg, config.Bucket)

	// Create components
	fileDiscovery := NewS3FileDiscovery(s3Client)
	downloadManager := NewDownloadManager(s3Client)
	// Disable per-file autosave to avoid large O(n) JSON writes for every file.
	// We will persist state at the end of processing (and can add periodic saves if needed).
	stateTracker := NewFileStateTracker(config.StateFilePath, false)
	fileProcessor := NewStreamingProcessor(logger) // Using the streaming processor
	fileManager := NewFileManager(FileManagerConfig{
		CacheDir:                config.CacheDir,
		CleanupAfterProcessing:  config.CleanupAfterProcessing,
		DiskSpaceThresholdBytes: int64(config.DiskSpaceThresholdGB * 1024 * 1024 * 1024),
	})

	// Create S3Manager
    return NewS3Manager(
        fileDiscovery,
        downloadManager,
        stateTracker,
        fileProcessor,
        fileManager,
        logger,
        s3Client,
    ), nil
}

// streamProcessObjects processes S3 objects by streaming them in-memory with limited concurrency.
func (sm *S3ManagerImpl) streamProcessObjects(objects []S3Object, config S3Config) error {
    type result struct {
        obj S3Object
        err error
    }
    sema := make(chan struct{}, max(1, config.StreamWorkers))
    var wg sync.WaitGroup
    resCh := make(chan result, len(objects))

    for _, obj := range objects {
        obj := obj
        sema <- struct{}{}
        wg.Add(1)
        go func() {
            defer wg.Done()
            defer func() { <-sema }()
            err := sm.streamProcessObject(obj, config)
            resCh <- result{obj: obj, err: err}
        }()
    }

    go func() { wg.Wait(); close(resCh) }()

    // Collect results, update state
    for r := range resCh {
        if r.err != nil {
            sm.logger.Printf("Processing failed for %s: %v", r.obj.Key, r.err)
            if err := sm.stateTracker.MarkFailed(r.obj.Key, r.obj.ETag, r.err.Error()); err != nil {
                sm.logger.Printf("Warning: Failed to mark file as failed in state: %v", err)
            }
            sm.stats.AddFailedFile()
        } else {
            if err := sm.stateTracker.MarkProcessed(r.obj.Key, r.obj.ETag, r.obj.Size); err != nil {
                sm.logger.Printf("Warning: Failed to mark file as processed in state: %v", err)
            }
            sm.stats.AddProcessedFile()
        }
    }
    return nil
}

// streamProcessObject streams a single S3 object, gunzips, processes, and writes output.
func (sm *S3ManagerImpl) streamProcessObject(obj S3Object, config S3Config) error {
    ctx := context.Background()
    start := time.Now()
    body, err := sm.s3Client.GetObject(ctx, obj.Key)
    if err != nil {
        return fmt.Errorf("GetObject failed: %w", err)
    }
    defer body.Close()

    // Decompress
    // Wrap to measure network read time
    cr := &countingReader{r: body}
    var gz *pgzip.Reader
    // Always use ReaderN so we can honor block size and threads (defaults set in config)
    gz, err = pgzip.NewReaderN(cr, config.PGZIPBlockSize, config.PGZIPThreads)
    if err != nil {
        return fmt.Errorf("gzip reader init failed: %w", err)
    }
    defer gz.Close()

    // Buffered reader
    const readerBufSize = 4 * 1024 * 1024
    br := bufio.NewReaderSize(gz, readerBufSize)

    // Prepare writer
    outputFileName := sm.generateOutputFileName(obj.Key, config.ProcessorConfig.OutputFormat)
    var outputDir string
    if filepath.Ext(config.ProcessorConfig.OutputPath) == "" {
        outputDir = config.ProcessorConfig.OutputPath
    } else {
        outputDir = filepath.Dir(config.ProcessorConfig.OutputPath)
    }
    if config.Prefix != "" {
        prefixPath := strings.TrimSuffix(config.Prefix, "/")
        prefixPath = strings.ReplaceAll(prefixPath, "//", "/")
        outputDir = filepath.Join(outputDir, prefixPath)
    }
    outputPath := filepath.Join(outputDir, outputFileName)

    factory := NewOutputWriterFactory()
    writer, err := factory.CreateWriter(outputPath, config.ProcessorConfig.OutputFormat)
    if err != nil {
        return fmt.Errorf("failed to create writer: %w", err)
    }
    defer writer.Close()

    // Process stream line-by-line
    fh := NewFileHandler()
    cp := NewCertificateParser()
    stats := &ProcessingStats{StartTime: start}
    var writeDur time.Duration
    var processed int64

    // Pooled buffer for base64 decode to reduce GC churn
    var decodePool = sync.Pool{New: func() any { buf := make([]byte, 64*1024); return &buf }}

    for {
        bs, rerr := br.ReadBytes('\n')
        if len(bs) == 0 && rerr != nil {
            if rerr == io.EOF { break }
            return fmt.Errorf("error reading stream for %s: %v", obj.Key, rerr)
        }
        // Trim CRLF without allocating
        if len(bs) > 0 && bs[len(bs)-1] == '\n' { bs = bs[:len(bs)-1] }
        if len(bs) > 0 && bs[len(bs)-1] == '\r' { bs = bs[:len(bs)-1] }
        if len(bs) == 0 { if rerr == io.EOF { break }; continue }

        processed++
        // Parse line bytes
        seq, certB64, perr := fh.ParseLineBytes(bs)
        if perr != nil { return fmt.Errorf("parse line: %w", perr) }

        // Base64 decode using pooled buffer
        // Estimate required size
        decLen := base64.StdEncoding.DecodedLen(len(certB64))
        p := decodePool.Get().(*[]byte)
        buf := *p
        if cap(buf) < decLen {
            buf = make([]byte, decLen)
        } else {
            buf = buf[:decLen]
        }
        n, derr := base64.StdEncoding.Decode(buf, certB64)
        if derr != nil { stats.AddError(); decodePool.Put(p); continue }

        // Parse cert directly
        cert, xerr := x509.ParseCertificate(buf[:n])
        // Return buffer to pool
        *p = buf[:cap(buf)]
        decodePool.Put(p)
        if xerr != nil { stats.AddError(); continue }

        mappings, merr := cp.ExtractDomainMappings(cert)
        if merr != nil { stats.AddError(); continue }
        for i := range mappings { mappings[i].SequenceNum = seq }

        if len(mappings) > 0 {
            w0 := time.Now()
            if err := writer.WriteBatch(mappings); err != nil {
                return fmt.Errorf("write: %w", err)
            }
            writeDur += time.Since(w0)
            stats.AddSuccess()
        } else {
            stats.AddSuccess()
        }

        if rerr == io.EOF { break }
    }

    // Finalize timings
    stats.UpdateDuration()
    stats.WriteDuration = writeDur
    stats.ParseDuration = stats.Duration - stats.WriteDuration
    if stats.ParseDuration < 0 { stats.ParseDuration = 0 }

    // Log consolidated line
    sizeMB := float64(obj.Size) / (1024 * 1024)
    // Network-read-only metrics
    netBytes := cr.n
    netTime := cr.readTime
    if netTime <= 0 { netTime = time.Since(start) }
    mbps := (float64(netBytes) / (1024 * 1024)) / netTime.Seconds()
    total := time.Since(start)

    // Update global stats/throughput for summary
    sm.stats.TotalBytes += netBytes
    sm.stats.UpdateDownloadTime(netTime)
    sm.stats.UpdateProcessTime(stats.Duration)
    sm.stats.CalculateDownloadThroughput(sm.stats.TotalBytes)

    sm.logger.Printf("File complete: key=%s size=%.2f MB download=%v (%.2f MB/s) process=%v read=%v parse=%v write=%v total=%v",
        obj.Key, sizeMB, netTime, mbps, stats.Duration, time.Duration(0), stats.ParseDuration, stats.WriteDuration, total)

    return nil
}

// countingReader measures bytes read and time spent inside Read calls.
type countingReader struct {
    r        io.Reader
    n        int64
    readTime time.Duration
}

func (c *countingReader) Read(p []byte) (int, error) {
    t0 := time.Now()
    n, err := c.r.Read(p)
    c.readTime += time.Since(t0)
    c.n += int64(n)
    return n, err
}

// loadAWSConfig loads AWS configuration with optional profile
func loadAWSConfig(ctx context.Context, region, profile string) (aws.Config, error) {
	var opts []func(*config.LoadOptions) error

	if region != "" {
		opts = append(opts, config.WithRegion(region))
	}

	if profile != "" {
		opts = append(opts, config.WithSharedConfigProfile(profile))
	}

	return config.LoadDefaultConfig(ctx, opts...)
}
