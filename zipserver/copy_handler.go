package zipserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

var copyLockTable = NewLockTable()

const defaultCopyMaxConcurrent = 16

// copyLimiter is the process-wide copy concurrency budget, bounding origin
// storage egress when many copies are requested at once.
type copyLimiter struct {
	slots chan struct{}
}

// newCopyLimiter builds a copy concurrency limiter with the given cap,
// falling back to the default when maxConcurrent is non-positive.
func newCopyLimiter(maxConcurrent int) *copyLimiter {
	if maxConcurrent <= 0 {
		maxConcurrent = defaultCopyMaxConcurrent
	}
	return &copyLimiter{
		slots: make(chan struct{}, maxConcurrent),
	}
}

// copyLimiterInitMu guards lazy creation of a Config's copy limiter. The cap
// is derived deterministically from Config.CopyMaxConcurrent, so (unlike a
// configure-once global) it never depends on which caller ran first.
var copyLimiterInitMu sync.Mutex

// getCopyLimiter returns the process-wide copy limiter for this config,
// creating it once from CopyMaxConcurrent. Handlers share a single *Config,
// so they share one limiter and one global concurrency budget.
func (c *Config) getCopyLimiter() *copyLimiter {
	copyLimiterInitMu.Lock()
	defer copyLimiterInitMu.Unlock()
	if c.copyLimiter == nil {
		c.copyLimiter = newCopyLimiter(c.CopyMaxConcurrent)
	}
	return c.copyLimiter
}

func (l *copyLimiter) acquire(ctx context.Context) error {
	select {
	case l.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *copyLimiter) release() {
	<-l.slots
}

// Copy copies a file from primary storage to a target storage, or within primary
// storage if no target is specified. If DestKey is set, the file is written to
// that key; otherwise it uses the source Key.
func (o *Operations) Copy(ctx context.Context, params CopyParams) CopyResult {
	if err := params.Validate(o.config); err != nil {
		return CopyResult{Err: err}
	}

	limiter := o.config.getCopyLimiter()
	if err := limiter.acquire(ctx); err != nil {
		return CopyResult{Err: fmt.Errorf("waiting for copy slot: %v", err)}
	}
	defer limiter.release()

	destKey := params.DestKeyOrKey()

	// Create source storage (always primary)
	storage, err := NewGcsStorage(o.config)
	if err != nil {
		return CopyResult{Err: fmt.Errorf("failed to create source storage: %v", err)}
	}

	var targetStorage Storage
	var targetBucket string
	var targetLabel string

	if params.TargetName == "" {
		// Same-storage copy: reuse source storage for both read and write
		targetStorage = storage
		targetBucket = o.config.Bucket
		targetLabel = "primary"
	} else {
		// Cross-storage copy: read from primary, write to target
		storageTargetConfig := o.config.GetStorageTargetByName(params.TargetName)
		targetBucket = storageTargetConfig.Bucket
		targetStorage, err = storageTargetConfig.NewStorageClient()
		if err != nil {
			return CopyResult{Err: fmt.Errorf("failed to create target storage: %v", err)}
		}
		targetLabel = params.TargetName
	}

	startTime := time.Now()

	reader, headers, err := storage.GetFile(ctx, o.config.Bucket, params.Key)
	if err != nil {
		return CopyResult{Err: fmt.Errorf("failed to get file: %v", err)}
	}
	defer reader.Close()

	contentType := headers.Get("Content-Type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	contentEncoding := headers.Get("Content-Encoding")

	var finalReader io.Reader = reader

	var head *headReader
	if params.Sniff {
		head = newHeadReader(finalReader, SniffBytes)
		finalReader = head
	}

	// Check if we should inject HTML footer
	injected := false
	if params.HtmlFooter != "" && contentEncoding == "" {
		finalReader = newAppendReader(finalReader, params.HtmlFooter)
		injected = true
	}

	mReader := newMeasuredReader(finalReader)

	contentDisposition := ""
	if !params.StripContentDisposition {
		contentDisposition = headers.Get("Content-Disposition")
	}

	opts := PutOptions{
		ContentType:        contentType,
		ContentDisposition: contentDisposition,
		ContentEncoding:    contentEncoding,
		ACL:                ACLPublicRead,
	}

	if injected {
		log.Print("Starting transfer (injected): [", targetLabel, "] ", targetBucket, "/", destKey, " ", opts)
	} else {
		log.Print("Starting transfer: [", targetLabel, "] ", targetBucket, "/", destKey, " ", opts)
	}
	result, err := targetStorage.PutFile(ctx, targetBucket, destKey, mReader, opts)
	if err != nil {
		return CopyResult{Err: fmt.Errorf("failed to copy file: %v", err)}
	}

	globalMetrics.TotalCopiedFiles.Add(1)
	log.Print("Transfer complete: [", targetLabel, "] ", targetBucket, "/", destKey,
		", bytes read: ", formatBytes(float64(mReader.BytesRead)),
		", duration: ", mReader.Duration.Seconds(),
		", speed: ", formatBytes(mReader.TransferSpeed()), "/s")

	var metadata map[string]any
	if head != nil {
		metadata = SniffMetadata(decodeHead(head.Head, contentEncoding))
	}

	return CopyResult{
		Key:      destKey,
		Duration: fmt.Sprintf("%.4fs", time.Since(startTime).Seconds()),
		Size:     mReader.BytesRead,
		Md5:      result.MD5,
		Injected: injected,
		Metadata: metadata,
	}
}

// CopyResponse is the JSON body returned for a completed copy.
type CopyResponse struct {
	Success  bool
	Key      string
	Duration string
	Size     int64
	Md5      string
	Injected bool           `json:",omitempty"`
	Metadata map[string]any `json:",omitempty"`
}

// NewCopyResponse builds the response for a successful copy.
func NewCopyResponse(result CopyResult) CopyResponse {
	return CopyResponse{
		Success:  true,
		Key:      result.Key,
		Duration: result.Duration,
		Size:     result.Size,
		Md5:      result.Md5,
		Injected: result.Injected,
		Metadata: result.Metadata,
	}
}

// copyCallbackValues is the form body posted to the callback URL for a
// completed copy. Metadata is sent JSON encoded.
func copyCallbackValues(result CopyResult) url.Values {
	resValues := url.Values{}
	resValues.Add("Success", "true")
	resValues.Add("Key", result.Key)
	resValues.Add("Duration", result.Duration)
	resValues.Add("Size", fmt.Sprintf("%d", result.Size))
	resValues.Add("Md5", result.Md5)
	if result.Injected {
		resValues.Add("Injected", "true")
	}
	if result.Metadata != nil {
		if encoded, err := json.Marshal(result.Metadata); err == nil {
			resValues.Add("Metadata", string(encoded))
		} else {
			log.Print("Failed to encode metadata for callback: ", err)
		}
	}
	return resValues
}

func formatBytes(b float64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%.2f B", b)
	}
	div, exp := float64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %cB", b/div, "kMGTPE"[exp])
}

// The copy handler asynchronously copies a file from primary storage to either:
// - A target storage (when target is specified)
// - A different key within primary storage (when only dest_key is specified)
func copyHandler(w http.ResponseWriter, r *http.Request) error {
	if err := r.ParseForm(); err != nil {
		return fmt.Errorf("failed to parse form: %w", err)
	}
	params := r.Form
	key, err := getParam(params, "key")
	if err != nil {
		return err
	}

	callbackURL := params.Get("callback")
	targetName := params.Get("target")
	destKey := params.Get("dest_key")

	expectedBucket, _ := getParam(params, "bucket")
	htmlFooter := params.Get("html_footer")
	stripContentDisposition := params.Get("strip_content_disposition") == "true"
	sniff := params.Get("sniff") == "true"

	// Parse sync_timeout parameter (in milliseconds)
	var syncTimeout time.Duration
	syncTimeoutStr := params.Get("sync_timeout")
	if syncTimeoutStr != "" {
		syncTimeoutMs, err := strconv.ParseInt(syncTimeoutStr, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid sync_timeout value: %s", syncTimeoutStr)
		}
		if syncTimeoutMs <= 0 {
			return fmt.Errorf("sync_timeout must be positive, got: %d", syncTimeoutMs)
		}
		syncTimeout = min(
			// Cap at JobTimeout
			time.Duration(syncTimeoutMs)*time.Millisecond, time.Duration(globalConfig.JobTimeout))
	}

	copyParams := CopyParams{
		Key:                     key,
		DestKey:                 destKey,
		TargetName:              targetName,
		ExpectedBucket:          expectedBucket,
		HtmlFooter:              htmlFooter,
		StripContentDisposition: stripContentDisposition,
		Sniff:                   sniff,
	}
	if err := copyParams.Validate(globalConfig); err != nil {
		return err
	}

	// Validate: sync_timeout requires callback
	if syncTimeout > 0 && callbackURL == "" {
		return fmt.Errorf("sync_timeout requires a callback parameter")
	}

	// Use dest_key for lock if provided, otherwise use key
	lockDestKey := copyParams.DestKeyOrKey()
	lockTargetName := targetName
	if lockTargetName == "" {
		lockTargetName = "primary"
	}
	lockKey := fmt.Sprintf("%s:%s", lockTargetName, lockDestKey)

	hasLock := copyLockTable.tryLockKey(lockKey)

	if !hasLock {
		// already being copied in another handler, ask consumer to wait
		return writeJSONMessage(w, struct{ Processing bool }{true})
	}

	ops := NewOperations(globalConfig)
	// sync codepath
	if callbackURL == "" {
		defer copyLockTable.releaseKey(lockKey)

		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(globalConfig.JobTimeout))
		defer cancel()

		result := ops.Copy(ctx, copyParams)
		if result.Err != nil {
			globalMetrics.TotalErrors.Add(1)
			return writeJSONError(w, "CopyError", result.Err)
		}

		return writeJSONMessage(w, NewCopyResponse(result))
	}

	// hybrid codepath (callback + sync_timeout)
	if syncTimeout > 0 {
		resultChan := make(chan CopyResult, 1)
		jobCtx, jobCancel := context.WithTimeout(context.Background(), time.Duration(globalConfig.JobTimeout))

		// Start the copy operation in a goroutine
		go func() {
			result := ops.Copy(jobCtx, copyParams)
			resultChan <- result
		}()

		select {
		case result := <-resultChan:
			// Completed within timeout - return sync response
			jobCancel()
			copyLockTable.releaseKey(lockKey)

			if result.Err != nil {
				globalMetrics.TotalErrors.Add(1)
				return writeJSONError(w, "CopyError", result.Err)
			}

			return writeJSONMessage(w, NewCopyResponse(result))

		case <-time.After(syncTimeout):
			// Timeout expired - switch to async mode
			startJob(func() {
				defer jobCancel()
				defer copyLockTable.releaseKey(lockKey)

				result := <-resultChan

				if result.Err != nil {
					if callbackURL == "-" {
						globalMetrics.TotalErrors.Add(1)
						log.Printf("CopyError async (callback=-): %v", result.Err)
						return
					}
					notifyError(callbackURL, result.Err)
					return
				}

				if callbackURL != "-" {
					notifyCallback(callbackURL, copyCallbackValues(result))
				}
			})

			return writeJSONMessage(w, struct {
				Processing bool
				Async      bool
			}{true, true})
		}
	}

	// async codepath
	startJob(func() {
		defer copyLockTable.releaseKey(lockKey)

		jobCtx, cancel := context.WithTimeout(context.Background(), time.Duration(globalConfig.JobTimeout))
		defer cancel()

		result := ops.Copy(jobCtx, copyParams)

		if result.Err != nil {
			if callbackURL == "-" {
				globalMetrics.TotalErrors.Add(1)
				log.Printf("CopyError async (callback=-): %v", result.Err)
				return
			}
			notifyError(callbackURL, result.Err)
			return
		}

		if callbackURL != "-" {
			notifyCallback(callbackURL, copyCallbackValues(result))
		}
	})

	return writeJSONMessage(w, struct {
		Processing bool
		Async      bool
	}{true, true})
}
