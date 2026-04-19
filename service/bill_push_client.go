package service

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/operation_setting"
)

// BillPushRetryResult describes the outcome of the retry loop for a single
// batch. Delivered is true only when the external webhook answered with 2xx.
type BillPushRetryResult struct {
	Delivered  bool
	Attempts   int
	LastError  string
	LastStatus int
}

// DeliverBillPushPayload POSTs `payload` to the configured webhook with
// exponential backoff. `batchId` is sent in a header so the receiver can
// dedupe manual retries. Non-2xx responses and transport errors trigger a
// retry up to `setting.MaxRetries` times.
func DeliverBillPushPayload(ctx context.Context, batchId string, payload []byte, setting operation_setting.BillPushSetting) BillPushRetryResult {
	result := BillPushRetryResult{}
	if setting.WebhookURL == "" {
		result.LastError = "bill push webhook URL is empty"
		return result
	}

	client := GetHttpClient()
	if client == nil {
		client = &http.Client{Timeout: time.Duration(setting.RequestTimeoutSec) * time.Second}
	}

	maxAttempts := setting.MaxRetries + 1
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	initialDelay := time.Duration(setting.RetryInitialDelayMs) * time.Millisecond
	maxDelay := time.Duration(setting.RetryMaxDelayMs) * time.Millisecond
	multiplier := setting.RetryBackoffMultiple
	if multiplier < 1 {
		multiplier = 2
	}
	delay := initialDelay

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		result.Attempts = attempt
		status, err := postBillPushOnce(ctx, client, batchId, payload, setting)
		result.LastStatus = status
		if err == nil && status >= 200 && status < 300 {
			result.Delivered = true
			result.LastError = ""
			return result
		}
		if err != nil {
			result.LastError = err.Error()
		} else {
			result.LastError = fmt.Sprintf("external system responded with HTTP %d", status)
		}

		if attempt == maxAttempts {
			break
		}

		// Honour context cancellation between retries.
		wait := jitter(delay)
		select {
		case <-ctx.Done():
			result.LastError = ctx.Err().Error()
			return result
		case <-time.After(wait):
		}
		delay = delay * time.Duration(multiplier)
		if delay > maxDelay {
			delay = maxDelay
		}
	}
	return result
}

func postBillPushOnce(ctx context.Context, client *http.Client, batchId string, payload []byte, setting operation_setting.BillPushSetting) (int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, time.Duration(setting.RequestTimeoutSec)*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, setting.WebhookURL, bytes.NewReader(payload))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-NewApi-Event", "bill.push")
	req.Header.Set("X-NewApi-Batch-Id", batchId)
	req.Header.Set("X-NewApi-Timestamp", strconv.FormatInt(common.GetTimestamp(), 10))
	if setting.WebhookSecret != "" {
		req.Header.Set("X-NewApi-Signature", signPayload(setting.WebhookSecret, payload))
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	// Drain body to let the connection go back to the pool, but cap to avoid
	// unbounded reads from a misbehaving peer.
	_, _ = io.CopyN(io.Discard, resp.Body, 1<<20)
	return resp.StatusCode, nil
}

func signPayload(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	// +/- 20% jitter to spread out simultaneous retry storms.
	delta := int64(d) / 5
	if delta <= 0 {
		return d
	}
	return d + time.Duration(rand.Int63n(2*delta)-delta)
}
