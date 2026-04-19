package service

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/bytedance/gopkg/util/gopool"
	"github.com/google/uuid"
)

const (
	billPushDefaultTickInterval = 5 * time.Minute
)

var (
	billPushOnce    sync.Once
	billPushRunning atomic.Bool
)

// BillPushPayload is the JSON body posted to the external webhook. Versioned
// so receivers can evolve.
type BillPushPayload struct {
	Version        int                              `json:"version"`
	BatchId        string                           `json:"batch_id"`
	GeneratedAt    int64                            `json:"generated_at"`
	TimeRangeStart int64                            `json:"time_range_start"`
	TimeRangeEnd   int64                            `json:"time_range_end"`
	Users          []*model.BillPushUserAggregate   `json:"users"`
	Totals         BillPushPayloadTotals            `json:"totals"`
	Node           string                           `json:"node,omitempty"`
	Meta           map[string]interface{}           `json:"meta,omitempty"`
}

// BillPushPayloadTotals carries cross-user totals for convenience.
type BillPushPayloadTotals struct {
	UserCount             int   `json:"user_count"`
	LogCount              int   `json:"log_count"`
	TotalQuota            int64 `json:"total_quota"`
	TotalPromptTokens     int64 `json:"total_prompt_tokens"`
	TotalCompletionTokens int64 `json:"total_completion_tokens"`
}

// StartBillPushTask launches the scheduled bill push loop once. Only the
// master node actually runs the loop; follower nodes return immediately.
// The loop tick interval is read from BillPushSetting on every tick, so
// configuration changes take effect on the next iteration.
func StartBillPushTask() {
	billPushOnce.Do(func() {
		if !common.IsMasterNode {
			return
		}
		gopool.Go(func() {
			ctx := context.Background()
			logger.LogInfo(ctx, "bill push task goroutine started")

			// Use a ticker with a short initial delay so other startup tasks
			// finish first. We re-read config every tick; the actual delay
			// between runs honours the configured tick interval.
			interval := billPushDefaultTickInterval
			timer := time.NewTimer(interval)
			defer timer.Stop()

			for {
				<-timer.C
				runBillPushOnce(ctx)
				nextInterval := resolveBillPushTickInterval()
				timer.Reset(nextInterval)
			}
		})
	})
}

func resolveBillPushTickInterval() time.Duration {
	setting := operation_setting.GetBillPushSetting()
	if setting.TickIntervalSeconds > 0 {
		return time.Duration(setting.TickIntervalSeconds) * time.Second
	}
	return billPushDefaultTickInterval
}

// RunBillPushOnce exposes a single-iteration trigger for manual/admin
// invocation. It obeys the same in-flight guard as the scheduled loop.
func RunBillPushOnce(ctx context.Context) (string, error) {
	return runBillPushOnceLocked(ctx)
}

func runBillPushOnce(ctx context.Context) {
	if _, err := runBillPushOnceLocked(ctx); err != nil {
		logger.LogWarn(ctx, fmt.Sprintf("bill push task iteration failed: %v", err))
	}
}

func runBillPushOnceLocked(ctx context.Context) (string, error) {
	setting := operation_setting.GetBillPushSetting()
	if !setting.Enabled {
		return "", nil
	}
	if setting.WebhookURL == "" {
		return "", fmt.Errorf("bill push is enabled but webhook_url is empty")
	}
	if !billPushRunning.CompareAndSwap(false, true) {
		return "", nil
	}
	defer billPushRunning.Store(false)

	now := common.GetTimestamp()
	grace := int64(setting.GracePeriodSeconds)
	if grace < 0 {
		grace = 0
	}
	window := int64(setting.WindowSeconds)
	if window <= 0 {
		window = 10 * 60
	}
	endTs := now - grace
	startTs := endTs - window
	if startTs < 0 {
		startTs = 0
	}

	aggregates, err := model.AggregateUnpushedConsumeLogs(startTs, endTs, setting.MaxUsersPerBatch)
	if err != nil {
		return "", fmt.Errorf("aggregate unpushed logs: %w", err)
	}
	if len(aggregates) == 0 {
		return "", nil
	}

	totals := BillPushPayloadTotals{UserCount: len(aggregates)}
	allLogIds := make([]int64, 0)
	for _, a := range aggregates {
		totals.LogCount += a.LogCount
		totals.TotalQuota += a.TotalQuota
		totals.TotalPromptTokens += a.TotalPromptTokens
		totals.TotalCompletionTokens += a.TotalCompletionTokens
		allLogIds = append(allLogIds, a.LogIds...)
	}

	batchId := uuid.NewString()
	payload := BillPushPayload{
		Version:        1,
		BatchId:        batchId,
		GeneratedAt:    now,
		TimeRangeStart: startTs,
		TimeRangeEnd:   endTs,
		Users:          aggregates,
		Totals:         totals,
		Node:           common.NodeName,
	}
	body, err := common.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal bill push payload: %w", err)
	}

	batch := &model.BillPushBatch{
		BatchId:               batchId,
		TimeRangeStart:        startTs,
		TimeRangeEnd:          endTs,
		UserCount:             totals.UserCount,
		LogCount:              totals.LogCount,
		TotalQuota:            totals.TotalQuota,
		TotalPromptTokens:     totals.TotalPromptTokens,
		TotalCompletionTokens: totals.TotalCompletionTokens,
		Payload:               string(body),
		Status:                model.BillPushBatchStatusInProgress,
		CreatedAt:             now,
	}
	if err := model.CreateBillPushBatch(batch); err != nil {
		return "", fmt.Errorf("create bill push batch: %w", err)
	}

	// Tag aggregated logs with the batch id so failed pushes (or admin
	// retries) can target them unambiguously. Keep push_status unchanged at
	// this stage so a panic between here and the final mark leaves the rows
	// eligible for re-aggregation after the batch is cleaned up.
	if err := model.MarkLogsPushStatus(allLogIds, model.LogPushStatusUnpushed, batchId); err != nil {
		_ = model.UpdateBillPushBatchStatus(batchId, model.BillPushBatchStatusFailed, 0, err.Error(), 0)
		return batchId, fmt.Errorf("tag logs with batch id: %w", err)
	}

	result := DeliverBillPushPayload(ctx, batchId, body, setting)
	return finalizeBillPushBatch(batchId, allLogIds, body, result)
}

func finalizeBillPushBatch(batchId string, logIds []int64, _ []byte, result BillPushRetryResult) (string, error) {
	if result.Delivered {
		if err := model.MarkLogsPushStatus(logIds, model.LogPushStatusPushed, batchId); err != nil {
			_ = model.UpdateBillPushBatchStatus(batchId, model.BillPushBatchStatusFailed, result.Attempts,
				fmt.Sprintf("delivered but failed to mark logs pushed: %v", err), 0)
			return batchId, fmt.Errorf("mark logs pushed: %w", err)
		}
		_ = model.UpdateBillPushBatchStatus(batchId, model.BillPushBatchStatusSuccess, result.Attempts, "", common.GetTimestamp())
		logger.LogInfo(context.Background(), fmt.Sprintf("bill push batch %s delivered: users=%d, logs=%d, attempts=%d", batchId, len(logIds), result.Attempts, result.Attempts))
		return batchId, nil
	}
	if err := model.MarkLogsPushStatus(logIds, model.LogPushStatusFailed, batchId); err != nil {
		logger.LogWarn(context.Background(), fmt.Sprintf("bill push batch %s: failed to mark logs failed: %v", batchId, err))
	}
	_ = model.UpdateBillPushBatchStatus(batchId, model.BillPushBatchStatusFailed, result.Attempts, result.LastError, 0)
	logger.LogWarn(context.Background(), fmt.Sprintf("bill push batch %s failed after %d attempts: %s", batchId, result.Attempts, result.LastError))
	return batchId, fmt.Errorf("bill push batch %s failed: %s", batchId, result.LastError)
}

// RetryBillPushBatch re-sends the stored payload of a previously failed batch.
// On success the underlying logs flip from LogPushStatusFailed to
// LogPushStatusPushed. The caller is expected to authenticate/authorize the
// request upstream (admin-only route).
func RetryBillPushBatch(ctx context.Context, batchId string) error {
	setting := operation_setting.GetBillPushSetting()
	if setting.WebhookURL == "" {
		return fmt.Errorf("webhook_url is empty; cannot retry batch %s", batchId)
	}
	batch, err := model.GetBillPushBatchByBatchId(batchId)
	if err != nil {
		return fmt.Errorf("lookup batch %s: %w", batchId, err)
	}
	if batch.Status == model.BillPushBatchStatusSuccess {
		return fmt.Errorf("batch %s already delivered", batchId)
	}
	if batch.Payload == "" {
		return fmt.Errorf("batch %s has empty payload; cannot retry", batchId)
	}

	_ = model.UpdateBillPushBatchStatus(batchId, model.BillPushBatchStatusInProgress, batch.RetryCount, batch.LastError, 0)

	result := DeliverBillPushPayload(ctx, batchId, []byte(batch.Payload), setting)
	totalAttempts := batch.RetryCount + result.Attempts

	// Recover the log ids attached to this batch so we can flip their
	// push_status accordingly. Mirrors the tag-on-claim step in runBillPushOnce.
	logIds, idErr := collectLogIdsForBatch(batchId)
	if idErr != nil {
		logger.LogWarn(ctx, fmt.Sprintf("retry batch %s: load log ids: %v", batchId, idErr))
	}

	if result.Delivered {
		if err := model.MarkLogsPushStatus(logIds, model.LogPushStatusPushed, batchId); err != nil {
			_ = model.UpdateBillPushBatchStatus(batchId, model.BillPushBatchStatusFailed, totalAttempts,
				fmt.Sprintf("delivered but failed to mark logs pushed: %v", err), 0)
			return fmt.Errorf("retry batch %s: mark logs pushed: %w", batchId, err)
		}
		_ = model.UpdateBillPushBatchStatus(batchId, model.BillPushBatchStatusSuccess, totalAttempts, "", common.GetTimestamp())
		return nil
	}
	_ = model.UpdateBillPushBatchStatus(batchId, model.BillPushBatchStatusFailed, totalAttempts, result.LastError, 0)
	return fmt.Errorf("retry batch %s failed: %s", batchId, result.LastError)
}

func collectLogIdsForBatch(batchId string) ([]int64, error) {
	return model.ListLogIdsForBatch(batchId)
}
