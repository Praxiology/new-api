package model

import (
	"fmt"

	"github.com/QuantumNous/new-api/common"

	"gorm.io/gorm"
)

// BillPushBatch tracks a single batch of consume logs aggregated and pushed
// to an external system. Each scheduled-task run produces at most one batch;
// a batch aggregates logs by user within a bounded [start, end] window.
type BillPushBatch struct {
	Id                    int64  `json:"id" gorm:"primaryKey"`
	BatchId               string `json:"batch_id" gorm:"type:varchar(64);uniqueIndex;not null"`
	TimeRangeStart        int64  `json:"time_range_start" gorm:"bigint;not null;index:idx_bill_push_batch_status_created_at,priority:2"`
	TimeRangeEnd          int64  `json:"time_range_end" gorm:"bigint;not null"`
	UserCount             int    `json:"user_count" gorm:"default:0"`
	LogCount              int    `json:"log_count" gorm:"default:0"`
	TotalQuota            int64  `json:"total_quota" gorm:"bigint;default:0"`
	TotalPromptTokens     int64  `json:"total_prompt_tokens" gorm:"bigint;default:0"`
	TotalCompletionTokens int64  `json:"total_completion_tokens" gorm:"bigint;default:0"`
	// Payload is the exact JSON body posted to the external webhook, kept so
	// manual retry can resend the same snapshot without re-querying logs.
	Payload    string `json:"payload" gorm:"type:text"`
	Status     int    `json:"status" gorm:"default:0;index:idx_bill_push_batch_status_created_at,priority:1"`
	RetryCount int    `json:"retry_count" gorm:"default:0"`
	LastError  string `json:"last_error" gorm:"type:text"`
	CreatedAt  int64  `json:"created_at" gorm:"bigint;index"`
	PushedAt   int64  `json:"pushed_at" gorm:"bigint;default:0"`
	UpdatedAt  int64  `json:"updated_at" gorm:"bigint"`
}

// BillPushBatchStatus enumerates batch-level lifecycle states.
const (
	BillPushBatchStatusPending    = 0 // created, first push attempt about to start
	BillPushBatchStatusInProgress = 1 // push attempt running
	BillPushBatchStatusSuccess    = 2 // delivered to the external system
	BillPushBatchStatusFailed     = 3 // exhausted retries, awaits manual retry
)

func (BillPushBatch) TableName() string {
	return "bill_push_batches"
}

// BillPushUserAggregate is the per-user aggregation produced by
// AggregateUnpushedConsumeLogs. Log IDs are retained so the task can
// update push_status on exactly the rows it aggregated.
type BillPushUserAggregate struct {
	UserId                int     `json:"user_id"`
	Username              string  `json:"username"`
	LogCount              int     `json:"log_count"`
	TotalQuota            int64   `json:"total_quota"`
	TotalPromptTokens     int64   `json:"total_prompt_tokens"`
	TotalCompletionTokens int64   `json:"total_completion_tokens"`
	FirstLogAt            int64   `json:"first_log_at"`
	LastLogAt             int64   `json:"last_log_at"`
	LogIds                []int64 `json:"log_ids"`
}

// CreateBillPushBatch inserts a new batch record.
func CreateBillPushBatch(batch *BillPushBatch) error {
	if batch.CreatedAt == 0 {
		batch.CreatedAt = common.GetTimestamp()
	}
	batch.UpdatedAt = common.GetTimestamp()
	return LOG_DB.Create(batch).Error
}

// UpdateBillPushBatchStatus updates status / retry_count / last_error / pushed_at.
func UpdateBillPushBatchStatus(batchId string, status int, retryCount int, lastError string, pushedAt int64) error {
	updates := map[string]interface{}{
		"status":      status,
		"retry_count": retryCount,
		"last_error":  lastError,
		"updated_at":  common.GetTimestamp(),
	}
	if pushedAt > 0 {
		updates["pushed_at"] = pushedAt
	}
	return LOG_DB.Model(&BillPushBatch{}).Where("batch_id = ?", batchId).Updates(updates).Error
}

// GetBillPushBatchByBatchId returns a single batch by its external batch_id.
func GetBillPushBatchByBatchId(batchId string) (*BillPushBatch, error) {
	var batch BillPushBatch
	err := LOG_DB.Where("batch_id = ?", batchId).First(&batch).Error
	if err != nil {
		return nil, err
	}
	return &batch, nil
}

// ListBillPushBatches returns batches filtered by status, paginated by id desc.
// status < 0 means no status filter.
func ListBillPushBatches(status int, startIdx int, num int) ([]*BillPushBatch, int64, error) {
	tx := LOG_DB.Model(&BillPushBatch{})
	if status >= 0 {
		tx = tx.Where("status = ?", status)
	}
	var total int64
	if err := tx.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var batches []*BillPushBatch
	if err := tx.Order("id desc").Limit(num).Offset(startIdx).Find(&batches).Error; err != nil {
		return nil, 0, err
	}
	return batches, total, nil
}

// AggregateUnpushedConsumeLogs selects unpushed consume logs within
// [start, end] and aggregates them by user. Only `type = LogTypeConsume`
// and `push_status = LogPushStatusUnpushed` rows are included. `userLimit`
// caps the number of distinct users per batch (0 = unbounded). Results are
// returned in ascending user_id order for determinism.
func AggregateUnpushedConsumeLogs(startTs int64, endTs int64, userLimit int) ([]*BillPushUserAggregate, error) {
	type userRow struct {
		UserId                int    `gorm:"column:user_id"`
		Username              string `gorm:"column:username"`
		LogCount              int    `gorm:"column:log_count"`
		TotalQuota            int64  `gorm:"column:total_quota"`
		TotalPromptTokens     int64  `gorm:"column:total_prompt_tokens"`
		TotalCompletionTokens int64  `gorm:"column:total_completion_tokens"`
		FirstLogAt            int64  `gorm:"column:first_log_at"`
		LastLogAt             int64  `gorm:"column:last_log_at"`
	}
	var rows []userRow
	tx := LOG_DB.Model(&Log{}).
		Select(
			"user_id, "+
				"MAX(username) AS username, "+
				"COUNT(*) AS log_count, "+
				"COALESCE(SUM(quota), 0) AS total_quota, "+
				"COALESCE(SUM(prompt_tokens), 0) AS total_prompt_tokens, "+
				"COALESCE(SUM(completion_tokens), 0) AS total_completion_tokens, "+
				"MIN(created_at) AS first_log_at, "+
				"MAX(created_at) AS last_log_at",
		).
		Where("type = ? AND push_status = ? AND created_at >= ? AND created_at <= ?",
			LogTypeConsume, LogPushStatusUnpushed, startTs, endTs).
		Group("user_id").
		Order("user_id asc")
	if userLimit > 0 {
		tx = tx.Limit(userLimit)
	}
	if err := tx.Scan(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}

	userIds := make([]int, 0, len(rows))
	for i := range rows {
		userIds = append(userIds, rows[i].UserId)
	}

	// Pull the set of log ids per user so the caller can flip push_status
	// on exactly the rows it aggregated. Keep this to the same user set to
	// bound the query.
	type idRow struct {
		Id     int64 `gorm:"column:id"`
		UserId int   `gorm:"column:user_id"`
	}
	var ids []idRow
	if err := LOG_DB.Model(&Log{}).
		Select("id, user_id").
		Where("type = ? AND push_status = ? AND created_at >= ? AND created_at <= ? AND user_id IN ?",
			LogTypeConsume, LogPushStatusUnpushed, startTs, endTs, userIds).
		Scan(&ids).Error; err != nil {
		return nil, err
	}

	idsByUser := make(map[int][]int64, len(rows))
	for _, r := range ids {
		idsByUser[r.UserId] = append(idsByUser[r.UserId], r.Id)
	}

	aggregates := make([]*BillPushUserAggregate, 0, len(rows))
	for i := range rows {
		aggregates = append(aggregates, &BillPushUserAggregate{
			UserId:                rows[i].UserId,
			Username:              rows[i].Username,
			LogCount:              rows[i].LogCount,
			TotalQuota:            rows[i].TotalQuota,
			TotalPromptTokens:     rows[i].TotalPromptTokens,
			TotalCompletionTokens: rows[i].TotalCompletionTokens,
			FirstLogAt:            rows[i].FirstLogAt,
			LastLogAt:             rows[i].LastLogAt,
			LogIds:                idsByUser[rows[i].UserId],
		})
	}
	return aggregates, nil
}

// MarkLogsPushStatus updates push_status (and push_batch_id when pushing) on a
// given set of log ids in batches to avoid oversized IN clauses.
func MarkLogsPushStatus(logIds []int64, pushStatus int, batchId string) error {
	if len(logIds) == 0 {
		return nil
	}
	const chunk = 500
	return LOG_DB.Transaction(func(tx *gorm.DB) error {
		for i := 0; i < len(logIds); i += chunk {
			end := i + chunk
			if end > len(logIds) {
				end = len(logIds)
			}
			updates := map[string]interface{}{
				"push_status": pushStatus,
			}
			if batchId != "" {
				updates["push_batch_id"] = batchId
			}
			if err := tx.Model(&Log{}).
				Where("id IN ?", logIds[i:end]).
				Updates(updates).Error; err != nil {
				return fmt.Errorf("mark logs push_status=%d: %w", pushStatus, err)
			}
		}
		return nil
	})
}

// ListLogIdsForBatch returns every log id tagged with the given push_batch_id.
// Used by manual retries to flip push_status on the same rows the original
// batch aggregated.
func ListLogIdsForBatch(batchId string) ([]int64, error) {
	if batchId == "" {
		return nil, nil
	}
	var ids []int64
	err := LOG_DB.Model(&Log{}).
		Where("push_batch_id = ?", batchId).
		Pluck("id", &ids).Error
	return ids, err
}

// ResetFailedBatchLogsForRetry flips push_status of all logs attached to a
// failed batch back to unpushed so the next scheduled run (or a manual retry
// that rebuilds the payload) can re-aggregate them. It intentionally only
// touches logs still linked to the given batch.
func ResetFailedBatchLogsForRetry(batchId string) (int64, error) {
	res := LOG_DB.Model(&Log{}).
		Where("push_batch_id = ? AND push_status = ?", batchId, LogPushStatusFailed).
		Updates(map[string]interface{}{
			"push_status":   LogPushStatusUnpushed,
			"push_batch_id": "",
		})
	return res.RowsAffected, res.Error
}
