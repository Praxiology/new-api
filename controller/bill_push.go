package controller

import (
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"

	"github.com/gin-gonic/gin"
)

// GetBillPushBatches lists batches with optional status filter + pagination.
// GET /api/bill_push/batches?status=<0-3>
func GetBillPushBatches(c *gin.Context) {
	pageInfo := common.GetPageQuery(c)
	status := -1
	if v, ok := c.GetQuery("status"); ok && v != "" {
		status = common.String2Int(v)
	}
	batches, total, err := model.ListBillPushBatches(status, pageInfo.GetStartIdx(), pageInfo.GetPageSize())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	pageInfo.SetTotal(int(total))
	pageInfo.SetItems(batches)
	common.ApiSuccess(c, pageInfo)
}

// GetBillPushBatch returns the full batch row (including payload) by batch_id.
// GET /api/bill_push/batches/:batch_id
func GetBillPushBatch(c *gin.Context) {
	batchId := c.Param("batch_id")
	if batchId == "" {
		common.ApiErrorMsg(c, "batch_id is required")
		return
	}
	batch, err := model.GetBillPushBatchByBatchId(batchId)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	common.ApiSuccess(c, batch)
}

// RetryBillPushBatch re-sends a failed batch's stored payload to the webhook.
// POST /api/bill_push/batches/:batch_id/retry
func RetryBillPushBatch(c *gin.Context) {
	batchId := c.Param("batch_id")
	if batchId == "" {
		common.ApiErrorMsg(c, "batch_id is required")
		return
	}
	if err := service.RetryBillPushBatch(c.Request.Context(), batchId); err != nil {
		common.ApiError(c, err)
		return
	}
	common.ApiSuccess(c, gin.H{"batch_id": batchId})
}

// TriggerBillPush forces a single iteration of the scheduled task (honours the
// in-flight guard). Useful for operators verifying connectivity after config
// changes without waiting for the next tick.
// POST /api/bill_push/trigger
func TriggerBillPush(c *gin.Context) {
	batchId, err := service.RunBillPushOnce(c.Request.Context())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	common.ApiSuccess(c, gin.H{"batch_id": batchId})
}
