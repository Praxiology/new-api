package operation_setting

import (
	"sync"

	"github.com/QuantumNous/new-api/setting/config"
)

// BillPushSetting configures the scheduled consume-log aggregation-and-push task.
// The task runs on the master node only, ticks every `TickIntervalSeconds`,
// and in each tick picks unpushed LogTypeConsume rows whose created_at falls
// in [now - WindowSeconds - GracePeriodSeconds, now - GracePeriodSeconds],
// aggregates them by user, and POSTs the payload to `WebhookURL`.
type BillPushSetting struct {
	Enabled              bool   `json:"enabled"`
	WebhookURL           string `json:"webhook_url"`
	WebhookSecret        string `json:"webhook_secret"`
	RequestTimeoutSec    int    `json:"request_timeout_seconds"`
	TickIntervalSeconds  int    `json:"tick_interval_seconds"`
	WindowSeconds        int    `json:"window_seconds"`
	GracePeriodSeconds   int    `json:"grace_period_seconds"`
	MaxUsersPerBatch     int    `json:"max_users_per_batch"`
	MaxRetries           int    `json:"max_retries"`
	RetryInitialDelayMs  int    `json:"retry_initial_delay_ms"`
	RetryMaxDelayMs      int    `json:"retry_max_delay_ms"`
	RetryBackoffMultiple int    `json:"retry_backoff_multiple"`
}

var (
	billPushSetting = BillPushSetting{
		Enabled:              false,
		WebhookURL:           "",
		WebhookSecret:        "",
		RequestTimeoutSec:    15,
		TickIntervalSeconds:  5 * 60,
		WindowSeconds:        10 * 60,
		GracePeriodSeconds:   60,
		MaxUsersPerBatch:     500,
		MaxRetries:           5,
		RetryInitialDelayMs:  500,
		RetryMaxDelayMs:      30 * 1000,
		RetryBackoffMultiple: 2,
	}
	billPushSettingLock sync.RWMutex
)

func init() {
	config.GlobalConfig.Register("bill_push_setting", &billPushSetting)
}

// GetBillPushSetting returns a copy of the current bill push setting snapshot,
// safe to read without holding the lock.
func GetBillPushSetting() BillPushSetting {
	billPushSettingLock.RLock()
	defer billPushSettingLock.RUnlock()
	return billPushSetting
}
