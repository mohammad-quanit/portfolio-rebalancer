package models

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

type Portfolio struct {
	UserID     string             `json:"user_id"`
	Allocation map[string]float64 `json:"allocation"` // Current user allocation in percentage terms
}

// Validate checks that the portfolio has a non-empty UserID and that its allocation is valid.
func (p Portfolio) Validate() error {
	if strings.TrimSpace(p.UserID) == "" {
		return errors.New("user_id cannot be empty")
	}
	return ValidateAllocation(p.Allocation)
}

// UpdatedPortfolio represents the updated user allocation received from the provider
// when provider sends a rebalance event to the Kafka topic.
type UpdatedPortfolio struct {
	UserID        string             `json:"user_id"`
	NewAllocation map[string]float64 `json:"new_allocation"` // Updated user allocation from provider in percentage terms
}

// Validate checks that the updated portfolio has a non-empty UserID and that its allocation is valid.
func (u UpdatedPortfolio) Validate() error {
	if strings.TrimSpace(u.UserID) == "" {
		return errors.New("user_id cannot be empty")
	}
	return ValidateAllocation(u.NewAllocation)
}

// ValidateAllocation ensures the asset distribution is non-empty, contains positive values,
// and sums to exactly 100% (allowing for standard floating-point precision).
func ValidateAllocation(allocation map[string]float64) error {
	if len(allocation) == 0 {
		return errors.New("allocation map cannot be empty")
	}

	var total float64
	for asset, pct := range allocation {
		if strings.TrimSpace(asset) == "" {
			return errors.New("asset name cannot be empty")
		}
		if pct <= 0 {
			return fmt.Errorf("allocation for asset %q must be greater than 0, got %.2f%%", asset, pct)
		}
		total += pct
	}

	// Floating point tolerance comparison: must equal 100%
	if math.Abs(total-100.0) > 0.001 {
		return fmt.Errorf("total allocation must sum to 100%%, got %.2f%%", total)
	}

	return nil
}

type RebalanceTransaction struct {
	UserID           string    `json:"user_id"`
	Action           string    `json:"action"`            // "BUY" or "SELL"
	Asset            string    `json:"asset"`             // e.g. "stocks", "bonds"
	RebalancePercent float64   `json:"rebalance_percent"` // absolute % difference
	Timestamp        time.Time `json:"timestamp"`
}

// DLQMessage represents the dead-letter queue message.
type DLQMessage struct {
	OriginalKey   string    `json:"original_key"`
	Payload       string    `json:"payload"`
	ErrorReason   string    `json:"error_reason"`
	RetryAttempts int       `json:"retry_attempts"`
	FailedAt      time.Time `json:"failed_at"`
}
