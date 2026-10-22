package services

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

// CalculateRebalance computes the BUY/SELL transactions required to bring the
// user's portfolio back from updatedAllocation (market-moved) to originalAllocation (target).
//
// For each asset:
//
//	diff = original% - updated%
//	diff > 0  →  asset dropped below target  →  BUY  |diff|%
//	diff < 0  →  asset rose above target     →  SELL |diff|%
//	diff = 0  →  no action needed
func CalculateRebalance(updatedAllocation, originalAllocation map[string]float64) []models.RebalanceTransaction {
	// Collect the union of all asset keys from both maps.
	assets := make(map[string]struct{})
	for k := range originalAllocation {
		assets[k] = struct{}{}
	}
	for k := range updatedAllocation {
		assets[k] = struct{}{}
	}

	var result []models.RebalanceTransaction

	for asset := range assets {
		orig := originalAllocation[asset]
		curr := updatedAllocation[asset]
		diff := orig - curr

		// if there is no difference, ignore that asset
		if diff == 0 {
			continue
		}

		// if diff > 0 => asset dropped below target => BUY
		// if diff < 0 => asset rose above target => SELL
		action := "BUY"
		if diff < 0 {
			action = "SELL"
			diff = -diff // store as positive magnitude
		}

		result = append(result, models.RebalanceTransaction{
			Asset:            asset,
			Action:           action,
			RebalancePercent: diff,
			Timestamp:        time.Now(),
		})
	}

	return result
}

// ProcessRebalanceEvent handles asynchronous processing of a rebalance event consumed from Kafka.
// It retrieves the user's original portfolio, calculates rebalance transactions, and persists them to Elasticsearch.
func ProcessRebalanceEvent(ctx context.Context, payload []byte) error {
	var req models.UpdatedPortfolio
	if err := json.Unmarshal(payload, &req); err != nil {
		return fmt.Errorf("invalid rebalance event payload: %w", err)
	}

	if req.UserID == "" {
		return fmt.Errorf("rebalance event missing user_id")
	}

	// 1. Fetch user's target/original portfolio from Elasticsearch
	original, err := storage.GetPortfolio(ctx, req.UserID)
	if err != nil {
		return fmt.Errorf("failed to fetch portfolio for user %s: %w", req.UserID, err)
	}

	// 2. Calculate needed transactions
	transactions := CalculateRebalance(req.NewAllocation, original.Allocation)
	log.Printf("[Worker] User %s: generated %d rebalance transaction(s)", req.UserID, len(transactions))

	// 3. Persist each transaction to Elasticsearch
	for i := range transactions {
		transactions[i].UserID = req.UserID
		if err := storage.SaveTransaction(ctx, transactions[i]); err != nil {
			return fmt.Errorf("failed to save transaction for user %s: %w", req.UserID, err)
		}
	}

	return nil
}
