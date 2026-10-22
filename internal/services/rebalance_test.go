package services_test

import (
	"testing"

	"portfolio-rebalancer/internal/services"
)

func TestCalculateRebalance(t *testing.T) {
	tests := []struct {
		name               string
		originalAllocation map[string]float64
		updatedAllocation  map[string]float64
		expectedActions    map[string]struct {
			action  string
			percent float64
		}
	}{
		{
			name: "Standard README example: stocks up 10, bonds down 10, gold unchanged",
			originalAllocation: map[string]float64{
				"stocks": 60,
				"bonds":  30,
				"gold":   10,
			},
			updatedAllocation: map[string]float64{
				"stocks": 70,
				"bonds":  20,
				"gold":   10,
			},
			expectedActions: map[string]struct {
				action  string
				percent float64
			}{
				"stocks": {action: "SELL", percent: 10},
				"bonds":  {action: "BUY", percent: 10},
			},
		},
		{
			name: "No market movement - no rebalance required",
			originalAllocation: map[string]float64{
				"stocks": 50,
				"bonds":  50,
			},
			updatedAllocation: map[string]float64{
				"stocks": 50,
				"bonds":  50,
			},
			expectedActions: map[string]struct {
				action  string
				percent float64
			}{},
		},
		{
			name: "New asset introduced in updated portfolio",
			originalAllocation: map[string]float64{
				"stocks": 60,
				"bonds":  40,
			},
			updatedAllocation: map[string]float64{
				"stocks": 50,
				"bonds":  30,
				"crypto": 20,
			},
			expectedActions: map[string]struct {
				action  string
				percent float64
			}{
				"stocks": {action: "BUY", percent: 10},
				"bonds":  {action: "BUY", percent: 10},
				"crypto": {action: "SELL", percent: 20},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			txns := services.CalculateRebalance(tt.updatedAllocation, tt.originalAllocation)

			if len(txns) != len(tt.expectedActions) {
				t.Fatalf("expected %d transactions, got %d", len(tt.expectedActions), len(txns))
			}

			for _, txn := range txns {
				expected, ok := tt.expectedActions[txn.Asset]
				if !ok {
					t.Fatalf("unexpected asset in transactions: %s", txn.Asset)
				}

				if txn.Action != expected.action {
					t.Errorf("asset %s: expected action %s, got %s", txn.Asset, expected.action, txn.Action)
				}

				if txn.RebalancePercent != expected.percent {
					t.Errorf("asset %s: expected percent %.2f, got %.2f", txn.Asset, expected.percent, txn.RebalancePercent)
				}
			}
		})
	}
}
