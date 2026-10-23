package models_test

import (
	"testing"

	"portfolio-rebalancer/internal/models"
)

func TestValidateAllocation(t *testing.T) {
	tests := []struct {
		name        string
		allocation  map[string]float64
		expectError bool
	}{
		{
			name: "Valid allocation summing to 100",
			allocation: map[string]float64{
				"stocks": 60,
				"bonds":  30,
				"gold":   10,
			},
			expectError: false,
		},
		{
			name: "Valid allocation with decimals",
			allocation: map[string]float64{
				"stocks": 33.33,
				"bonds":  33.33,
				"gold":   33.34,
			},
			expectError: false,
		},
		{
			name:        "Empty allocation map",
			allocation:  map[string]float64{},
			expectError: true,
		},
		{
			name: "Allocation sum less than 100",
			allocation: map[string]float64{
				"stocks": 50,
				"bonds":  30,
			},
			expectError: true,
		},
		{
			name: "Allocation sum greater than 100",
			allocation: map[string]float64{
				"stocks": 70,
				"bonds":  40,
			},
			expectError: true,
		},
		{
			name: "Negative allocation value",
			allocation: map[string]float64{
				"stocks": 110,
				"bonds":  -10,
			},
			expectError: true,
		},
		{
			name: "Zero allocation value",
			allocation: map[string]float64{
				"stocks": 100,
				"bonds":  0,
			},
			expectError: true,
		},
		{
			name: "Empty asset name key",
			allocation: map[string]float64{
				"":       50,
				"stocks": 50,
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := models.ValidateAllocation(tt.allocation)
			if (err != nil) != tt.expectError {
				t.Fatalf("expected error: %v, got error: %v", tt.expectError, err)
			}
		})
	}
}

func TestPortfolioValidate(t *testing.T) {
	tests := []struct {
		name        string
		portfolio   models.Portfolio
		expectError bool
	}{
		{
			name: "Valid portfolio",
			portfolio: models.Portfolio{
				UserID: "1",
				Allocation: map[string]float64{
					"stocks": 100,
				},
			},
			expectError: false,
		},
		{
			name: "Missing UserID",
			portfolio: models.Portfolio{
				UserID: "   ",
				Allocation: map[string]float64{
					"stocks": 100,
				},
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.portfolio.Validate()
			if (err != nil) != tt.expectError {
				t.Fatalf("expected error: %v, got error: %v", tt.expectError, err)
			}
		})
	}
}
