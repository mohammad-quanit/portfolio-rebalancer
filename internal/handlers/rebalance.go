package handlers

import (
	"encoding/json"
	"net/http"

	"portfolio-rebalancer/internal/kafka"
	"portfolio-rebalancer/internal/models"
)

// HandleRebalance handles portfolio rebalance requests from 3rd party provider.
// For high scalability under heavy traffic, it pushes the event to Kafka and returns immediately (202 Accepted).
// CalculateRebalance and persistence to Elasticsearch occur asynchronously in the consumer worker.
//
// Sample Request (POST /rebalance):
//
//	{
//	    "user_id": "1",
//	    "new_allocation": {"stocks": 70, "bonds": 20, "gold": 10}
//	}
func HandleRebalance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req models.UpdatedPortfolio
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if req.UserID == "" {
		http.Error(w, "user_id is required", http.StatusBadRequest)
		return
	}

	if len(req.NewAllocation) == 0 {
		http.Error(w, "new_allocation cannot be empty", http.StatusBadRequest)
		return
	}

	payload, err := json.Marshal(req)
	if err != nil {
		http.Error(w, "Failed to marshal request", http.StatusInternalServerError)
		return
	}

	// Publish to Kafka queue using UserID as partition key (guarantees ordered processing per user)
	if err := kafka.PublishMessage(r.Context(), req.UserID, payload); err != nil {
		http.Error(w, "Failed to enqueue rebalance request: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "accepted",
		"message": "Rebalance request queued successfully for processing",
		"user_id": req.UserID,
	})
}

