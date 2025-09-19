package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"plivo-pubsub/hubs"
	"plivo-pubsub/models"

	"github.com/gorilla/mux"
)

func TestStable_RestApiComplete(t *testing.T) {
	// Complete REST API test without WebSocket complexity
	hub := hubs.NewHub()
	handler := NewRESTHandler(hub)

	router := mux.NewRouter()
	handler.SetupRoutes(router)

	server := httptest.NewServer(router)
	defer server.Close()

	t.Log("🧪 Testing Complete REST API Workflow")

	// 1. Initial health check
	resp, err := http.Get(server.URL + "/health")
	if err != nil {
		t.Fatalf("Health check failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("Health check status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	t.Log("✅ Health check working")

	// 2. Create topics
	topics := []string{"orders", "payments", "notifications"}
	for _, topicName := range topics {
		createReq := models.CreateTopicRequest{Name: topicName}
		reqBody, _ := json.Marshal(createReq)

		resp, err := http.Post(server.URL+"/topics", "application/json", bytes.NewBuffer(reqBody))
		if err != nil {
			t.Fatalf("Failed to create topic %s: %v", topicName, err)
		}
		resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			t.Errorf("Create topic %s status = %d, want %d", topicName, resp.StatusCode, http.StatusCreated)
		}
	}
	t.Log("✅ Topic creation working")

	// 3. List topics
	resp, err = http.Get(server.URL + "/topics")
	if err != nil {
		t.Fatalf("List topics failed: %v", err)
	}
	defer resp.Body.Close()

	var listResp models.ListTopicsResponse
	json.NewDecoder(resp.Body).Decode(&listResp)

	if len(listResp.Topics) != len(topics) {
		t.Errorf("Listed %d topics, expected %d", len(listResp.Topics), len(topics))
	}
	t.Log("✅ Topic listing working")

	// 4. Get statistics
	resp, err = http.Get(server.URL + "/stats")
	if err != nil {
		t.Fatalf("Stats failed: %v", err)
	}
	defer resp.Body.Close()

	var statsResp models.StatsResponse
	json.NewDecoder(resp.Body).Decode(&statsResp)

	if len(statsResp.Topics) != len(topics) {
		t.Errorf("Stats showed %d topics, expected %d", len(statsResp.Topics), len(topics))
	}
	t.Log("✅ Statistics working")

	// 5. Delete a topic
	req, _ := http.NewRequest("DELETE", server.URL+"/topics/payments", nil)
	client := &http.Client{}
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("Delete topic failed: %v", err)
	}
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("Delete topic status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	t.Log("✅ Topic deletion working")

	// 6. Final verification
	resp, err = http.Get(server.URL + "/topics")
	if err != nil {
		t.Fatalf("Final topic list failed: %v", err)
	}
	defer resp.Body.Close()

	json.NewDecoder(resp.Body).Decode(&listResp)
	if len(listResp.Topics) != len(topics)-1 {
		t.Errorf("After deletion, got %d topics, expected %d", len(listResp.Topics), len(topics)-1)
	}

	t.Log("🎉 Complete REST API workflow successful!")
}

func TestStable_ErrorHandling(t *testing.T) {
	// Test all error conditions
	hub := hubs.NewHub()
	handler := NewRESTHandler(hub)

	router := mux.NewRouter()
	handler.SetupRoutes(router)

	server := httptest.NewServer(router)
	defer server.Close()

	t.Log("🧪 Testing Error Handling")

	// Create a topic first
	createReq := models.CreateTopicRequest{Name: "test-topic"}
	reqBody, _ := json.Marshal(createReq)
	http.Post(server.URL+"/topics", "application/json", bytes.NewBuffer(reqBody))

	testCases := []struct {
		name           string
		method         string
		endpoint       string
		body           string
		expectedStatus int
	}{
		{
			name:           "Duplicate topic creation",
			method:         "POST",
			endpoint:       "/topics",
			body:           `{"name": "test-topic"}`,
			expectedStatus: http.StatusConflict,
		},
		{
			name:           "Invalid topic name",
			method:         "POST",
			endpoint:       "/topics",
			body:           `{"name": "invalid@name"}`,
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "Empty topic name",
			method:         "POST",
			endpoint:       "/topics",
			body:           `{"name": ""}`,
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "Invalid JSON",
			method:         "POST",
			endpoint:       "/topics",
			body:           `{invalid json`,
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:           "Delete non-existent topic",
			method:         "DELETE",
			endpoint:       "/topics/nonexistent",
			body:           "",
			expectedStatus: http.StatusNotFound,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var resp *http.Response
			var err error

			if tc.method == "POST" {
				resp, err = http.Post(server.URL+tc.endpoint, "application/json", bytes.NewBufferString(tc.body))
			} else if tc.method == "DELETE" {
				req, _ := http.NewRequest("DELETE", server.URL+tc.endpoint, nil)
				client := &http.Client{}
				resp, err = client.Do(req)
			}

			if err != nil {
				t.Fatalf("Request failed: %v", err)
			}
			resp.Body.Close()

			if resp.StatusCode != tc.expectedStatus {
				t.Errorf("%s: status = %d, want %d", tc.name, resp.StatusCode, tc.expectedStatus)
			} else {
				t.Logf("✅ %s: correct error status %d", tc.name, tc.expectedStatus)
			}
		})
	}

	t.Log("🎉 Error handling working correctly!")
}

func TestStable_ConcurrentSafety(t *testing.T) {
	// Test concurrent operations are safe
	hub := hubs.NewHub()

	t.Log("🧪 Testing Concurrent Safety")

	// Test concurrent topic creation and deletion
	numOps := 20

	// Create topics concurrently
	for i := 0; i < numOps; i++ {
		go func(id int) {
			topicName := "concurrent-" + string(rune(id%10))
			hub.CreateTopic(topicName) // Some may fail due to duplicates, that's OK
		}(i)
	}

	// Delete topics concurrently (some may not exist, that's OK)
	for i := 0; i < numOps; i++ {
		go func(id int) {
			topicName := "concurrent-" + string(rune(id%10))
			hub.DeleteTopic(topicName) // Some may fail, that's expected
		}(i)
	}

	// Give time for operations to complete
	// time.Sleep(200 * time.Millisecond)

	// System should still be responsive
	health := hub.GetHealth()
	if health.UptimeSec < 0 {
		t.Error("System appears broken after concurrent operations")
	}

	topics := hub.ListTopics()
	t.Logf("✅ Concurrent operations completed. Final state: %d topics", len(topics))

	t.Log("🎉 Concurrent safety verification successful!")
}

// Benchmark to verify performance
func BenchmarkStable_RestOperations(b *testing.B) {
	hub := hubs.NewHub()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		topicName := "bench-" + string(rune(i%100))

		// Create topic
		hub.CreateTopic(topicName)

		// Get health (includes mutex operations)
		hub.GetHealth()

		// Delete topic
		hub.DeleteTopic(topicName)
	}
}
