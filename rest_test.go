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

func TestRESTHandler_CreateTopic(t *testing.T) {
	tests := []struct {
		name           string
		requestBody    interface{}
		expectedStatus int
		expectedTopic  string
		setupTopics    []string
		description    string
	}{
		{
			name:           "Valid topic creation",
			requestBody:    models.CreateTopicRequest{Name: "valid-topic"},
			expectedStatus: http.StatusCreated,
			expectedTopic:  "valid-topic",
			setupTopics:    []string{},
			description:    "Should create new topic successfully",
		},
		{
			name:           "Duplicate topic creation",
			requestBody:    models.CreateTopicRequest{Name: "existing-topic"},
			expectedStatus: http.StatusConflict,
			expectedTopic:  "",
			setupTopics:    []string{"existing-topic"},
			description:    "Should reject duplicate topic creation",
		},
		{
			name:           "Empty topic name",
			requestBody:    models.CreateTopicRequest{Name: ""},
			expectedStatus: http.StatusBadRequest,
			expectedTopic:  "",
			setupTopics:    []string{},
			description:    "Should reject empty topic name",
		},
		{
			name:           "Invalid JSON",
			requestBody:    "invalid json",
			expectedStatus: http.StatusBadRequest,
			expectedTopic:  "",
			setupTopics:    []string{},
			description:    "Should reject invalid JSON",
		},
		{
			name:           "Topic with special characters",
			requestBody:    models.CreateTopicRequest{Name: "topic-with-special@chars"},
			expectedStatus: http.StatusBadRequest,
			expectedTopic:  "",
			setupTopics:    []string{},
			description:    "Should reject topic names with special characters",
		},
		{
			name:           "Valid topic with underscores and numbers",
			requestBody:    models.CreateTopicRequest{Name: "topic_123"},
			expectedStatus: http.StatusCreated,
			expectedTopic:  "topic_123",
			setupTopics:    []string{},
			description:    "Should accept topic names with underscores and numbers",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hub := hubs.NewHub()
			handler := NewRESTHandler(hub)

			// Setup existing topics
			for _, topicName := range tt.setupTopics {
				hub.CreateTopic(topicName)
			}

			// Prepare request
			var reqBody []byte
			var err error

			if str, ok := tt.requestBody.(string); ok {
				reqBody = []byte(str)
			} else {
				reqBody, err = json.Marshal(tt.requestBody)
				if err != nil {
					t.Fatalf("Failed to marshal request body: %v", err)
				}
			}

			req := httptest.NewRequest("POST", "/topics", bytes.NewBuffer(reqBody))
			req.Header.Set("Content-Type", "application/json")

			rr := httptest.NewRecorder()
			handler.createTopic(rr, req)

			// Check status code
			if rr.Code != tt.expectedStatus {
				t.Errorf("createTopic() status = %v, want %v", rr.Code, tt.expectedStatus)
			}

			// Check response for successful creation
			if tt.expectedStatus == http.StatusCreated {
				var response models.CreateTopicResponse
				err := json.Unmarshal(rr.Body.Bytes(), &response)
				if err != nil {
					t.Errorf("Failed to unmarshal response: %v", err)
				}

				if response.Status != "created" {
					t.Errorf("Response status = %v, want 'created'", response.Status)
				}

				if response.Topic != tt.expectedTopic {
					t.Errorf("Response topic = %v, want %v", response.Topic, tt.expectedTopic)
				}

				// Verify topic was actually created in hub
				topics := hub.ListTopics()
				found := false
				for _, topic := range topics {
					if topic.Name == tt.expectedTopic {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("Topic %s was not created in hub", tt.expectedTopic)
				}
			}
		})
	}
}

func TestRESTHandler_DeleteTopic(t *testing.T) {
	tests := []struct {
		name           string
		topicToDelete  string
		setupTopics    []string
		expectedStatus int
		description    string
	}{
		{
			name:           "Delete existing topic",
			topicToDelete:  "existing-topic",
			setupTopics:    []string{"existing-topic", "other-topic"},
			expectedStatus: http.StatusOK,
			description:    "Should delete existing topic successfully",
		},
		{
			name:           "Delete non-existent topic",
			topicToDelete:  "missing-topic",
			setupTopics:    []string{"existing-topic"},
			expectedStatus: http.StatusNotFound,
			description:    "Should return 404 for non-existent topic",
		},
		{
			name:           "Delete from empty hub",
			topicToDelete:  "any-topic",
			setupTopics:    []string{},
			expectedStatus: http.StatusNotFound,
			description:    "Should return 404 when no topics exist",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hub := hubs.NewHub()
			handler := NewRESTHandler(hub)

			// Setup existing topics
			for _, topicName := range tt.setupTopics {
				hub.CreateTopic(topicName)
			}

			// Create request with topic name in URL path
			req := httptest.NewRequest("DELETE", "/topics/"+tt.topicToDelete, nil)
			rr := httptest.NewRecorder()

			// Setup mux to extract path variables
			router := mux.NewRouter()
			router.HandleFunc("/topics/{name}", handler.deleteTopic).Methods("DELETE")
			router.ServeHTTP(rr, req)

			// Check status code
			if rr.Code != tt.expectedStatus {
				t.Errorf("deleteTopic() status = %v, want %v", rr.Code, tt.expectedStatus)
			}

			// Check response for successful deletion
			if tt.expectedStatus == http.StatusOK {
				var response models.DeleteTopicResponse
				err := json.Unmarshal(rr.Body.Bytes(), &response)
				if err != nil {
					t.Errorf("Failed to unmarshal response: %v", err)
				}

				if response.Status != "deleted" {
					t.Errorf("Response status = %v, want 'deleted'", response.Status)
				}

				if response.Topic != tt.topicToDelete {
					t.Errorf("Response topic = %v, want %v", response.Topic, tt.topicToDelete)
				}

				// Verify topic was actually deleted from hub
				topics := hub.ListTopics()
				for _, topic := range topics {
					if topic.Name == tt.topicToDelete {
						t.Errorf("Topic %s was not deleted from hub", tt.topicToDelete)
						break
					}
				}
			}
		})
	}
}

func TestRESTHandler_ListTopics(t *testing.T) {
	tests := []struct {
		name          string
		setupTopics   []string
		expectedCount int
		description   string
	}{
		{
			name:          "Empty topic list",
			setupTopics:   []string{},
			expectedCount: 0,
			description:   "Should return empty list when no topics exist",
		},
		{
			name:          "Single topic",
			setupTopics:   []string{"topic1"},
			expectedCount: 1,
			description:   "Should return single topic",
		},
		{
			name:          "Multiple topics",
			setupTopics:   []string{"topic1", "topic2", "topic3"},
			expectedCount: 3,
			description:   "Should return all topics",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hub := hubs.NewHub()
			handler := NewRESTHandler(hub)

			// Setup topics
			for _, topicName := range tt.setupTopics {
				hub.CreateTopic(topicName)
			}

			req := httptest.NewRequest("GET", "/topics", nil)
			rr := httptest.NewRecorder()

			handler.listTopics(rr, req)

			// Check status code
			if rr.Code != http.StatusOK {
				t.Errorf("listTopics() status = %v, want %v", rr.Code, http.StatusOK)
			}

			// Check response
			var response models.ListTopicsResponse
			err := json.Unmarshal(rr.Body.Bytes(), &response)
			if err != nil {
				t.Errorf("Failed to unmarshal response: %v", err)
			}

			if len(response.Topics) != tt.expectedCount {
				t.Errorf("Response topics count = %v, want %v", len(response.Topics), tt.expectedCount)
			}

			// Verify topic names match
			expectedTopics := make(map[string]bool)
			for _, name := range tt.setupTopics {
				expectedTopics[name] = true
			}

			for _, topic := range response.Topics {
				if !expectedTopics[topic.Name] {
					t.Errorf("Unexpected topic in response: %s", topic.Name)
				}

				// Verify subscribers count (should be 0 for new topics)
				if topic.Subscribers != 0 {
					t.Errorf("Topic %s subscribers = %v, want 0", topic.Name, topic.Subscribers)
				}
			}
		})
	}
}

func TestRESTHandler_GetHealth(t *testing.T) {
	hub := hubs.NewHub()
	handler := NewRESTHandler(hub)

	// Setup some topics and mock subscribers
	hub.CreateTopic("topic1")
	hub.CreateTopic("topic2")

	// Mock subscribers
	mockSub1 := &models.Subscriber{ID: "sub1", Topics: make(map[string]bool), SysQueue: make(chan *models.ServerMessage, 10)}
	mockSub2 := &models.Subscriber{ID: "sub2", Topics: make(map[string]bool), SysQueue: make(chan *models.ServerMessage, 10)}
	hub.AddSubscriberForTesting("sub1", mockSub1)
	hub.AddSubscriberForTesting("sub2", mockSub2)

	req := httptest.NewRequest("GET", "/health", nil)
	rr := httptest.NewRecorder()

	handler.getHealth(rr, req)

	// Check status code
	if rr.Code != http.StatusOK {
		t.Errorf("getHealth() status = %v, want %v", rr.Code, http.StatusOK)
	}

	// Check response
	var response models.HealthResponse
	err := json.Unmarshal(rr.Body.Bytes(), &response)
	if err != nil {
		t.Errorf("Failed to unmarshal response: %v", err)
	}

	if response.Topics != 2 {
		t.Errorf("Health response topics = %v, want 2", response.Topics)
	}

	if response.Subscribers != 2 {
		t.Errorf("Health response subscribers = %v, want 2", response.Subscribers)
	}

	// Uptime might be 0 in fast tests, so just check it's not negative
	if response.UptimeSec < 0 {
		t.Errorf("Health response uptime = %v, should be >= 0", response.UptimeSec)
	}
}

func TestRESTHandler_GetStats(t *testing.T) {
	hub := hubs.NewHub()
	handler := NewRESTHandler(hub)

	// Setup topics with different message counts and subscribers
	hub.CreateTopic("topic1")
	hub.CreateTopic("topic2")

	// For testing stats, we'll publish actual messages instead of mocking counts
	// This provides more realistic testing
	for i := 0; i < 10; i++ {
		publishMsg := &models.PublishMessage{
			ID:      "test-" + string(rune(i)),
			Payload: "test message",
		}
		hub.Publish("topic1", publishMsg, "", nil)
	}

	for i := 0; i < 5; i++ {
		publishMsg := &models.PublishMessage{
			ID:      "test2-" + string(rune(i)),
			Payload: "test message",
		}
		hub.Publish("topic2", publishMsg, "", nil)
	}

	req := httptest.NewRequest("GET", "/stats", nil)
	rr := httptest.NewRecorder()

	handler.getStats(rr, req)

	// Check status code
	if rr.Code != http.StatusOK {
		t.Errorf("getStats() status = %v, want %v", rr.Code, http.StatusOK)
	}

	// Check response
	var response models.StatsResponse
	err := json.Unmarshal(rr.Body.Bytes(), &response)
	if err != nil {
		t.Errorf("Failed to unmarshal response: %v", err)
	}

	if len(response.Topics) != 2 {
		t.Errorf("Stats response topics count = %v, want 2", len(response.Topics))
	}

	// Check topic1 stats
	topic1Stats := response.Topics["topic1"]
	if topic1Stats.Messages != 10 {
		t.Errorf("Topic1 messages = %v, want 10", topic1Stats.Messages)
	}
	if topic1Stats.Subscribers != 0 {
		t.Errorf("Topic1 subscribers = %v, want 0", topic1Stats.Subscribers)
	}

	// Check topic2 stats
	topic2Stats := response.Topics["topic2"]
	if topic2Stats.Messages != 5 {
		t.Errorf("Topic2 messages = %v, want 5", topic2Stats.Messages)
	}
	if topic2Stats.Subscribers != 0 {
		t.Errorf("Topic2 subscribers = %v, want 0", topic2Stats.Subscribers)
	}
}

func TestValidTopicName(t *testing.T) {
	tests := []struct {
		name      string
		topicName string
		valid     bool
	}{
		{
			name:      "Valid simple topic",
			topicName: "topic1",
			valid:     true,
		},
		{
			name:      "Valid topic with underscores",
			topicName: "topic_with_underscores",
			valid:     true,
		},
		{
			name:      "Valid topic with hyphens",
			topicName: "topic-with-hyphens",
			valid:     true,
		},
		{
			name:      "Valid topic with numbers",
			topicName: "topic123",
			valid:     true,
		},
		{
			name:      "Valid mixed case",
			topicName: "TopicMixedCase",
			valid:     true,
		},
		{
			name:      "Empty string",
			topicName: "",
			valid:     false,
		},
		{
			name:      "Too long topic name",
			topicName: "a" + string(make([]byte, 100)), // 101 characters
			valid:     false,
		},
		{
			name:      "Topic starting with hyphen",
			topicName: "-invalid",
			valid:     false,
		},
		{
			name:      "Topic ending with hyphen",
			topicName: "invalid-",
			valid:     false,
		},
		{
			name:      "Topic starting with underscore",
			topicName: "_invalid",
			valid:     false,
		},
		{
			name:      "Topic ending with underscore",
			topicName: "invalid_",
			valid:     false,
		},
		{
			name:      "Topic with special characters",
			topicName: "topic@special",
			valid:     false,
		},
		{
			name:      "Topic with spaces",
			topicName: "topic with spaces",
			valid:     false,
		},
		{
			name:      "Topic with dots",
			topicName: "topic.with.dots",
			valid:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isValidTopicName(tt.topicName)
			if result != tt.valid {
				t.Errorf("isValidTopicName(%s) = %v, want %v", tt.topicName, result, tt.valid)
			}
		})
	}
}

func TestRESTHandler_Integration(t *testing.T) {
	// Test complete workflow: create -> list -> publish -> stats -> delete
	hub := hubs.NewHub()
	handler := NewRESTHandler(hub)

	// Setup router
	router := mux.NewRouter()
	handler.SetupRoutes(router)

	// 1. Create topic
	createReq := models.CreateTopicRequest{Name: "integration-test"}
	reqBody, _ := json.Marshal(createReq)
	req := httptest.NewRequest("POST", "/topics", bytes.NewBuffer(reqBody))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("Failed to create topic: %v", rr.Code)
	}

	// 2. List topics
	req = httptest.NewRequest("GET", "/topics", nil)
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("Failed to list topics: %v", rr.Code)
	}

	var listResponse models.ListTopicsResponse
	json.Unmarshal(rr.Body.Bytes(), &listResponse)
	if len(listResponse.Topics) != 1 {
		t.Fatalf("Expected 1 topic, got %d", len(listResponse.Topics))
	}

	// 3. Get health
	req = httptest.NewRequest("GET", "/health", nil)
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("Failed to get health: %v", rr.Code)
	}

	// 4. Get stats
	req = httptest.NewRequest("GET", "/stats", nil)
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("Failed to get stats: %v", rr.Code)
	}

	// 5. Delete topic
	req = httptest.NewRequest("DELETE", "/topics/integration-test", nil)
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("Failed to delete topic: %v", rr.Code)
	}

	// 6. Verify topic is gone
	req = httptest.NewRequest("GET", "/topics", nil)
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, req)

	json.Unmarshal(rr.Body.Bytes(), &listResponse)
	if len(listResponse.Topics) != 0 {
		t.Fatalf("Expected 0 topics after deletion, got %d", len(listResponse.Topics))
	}
}
