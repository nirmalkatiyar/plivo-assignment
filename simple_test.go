package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"plivo-pubsub/hubs"
	"plivo-pubsub/models"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
)

func TestSimple_BasicFunctionality(t *testing.T) {
	// Test basic hub operations without complex mocking
	hub := hubs.NewHub()

	// Test topic creation
	err := hub.CreateTopic("test-topic")
	if err != nil {
		t.Fatalf("Failed to create topic: %v", err)
	}

	// Test duplicate topic creation
	err = hub.CreateTopic("test-topic")
	if err == nil {
		t.Error("Expected error for duplicate topic creation")
	}

	// Test topic listing
	topics := hub.ListTopics()
	if len(topics) != 1 || topics[0].Name != "test-topic" {
		t.Errorf("Expected 1 topic named 'test-topic', got %v", topics)
	}

	// Test health check
	health := hub.GetHealth()
	if health.Topics != 1 {
		t.Errorf("Expected 1 topic in health, got %d", health.Topics)
	}

	// Test stats
	stats := hub.GetStats()
	if len(stats.Topics) != 1 {
		t.Errorf("Expected 1 topic in stats, got %d", len(stats.Topics))
	}

	// Test topic deletion
	err = hub.DeleteTopic("test-topic")
	if err != nil {
		t.Fatalf("Failed to delete topic: %v", err)
	}

	// Verify deletion
	topics = hub.ListTopics()
	if len(topics) != 0 {
		t.Errorf("Expected 0 topics after deletion, got %d", len(topics))
	}
}

func TestSimple_MessageHandling(t *testing.T) {
	// Test message handling without WebSocket complexity
	hub := hubs.NewHub()
	hub.CreateTopic("message-topic")

	// Create a simple subscriber without WebSocket
	subscriber := &models.Subscriber{
		ID:       "test-subscriber",
		Conn:     nil, // No WebSocket needed for this test
		Queue:    make(chan *models.Message, 10),
		SysQueue: make(chan *models.ServerMessage, 10),
		Topics:   make(map[string]bool),
	}

	// Add subscriber using public methods
	hub.AddSubscriberForTesting(subscriber.ID, subscriber)
	// Subscribe to the topic properly
	hub.Subscribe(subscriber, "message-topic", 0, "test-request")

	// Publish a message
	publishMsg := &models.PublishMessage{
		ID:      uuid.New().String(),
		Payload: "test message",
	}

	hub.Publish("message-topic", publishMsg, "test-request", nil)

	// Verify message was received
	select {
	case msg := <-subscriber.Queue:
		if msg.ID != publishMsg.ID {
			t.Errorf("Expected message ID %s, got %s", publishMsg.ID, msg.ID)
		}
		if msg.Payload != publishMsg.Payload {
			t.Errorf("Expected payload %v, got %v", publishMsg.Payload, msg.Payload)
		}
		if msg.Topic != "message-topic" {
			t.Errorf("Expected topic 'message-topic', got %s", msg.Topic)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("Message not received within timeout")
	}
}

func TestSimple_RESTEndpoints(t *testing.T) {
	// Test REST endpoints with actual HTTP requests
	hub := hubs.NewHub()
	handler := NewRESTHandler(hub)

	router := mux.NewRouter()
	handler.SetupRoutes(router)

	server := httptest.NewServer(router)
	defer server.Close()

	// Test topic creation
	createReq := models.CreateTopicRequest{Name: "rest-topic"}
	reqBody, _ := json.Marshal(createReq)

	resp, err := http.Post(server.URL+"/topics", "application/json", bytes.NewBuffer(reqBody))
	if err != nil {
		t.Fatalf("Failed to create topic via REST: %v", err)
	}
	resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Errorf("Expected status 201, got %d", resp.StatusCode)
	}

	// Test topic listing
	resp, err = http.Get(server.URL + "/topics")
	if err != nil {
		t.Fatalf("Failed to list topics: %v", err)
	}
	defer resp.Body.Close()

	var listResp models.ListTopicsResponse
	json.NewDecoder(resp.Body).Decode(&listResp)

	if len(listResp.Topics) != 1 || listResp.Topics[0].Name != "rest-topic" {
		t.Errorf("Expected 1 topic 'rest-topic', got %v", listResp.Topics)
	}

	// Test health endpoint
	resp, err = http.Get(server.URL + "/health")
	if err != nil {
		t.Fatalf("Failed to get health: %v", err)
	}
	defer resp.Body.Close()

	var healthResp models.HealthResponse
	json.NewDecoder(resp.Body).Decode(&healthResp)

	if healthResp.Topics != 1 {
		t.Errorf("Expected 1 topic in health, got %d", healthResp.Topics)
	}

	// Test stats endpoint
	resp, err = http.Get(server.URL + "/stats")
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	defer resp.Body.Close()

	var statsResp models.StatsResponse
	json.NewDecoder(resp.Body).Decode(&statsResp)

	if len(statsResp.Topics) != 1 {
		t.Errorf("Expected 1 topic in stats, got %d", len(statsResp.Topics))
	}
}

func TestSimple_WebSocketConnection(t *testing.T) {
	// Simple WebSocket connection test
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)

	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()

	// Create topic first
	hub.CreateTopic("websocket-topic")

	// Test WebSocket connection
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Failed to connect via WebSocket: %v", err)
	}
	defer conn.Close()

	// Test ping-pong
	pingMsg := models.ClientMessage{
		Type:      models.MsgTypePing,
		RequestID: "ping-test",
	}

	err = conn.WriteJSON(pingMsg)
	if err != nil {
		t.Fatalf("Failed to send ping: %v", err)
	}

	var pongMsg models.ServerMessage
	err = conn.ReadJSON(&pongMsg)
	if err != nil {
		t.Fatalf("Failed to receive pong: %v", err)
	}

	if pongMsg.Type != models.MsgTypePong {
		t.Errorf("Expected pong message, got %s", pongMsg.Type)
	}

	if pongMsg.RequestID != pingMsg.RequestID {
		t.Errorf("Expected request ID %s, got %s", pingMsg.RequestID, pongMsg.RequestID)
	}
}

func TestSimple_PublishSubscribeFlow(t *testing.T) {
	// Integration test for publish-subscribe flow
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)

	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()

	// Create topic
	hub.CreateTopic("flow-topic")

	// Connect subscriber
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	subscriberConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Subscriber connection failed: %v", err)
	}
	defer subscriberConn.Close()

	// Subscribe
	subscribeMsg := models.ClientMessage{
		Type:      models.MsgTypeSubscribe,
		Topic:     "flow-topic",
		ClientID:  "flow-subscriber",
		RequestID: "sub-req",
	}

	err = subscriberConn.WriteJSON(subscribeMsg)
	if err != nil {
		t.Fatalf("Failed to subscribe: %v", err)
	}

	// Read subscribe ack
	var ackMsg models.ServerMessage
	err = subscriberConn.ReadJSON(&ackMsg)
	if err != nil || ackMsg.Type != models.MsgTypeAck {
		t.Fatalf("Subscribe failed: %v", err)
	}

	// Connect publisher
	publisherConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Publisher connection failed: %v", err)
	}
	defer publisherConn.Close()

	// Publish message
	messageID := uuid.New().String()
	publishMsg := models.ClientMessage{
		Type:  models.MsgTypePublish,
		Topic: "flow-topic",
		Message: &models.PublishMessage{
			ID:      messageID,
			Payload: "flow test message",
		},
		RequestID: "pub-req",
	}

	err = publisherConn.WriteJSON(publishMsg)
	if err != nil {
		t.Fatalf("Failed to publish: %v", err)
	}

	// Read publish ack
	err = publisherConn.ReadJSON(&ackMsg)
	if err != nil || ackMsg.Type != models.MsgTypeAck {
		t.Fatalf("Publish failed: %v", err)
	}

	// Read event from subscriber
	var eventMsg models.ServerMessage
	err = subscriberConn.ReadJSON(&eventMsg)
	if err != nil {
		t.Fatalf("Failed to receive event: %v", err)
	}

	if eventMsg.Type != models.MsgTypeEvent {
		t.Fatalf("Expected event message, got %s", eventMsg.Type)
	}

	if eventMsg.Message.ID != messageID {
		t.Errorf("Expected message ID %s, got %s", messageID, eventMsg.Message.ID)
	}
}

func TestSimple_ErrorHandling(t *testing.T) {
	// Test error handling
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)

	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Connection failed: %v", err)
	}
	defer conn.Close()

	// Test subscribing to non-existent topic
	subscribeMsg := models.ClientMessage{
		Type:      models.MsgTypeSubscribe,
		Topic:     "non-existent-topic",
		ClientID:  "error-client",
		RequestID: "error-req",
	}

	err = conn.WriteJSON(subscribeMsg)
	if err != nil {
		t.Fatalf("Failed to send subscribe: %v", err)
	}

	var errorMsg models.ServerMessage
	err = conn.ReadJSON(&errorMsg)
	if err != nil {
		t.Fatalf("Failed to receive error: %v", err)
	}

	if errorMsg.Type != models.MsgTypeError {
		t.Fatalf("Expected error message, got %s", errorMsg.Type)
	}

	if errorMsg.Error.Code != models.ErrTopicNotFound {
		t.Errorf("Expected error code %s, got %s", models.ErrTopicNotFound, errorMsg.Error.Code)
	}
}

// Benchmark test
func BenchmarkSimple_HubOperations(b *testing.B) {
	hub := hubs.NewHub()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		topicName := "bench-topic-" + string(rune(i%100))

		// Create topic
		hub.CreateTopic(topicName)

		// Publish message
		publishMsg := &models.PublishMessage{
			ID:      uuid.New().String(),
			Payload: "benchmark message",
		}
		hub.Publish(topicName, publishMsg, "", nil)

		// Get stats (includes mutex operations)
		hub.GetStats()

		// Delete topic
		hub.DeleteTopic(topicName)
	}
}
