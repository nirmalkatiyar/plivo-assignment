package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"plivo-pubsub/hubs"
	"plivo-pubsub/models"
)

func TestWebSocket_BasicConnection(t *testing.T) {
	// Test basic WebSocket connection without complex scenarios
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)
	
	// Create test topic
	hub.CreateTopic("test-connection")
	
	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()
	
	// Connect WebSocket
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("WebSocket connection failed: %v", err)
	}
	defer conn.Close()
	
	t.Log("✅ WebSocket connection established")
	
	// Test 1: Ping/Pong
	pingMsg := models.ClientMessage{
		Type:      models.MsgTypePing,
		RequestID: "test-ping",
	}
	
	err = conn.WriteJSON(pingMsg)
	if err != nil {
		t.Fatalf("Failed to send ping: %v", err)
	}
	
	var pongResponse models.ServerMessage
	err = conn.ReadJSON(&pongResponse)
	if err != nil {
		t.Fatalf("Failed to read pong: %v", err)
	}
	
	if pongResponse.Type != models.MsgTypePong {
		t.Errorf("Expected pong, got %s", pongResponse.Type)
	}
	
	t.Log("✅ Ping/Pong working")
	
	// Test 2: Subscribe
	subscribeMsg := models.ClientMessage{
		Type:      models.MsgTypeSubscribe,
		Topic:     "test-connection",
		ClientID:  "test-client",
		RequestID: "test-subscribe",
	}
	
	err = conn.WriteJSON(subscribeMsg)
	if err != nil {
		t.Fatalf("Failed to send subscribe: %v", err)
	}
	
	var subscribeResponse models.ServerMessage
	err = conn.ReadJSON(&subscribeResponse)
	if err != nil {
		t.Fatalf("Failed to read subscribe response: %v", err)
	}
	
	if subscribeResponse.Type != models.MsgTypeAck {
		t.Errorf("Expected ack, got %s", subscribeResponse.Type)
	}
	
	t.Log("✅ Subscribe working")
	
	t.Log("🎉 WebSocket basic connection test passed!")
}

func TestWebSocket_PubSubFlow(t *testing.T) {
	// Test complete publish-subscribe flow
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)
	
	// Create test topic
	hub.CreateTopic("pubsub-test")
	
	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()
	
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	
	// Create subscriber connection
	subscriberConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Subscriber connection failed: %v", err)
	}
	defer subscriberConn.Close()
	
	// Subscribe to topic
	subscribeMsg := models.ClientMessage{
		Type:      models.MsgTypeSubscribe,
		Topic:     "pubsub-test",
		ClientID:  "subscriber",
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
		t.Fatalf("Subscribe ack failed: %v", err)
	}
	
	t.Log("✅ Subscriber connected and subscribed")
	
	// Create publisher connection
	publisherConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Publisher connection failed: %v", err)
	}
	defer publisherConn.Close()
	
	// Publish message
	messageID := uuid.New().String()
	publishMsg := models.ClientMessage{
		Type:  models.MsgTypePublish,
		Topic: "pubsub-test",
		Message: &models.PublishMessage{
			ID:      messageID,
			Payload: "Test message payload",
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
		t.Fatalf("Publish ack failed: %v", err)
	}
	
	t.Log("✅ Message published")
	
	// Read event from subscriber
	var eventMsg models.ServerMessage
	err = subscriberConn.ReadJSON(&eventMsg)
	if err != nil {
		t.Fatalf("Failed to read event: %v", err)
	}
	
	if eventMsg.Type != models.MsgTypeEvent {
		t.Fatalf("Expected event, got %s", eventMsg.Type)
	}
	
	if eventMsg.Message.ID != messageID {
		t.Errorf("Message ID mismatch: got %s, want %s", eventMsg.Message.ID, messageID)
	}
	
	t.Log("✅ Message received by subscriber")
	t.Log("🎉 Complete pub/sub flow working!")
}

func TestWebSocket_ErrorHandling(t *testing.T) {
	// Test error handling over WebSocket
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)
	
	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()
	
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("WebSocket connection failed: %v", err)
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
	
	var errorResponse models.ServerMessage
	err = conn.ReadJSON(&errorResponse)
	if err != nil {
		t.Fatalf("Failed to read error response: %v", err)
	}
	
	if errorResponse.Type != models.MsgTypeError {
		t.Errorf("Expected error message, got %s", errorResponse.Type)
	}
	
	if errorResponse.Error.Code != models.ErrTopicNotFound {
		t.Errorf("Expected error code %s, got %s", models.ErrTopicNotFound, errorResponse.Error.Code)
	}
	
	t.Log("✅ Error handling working")
	t.Log("🎉 WebSocket error handling test passed!")
}
