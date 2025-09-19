package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"plivo-pubsub/hubs"
	"plivo-pubsub/models"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
)

func TestFullSystem_RestAndWebSocket(t *testing.T) {
	// Create full system
	hub := hubs.NewHub()
	restHandler := NewRESTHandler(hub)
	wsHandler := NewWebSocketHandler(hub)

	// Setup HTTP server with both REST and WebSocket endpoints
	router := mux.NewRouter()
	restHandler.SetupRoutes(router)
	router.HandleFunc("/ws", wsHandler.HandleWebSocket)

	server := httptest.NewServer(router)
	defer server.Close()

	// 1. Create topic via REST API
	topicName := "integration-topic"
	createReq := models.CreateTopicRequest{Name: topicName}
	reqBody, _ := json.Marshal(createReq)

	resp, err := http.Post(server.URL+"/topics", "application/json", bytes.NewBuffer(reqBody))
	if err != nil {
		t.Fatalf("Failed to create topic: %v", err)
	}
	resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("Topic creation failed with status %d", resp.StatusCode)
	}

	// 2. Verify topic exists via REST API
	resp, err = http.Get(server.URL + "/topics")
	if err != nil {
		t.Fatalf("Failed to list topics: %v", err)
	}
	defer resp.Body.Close()

	var listResp models.ListTopicsResponse
	json.NewDecoder(resp.Body).Decode(&listResp)

	if len(listResp.Topics) != 1 || listResp.Topics[0].Name != topicName {
		t.Fatalf("Topic not found in list: %+v", listResp.Topics)
	}

	// 3. Connect WebSocket client
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("WebSocket connection failed: %v", err)
	}
	defer conn.Close()

	// 4. Subscribe via WebSocket
	subscribeMsg := models.ClientMessage{
		Type:      models.MsgTypeSubscribe,
		Topic:     topicName,
		ClientID:  "integration-client",
		RequestID: "sub-req",
	}

	err = conn.WriteJSON(subscribeMsg)
	if err != nil {
		t.Fatalf("Failed to send subscribe: %v", err)
	}

	// Read subscribe ack
	var ackMsg models.ServerMessage
	err = conn.ReadJSON(&ackMsg)
	if err != nil {
		t.Fatalf("Failed to read subscribe ack: %v", err)
	}

	if ackMsg.Type != models.MsgTypeAck {
		t.Fatalf("Expected ack, got %s", ackMsg.Type)
	}

	// 5. Publish message via WebSocket
	messageID := uuid.New().String()
	publishMsg := models.ClientMessage{
		Type:  models.MsgTypePublish,
		Topic: topicName,
		Message: &models.PublishMessage{
			ID:      messageID,
			Payload: map[string]string{"content": "Full system test"},
		},
		RequestID: "pub-req",
	}

	err = conn.WriteJSON(publishMsg)
	if err != nil {
		t.Fatalf("Failed to send publish: %v", err)
	}

	// Read publish ack
	err = conn.ReadJSON(&ackMsg)
	if err != nil {
		t.Fatalf("Failed to read publish ack: %v", err)
	}

	if ackMsg.Type != models.MsgTypeAck {
		t.Fatalf("Expected publish ack, got %s", ackMsg.Type)
	}

	// 6. Receive the published message
	var eventMsg models.ServerMessage
	err = conn.ReadJSON(&eventMsg)
	if err != nil {
		t.Fatalf("Failed to read event message: %v", err)
	}

	if eventMsg.Type != models.MsgTypeEvent {
		t.Fatalf("Expected event, got %s", eventMsg.Type)
	}

	if eventMsg.Message.ID != messageID {
		t.Fatalf("Message ID mismatch: got %s, want %s", eventMsg.Message.ID, messageID)
	}

	// 7. Check stats via REST API
	resp, err = http.Get(server.URL + "/stats")
	if err != nil {
		t.Fatalf("Failed to get stats: %v", err)
	}
	defer resp.Body.Close()

	var statsResp models.StatsResponse
	json.NewDecoder(resp.Body).Decode(&statsResp)

	topicStats := statsResp.Topics[topicName]
	if topicStats.Messages != 1 {
		t.Fatalf("Expected 1 message in stats, got %d", topicStats.Messages)
	}

	if topicStats.Subscribers != 1 {
		t.Fatalf("Expected 1 subscriber in stats, got %d", topicStats.Subscribers)
	}

	// 8. Check health via REST API
	resp, err = http.Get(server.URL + "/health")
	if err != nil {
		t.Fatalf("Failed to get health: %v", err)
	}
	defer resp.Body.Close()

	var healthResp models.HealthResponse
	json.NewDecoder(resp.Body).Decode(&healthResp)

	if healthResp.Topics != 1 {
		t.Fatalf("Expected 1 topic in health, got %d", healthResp.Topics)
	}

	if healthResp.Subscribers != 1 {
		t.Fatalf("Expected 1 subscriber in health, got %d", healthResp.Subscribers)
	}

	// 9. Delete topic via REST API
	req, _ := http.NewRequest("DELETE", server.URL+"/topics/"+topicName, nil)
	client := &http.Client{}
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("Failed to delete topic: %v", err)
	}
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Topic deletion failed with status %d", resp.StatusCode)
	}

	// 10. Verify topic is gone
	resp, err = http.Get(server.URL + "/topics")
	if err != nil {
		t.Fatalf("Failed to list topics after deletion: %v", err)
	}
	defer resp.Body.Close()

	json.NewDecoder(resp.Body).Decode(&listResp)
	if len(listResp.Topics) != 0 {
		t.Fatalf("Topic still exists after deletion: %+v", listResp.Topics)
	}
}

func TestMultipleSubscribers_MessageFanout(t *testing.T) {
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)

	// Create HTTP server with WebSocket endpoint
	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()

	topicName := "fanout-topic"
	hub.CreateTopic(topicName)

	// Create multiple WebSocket connections
	numSubscribers := 5
	connections := make([]*websocket.Conn, numSubscribers)

	for i := 0; i < numSubscribers; i++ {
		wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("WebSocket connection %d failed: %v", i, err)
		}
		defer conn.Close()
		connections[i] = conn

		// Subscribe each client
		subscribeMsg := models.ClientMessage{
			Type:      models.MsgTypeSubscribe,
			Topic:     topicName,
			ClientID:  fmt.Sprintf("client-%d", i),
			RequestID: fmt.Sprintf("sub-req-%d", i),
		}

		err = conn.WriteJSON(subscribeMsg)
		if err != nil {
			t.Fatalf("Failed to subscribe client %d: %v", i, err)
		}

		// Read ack
		var ackMsg models.ServerMessage
		err = conn.ReadJSON(&ackMsg)
		if err != nil || ackMsg.Type != models.MsgTypeAck {
			t.Fatalf("Client %d subscription failed", i)
		}
	}

	// Publish a message
	messageID := uuid.New().String()
	publishMsg := models.ClientMessage{
		Type:  models.MsgTypePublish,
		Topic: topicName,
		Message: &models.PublishMessage{
			ID:      messageID,
			Payload: "Fanout test message",
		},
		RequestID: "fanout-pub",
	}

	err := connections[0].WriteJSON(publishMsg)
	if err != nil {
		t.Fatalf("Failed to publish: %v", err)
	}

	// Read publish ack
	var ackMsg models.ServerMessage
	err = connections[0].ReadJSON(&ackMsg)
	if err != nil || ackMsg.Type != models.MsgTypeAck {
		t.Fatalf("Publish ack failed")
	}

	// Verify all subscribers received the message
	for i := 0; i < numSubscribers; i++ {
		var eventMsg models.ServerMessage
		err = connections[i].ReadJSON(&eventMsg)
		if err != nil {
			t.Fatalf("Subscriber %d failed to receive message: %v", i, err)
		}

		if eventMsg.Type != models.MsgTypeEvent {
			t.Fatalf("Subscriber %d got %s instead of event", i, eventMsg.Type)
		}

		if eventMsg.Message.ID != messageID {
			t.Fatalf("Subscriber %d got wrong message ID: %s", i, eventMsg.Message.ID)
		}
	}
}

func TestMessageReplay_Integration(t *testing.T) {
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)

	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()

	topicName := "replay-integration-topic"
	hub.CreateTopic(topicName)

	// Create first client to publish messages
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	publisherConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Publisher connection failed: %v", err)
	}
	defer publisherConn.Close()

	// Publish several messages
	numMessages := 10
	messageIDs := make([]string, numMessages)

	for i := 0; i < numMessages; i++ {
		messageID := uuid.New().String()
		messageIDs[i] = messageID

		publishMsg := models.ClientMessage{
			Type:  models.MsgTypePublish,
			Topic: topicName,
			Message: &models.PublishMessage{
				ID:      messageID,
				Payload: map[string]int{"sequence": i},
			},
			RequestID: fmt.Sprintf("pub-req-%d", i),
		}

		err = publisherConn.WriteJSON(publishMsg)
		if err != nil {
			t.Fatalf("Failed to publish message %d: %v", i, err)
		}

		// Read publish ack
		var ackMsg models.ServerMessage
		err = publisherConn.ReadJSON(&ackMsg)
		if err != nil || ackMsg.Type != models.MsgTypeAck {
			t.Fatalf("Publish ack %d failed", i)
		}
	}

	// Create second client that subscribes with replay
	subscriberConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Subscriber connection failed: %v", err)
	}
	defer subscriberConn.Close()

	// Subscribe with replay of last 5 messages
	lastN := 5
	subscribeMsg := models.ClientMessage{
		Type:      models.MsgTypeSubscribe,
		Topic:     topicName,
		ClientID:  "replay-client",
		LastN:     lastN,
		RequestID: "replay-sub",
	}

	err = subscriberConn.WriteJSON(subscribeMsg)
	if err != nil {
		t.Fatalf("Failed to subscribe with replay: %v", err)
	}

	// Read subscribe ack
	var ackMsg models.ServerMessage
	err = subscriberConn.ReadJSON(&ackMsg)
	if err != nil || ackMsg.Type != models.MsgTypeAck {
		t.Fatalf("Subscribe ack failed")
	}

	// Read replay messages
	replayMessages := make([]models.ServerMessage, 0, lastN)
	for i := 0; i < lastN; i++ {
		var eventMsg models.ServerMessage
		err = subscriberConn.ReadJSON(&eventMsg)
		if err != nil {
			t.Fatalf("Failed to read replay message %d: %v", i, err)
		}

		if eventMsg.Type != models.MsgTypeEvent {
			t.Fatalf("Replay message %d is not event: %s", i, eventMsg.Type)
		}

		replayMessages = append(replayMessages, eventMsg)
	}

	// Verify replay messages are the last N in correct order
	expectedStartSequence := numMessages - lastN // 5
	for i, msg := range replayMessages {
		expectedSequence := expectedStartSequence + i
		payload := msg.Message.Payload.(map[string]interface{})
		actualSequence := int(payload["sequence"].(float64))

		if actualSequence != expectedSequence {
			t.Errorf("Replay message %d has sequence %d, expected %d",
				i, actualSequence, expectedSequence)
		}
	}

	// Publish one more message and verify subscriber receives it
	newMessageID := uuid.New().String()
	publishMsg := models.ClientMessage{
		Type:  models.MsgTypePublish,
		Topic: topicName,
		Message: &models.PublishMessage{
			ID:      newMessageID,
			Payload: map[string]int{"sequence": numMessages},
		},
		RequestID: "new-pub",
	}

	err = publisherConn.WriteJSON(publishMsg)
	if err != nil {
		t.Fatalf("Failed to publish new message: %v", err)
	}

	// Read ack from publisher
	err = publisherConn.ReadJSON(&ackMsg)
	if err != nil || ackMsg.Type != models.MsgTypeAck {
		t.Fatalf("New publish ack failed")
	}

	// Read event from subscriber
	var newEventMsg models.ServerMessage
	err = subscriberConn.ReadJSON(&newEventMsg)
	if err != nil {
		t.Fatalf("Failed to read new event: %v", err)
	}

	if newEventMsg.Type != models.MsgTypeEvent || newEventMsg.Message.ID != newMessageID {
		t.Fatalf("New event message incorrect: %+v", newEventMsg)
	}
}

func TestConcurrentClients_RealWebSocket(t *testing.T) {
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)

	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()

	topicName := "concurrent-ws-topic"
	hub.CreateTopic(topicName)

	numClients := 10
	messagesPerClient := 5

	var wg sync.WaitGroup
	receivedMessages := make(map[string]int)
	var receivedMutex sync.Mutex

	// Create concurrent clients
	for clientID := 0; clientID < numClients; clientID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			// Connect WebSocket
			wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
			conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
			if err != nil {
				t.Errorf("Client %d connection failed: %v", id, err)
				return
			}
			defer conn.Close()

			// Subscribe
			subscribeMsg := models.ClientMessage{
				Type:      models.MsgTypeSubscribe,
				Topic:     topicName,
				ClientID:  fmt.Sprintf("concurrent-client-%d", id),
				RequestID: fmt.Sprintf("sub-req-%d", id),
			}

			err = conn.WriteJSON(subscribeMsg)
			if err != nil {
				t.Errorf("Client %d subscribe failed: %v", id, err)
				return
			}

			// Read subscribe ack
			var ackMsg models.ServerMessage
			err = conn.ReadJSON(&ackMsg)
			if err != nil || ackMsg.Type != models.MsgTypeAck {
				t.Errorf("Client %d subscribe ack failed", id)
				return
			}

			// Publish messages
			for msgNum := 0; msgNum < messagesPerClient; msgNum++ {
				messageID := uuid.New().String()
				publishMsg := models.ClientMessage{
					Type:  models.MsgTypePublish,
					Topic: topicName,
					Message: &models.PublishMessage{
						ID:      messageID,
						Payload: fmt.Sprintf("Client %d Message %d", id, msgNum),
					},
					RequestID: fmt.Sprintf("pub-req-%d-%d", id, msgNum),
				}

				err = conn.WriteJSON(publishMsg)
				if err != nil {
					t.Errorf("Client %d publish %d failed: %v", id, msgNum, err)
					continue
				}

				// Read publish ack
				err = conn.ReadJSON(&ackMsg)
				if err != nil || ackMsg.Type != models.MsgTypeAck {
					t.Errorf("Client %d publish ack %d failed", id, msgNum)
					continue
				}
			}

			// Receive messages from all clients
			timeout := time.After(5 * time.Second)
			for {
				select {
				case <-timeout:
					return
				default:
					conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
					var eventMsg models.ServerMessage
					err = conn.ReadJSON(&eventMsg)
					if err != nil {
						return // Timeout or connection closed
					}

					if eventMsg.Type == models.MsgTypeEvent {
						receivedMutex.Lock()
						receivedMessages[fmt.Sprintf("client-%d", id)]++
						receivedMutex.Unlock()
					}
				}
			}
		}(clientID)
	}

	wg.Wait()

	// Verify message distribution
	totalExpectedMessages := numClients * messagesPerClient
	totalReceivedMessages := 0

	receivedMutex.Lock()
	for clientKey, count := range receivedMessages {
		t.Logf("%s received %d messages", clientKey, count)
		totalReceivedMessages += count
	}
	receivedMutex.Unlock()

	// Each client should receive messages from all clients (including itself)
	expectedPerClient := totalExpectedMessages
	for i := 0; i < numClients; i++ {
		clientKey := fmt.Sprintf("client-%d", i)
		received := receivedMessages[clientKey]

		// Allow some tolerance for timing and network issues
		if received < expectedPerClient/2 {
			t.Errorf("Client %d received too few messages: %d (expected ~%d)",
				i, received, expectedPerClient)
		}
	}

	t.Logf("Total messages sent: %d, Total received across all clients: %d",
		totalExpectedMessages, totalReceivedMessages)
}

func TestPingPong_Integration(t *testing.T) {
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)

	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()

	// Connect WebSocket
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("WebSocket connection failed: %v", err)
	}
	defer conn.Close()

	// Send ping
	pingMsg := models.ClientMessage{
		Type:      models.MsgTypePing,
		RequestID: "ping-integration-test",
	}

	err = conn.WriteJSON(pingMsg)
	if err != nil {
		t.Fatalf("Failed to send ping: %v", err)
	}

	// Read pong
	var pongMsg models.ServerMessage
	err = conn.ReadJSON(&pongMsg)
	if err != nil {
		t.Fatalf("Failed to read pong: %v", err)
	}

	if pongMsg.Type != models.MsgTypePong {
		t.Fatalf("Expected pong, got %s", pongMsg.Type)
	}

	if pongMsg.RequestID != pingMsg.RequestID {
		t.Fatalf("Pong request ID %s doesn't match ping %s",
			pongMsg.RequestID, pingMsg.RequestID)
	}

	if pongMsg.Timestamp.IsZero() {
		t.Error("Pong timestamp is zero")
	}
}

func TestErrorHandling_Integration(t *testing.T) {
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)

	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()

	// Connect WebSocket
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("WebSocket connection failed: %v", err)
	}
	defer conn.Close()

	testCases := []struct {
		name        string
		message     models.ClientMessage
		expectedErr string
	}{
		{
			name: "Subscribe to non-existent topic",
			message: models.ClientMessage{
				Type:      models.MsgTypeSubscribe,
				Topic:     "non-existent-topic",
				ClientID:  "test-client",
				RequestID: "error-test-1",
			},
			expectedErr: models.ErrTopicNotFound,
		},
		{
			name: "Publish without message ID",
			message: models.ClientMessage{
				Type:  models.MsgTypePublish,
				Topic: "any-topic",
				Message: &models.PublishMessage{
					Payload: "test",
				},
				RequestID: "error-test-2",
			},
			expectedErr: models.ErrBadRequest,
		},
		{
			name: "Invalid message type",
			message: models.ClientMessage{
				Type:      "invalid-type",
				RequestID: "error-test-3",
			},
			expectedErr: models.ErrBadRequest,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err = conn.WriteJSON(tc.message)
			if err != nil {
				t.Fatalf("Failed to send message: %v", err)
			}

			var errorMsg models.ServerMessage
			err = conn.ReadJSON(&errorMsg)
			if err != nil {
				t.Fatalf("Failed to read error response: %v", err)
			}

			if errorMsg.Type != models.MsgTypeError {
				t.Fatalf("Expected error message, got %s", errorMsg.Type)
			}

			if errorMsg.Error.Code != tc.expectedErr {
				t.Errorf("Expected error code %s, got %s",
					tc.expectedErr, errorMsg.Error.Code)
			}

			if errorMsg.RequestID != tc.message.RequestID {
				t.Errorf("Error request ID %s doesn't match %s",
					errorMsg.RequestID, tc.message.RequestID)
			}
		})
	}
}

// Benchmark integration tests
func BenchmarkIntegration_PublishSubscribe(b *testing.B) {
	hub := hubs.NewHub()
	wsHandler := NewWebSocketHandler(hub)

	server := httptest.NewServer(http.HandlerFunc(wsHandler.HandleWebSocket))
	defer server.Close()

	topicName := "benchmark-topic"
	hub.CreateTopic(topicName)

	// Setup subscriber
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	subscriberConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		b.Fatalf("Subscriber connection failed: %v", err)
	}
	defer subscriberConn.Close()

	subscribeMsg := models.ClientMessage{
		Type:      models.MsgTypeSubscribe,
		Topic:     topicName,
		ClientID:  "benchmark-subscriber",
		RequestID: "bench-sub",
	}

	subscriberConn.WriteJSON(subscribeMsg)
	var ackMsg models.ServerMessage
	subscriberConn.ReadJSON(&ackMsg) // Clear ack

	// Setup publisher
	publisherConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		b.Fatalf("Publisher connection failed: %v", err)
	}
	defer publisherConn.Close()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		publishMsg := models.ClientMessage{
			Type:  models.MsgTypePublish,
			Topic: topicName,
			Message: &models.PublishMessage{
				ID:      uuid.New().String(),
				Payload: fmt.Sprintf("Benchmark message %d", i),
			},
			RequestID: fmt.Sprintf("bench-pub-%d", i),
		}

		publisherConn.WriteJSON(publishMsg)
		publisherConn.ReadJSON(&ackMsg) // Clear ack

		var eventMsg models.ServerMessage
		subscriberConn.ReadJSON(&eventMsg) // Read event
	}
}
