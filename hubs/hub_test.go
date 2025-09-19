package hubs

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"plivo-pubsub/models"
)

func TestNewHub(t *testing.T) {
	hub := NewHub()

	if hub == nil {
		t.Fatal("NewHub() returned nil")
	}

	if hub.topics == nil {
		t.Error("Hub topics map is nil")
	}

	if hub.subscribers == nil {
		t.Error("Hub subscribers map is nil")
	}

	if hub.startTime.IsZero() {
		t.Error("Hub start time is zero")
	}
}

func TestHub_CreateTopic(t *testing.T) {
	tests := []struct {
		name        string
		topicName   string
		wantError   bool
		errorCode   string
		description string
	}{
		{
			name:        "Valid topic creation",
			topicName:   "test-topic",
			wantError:   false,
			description: "Should successfully create a new topic",
		},
		{
			name:        "Duplicate topic creation",
			topicName:   "test-topic",
			wantError:   true,
			errorCode:   models.ErrBadRequest,
			description: "Should fail when creating duplicate topic",
		},
		{
			name:        "Valid topic with underscores",
			topicName:   "test_topic_2",
			wantError:   false,
			description: "Should create topic with underscores",
		},
		{
			name:        "Valid topic with numbers",
			topicName:   "topic123",
			wantError:   false,
			description: "Should create topic with numbers",
		},
	}

	hub := NewHub()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := hub.CreateTopic(tt.topicName)

			if tt.wantError {
				if err == nil {
					t.Errorf("CreateTopic() expected error but got none")
					return
				}

				if pubsubErr, ok := err.(*models.PubSubError); ok {
					if pubsubErr.Code != tt.errorCode {
						t.Errorf("CreateTopic() error code = %v, want %v", pubsubErr.Code, tt.errorCode)
					}
				} else {
					t.Errorf("CreateTopic() error is not PubSubError type")
				}
			} else {
				if err != nil {
					t.Errorf("CreateTopic() unexpected error = %v", err)
					return
				}

				// Verify topic was created
				hub.mu.RLock()
				topic, exists := hub.topics[tt.topicName]
				hub.mu.RUnlock()

				if !exists {
					t.Errorf("Topic %s was not created", tt.topicName)
				}

				if topic.Name != tt.topicName {
					t.Errorf("Topic name = %v, want %v", topic.Name, tt.topicName)
				}

				if topic.Subscribers == nil {
					t.Error("Topic subscribers map is nil")
				}

				if topic.MaxMessages != MaxMessages {
					t.Errorf("Topic MaxMessages = %v, want %v", topic.MaxMessages, MaxMessages)
				}
			}
		})
	}
}

func TestHub_DeleteTopic(t *testing.T) {
	tests := []struct {
		name        string
		setupTopics []string
		deleteTopic string
		wantError   bool
		errorCode   string
		description string
	}{
		{
			name:        "Delete existing topic",
			setupTopics: []string{"topic1", "topic2"},
			deleteTopic: "topic1",
			wantError:   false,
			description: "Should successfully delete existing topic",
		},
		{
			name:        "Delete non-existent topic",
			setupTopics: []string{"topic1"},
			deleteTopic: "topic2",
			wantError:   true,
			errorCode:   models.ErrTopicNotFound,
			description: "Should fail when deleting non-existent topic",
		},
		{
			name:        "Delete from empty hub",
			setupTopics: []string{},
			deleteTopic: "topic1",
			wantError:   true,
			errorCode:   models.ErrTopicNotFound,
			description: "Should fail when hub has no topics",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hub := NewHub()

			// Setup topics
			for _, topicName := range tt.setupTopics {
				hub.CreateTopic(topicName)
			}

			err := hub.DeleteTopic(tt.deleteTopic)

			if tt.wantError {
				if err == nil {
					t.Errorf("DeleteTopic() expected error but got none")
					return
				}

				if pubsubErr, ok := err.(*models.PubSubError); ok {
					if pubsubErr.Code != tt.errorCode {
						t.Errorf("DeleteTopic() error code = %v, want %v", pubsubErr.Code, tt.errorCode)
					}
				}
			} else {
				if err != nil {
					t.Errorf("DeleteTopic() unexpected error = %v", err)
					return
				}

				// Verify topic was deleted
				hub.mu.RLock()
				_, exists := hub.topics[tt.deleteTopic]
				hub.mu.RUnlock()

				if exists {
					t.Errorf("Topic %s was not deleted", tt.deleteTopic)
				}
			}
		})
	}
}

func TestHub_ListTopics(t *testing.T) {
	tests := []struct {
		name        string
		setupTopics []string
		description string
	}{
		{
			name:        "Empty hub",
			setupTopics: []string{},
			description: "Should return empty list for hub with no topics",
		},
		{
			name:        "Single topic",
			setupTopics: []string{"topic1"},
			description: "Should return single topic",
		},
		{
			name:        "Multiple topics",
			setupTopics: []string{"topic1", "topic2", "topic3"},
			description: "Should return all topics",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hub := NewHub()

			// Setup topics
			for _, topicName := range tt.setupTopics {
				hub.CreateTopic(topicName)
			}

			topics := hub.ListTopics()

			if len(topics) != len(tt.setupTopics) {
				t.Errorf("ListTopics() returned %d topics, want %d", len(topics), len(tt.setupTopics))
			}

			// Verify all expected topics are present
			topicMap := make(map[string]bool)
			for _, topic := range topics {
				topicMap[topic.Name] = true
			}

			for _, expectedTopic := range tt.setupTopics {
				if !topicMap[expectedTopic] {
					t.Errorf("ListTopics() missing topic %s", expectedTopic)
				}
			}
		})
	}
}

func TestHub_GetHealth(t *testing.T) {
	hub := NewHub()

	// Add some topics and mock subscribers
	hub.CreateTopic("topic1")
	hub.CreateTopic("topic2")

	// Mock some subscribers
	hub.mu.Lock()
	mockSubscriber1 := &models.Subscriber{ID: "sub1", Topics: make(map[string]bool)}
	mockSubscriber2 := &models.Subscriber{ID: "sub2", Topics: make(map[string]bool)}
	hub.subscribers["sub1"] = mockSubscriber1
	hub.subscribers["sub2"] = mockSubscriber2
	hub.mu.Unlock()

	health := hub.GetHealth()

	if health.Topics != 2 {
		t.Errorf("GetHealth() Topics = %v, want %v", health.Topics, 2)
	}

	if health.Subscribers != 2 {
		t.Errorf("GetHealth() Subscribers = %v, want %v", health.Subscribers, 2)
	}

	// Uptime might be 0 in fast tests, so just check it's not negative
	if health.UptimeSec < 0 {
		t.Errorf("GetHealth() UptimeSec = %v, should be >= 0", health.UptimeSec)
	}
}

func TestHub_GetStats(t *testing.T) {
	hub := NewHub()

	// Create topics and publish messages
	hub.CreateTopic("topic1")
	hub.CreateTopic("topic2")

	// Mock publishing messages by directly manipulating message count
	hub.mu.Lock()
	hub.topics["topic1"].MessageCount = 5
	hub.topics["topic2"].MessageCount = 3

	// Add mock subscribers
	mockSub := &models.Subscriber{ID: "sub1", Topics: make(map[string]bool)}
	hub.topics["topic1"].Subscribers["sub1"] = mockSub
	hub.mu.Unlock()

	stats := hub.GetStats()

	if len(stats.Topics) != 2 {
		t.Errorf("GetStats() returned %d topics, want 2", len(stats.Topics))
	}

	topic1Stats := stats.Topics["topic1"]
	if topic1Stats.Messages != 5 {
		t.Errorf("GetStats() topic1 Messages = %v, want 5", topic1Stats.Messages)
	}

	if topic1Stats.Subscribers != 1 {
		t.Errorf("GetStats() topic1 Subscribers = %v, want 1", topic1Stats.Subscribers)
	}

	topic2Stats := stats.Topics["topic2"]
	if topic2Stats.Messages != 3 {
		t.Errorf("GetStats() topic2 Messages = %v, want 3", topic2Stats.Messages)
	}

	if topic2Stats.Subscribers != 0 {
		t.Errorf("GetStats() topic2 Subscribers = %v, want 0", topic2Stats.Subscribers)
	}
}

func TestHub_Subscribe(t *testing.T) {
	tests := []struct {
		name         string
		setupTopic   bool
		topicName    string
		subscriberID string
		lastN        int
		wantError    bool
		description  string
	}{
		{
			name:         "Subscribe to existing topic",
			setupTopic:   true,
			topicName:    "test-topic",
			subscriberID: "sub1",
			lastN:        0,
			wantError:    false,
			description:  "Should successfully subscribe to existing topic",
		},
		{
			name:         "Subscribe to non-existent topic",
			setupTopic:   false,
			topicName:    "missing-topic",
			subscriberID: "sub1",
			lastN:        0,
			wantError:    true,
			description:  "Should fail when subscribing to non-existent topic",
		},
		{
			name:         "Subscribe with replay",
			setupTopic:   true,
			topicName:    "test-topic",
			subscriberID: "sub2",
			lastN:        5,
			wantError:    false,
			description:  "Should subscribe with message replay",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hub := NewHub()

			if tt.setupTopic {
				hub.CreateTopic(tt.topicName)
			}

			// Create mock subscriber with a buffered channel to capture messages
			// For hub tests, we don't need a real WebSocket connection
			// Create subscriber with nil connection - Hub methods don't use Conn directly
			subscriber := &models.Subscriber{
				ID:     tt.subscriberID,
				Conn:   nil, // Hub methods don't directly use Conn
				Queue:  make(chan *models.Message, MaxQueueSize),
				Topics: make(map[string]bool),
			}

			hub.mu.Lock()
			hub.subscribers[tt.subscriberID] = subscriber
			hub.mu.Unlock()

			hub.Subscribe(subscriber, tt.topicName, tt.lastN, "test-request")

			// Check if subscriber was added to topic
			hub.mu.RLock()
			topic, topicExists := hub.topics[tt.topicName]
			hub.mu.RUnlock()

			if !tt.wantError && topicExists {
				if _, subscribed := topic.Subscribers[tt.subscriberID]; !subscribed {
					t.Errorf("Subscriber %s was not added to topic %s", tt.subscriberID, tt.topicName)
				}

				if !subscriber.Topics[tt.topicName] {
					t.Errorf("Topic %s was not added to subscriber %s", tt.topicName, tt.subscriberID)
				}
			}

			// For hub tests, we verify subscription by checking hub state
			// rather than checking messages sent to WebSocket connection
			if !tt.wantError {
				// Verify subscriber was added to topic
				hub.mu.RLock()
				topic, topicExists := hub.topics[tt.topicName]
				if topicExists {
					_, subscribed := topic.Subscribers[tt.subscriberID]
					if !subscribed {
						t.Errorf("Subscriber %s was not added to topic %s", tt.subscriberID, tt.topicName)
					}
				}
				hub.mu.RUnlock()
			}
		})
	}
}

func TestHub_Publish(t *testing.T) {
	tests := []struct {
		name            string
		setupTopic      bool
		topicName       string
		messageID       string
		payload         interface{}
		subscriberCount int
		description     string
	}{
		{
			name:            "Publish to existing topic with subscribers",
			setupTopic:      true,
			topicName:       "test-topic",
			messageID:       uuid.New().String(),
			payload:         "test message",
			subscriberCount: 2,
			description:     "Should publish message to all subscribers",
		},
		{
			name:            "Publish to existing topic without subscribers",
			setupTopic:      true,
			topicName:       "empty-topic",
			messageID:       uuid.New().String(),
			payload:         "test message",
			subscriberCount: 0,
			description:     "Should publish message even without subscribers",
		},
		{
			name:            "Publish to non-existent topic",
			setupTopic:      false,
			topicName:       "missing-topic",
			messageID:       uuid.New().String(),
			payload:         "test message",
			subscriberCount: 0,
			description:     "Should fail when publishing to non-existent topic",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hub := NewHub()

			if tt.setupTopic {
				hub.CreateTopic(tt.topicName)
			}

			// Add mock subscribers
			subscribers := make([]*models.Subscriber, tt.subscriberCount)
			for i := 0; i < tt.subscriberCount; i++ {
				subscriber := &models.Subscriber{
					ID:     "sub" + string(rune(i)),
					Conn:   nil, // Hub tests don't need real connections
					Queue:  make(chan *models.Message, MaxQueueSize),
					Topics: make(map[string]bool),
				}
				subscribers[i] = subscriber

				if tt.setupTopic {
					hub.mu.Lock()
					hub.topics[tt.topicName].Subscribers[subscriber.ID] = subscriber
					hub.mu.Unlock()
					subscriber.Topics[tt.topicName] = true
				}
			}

			// Create publish message
			publishMsg := &models.PublishMessage{
				ID:      tt.messageID,
				Payload: tt.payload,
			}

			// Test publishing without WebSocket connection (for hub functionality)
			hub.Publish(tt.topicName, publishMsg, "test-request", nil)

			if tt.setupTopic {
				// Verify message was added to topic history
				hub.mu.RLock()
				topic := hub.topics[tt.topicName]
				messageCount := len(topic.Messages)
				hub.mu.RUnlock()

				if messageCount != 1 {
					t.Errorf("Expected 1 message in topic history, got %d", messageCount)
				}

				// Verify subscribers received the message
				for i, subscriber := range subscribers {
					select {
					case msg := <-subscriber.Queue:
						if msg.ID != tt.messageID {
							t.Errorf("Subscriber %d received message ID %s, want %s", i, msg.ID, tt.messageID)
						}
						if msg.Topic != tt.topicName {
							t.Errorf("Subscriber %d received message for topic %s, want %s", i, msg.Topic, tt.topicName)
						}
					case <-time.After(100 * time.Millisecond):
						t.Errorf("Subscriber %d did not receive message within timeout", i)
					}
				}

				// For hub tests, we verify the message count instead of WebSocket messages
				// (WebSocket message verification is done in websocket_test.go)
			}
		})
	}
}

func TestHub_Concurrency(t *testing.T) {
	hub := NewHub()
	topicName := "concurrent-topic"
	hub.CreateTopic(topicName)

	const numGoroutines = 10
	const messagesPerGoroutine = 10

	var wg sync.WaitGroup

	// Concurrent publishers
	wg.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go func(publisherID int) {
			defer wg.Done()

			for j := 0; j < messagesPerGoroutine; j++ {
				publishMsg := &models.PublishMessage{
					ID:      uuid.New().String(),
					Payload: map[string]interface{}{"publisher": publisherID, "message": j},
				}

				hub.Publish(topicName, publishMsg, "concurrent-test", nil)
			}
		}(i)
	}

	// Concurrent subscribers
	subscribers := make([]*models.Subscriber, numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		subscriber := &models.Subscriber{
			ID:     "concurrent-sub-" + string(rune(i)),
			Conn:   nil, // Hub tests don't need real connections
			Queue:  make(chan *models.Message, MaxQueueSize),
			Topics: make(map[string]bool),
		}
		subscribers[i] = subscriber

		// Manually add to hub for testing
		hub.mu.Lock()
		hub.subscribers[subscriber.ID] = subscriber
		hub.mu.Unlock()
		hub.Subscribe(subscriber, topicName, 0, "concurrent-subscribe")
	}

	wg.Wait()

	// Verify final state
	hub.mu.RLock()
	topic := hub.topics[topicName]
	totalMessages := topic.MessageCount
	subscriberCount := len(topic.Subscribers)
	hub.mu.RUnlock()

	expectedMessages := int64(numGoroutines * messagesPerGoroutine)
	if totalMessages != expectedMessages {
		t.Errorf("Expected %d total messages, got %d", expectedMessages, totalMessages)
	}

	if subscriberCount != numGoroutines {
		t.Errorf("Expected %d subscribers, got %d", numGoroutines, subscriberCount)
	}
}

// MockWebSocketConn is moved to websocket_test.go where it's actually used
