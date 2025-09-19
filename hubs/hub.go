package hubs

import (
	"log"
	"sync"
	"time"

	"plivo-pubsub/models"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	MaxQueueSize   = 100
	MaxMessages    = 100 // Ring buffer size for replay
	WriteTimeout   = 10 * time.Second
	PongTimeout    = 60 * time.Second
	PingPeriod     = 54 * time.Second
	MaxMessageSize = 512 * 1024 // 512KB
)

type Hub struct {
	mu          sync.RWMutex
	topics      map[string]*models.Topic
	subscribers map[string]*models.Subscriber
	startTime   time.Time
	shutdown    chan bool
}

func NewHub() *Hub {
	return &Hub{
		topics:      make(map[string]*models.Topic),
		subscribers: make(map[string]*models.Subscriber),
		startTime:   time.Now(),
		shutdown:    make(chan bool),
	}
}

func (h *Hub) CreateTopic(name string) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	if _, exists := h.topics[name]; exists {
		return &models.PubSubError{Code: models.ErrBadRequest, Message: "Topic already exists"}
	}

	h.topics[name] = &models.Topic{
		Name:         name,
		Subscribers:  make(map[string]*models.Subscriber),
		Messages:     make([]*models.Message, 0, MaxMessages),
		MaxMessages:  MaxMessages,
		MessageCount: 0,
	}

	log.Printf("Created topic: %s", name)
	return nil
}

func (h *Hub) DeleteTopic(name string) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	topic, exists := h.topics[name]
	if !exists {
		return &models.PubSubError{Code: models.ErrTopicNotFound, Message: "Topic not found"}
	}

	// Unsubscribe all subscribers and notify them
	for _, subscriber := range topic.Subscribers {
		h.unsubscribeFromTopic(subscriber, name, false)
		// Send topic deleted notification
		msg := models.ServerMessage{
			Type:      models.MsgTypeInfo,
			Topic:     name,
			Msg:       "topic_deleted",
			Timestamp: time.Now(),
		}
		h.sendToSubscriber(subscriber, &msg)
	}

	delete(h.topics, name)
	log.Printf("Deleted topic: %s", name)
	return nil
}

func (h *Hub) ListTopics() []models.TopicInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()

	topics := make([]models.TopicInfo, 0, len(h.topics))
	for name, topic := range h.topics {
		topics = append(topics, models.TopicInfo{
			Name:        name,
			Subscribers: len(topic.Subscribers),
		})
	}
	return topics
}

func (h *Hub) GetHealth() models.HealthResponse {
	h.mu.RLock()
	defer h.mu.RUnlock()

	totalSubscribers := len(h.subscribers)
	uptime := time.Since(h.startTime).Seconds()

	return models.HealthResponse{
		UptimeSec:   int64(uptime),
		Topics:      len(h.topics),
		Subscribers: totalSubscribers,
	}
}

func (h *Hub) GetStats() models.StatsResponse {
	h.mu.RLock()
	defer h.mu.RUnlock()

	stats := models.StatsResponse{
		Topics: make(map[string]models.TopicStats),
	}

	for name, topic := range h.topics {
		stats.Topics[name] = models.TopicStats{
			Messages:    topic.MessageCount,
			Subscribers: len(topic.Subscribers),
		}
	}

	return stats
}

func (h *Hub) Subscribe(subscriber *models.Subscriber, topicName string, lastN int, requestID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Check if topic exists
	topic, exists := h.topics[topicName]
	if !exists {
		msg := models.ServerMessage{
			Type:      models.MsgTypeError,
			RequestID: requestID,
			Error: &models.ErrorDetail{
				Code:    models.ErrTopicNotFound,
				Message: "Topic not found",
			},
			Timestamp: time.Now(),
		}
		h.sendToSubscriber(subscriber, &msg)
		return
	}

	// Add subscriber to topic
	topic.Subscribers[subscriber.ID] = subscriber
	subscriber.Topics[topicName] = true

	// Send acknowledgment
	ackMsg := models.ServerMessage{
		Type:      models.MsgTypeAck,
		RequestID: requestID,
		Topic:     topicName,
		Status:    "ok",
		Timestamp: time.Now(),
	}
	h.sendToSubscriber(subscriber, &ackMsg)

	// Send replay messages if requested
	if lastN > 0 {
		h.sendReplayMessages(subscriber, topic, lastN)
	}

	log.Printf("Subscriber %s subscribed to topic %s", subscriber.ID, topicName)
}

func (h *Hub) Unsubscribe(subscriber *models.Subscriber, topicName string, requestID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.unsubscribeFromTopic(subscriber, topicName, true) {
		// Send acknowledgment
		ackMsg := models.ServerMessage{
			Type:      models.MsgTypeAck,
			RequestID: requestID,
			Topic:     topicName,
			Status:    "ok",
			Timestamp: time.Now(),
		}
		h.sendToSubscriber(subscriber, &ackMsg)
		log.Printf("Subscriber %s unsubscribed from topic %s", subscriber.ID, topicName)
	} else {
		// Topic not found or not subscribed
		msg := models.ServerMessage{
			Type:      models.MsgTypeError,
			RequestID: requestID,
			Error: &models.ErrorDetail{
				Code:    models.ErrTopicNotFound,
				Message: "Topic not found or not subscribed",
			},
			Timestamp: time.Now(),
		}
		h.sendToSubscriber(subscriber, &msg)
	}
}

func (h *Hub) unsubscribeFromTopic(subscriber *models.Subscriber, topicName string, checkExists bool) bool {
	topic, exists := h.topics[topicName]
	if !exists && checkExists {
		return false
	}
	if exists {
		delete(topic.Subscribers, subscriber.ID)
	}
	delete(subscriber.Topics, topicName)
	return true
}

func (h *Hub) Publish(topicName string, publishMsg *models.PublishMessage, requestID string, publisherConn *websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()

	topic, exists := h.topics[topicName]
	if !exists {
		msg := models.ServerMessage{
			Type:      models.MsgTypeError,
			RequestID: requestID,
			Error: &models.ErrorDetail{
				Code:    models.ErrTopicNotFound,
				Message: "Topic not found",
			},
			Timestamp: time.Now(),
		}
		if publisherConn != nil {
			h.sendToConnection(publisherConn, &msg)
		}
		return
	}

	// Create message
	message := &models.Message{
		ID:        publishMsg.ID,
		Payload:   publishMsg.Payload,
		Timestamp: time.Now(),
		Topic:     topicName,
	}

	// Add to topic's message history (ring buffer)
	if len(topic.Messages) >= topic.MaxMessages {
		// Remove oldest message
		copy(topic.Messages, topic.Messages[1:])
		topic.Messages[len(topic.Messages)-1] = message
	} else {
		topic.Messages = append(topic.Messages, message)
	}
	topic.MessageCount++

	// Send acknowledgment to publisher
	if publisherConn != nil {
		ackMsg := models.ServerMessage{
			Type:      models.MsgTypeAck,
			RequestID: requestID,
			Topic:     topicName,
			Status:    "ok",
			Timestamp: time.Now(),
		}
		h.sendToConnection(publisherConn, &ackMsg)
	}

	// Fan out to all subscribers
	_ = models.ServerMessage{
		Type:  models.MsgTypeEvent,
		Topic: topicName,
		Message: &models.EventMessage{
			ID:      message.ID,
			Payload: message.Payload,
		},
		Timestamp: message.Timestamp,
	}

	for _, subscriber := range topic.Subscribers {
		// Check if subscriber still exists (avoid race condition)
		if _, exists := h.subscribers[subscriber.ID]; !exists {
			continue
		}

		select {
		case subscriber.Queue <- message:
			// Message queued successfully
		default:
			// Queue is full - handle backpressure
			log.Printf("Subscriber %s queue full, implementing backpressure", subscriber.ID)
			h.handleSlowConsumer(subscriber)
		}
	}

	log.Printf("Published message %s to topic %s (%d subscribers)", publishMsg.ID, topicName, len(topic.Subscribers))
}

func (h *Hub) sendReplayMessages(subscriber *models.Subscriber, topic *models.Topic, lastN int) {
	messagesLen := len(topic.Messages)
	if messagesLen == 0 {
		return
	}

	start := messagesLen - lastN
	if start < 0 {
		start = 0
	}

	for i := start; i < messagesLen; i++ {
		message := topic.Messages[i]
		eventMsg := models.ServerMessage{
			Type:  models.MsgTypeEvent,
			Topic: topic.Name,
			Message: &models.EventMessage{
				ID:      message.ID,
				Payload: message.Payload,
			},
			Timestamp: message.Timestamp,
		}
		h.sendToSubscriber(subscriber, &eventMsg)
	}
}

func (h *Hub) handleSlowConsumer(subscriber *models.Subscriber) {
	// Drop oldest message and send error
	select {
	case <-subscriber.Queue:
		// Dropped oldest message
	default:
		// Queue is still full, disconnect subscriber
		errorMsg := models.ServerMessage{
			Type: models.MsgTypeError,
			Error: &models.ErrorDetail{
				Code:    models.ErrSlowConsumer,
				Message: "Subscriber queue overflow",
			},
			Timestamp: time.Now(),
		}
		h.sendToSubscriber(subscriber, &errorMsg)
		h.RemoveSubscriber(subscriber.ID)
	}
}

func (h *Hub) AddSubscriber(conn *websocket.Conn) *models.Subscriber {
	h.mu.Lock()
	defer h.mu.Unlock()

	subscriber := &models.Subscriber{
		ID:       uuid.New().String(),
		Conn:     conn,
		Queue:    make(chan *models.Message, MaxQueueSize),
		SysQueue: make(chan *models.ServerMessage, 10),
		Topics:   make(map[string]bool),
		WriteMux: sync.Mutex{},
	}

	h.subscribers[subscriber.ID] = subscriber
	log.Printf("Added subscriber: %s", subscriber.ID)
	return subscriber
}

func (h *Hub) RemoveSubscriber(subscriberID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	subscriber, exists := h.subscribers[subscriberID]
	if !exists {
		return
	}

	// Unsubscribe from all topics
	for topicName := range subscriber.Topics {
		h.unsubscribeFromTopic(subscriber, topicName, false)
	}

	// Remove from subscribers map first to prevent further sends
	delete(h.subscribers, subscriberID)

	// Close both queues safely
	go func() {
		time.Sleep(10 * time.Millisecond) // Small delay to allow pending sends
		close(subscriber.Queue)
		close(subscriber.SysQueue)
	}()

	log.Printf("Removed subscriber: %s", subscriberID)
}

func (h *Hub) sendToSubscriber(subscriber *models.Subscriber, msg *models.ServerMessage) {
	if subscriber.Conn == nil {
		return
	}

	// Check if subscriber still exists in hub (not removed)
	h.mu.RLock()
	_, exists := h.subscribers[subscriber.ID]
	h.mu.RUnlock()

	if !exists {
		// Subscriber was removed, don't send
		return
	}

	// Safely send system messages through dedicated system queue
	defer func() {
		if r := recover(); r != nil {
			log.Printf("Recovered from panic sending to subscriber %s: %v", subscriber.ID, r)
		}
	}()

	select {
	case subscriber.SysQueue <- msg:
		// System message queued successfully
	default:
		// System queue is full - log and drop
		log.Printf("Subscriber %s system queue full", subscriber.ID)
	}
}

func (h *Hub) sendToConnection(conn *websocket.Conn, msg *models.ServerMessage) {
	if conn == nil {
		// Skip sending if connection is nil (e.g., in tests)
		return
	}

	// Find the subscriber for this connection and use their SysQueue
	h.mu.RLock()
	var targetSubscriber *models.Subscriber
	for _, subscriber := range h.subscribers {
		if subscriber.Conn == conn {
			targetSubscriber = subscriber
			break
		}
	}
	h.mu.RUnlock()

	if targetSubscriber != nil {
		// Send through system queue to avoid concurrent writes
		select {
		case targetSubscriber.SysQueue <- msg:
			// Message queued successfully
		default:
			log.Printf("Failed to send message to connection: subscriber system queue full")
		}
	} else {
		// Direct write for cases where subscriber is not found (should be rare)
		conn.SetWriteDeadline(time.Now().Add(WriteTimeout))
		if err := conn.WriteJSON(msg); err != nil {
			log.Printf("Error sending message directly: %v", err)
		}
	}
}

func (h *Hub) Ping(subscriber *models.Subscriber, requestID string) {
	pongMsg := models.ServerMessage{
		Type:      models.MsgTypePong,
		RequestID: requestID,
		Timestamp: time.Now(),
	}
	h.sendToSubscriber(subscriber, &pongMsg)
}

func (h *Hub) Shutdown() {
	close(h.shutdown)

	h.mu.Lock()
	defer h.mu.Unlock()

	// Close all subscriber connections
	for _, subscriber := range h.subscribers {
		subscriber.Conn.Close()
	}

	log.Println("Hub shutdown complete")
}

// AddSubscriberForTesting adds a subscriber directly for testing purposes
func (h *Hub) AddSubscriberForTesting(id string, subscriber *models.Subscriber) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.subscribers[id] = subscriber
}
