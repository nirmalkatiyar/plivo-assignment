package main

import (
	"log"
	"net/http"
	"time"

	"plivo-pubsub/hubs"
	"plivo-pubsub/models"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:    1024,
	WriteBufferSize:   1024,
	EnableCompression: false, // Fixes "bad opcode 7, bad MASK" error
	CheckOrigin: func(r *http.Request) bool {
		// Allow all origins for simplicity - in production, implement proper CORS
		return true
	},
}

type WebSocketHandler struct {
	hub *hubs.Hub
}

func NewWebSocketHandler(hub *hubs.Hub) *WebSocketHandler {
	return &WebSocketHandler{hub: hub}
}

func (wh *WebSocketHandler) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade failed: %v", err)
		return
	}

	// Add subscriber to hub
	subscriber := wh.hub.AddSubscriber(conn)

	log.Printf("WebSocket connection established for subscriber: %s", subscriber.ID)

	// Use single-threaded approach to avoid protocol errors
	wh.handleConnection(subscriber)
}

// handleConnection manages a single WebSocket connection without separate goroutines
func (wh *WebSocketHandler) handleConnection(subscriber *models.Subscriber) {
	defer func() {
		wh.hub.RemoveSubscriber(subscriber.ID)
		subscriber.Conn.Close()
	}()

	// Set connection parameters
	subscriber.Conn.SetReadLimit(hubs.MaxMessageSize)
	subscriber.Conn.SetReadDeadline(time.Now().Add(hubs.PongTimeout))
	subscriber.Conn.SetPongHandler(func(string) error {
		subscriber.Conn.SetReadDeadline(time.Now().Add(hubs.PongTimeout))
		return nil
	})

	// Handle messages synchronously to avoid protocol errors
	for {
		var clientMsg models.ClientMessage
		err := subscriber.Conn.ReadJSON(&clientMsg)
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("WebSocket error for subscriber %s: %v", subscriber.ID, err)
			}
			break
		}

		// Handle the message immediately and send response
		wh.handleClientMessageSync(subscriber, &clientMsg)
	}
}

func (wh *WebSocketHandler) readPump(subscriber *models.Subscriber) {
	defer func() {
		wh.hub.RemoveSubscriber(subscriber.ID)
		subscriber.Conn.Close()
	}()

	subscriber.Conn.SetReadLimit(hubs.MaxMessageSize)
	subscriber.Conn.SetReadDeadline(time.Now().Add(hubs.PongTimeout))
	subscriber.Conn.SetPongHandler(func(string) error {
		subscriber.Conn.SetReadDeadline(time.Now().Add(hubs.PongTimeout))
		return nil
	})

	for {
		var clientMsg models.ClientMessage
		err := subscriber.Conn.ReadJSON(&clientMsg)
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("WebSocket error for subscriber %s: %v", subscriber.ID, err)
			}
			break
		}

		wh.handleClientMessage(subscriber, &clientMsg)
	}
}

func (wh *WebSocketHandler) writePump(subscriber *models.Subscriber) {
	ticker := time.NewTicker(hubs.PingPeriod)
	defer func() {
		ticker.Stop()
		subscriber.Conn.Close()
	}()

	for {
		select {
		case message, ok := <-subscriber.Queue:
			if !ok {
				// The hub closed the channel
				subscriber.Conn.SetWriteDeadline(time.Now().Add(hubs.WriteTimeout))
				subscriber.Conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			// Send event message to subscriber
			eventMsg := models.ServerMessage{
				Type:  models.MsgTypeEvent,
				Topic: message.Topic,
				Message: &models.EventMessage{
					ID:      message.ID,
					Payload: message.Payload,
				},
				Timestamp: message.Timestamp,
			}

			subscriber.Conn.SetWriteDeadline(time.Now().Add(hubs.WriteTimeout))
			if err := subscriber.Conn.WriteJSON(eventMsg); err != nil {
				log.Printf("Error writing event message to subscriber %s: %v", subscriber.ID, err)
				return
			}

		case sysMsg, ok := <-subscriber.SysQueue:
			if !ok {
				return
			}

			subscriber.Conn.SetWriteDeadline(time.Now().Add(hubs.WriteTimeout))
			if err := subscriber.Conn.WriteJSON(sysMsg); err != nil {
				log.Printf("Error writing system message to subscriber %s: %v", subscriber.ID, err)
				return
			}

		case <-ticker.C:
			subscriber.Conn.SetWriteDeadline(time.Now().Add(hubs.WriteTimeout))

			// Send heartbeat ping
			heartbeatMsg := models.ServerMessage{
				Type:      models.MsgTypeInfo,
				Msg:       "ping",
				Timestamp: time.Now(),
			}

			if err := subscriber.Conn.WriteJSON(heartbeatMsg); err != nil {
				log.Printf("Error sending heartbeat to subscriber %s: %v", subscriber.ID, err)
				return
			}
		}
	}
}

// handleClientMessageSync handles messages synchronously to avoid protocol errors
func (wh *WebSocketHandler) handleClientMessageSync(subscriber *models.Subscriber, msg *models.ClientMessage) {
	switch msg.Type {
	case models.MsgTypeSubscribe:
		wh.handleSubscribeSync(subscriber, msg)
	case models.MsgTypeUnsubscribe:
		wh.handleUnsubscribeSync(subscriber, msg)
	case models.MsgTypePublish:
		wh.handlePublishSync(subscriber, msg)
	case models.MsgTypePing:
		wh.handlePingSync(subscriber, msg)
	default:
		wh.sendErrorSync(subscriber, msg.RequestID, models.ErrBadRequest, "Unknown message type")
	}
}

func (wh *WebSocketHandler) handleClientMessage(subscriber *models.Subscriber, msg *models.ClientMessage) {
	switch msg.Type {
	case models.MsgTypeSubscribe:
		wh.handleSubscribe(subscriber, msg)
	case models.MsgTypeUnsubscribe:
		wh.handleUnsubscribe(subscriber, msg)
	case models.MsgTypePublish:
		wh.handlePublish(subscriber, msg)
	case models.MsgTypePing:
		wh.handlePing(subscriber, msg)
	default:
		wh.sendError(subscriber, msg.RequestID, models.ErrBadRequest, "Unknown message type")
	}
}

func (wh *WebSocketHandler) handleSubscribe(subscriber *models.Subscriber, msg *models.ClientMessage) {
	if msg.Topic == "" {
		wh.sendError(subscriber, msg.RequestID, models.ErrBadRequest, "Topic is required for subscribe")
		return
	}

	if msg.ClientID == "" {
		wh.sendError(subscriber, msg.RequestID, models.ErrBadRequest, "Client ID is required for subscribe")
		return
	}

	// Update subscriber ID if provided (for consistency with protocol)
	if msg.ClientID != "" && subscriber.ID != msg.ClientID {
		// Remove old subscriber and create new one with correct ID
		wh.hub.RemoveSubscriber(subscriber.ID)
		subscriber.ID = msg.ClientID
		// The hub will handle re-adding via the subscription process
	}

	wh.hub.Subscribe(subscriber, msg.Topic, msg.LastN, msg.RequestID)
}

func (wh *WebSocketHandler) handleUnsubscribe(subscriber *models.Subscriber, msg *models.ClientMessage) {
	if msg.Topic == "" {
		wh.sendError(subscriber, msg.RequestID, models.ErrBadRequest, "Topic is required for unsubscribe")
		return
	}

	if msg.ClientID == "" {
		wh.sendError(subscriber, msg.RequestID, models.ErrBadRequest, "Client ID is required for unsubscribe")
		return
	}

	wh.hub.Unsubscribe(subscriber, msg.Topic, msg.RequestID)
}

func (wh *WebSocketHandler) handlePublish(subscriber *models.Subscriber, msg *models.ClientMessage) {
	if msg.Topic == "" {
		wh.sendError(subscriber, msg.RequestID, models.ErrBadRequest, "Topic is required for publish")
		return
	}

	if msg.Message == nil {
		wh.sendError(subscriber, msg.RequestID, models.ErrBadRequest, "Message is required for publish")
		return
	}

	if msg.Message.ID == "" {
		wh.sendError(subscriber, msg.RequestID, models.ErrBadRequest, "Message ID is required")
		return
	}

	// Validate message ID is a valid UUID
	if _, err := uuid.Parse(msg.Message.ID); err != nil {
		wh.sendError(subscriber, msg.RequestID, models.ErrBadRequest, "message.id must be a valid UUID")
		return
	}

	wh.hub.Publish(msg.Topic, msg.Message, msg.RequestID, subscriber.Conn)
}

func (wh *WebSocketHandler) handlePing(subscriber *models.Subscriber, msg *models.ClientMessage) {
	wh.hub.Ping(subscriber, msg.RequestID)
}

// Synchronous handlers for single-threaded WebSocket handling
func (wh *WebSocketHandler) handlePingSync(subscriber *models.Subscriber, msg *models.ClientMessage) {
	pongMsg := models.ServerMessage{
		Type:      models.MsgTypePong,
		RequestID: msg.RequestID,
		Timestamp: time.Now(),
	}
	wh.sendResponseSync(subscriber, &pongMsg)
}

func (wh *WebSocketHandler) handleSubscribeSync(subscriber *models.Subscriber, msg *models.ClientMessage) {
	if msg.Topic == "" {
		wh.sendErrorSync(subscriber, msg.RequestID, models.ErrBadRequest, "Topic is required for subscribe")
		return
	}
	
	if msg.ClientID == "" {
		wh.sendErrorSync(subscriber, msg.RequestID, models.ErrBadRequest, "Client ID is required for subscribe")
		return
	}

	// Update subscriber ID if provided
	if msg.ClientID != "" && subscriber.ID != msg.ClientID {
		subscriber.ID = msg.ClientID
	}

	// Call hub subscribe which will send ack through SysQueue, but we'll send directly
	wh.hub.Subscribe(subscriber, msg.Topic, msg.LastN, msg.RequestID)
	
	// Send immediate ack response
	ackMsg := models.ServerMessage{
		Type:      models.MsgTypeAck,
		RequestID: msg.RequestID,
		Topic:     msg.Topic,
		Status:    "ok",
		Timestamp: time.Now(),
	}
	wh.sendResponseSync(subscriber, &ackMsg)
}

func (wh *WebSocketHandler) handlePublishSync(subscriber *models.Subscriber, msg *models.ClientMessage) {
	if msg.Topic == "" {
		wh.sendErrorSync(subscriber, msg.RequestID, models.ErrBadRequest, "Topic is required for publish")
		return
	}
	
	if msg.Message == nil {
		wh.sendErrorSync(subscriber, msg.RequestID, models.ErrBadRequest, "Message is required for publish")
		return
	}
	
	if msg.Message.ID == "" {
		wh.sendErrorSync(subscriber, msg.RequestID, models.ErrBadRequest, "Message ID is required")
		return
	}

	// Validate UUID
	if _, err := uuid.Parse(msg.Message.ID); err != nil {
		wh.sendErrorSync(subscriber, msg.RequestID, models.ErrBadRequest, "message.id must be a valid UUID")
		return
	}

	wh.hub.Publish(msg.Topic, msg.Message, msg.RequestID, subscriber.Conn)
	
	// Send immediate ack
	ackMsg := models.ServerMessage{
		Type:      models.MsgTypeAck,
		RequestID: msg.RequestID,
		Topic:     msg.Topic,
		Status:    "ok",
		Timestamp: time.Now(),
	}
	wh.sendResponseSync(subscriber, &ackMsg)
}

func (wh *WebSocketHandler) handleUnsubscribeSync(subscriber *models.Subscriber, msg *models.ClientMessage) {
	if msg.Topic == "" {
		wh.sendErrorSync(subscriber, msg.RequestID, models.ErrBadRequest, "Topic is required for unsubscribe")
		return
	}
	
	if msg.ClientID == "" {
		wh.sendErrorSync(subscriber, msg.RequestID, models.ErrBadRequest, "Client ID is required for unsubscribe")
		return
	}

	wh.hub.Unsubscribe(subscriber, msg.Topic, msg.RequestID)
	
	// Send immediate ack
	ackMsg := models.ServerMessage{
		Type:      models.MsgTypeAck,
		RequestID: msg.RequestID,
		Topic:     msg.Topic,
		Status:    "ok",
		Timestamp: time.Now(),
	}
	wh.sendResponseSync(subscriber, &ackMsg)
}

func (wh *WebSocketHandler) sendResponseSync(subscriber *models.Subscriber, msg *models.ServerMessage) {
	subscriber.Conn.SetWriteDeadline(time.Now().Add(hubs.WriteTimeout))
	if err := subscriber.Conn.WriteJSON(msg); err != nil {
		log.Printf("Error sending response to subscriber %s: %v", subscriber.ID, err)
	}
}

func (wh *WebSocketHandler) sendErrorSync(subscriber *models.Subscriber, requestID, code, message string) {
	errorMsg := models.ServerMessage{
		Type:      models.MsgTypeError,
		RequestID: requestID,
		Error: &models.ErrorDetail{
			Code:    code,
			Message: message,
		},
		Timestamp: time.Now(),
	}

	subscriber.Conn.SetWriteDeadline(time.Now().Add(hubs.WriteTimeout))
	if err := subscriber.Conn.WriteJSON(errorMsg); err != nil {
		log.Printf("Error sending error to subscriber %s: %v", subscriber.ID, err)
	}
}

func (wh *WebSocketHandler) sendError(subscriber *models.Subscriber, requestID, code, message string) {
	errorMsg := &models.ServerMessage{
		Type:      models.MsgTypeError,
		RequestID: requestID,
		Error: &models.ErrorDetail{
			Code:    code,
			Message: message,
		},
		Timestamp: time.Now(),
	}

	// Send through system queue to avoid concurrent writes
	select {
	case subscriber.SysQueue <- errorMsg:
		// Error message queued successfully
	default:
		// System queue is full - log the issue
		log.Printf("Failed to send error to subscriber %s: system queue full", subscriber.ID)
	}
}
