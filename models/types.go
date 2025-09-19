package models

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Client message types
type ClientMessage struct {
	Type      string          `json:"type"`
	Topic     string          `json:"topic,omitempty"`
	Message   *PublishMessage `json:"message,omitempty"`
	ClientID  string          `json:"client_id,omitempty"`
	LastN     int             `json:"last_n,omitempty"`
	RequestID string          `json:"request_id,omitempty"`
}

type PublishMessage struct {
	ID      string      `json:"id"`
	Payload interface{} `json:"payload"`
}

// Server message types
type ServerMessage struct {
	Type      string        `json:"type"`
	RequestID string        `json:"request_id,omitempty"`
	Topic     string        `json:"topic,omitempty"`
	Message   *EventMessage `json:"message,omitempty"`
	Error     *ErrorDetail  `json:"error,omitempty"`
	Status    string        `json:"status,omitempty"`
	Msg       string        `json:"msg,omitempty"`
	Timestamp time.Time     `json:"ts,omitempty"`
}

type EventMessage struct {
	ID      string      `json:"id"`
	Payload interface{} `json:"payload"`
}

type ErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Internal data structures
type Message struct {
	ID        string      `json:"id"`
	Payload   interface{} `json:"payload"`
	Timestamp time.Time   `json:"timestamp"`
	Topic     string      `json:"topic"`
}

type Subscriber struct {
	ID       string
	Conn     *websocket.Conn
	Queue    chan *Message
	SysQueue chan *ServerMessage // Channel for system messages (acks, errors, pongs)
	Topics   map[string]bool
	WriteMux sync.Mutex // Mutex to synchronize WebSocket writes
}

type Topic struct {
	Name         string
	Subscribers  map[string]*Subscriber
	Messages     []*Message // Ring buffer for replay
	MaxMessages  int
	MessageCount int64
}

// REST API types
type CreateTopicRequest struct {
	Name string `json:"name"`
}

type CreateTopicResponse struct {
	Status string `json:"status"`
	Topic  string `json:"topic"`
}

type DeleteTopicResponse struct {
	Status string `json:"status"`
	Topic  string `json:"topic"`
}

type TopicInfo struct {
	Name        string `json:"name"`
	Subscribers int    `json:"subscribers"`
}

type ListTopicsResponse struct {
	Topics []TopicInfo `json:"topics"`
}

type HealthResponse struct {
	UptimeSec   int64 `json:"uptime_sec"`
	Topics      int   `json:"topics"`
	Subscribers int   `json:"subscribers"`
}

type TopicStats struct {
	Messages    int64 `json:"messages"`
	Subscribers int   `json:"subscribers"`
}

type StatsResponse struct {
	Topics map[string]TopicStats `json:"topics"`
}

// Error codes
const (
	ErrBadRequest    = "BAD_REQUEST"
	ErrTopicNotFound = "TOPIC_NOT_FOUND"
	ErrSlowConsumer  = "SLOW_CONSUMER"
	ErrUnauthorized  = "UNAUTHORIZED"
	ErrInternal      = "INTERNAL"
)

type PubSubError struct {
	Code    string
	Message string
}

func (e *PubSubError) Error() string {
	return e.Message
}

// Message types
const (
	MsgTypeSubscribe   = "subscribe"
	MsgTypeUnsubscribe = "unsubscribe"
	MsgTypePublish     = "publish"
	MsgTypePing        = "ping"
	MsgTypeAck         = "ack"
	MsgTypeEvent       = "event"
	MsgTypeError       = "error"
	MsgTypePong        = "pong"
	MsgTypeInfo        = "info"
)
