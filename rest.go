package main

import (
	"encoding/json"
	"net/http"
	"strings"

	"plivo-pubsub/hubs"
	"plivo-pubsub/models"

	"github.com/gorilla/mux"
)

type RESTHandler struct {
	hub *hubs.Hub
}

func NewRESTHandler(hub *hubs.Hub) *RESTHandler {
	return &RESTHandler{hub: hub}
}

func (rh *RESTHandler) SetupRoutes(router *mux.Router) {
	// Topic management
	router.HandleFunc("/topics", rh.createTopic).Methods("POST")
	router.HandleFunc("/topics/{name}", rh.deleteTopic).Methods("DELETE")
	router.HandleFunc("/topics", rh.listTopics).Methods("GET")

	// Observability
	router.HandleFunc("/health", rh.getHealth).Methods("GET")
	router.HandleFunc("/stats", rh.getStats).Methods("GET")
}

func (rh *RESTHandler) createTopic(w http.ResponseWriter, r *http.Request) {
	var req models.CreateTopicRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		rh.sendError(w, http.StatusBadRequest, "Invalid JSON")
		return
	}

	if req.Name == "" {
		rh.sendError(w, http.StatusBadRequest, "Topic name is required")
		return
	}

	// Validate topic name
	if !isValidTopicName(req.Name) {
		rh.sendError(w, http.StatusBadRequest, "Invalid topic name")
		return
	}

	err := rh.hub.CreateTopic(req.Name)
	if err != nil {
		if pubsubErr, ok := err.(*models.PubSubError); ok {
			if pubsubErr.Code == models.ErrBadRequest {
				rh.sendError(w, http.StatusConflict, pubsubErr.Message)
				return
			}
		}
		rh.sendError(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	response := models.CreateTopicResponse{
		Status: "created",
		Topic:  req.Name,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(response)
}

func (rh *RESTHandler) deleteTopic(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	topicName := vars["name"]

	if topicName == "" {
		rh.sendError(w, http.StatusBadRequest, "Topic name is required")
		return
	}

	err := rh.hub.DeleteTopic(topicName)
	if err != nil {
		if pubsubErr, ok := err.(*models.PubSubError); ok {
			if pubsubErr.Code == models.ErrTopicNotFound {
				rh.sendError(w, http.StatusNotFound, pubsubErr.Message)
				return
			}
		}
		rh.sendError(w, http.StatusInternalServerError, "Internal server error")
		return
	}

	response := models.DeleteTopicResponse{
		Status: "deleted",
		Topic:  topicName,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (rh *RESTHandler) listTopics(w http.ResponseWriter, r *http.Request) {
	topics := rh.hub.ListTopics()

	response := models.ListTopicsResponse{
		Topics: topics,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (rh *RESTHandler) getHealth(w http.ResponseWriter, r *http.Request) {
	health := rh.hub.GetHealth()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(health)
}

func (rh *RESTHandler) getStats(w http.ResponseWriter, r *http.Request) {
	stats := rh.hub.GetStats()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

func (rh *RESTHandler) sendError(w http.ResponseWriter, statusCode int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)

	errorResponse := map[string]interface{}{
		"error": map[string]string{
			"message": message,
		},
	}
	json.NewEncoder(w).Encode(errorResponse)
}

// isValidTopicName validates topic names
func isValidTopicName(name string) bool {
	if len(name) == 0 || len(name) > 100 {
		return false
	}

	// Topic name should only contain alphanumeric characters, hyphens, underscores
	for _, char := range name {
		if !((char >= 'a' && char <= 'z') ||
			(char >= 'A' && char <= 'Z') ||
			(char >= '0' && char <= '9') ||
			char == '-' || char == '_') {
			return false
		}
	}

	// Should not start or end with special characters
	if strings.HasPrefix(name, "-") || strings.HasPrefix(name, "_") ||
		strings.HasSuffix(name, "-") || strings.HasSuffix(name, "_") {
		return false
	}

	return true
}
