package processor

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"
)

type MockAPI struct {
	server     *httptest.Server
	users      map[string]*EnrichResponse
	delay      time.Duration
	rateLimit  int
	requestLog []string
	mu         sync.RWMutex
}

func NewMockAPI() *MockAPI {
	m := &MockAPI{
		users:      make(map[string]*EnrichResponse),
		delay:      0,
		requestLog: make([]string, 0),
	}

	m.AddUser("user_001", "Alice Johnson", "alice@example.com", "New York", 28)
	m.AddUser("user_002", "Bob Smith", "bob@example.com", "Los Angeles", 34)
	m.AddUser("user_003", "Carol Davis", "carol@example.com", "Chicago", 42)
	m.AddUser("user_004", "David Wilson", "david@example.com", "Houston", 25)
	m.AddUser("user_005", "Eva Brown", "eva@example.com", "Phoenix", 31)

	m.server = httptest.NewServer(http.HandlerFunc(m.handler))

	return m
}

func (m *MockAPI) AddUser(userID, name, email, city string, age int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.users[userID] = &EnrichResponse{
		UserID:    userID,
		UserName:  name,
		UserEmail: email,
		UserCity:  city,
		UserAge:   age,
	}
}

func (m *MockAPI) SetDelay(delay time.Duration) {
	m.delay = delay
}

func (m *MockAPI) URL() string {
	return m.server.URL
}

func (m *MockAPI) Close() {
	m.server.Close()
}

func (m *MockAPI) GetRequestCount(userID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	count := 0
	for _, req := range m.requestLog {
		if req == userID {
			count++
		}
	}
	return count
}

func (m *MockAPI) handler(w http.ResponseWriter, r *http.Request) {
	if m.delay > 0 {
		time.Sleep(m.delay)
	}

	path := r.URL.Path
	var userID string
	if n, _ := fmt.Sscanf(path, "/users/%s", &userID); n == 0 {
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]string{"error": "invalid path"})
		return
	}

	m.mu.Lock()
	m.requestLog = append(m.requestLog, userID)
	m.mu.Unlock()

	m.mu.RLock()
	user, exists := m.users[userID]
	m.mu.RUnlock()

	if !exists {
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]string{"error": "user not found"})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(user)
}
