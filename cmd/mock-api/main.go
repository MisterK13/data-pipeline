package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"
)

type User struct {
	UserID    string `json:"user_id"`
	UserName  string `json:"user_name"`
	UserEmail string `json:"user_email"`
	UserCity  string `json:"user_city"`
	UserAge   int    `json:"user_age"`
}

var (
	users = map[string]*User{
		"user_001": {
			UserID:    "user_001",
			UserName:  "Alice Johnson",
			UserEmail: "alice@example.com",
			UserCity:  "New York",
			UserAge:   28,
		},
		"user_002": {
			UserID:    "user_002",
			UserName:  "Bob Smith",
			UserEmail: "bob@example.com",
			UserCity:  "Los Angeles",
			UserAge:   34,
		},
		"user_003": {
			UserID:    "user_003",
			UserName:  "Carol Davis",
			UserEmail: "carol@example.com",
			UserCity:  "Chicago",
			UserAge:   42,
		},
		"user_004": {
			UserID:    "user_004",
			UserName:  "David Wilson",
			UserEmail: "david@example.com",
			UserCity:  "Houston",
			UserAge:   25,
		},
	}
	mu     sync.RWMutex
	reqLog []string
)

func main() {
	http.HandleFunc("/users/", userHandler)
	http.HandleFunc("/stats", statsHandler)
	http.HandleFunc("/health", healthHandler)

	port := ":8080"
	fmt.Printf("Mock API сервер запущен на http://localhost%s\n", port)
	fmt.Println("   Доступные пользователи:")
	mu.RLock()
	for id, user := range users {
		fmt.Printf("   - %s: %s (%s)\n", id, user.UserName, user.UserEmail)
	}
	mu.RUnlock()
	fmt.Println("\n   Эндпоинты:")
	fmt.Println("   GET /users/{id} - получить данные пользователя")
	fmt.Println("   GET /stats - статистика запросов")
	fmt.Println("   GET /health - проверка состояния")

	if err := http.ListenAndServe(port, nil); err != nil {
		log.Fatal(err)
	}
}

func userHandler(w http.ResponseWriter, r *http.Request) {
	userID := r.URL.Path[len("/users/"):]

	if userID == "" {
		http.Error(w, "User ID required", http.StatusBadRequest)
		return
	}

	mu.Lock()
	reqLog = append(reqLog, fmt.Sprintf("%s - %s", time.Now().Format("15:04:05"), userID))
	mu.Unlock()

	time.Sleep(10 * time.Millisecond)

	mu.RLock()
	user, exists := users[userID]
	mu.RUnlock()

	if !exists {
		http.Error(w, "User not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(user)
}

func statsHandler(w http.ResponseWriter, r *http.Request) {
	mu.RLock()
	defer mu.RUnlock()

	stats := map[string]interface{}{
		"total_requests": len(reqLog),
		"requests":       reqLog,
		"users_cached":   len(users),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}
