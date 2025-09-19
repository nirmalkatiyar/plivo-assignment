# Plivo Pub/Sub API Testing Guide

## Starting the Server

First, start the server:
```bash
# Option 1: Run directly
go run .

# Option 2: Run with custom port
go run . -addr :9090

# Option 3: Using Docker
docker-compose up --build

# Option 4: Using built binary
go build -o plivo-pubsub .
./plivo-pubsub
```

The server will start on `http://localhost:8080` by default.

## REST API Testing with cURL

### 1. Health Check
```bash
curl -X GET "http://localhost:8080/health" \
  -H "Content-Type: application/json" | jq
```

**Expected Response:**
```json
{
  "uptime_sec": 123,
  "topics": 0,
  "subscribers": 0
}
```

### 2. Create Topics
```bash
# Create first topic
curl -X POST "http://localhost:8080/topics" \
  -H "Content-Type: application/json" \
  -d '{"name": "orders"}' | jq

# Create second topic
curl -X POST "http://localhost:8080/topics" \
  -H "Content-Type: application/json" \
  -d '{"name": "notifications"}' | jq

# Create topic with underscores and numbers
curl -X POST "http://localhost:8080/topics" \
  -H "Content-Type: application/json" \
  -d '{"name": "user_events_v2"}' | jq
```

**Expected Response:**
```json
{
  "status": "created",
  "topic": "orders"
}
```

### 3. List Topics
```bash
curl -X GET "http://localhost:8080/topics" \
  -H "Content-Type: application/json" | jq
```

**Expected Response:**
```json
{
  "topics": [
    {
      "name": "orders",
      "subscribers": 0
    },
    {
      "name": "notifications", 
      "subscribers": 0
    }
  ]
}
```

### 4. Get Statistics
```bash
curl -X GET "http://localhost:8080/stats" \
  -H "Content-Type: application/json" | jq
```

**Expected Response:**
```json
{
  "topics": {
    "orders": {
      "messages": 0,
      "subscribers": 0
    },
    "notifications": {
      "messages": 0,
      "subscribers": 0
    }
  }
}
```

### 5. Delete Topic
```bash
curl -X DELETE "http://localhost:8080/topics/notifications" \
  -H "Content-Type: application/json" | jq
```

**Expected Response:**
```json
{
  "status": "deleted",
  "topic": "notifications"
}
```

### 6. Error Cases

**Try to create duplicate topic:**
```bash
curl -X POST "http://localhost:8080/topics" \
  -H "Content-Type: application/json" \
  -d '{"name": "orders"}' | jq
```

**Try to delete non-existent topic:**
```bash
curl -X DELETE "http://localhost:8080/topics/nonexistent" \
  -H "Content-Type: application/json" | jq
```

**Try to create topic with invalid name:**
```bash
curl -X POST "http://localhost:8080/topics" \
  -H "Content-Type: application/json" \
  -d '{"name": "invalid@topic#name"}' | jq
```

**Try to create topic with empty name:**
```bash
curl -X POST "http://localhost:8080/topics" \
  -H "Content-Type: application/json" \
  -d '{"name": ""}' | jq
```

## Complete Testing Workflow

Here's a complete workflow to test the API:

```bash
#!/bin/bash
# Complete API Test Script

echo "=== Plivo Pub/Sub API Testing ==="
BASE_URL="http://localhost:8080"

echo -e "\n1. Health Check:"
curl -s -X GET "$BASE_URL/health" | jq

echo -e "\n2. Initial Stats (should be empty):"
curl -s -X GET "$BASE_URL/stats" | jq

echo -e "\n3. List Topics (should be empty):"
curl -s -X GET "$BASE_URL/topics" | jq

echo -e "\n4. Create Topics:"
curl -s -X POST "$BASE_URL/topics" -H "Content-Type: application/json" -d '{"name": "orders"}' | jq
curl -s -X POST "$BASE_URL/topics" -H "Content-Type: application/json" -d '{"name": "payments"}' | jq
curl -s -X POST "$BASE_URL/topics" -H "Content-Type: application/json" -d '{"name": "user_notifications"}' | jq

echo -e "\n5. List Topics (should show 3 topics):"
curl -s -X GET "$BASE_URL/topics" | jq

echo -e "\n6. Updated Stats:"
curl -s -X GET "$BASE_URL/stats" | jq

echo -e "\n7. Delete a Topic:"
curl -s -X DELETE "$BASE_URL/topics/payments" | jq

echo -e "\n8. Final Topic List:"
curl -s -X GET "$BASE_URL/topics" | jq

echo -e "\n9. Final Health Check:"
curl -s -X GET "$BASE_URL/health" | jq

echo -e "\n=== Error Testing ==="

echo -e "\n10. Try to create duplicate topic:"
curl -s -X POST "$BASE_URL/topics" -H "Content-Type: application/json" -d '{"name": "orders"}' | jq

echo -e "\n11. Try to delete non-existent topic:"
curl -s -X DELETE "$BASE_URL/topics/nonexistent" | jq

echo -e "\n12. Try invalid topic name:"
curl -s -X POST "$BASE_URL/topics" -H "Content-Type: application/json" -d '{"name": "invalid@name"}' | jq

echo -e "\n=== Testing Complete ==="
```

## WebSocket Testing (Advanced)

For WebSocket testing, you can use tools like `websocat` or the provided HTML client:

### Install websocat (optional)
```bash
# On macOS
brew install websocat

# On Linux
cargo install websocat
```

### WebSocket Connection Test
```bash
# Connect to WebSocket
websocat ws://localhost:8080/ws

# Then send JSON messages:
{"type": "ping", "request_id": "test-ping"}

{"type": "subscribe", "topic": "orders", "client_id": "test-client", "request_id": "sub-1"}

{"type": "publish", "topic": "orders", "message": {"id": "550e8400-e29b-41d4-a716-446655440000", "payload": {"order_id": "ORD-123", "amount": 99.5}}, "request_id": "pub-1"}
```

### Using the HTML Client
Open `examples/client.html` in your browser for a full interactive client.

## Performance Testing

### Load Testing with Apache Bench
```bash
# Test health endpoint performance
ab -n 1000 -c 10 http://localhost:8080/health

# Test topic creation performance
ab -n 100 -c 5 -p topic.json -T application/json http://localhost:8080/topics
```

Where `topic.json` contains:
```json
{"name": "load_test_topic"}
```

### Concurrent Testing Script
```bash
#!/bin/bash
# Concurrent API testing

for i in {1..10}; do
    (
        curl -s -X POST "http://localhost:8080/topics" \
        -H "Content-Type: application/json" \
        -d "{\"name\": \"topic_$i\"}" | jq
    ) &
done
wait

echo "Created topics concurrently, listing:"
curl -s -X GET "http://localhost:8080/topics" | jq
```

## Monitoring and Debugging

### Monitor Server Logs
```bash
# If running with go run
go run . 2>&1 | tee server.log

# If running with Docker
docker-compose logs -f pubsub
```

### Health Monitoring Script
```bash
#!/bin/bash
# Continuous health monitoring

while true; do
    echo "=== $(date) ==="
    curl -s http://localhost:8080/health | jq
    echo ""
    sleep 5
done
```

## Response Status Codes

- **200 OK**: Successful GET, DELETE operations
- **201 Created**: Successful topic creation
- **400 Bad Request**: Invalid JSON, missing fields, invalid topic names
- **404 Not Found**: Topic not found for deletion
- **409 Conflict**: Topic already exists
- **500 Internal Server Error**: Server-side errors

## Tips

1. **Use jq**: Install `jq` for pretty JSON formatting: `brew install jq`
2. **Save scripts**: Save the test scripts as `.sh` files and make them executable
3. **Environment variables**: Use environment variables for different endpoints
4. **Automation**: Integrate these tests into your CI/CD pipeline
5. **Monitoring**: Set up continuous health checks in production

## Next Steps

After testing the REST API, try:
1. WebSocket connections using the HTML client
2. Concurrent client testing  
3. Message replay functionality
4. Load testing with multiple subscribers
5. Error handling edge cases
