#!/bin/bash

# Plivo Pub/Sub API Test Script
# This script tests all REST API endpoints

set -e  # Exit on any error

BASE_URL="http://localhost:8080"
RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${BLUE}=== Plivo Pub/Sub API Testing ===${NC}"
echo "Testing API at: $BASE_URL"
echo ""

# Function to make HTTP requests and show results
make_request() {
    local method=$1
    local endpoint=$2
    local data=$3
    local description=$4
    
    echo -e "${YELLOW}Testing: $description${NC}"
    echo "Request: $method $endpoint"
    
    if [ -n "$data" ]; then
        echo "Data: $data"
        response=$(curl -s -w "HTTPSTATUS:%{http_code}" -X $method "$BASE_URL$endpoint" \
                  -H "Content-Type: application/json" \
                  -d "$data")
    else
        response=$(curl -s -w "HTTPSTATUS:%{http_code}" -X $method "$BASE_URL$endpoint" \
                  -H "Content-Type: application/json")
    fi
    
    # Extract HTTP status code
    http_code=$(echo $response | tr -d '\n' | sed -e 's/.*HTTPSTATUS://')
    # Extract response body
    response_body=$(echo $response | sed -e 's/HTTPSTATUS\:.*//g')
    
    echo "Status: $http_code"
    if command -v jq &> /dev/null; then
        echo "Response:" 
        echo "$response_body" | jq .
    else
        echo "Response: $response_body"
    fi
    echo ""
    
    # Check if status is in 200-299 range for success cases
    if [[ $http_code -ge 200 && $http_code -lt 300 ]]; then
        echo -e "${GREEN}✓ SUCCESS${NC}"
    elif [[ $description == *"Error"* || $description == *"Duplicate"* || $description == *"Non-existent"* ]]; then
        echo -e "${YELLOW}✓ EXPECTED ERROR${NC}"
    else
        echo -e "${RED}✗ FAILED${NC}"
    fi
    echo "----------------------------------------"
    echo ""
}

# Check if server is running
echo "Checking if server is running..."
if ! curl -s "$BASE_URL/health" > /dev/null; then
    echo -e "${RED}❌ Server is not running at $BASE_URL${NC}"
    echo "Please start the server first:"
    echo "  go run ."
    echo "  or"
    echo "  docker-compose up"
    exit 1
fi
echo -e "${GREEN}✓ Server is running${NC}"
echo ""

# Test 1: Health Check
make_request "GET" "/health" "" "Health Check"

# Test 2: Initial Stats (should be empty)
make_request "GET" "/stats" "" "Initial Statistics"

# Test 3: List Topics (should be empty initially)
make_request "GET" "/topics" "" "List Topics (Empty)"

# Test 4: Create Topics
make_request "POST" "/topics" '{"name": "orders"}' "Create Orders Topic"
make_request "POST" "/topics" '{"name": "payments"}' "Create Payments Topic" 
make_request "POST" "/topics" '{"name": "user_notifications"}' "Create User Notifications Topic"
make_request "POST" "/topics" '{"name": "test_topic_123"}' "Create Topic with Underscores and Numbers"

# Test 5: List Topics (should show created topics)
make_request "GET" "/topics" "" "List Topics (With Data)"

# Test 6: Updated Stats
make_request "GET" "/stats" "" "Updated Statistics"

# Test 7: Delete a Topic
make_request "DELETE" "/topics/payments" "" "Delete Payments Topic"

# Test 8: List Topics After Deletion
make_request "GET" "/topics" "" "List Topics After Deletion"

echo -e "${BLUE}=== Error Testing ===${NC}"

# Test 9: Error Cases
make_request "POST" "/topics" '{"name": "orders"}' "Error: Duplicate Topic Creation"
make_request "POST" "/topics" '{"name": ""}' "Error: Empty Topic Name"
make_request "POST" "/topics" '{"name": "invalid@topic#name"}' "Error: Invalid Topic Name Characters"
make_request "POST" "/topics" 'invalid json' "Error: Invalid JSON"
make_request "DELETE" "/topics/nonexistent" "" "Error: Delete Non-existent Topic"

echo -e "${BLUE}=== Load Testing (Basic) ===${NC}"

# Test 10: Create Multiple Topics Quickly
for i in {1..5}; do
    make_request "POST" "/topics" "{\"name\": \"load_test_$i\"}" "Load Test: Create Topic $i"
done

# Test 11: Final Health Check
make_request "GET" "/health" "" "Final Health Check"

echo -e "${BLUE}=== Testing Complete ===${NC}"
echo ""
echo -e "${GREEN}✓ All API endpoints tested${NC}"
echo ""
echo "Next steps:"
echo "1. Test WebSocket connections using examples/client.html"
echo "2. Import postman-collection.json into Postman for GUI testing"
echo "3. Run performance tests with: make test-bench"
echo "4. Test with real WebSocket clients"
echo ""
echo "WebSocket endpoint: ws://localhost:8080/ws"
echo "HTML client: open examples/client.html in your browser"
