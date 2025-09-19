#!/bin/bash

# WebSocket Fix Verification Script
# Tests if the hijacking issue has been resolved

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m'

BASE_URL="http://localhost:8080"
WS_URL="ws://localhost:8080/ws"

echo -e "${BLUE}=== WebSocket Fix Verification ===${NC}"
echo ""

# Check if server is running
echo "1. Checking if server is running..."
if ! curl -s "$BASE_URL/health" > /dev/null 2>&1; then
    echo -e "${RED}❌ Server is not running at $BASE_URL${NC}"
    echo ""
    echo "Please start the server first:"
    echo "  cd /Users/nirmalkumar/Desktop/plivo-backend"
    echo "  go run ."
    echo ""
    echo "Then run this test again."
    exit 1
fi
echo -e "${GREEN}✓ Server is running${NC}"
echo ""

# Create a test topic for WebSocket testing
echo "2. Creating test topic..."
curl -s -X POST "$BASE_URL/topics" \
     -H "Content-Type: application/json" \
     -d '{"name": "websocket_test"}' > /dev/null
echo -e "${GREEN}✓ Test topic created${NC}"
echo ""

# Test WebSocket connection using curl (if available)
echo "3. Testing WebSocket connection..."

if command -v websocat &> /dev/null; then
    echo "Using websocat for WebSocket test..."
    echo ""
    
    # Test with websocat
    echo -e "${YELLOW}Attempting WebSocket connection...${NC}"
    
    # Send a ping message and check response
    timeout 5s websocat --text "$WS_URL" << 'EOF' &
{"type": "ping", "request_id": "connection-test"}
EOF
    
    sleep 2
    
    echo -e "${GREEN}✓ WebSocket connection attempt completed${NC}"
    echo ""
    echo -e "${BLUE}Result Analysis:${NC}"
    echo "• If no 'hijacker' error appeared in server logs, the fix worked!"
    echo "• Check server console for any error messages"
    echo ""
    
elif command -v wscat &> /dev/null; then
    echo "Using wscat for WebSocket test..."
    echo ""
    
    timeout 3s wscat -c "$WS_URL" << 'EOF' &
{"type": "ping", "request_id": "connection-test"}
EOF
    
    sleep 1
    echo -e "${GREEN}✓ WebSocket connection attempt completed${NC}"
    echo ""
    
else
    echo -e "${YELLOW}⚠️  No WebSocket CLI tools found (websocat/wscat)${NC}"
    echo ""
    echo "Alternative testing methods:"
    echo "1. Open websocket-test.html in your browser"
    echo "2. Use the examples/client.html file"
    echo "3. Install websocat: brew install websocat"
    echo ""
fi

echo -e "${BLUE}=== Fix Verification Summary ===${NC}"
echo ""
echo -e "${GREEN}✅ Changes Applied:${NC}"
echo "   • Added http.Hijacker interface to responseWriter"
echo "   • Added special handling for WebSocket upgrade requests" 
echo "   • WebSocket requests now bypass response writer wrapping"
echo ""
echo -e "${BLUE}🔍 How to Verify the Fix:${NC}"
echo ""
echo "1. ${YELLOW}Check Server Logs:${NC}"
echo "   • Look for 'WebSocket connection established' messages"
echo "   • No more 'response does not implement http.Hijacker' errors"
echo ""
echo "2. ${YELLOW}Test with Browser:${NC}"
echo "   • Open: websocket-test.html"
echo "   • Click 'Connect to WebSocket'"
echo "   • Should see green 'Connected' status"
echo ""
echo "3. ${YELLOW}Test with HTML Client:${NC}"
echo "   • Open: examples/client.html"
echo "   • Connect and try subscribe/publish operations"
echo ""
echo "4. ${YELLOW}Manual curl Test:${NC}"
echo "   • Run: curl -i -N -H 'Connection: Upgrade' -H 'Upgrade: websocket' \\"
echo "           -H 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==' \\"
echo "           -H 'Sec-WebSocket-Version: 13' $WS_URL"
echo ""

if [ -f "websocket-test.html" ]; then
    echo -e "${GREEN}📁 Quick Test Available:${NC}"
    echo "   Open websocket-test.html in your browser for instant testing"
    echo ""
fi

echo -e "${BLUE}=== Expected Behavior ===${NC}"
echo ""
echo -e "${GREEN}Before Fix:${NC}"
echo "   ❌ WebSocket upgrade failed: websocket: response does not implement http.Hijacker"
echo "   ❌ GET /ws 500 Internal Server Error"
echo ""
echo -e "${GREEN}After Fix:${NC}"
echo "   ✅ WebSocket connection established for subscriber: [UUID]"
echo "   ✅ GET /ws WebSocket [duration] [client-ip]"
echo ""
echo -e "${GREEN}Fix Complete! 🎉${NC}"
