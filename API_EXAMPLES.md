# API Usage Examples

This document provides examples of how to use the XMPP Vehicle Messaging Platform API with Kafka integration.

## Setup

First, make sure the infrastructure is running and properly configured:

```bash
# Start all infrastructure services
docker-compose up -d postgres openfire zookeeper kafka

# Wait for services to fully start (about 30-60 seconds)
# You can check the status with:
docker-compose ps

# Configure Openfire:
# 1. Access admin console at http://localhost:9090
# 2. Login with: admin/admin
# 3. Enable in-band registration:
#    Server > Server Settings > Registration & Login
#    Check "Enable in-band account registration" > Save Settings

# Run the application
mvn spring-boot:run
```

**Important**: In-band registration must be enabled in Openfire for vehicle registration to work. Without it, you'll get `SASLError: not-authorized` when trying to send messages.

## API Examples

### 1. Register a Vehicle

Register a new vehicle with its plate number:

```bash
curl -X POST http://localhost:8080/api/vehicles \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user123",
    "plateNumber": "34ABC123"
  }'
```

Response:
```json
{
  "id": 1,
  "userId": "user123",
  "plateNumber": "34ABC123",
  "xmppUsername": "34ABC123",
  "isActive": true,
  "createdAt": "2024-01-13T12:00:00",
  "lastConnectedAt": null
}
```

### 2. Register Another Vehicle

```bash
curl -X POST http://localhost:8080/api/vehicles \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user456",
    "plateNumber": "06XYZ789"
  }'
```

### 3. Send a Message (via Kafka)

Send a message from one vehicle to another. The message is published to Kafka and processed asynchronously:

```bash
curl -X POST http://localhost:8080/api/messages/send \
  -H "Content-Type: application/json" \
  -d '{
    "fromPlateNumber": "34ABC123",
    "toPlateNumber": "06XYZ789",
    "messageContent": "Hello! I need to pass on the left.",
    "messageType": "TEXT"
  }'
```

Response (HTTP 202 Accepted):
```json
{
  "messageId": "a1b2c3d4-e5f6-7890-a1b2-c3d4e5f67890",
  "status": "Message published to Kafka",
  "fromPlate": "34ABC123",
  "toPlate": "06XYZ789"
}
```

**Note**: The message is published to Kafka immediately and processed asynchronously by a consumer. A unique message ID is generated and returned in the response for tracking purposes. Use the message history endpoints to check delivery status.

### 4. Forward a Message by MessageId

Forward an existing message from one vehicle to another using the message ID:

```bash
curl -X POST http://localhost:8080/api/messages/forward \
  -H "Content-Type: application/json" \
  -d '{
    "messageId": 1,
    "fromPlateNumber": "34ABC123",
    "toPlateNumber": "16DEF456"
  }'
```

Response:
```json
{
  "id": 2,
  "fromPlateNumber": "34ABC123",
  "toPlateNumber": "16DEF456",
  "messageContent": "Hello! I need to pass on the left.",
  "messageType": "TEXT",
  "timestamp": "2024-01-13T12:05:00",
  "isDelivered": true,
  "isRead": false,
  "deliveredAt": "2024-01-13T12:05:00",
  "readAt": null,
  "forwardedFromMessageId": 1
}
```

**Note**: The forwarded message will contain the content from the original message specified by `messageId`. The `forwardedFromMessageId` field indicates which message was forwarded.

### 5. Get Message History

Retrieve all messages for a specific vehicle:

```bash
curl http://localhost:8080/api/messages/34ABC123
```

### 6. Get Conversation Between Two Vehicles

```bash
curl http://localhost:8080/api/messages/conversation/34ABC123/06XYZ789
```

### 7. Get All Vehicles

```bash
curl http://localhost:8080/api/vehicles
```

### 8. Get Specific Vehicle

```bash
curl http://localhost:8080/api/vehicles/34ABC123
```

### 9. Mark Message as Read

```bash
curl -X PUT http://localhost:8080/api/messages/1/read
```

### 10. Get Unread Message Count

```bash
curl http://localhost:8080/api/messages/34ABC123/unread-count
```

### 11. Delete a Vehicle

```bash
curl -X DELETE http://localhost:8080/api/vehicles/34ABC123
```

## WebSocket Examples

### JavaScript Client Example

```javascript
// Include SockJS and STOMP libraries
<script src="https://cdn.jsdelivr.net/npm/sockjs-client@1/dist/sockjs.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/@stomp/stompjs@7/bundles/stomp.umd.min.js"></script>

<script>
const plateNumber = "34ABC123";

// Connect to WebSocket
const socket = new SockJS('http://localhost:8080/ws/chat');
const stompClient = Stomp.over(socket);

stompClient.connect({}, function(frame) {
    console.log('Connected: ' + frame);
    
    // Subscribe to messages
    stompClient.subscribe('/topic/messages/' + plateNumber, function(message) {
        const msg = JSON.parse(message.body);
        console.log('New message:', msg);
        displayMessage(msg);
    });
    
    // Subscribe to typing indicators
    stompClient.subscribe('/topic/chat-state/' + plateNumber, function(chatState) {
        const state = JSON.parse(chatState.body);
        console.log('Chat state:', state);
        updateTypingIndicator(state);
    });
});

// Send typing indicator
function sendTypingIndicator(state) {
    stompClient.send("/app/chat-state", {}, JSON.stringify({
        plateNumber: plateNumber,
        chatWithPlate: "06XYZ789",
        state: state  // "COMPOSING", "PAUSED", "ACTIVE", etc.
    }));
}

// Example: User starts typing
document.getElementById('messageInput').addEventListener('input', function() {
    sendTypingIndicator('COMPOSING');
});

// Example: User stops typing
let typingTimer;
document.getElementById('messageInput').addEventListener('keyup', function() {
    clearTimeout(typingTimer);
    typingTimer = setTimeout(() => {
        sendTypingIndicator('PAUSED');
    }, 3000); // 3 seconds after user stops typing
});
</script>
```

### Python Client Example

```python
import requests
import json

BASE_URL = "http://localhost:8080"

# Register a vehicle
def register_vehicle(user_id, plate_number):
    response = requests.post(
        f"{BASE_URL}/api/vehicles",
        json={
            "userId": user_id,
            "plateNumber": plate_number
        }
    )
    return response.json()

# Send a message
def send_message(from_plate, to_plate, message):
    response = requests.post(
        f"{BASE_URL}/api/messages/send",
        json={
            "fromPlateNumber": from_plate,
            "toPlateNumber": to_plate,
            "messageContent": message,
            "messageType": "TEXT"
        }
    )
    return response.json()

# Get message history
def get_messages(plate_number):
    response = requests.get(f"{BASE_URL}/api/messages/{plate_number}")
    return response.json()

# Example usage
if __name__ == "__main__":
    # Register vehicles
    vehicle1 = register_vehicle("user123", "34ABC123")
    vehicle2 = register_vehicle("user456", "06XYZ789")
    
    print(f"Registered: {vehicle1}")
    print(f"Registered: {vehicle2}")
    
    # Send message
    message = send_message("34ABC123", "06XYZ789", "Hello from Python!")
    print(f"Sent message: {message}")
    
    # Get messages
    messages = get_messages("06XYZ789")
    print(f"Messages: {messages}")
```

## Testing the Chat State (Typing Indicators)

The typing indicator system follows these states:

- **COMPOSING**: User is actively typing
- **PAUSED**: User paused typing (automatically sent after 3 seconds)
- **ACTIVE**: User is actively engaged in the chat
- **INACTIVE**: User stopped engaging with the chat
- **GONE**: User left the chat

The system automatically handles debouncing - when a user sends multiple COMPOSING states, the PAUSED state will only be sent 3 seconds after the last COMPOSING state.

## Turkish Plate Format

The system validates Turkish license plates with the following format:
- 2 digits (province code)
- 1-3 letters
- 2-4 digits

Valid examples:
- `34ABC123` (Istanbul)
- `06XY1234` (Ankara)
- `35A12` (Izmir)

Invalid examples:
- `4ABC123` (only 1 digit for province)
- `34abc123` (lowercase letters)
- `341234` (no letters)

## Monitoring Kafka Messages

### View Kafka Topics

```bash
docker exec xmpp-plate-kafka kafka-topics --list --bootstrap-server localhost:9092
```

Expected output:
```
plate-messages
```

### Consume Messages from Kafka (for debugging)

To see messages being published to Kafka:

```bash
docker exec xmpp-plate-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic plate-messages \
  --from-beginning \
  --property print.key=true \
  --property print.timestamp=true
```

### Check Kafka Consumer Group Status

```bash
docker exec xmpp-plate-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group xmpp-plate-consumer-group
```

This will show:
- Current offset (messages processed)
- Log end offset (total messages in topic)
- Lag (messages waiting to be processed)

### Message Flow Verification

To verify the complete flow (REST → Kafka → OpenFire):

1. **Check application logs** for Kafka producer:
   ```bash
   # Look for: "Publishing message to Kafka topic"
   tail -f logs/xmpp-plate.log | grep "Publishing message to Kafka"
   ```

2. **Check application logs** for Kafka consumer:
   ```bash
   # Look for: "Consumed message from Kafka"
   tail -f logs/xmpp-plate.log | grep "Consumed message from Kafka"
   ```

3. **Check application logs** for OpenFire delivery:
   ```bash
   # Look for: "Message forwarded to OpenFire successfully"
   tail -f logs/xmpp-plate.log | grep "Message forwarded to OpenFire"
   ```

### Performance Testing

Test high-throughput message sending:

```bash
# Send 100 messages rapidly
for i in {1..100}; do
  curl -s -X POST http://localhost:8080/api/messages/send \
    -H "Content-Type: application/json" \
    -d "{
      \"fromPlateNumber\": \"34ABC123\",
      \"toPlateNumber\": \"06XYZ789\",
      \"messageContent\": \"Test message $i\",
      \"messageType\": \"TEXT\"
    }" &
done
wait

# Check consumer lag
docker exec xmpp-plate-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group xmpp-plate-consumer-group
```

## Troubleshooting

### Messages Not Being Consumed

If messages are published but not consumed:

1. Check consumer is running:
   ```bash
   tail -f logs/xmpp-plate.log | grep "KafkaConsumerService"
   ```

2. Check Kafka consumer group:
   ```bash
   docker exec xmpp-plate-kafka kafka-consumer-groups \
     --bootstrap-server localhost:9092 \
     --describe \
     --group xmpp-plate-consumer-group
   ```

3. Verify Kafka topic exists:
   ```bash
   docker exec xmpp-plate-kafka kafka-topics \
     --list \
     --bootstrap-server localhost:9092
   ```

### High Consumer Lag

If consumer lag is increasing:

1. Check application logs for errors
2. Verify OpenFire is responding
3. Consider scaling consumers (run multiple application instances)
4. Check spam analyzer service is responding

