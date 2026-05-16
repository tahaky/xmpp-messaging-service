# Kafka Integration Testing Guide

## Overview

This document provides a comprehensive guide for testing the Kafka integration in the XMPP Vehicle Messaging Platform.

## Architecture

The new architecture includes Kafka as a message broker:

```
REST API (/api/messages/send)
    ↓
KafkaProducerService
    ↓
Kafka Topic (plate-messages)
    ↓
KafkaConsumerService
    ↓
Spam Analyzer → OpenFire → Database → WebSocket
```

## Setup for Testing

### 1. Start All Services

```bash
# Start all infrastructure
docker-compose up -d

# Verify all services are running
docker-compose ps

# Expected services:
# - postgres (port 5432)
# - openfire (ports 9090, 5222)
# - zookeeper (port 2181)
# - kafka (ports 9092, 29092)
# - spam-analyser (port 8000)
```

### 2. Configure Openfire

1. Wait 30-60 seconds for Openfire to start
2. Access http://localhost:9090
3. Login: admin/admin
4. Enable in-band registration:
   - Server → Server Settings → Registration & Login
   - Check "Enable in-band account registration"
   - Save Settings

### 3. Start Application

```bash
mvn spring-boot:run
```

Wait for the log message: `Started XmppPlateApplication`

## Test Scenarios

### Test 1: Basic Message Flow

```bash
# 1. Register two vehicles
curl -X POST http://localhost:8080/api/vehicles \
  -H "Content-Type: application/json" \
  -d '{"userId": "user1", "plateNumber": "34ABC123"}'

curl -X POST http://localhost:8080/api/vehicles \
  -H "Content-Type: application/json" \
  -d '{"userId": "user2", "plateNumber": "06XYZ789"}'

# 2. Send a message
curl -X POST http://localhost:8080/api/messages/send \
  -H "Content-Type: application/json" \
  -d '{
    "fromPlateNumber": "34ABC123",
    "toPlateNumber": "06XYZ789",
    "messageContent": "Hello via Kafka!",
    "messageType": "TEXT"
  }'

# Expected response (HTTP 202):
# {
#   "status": "Message published to Kafka",
#   "fromPlate": "34ABC123",
#   "toPlate": "06XYZ789"
# }

# 3. Verify message in history (wait a few seconds)
curl http://localhost:8080/api/messages/06XYZ789
```

### Test 2: Monitor Kafka

```bash
# Check if topic was created
docker exec xmpp-plate-kafka kafka-topics \
  --list \
  --bootstrap-server localhost:9092

# View messages in topic
docker exec xmpp-plate-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic plate-messages \
  --from-beginning \
  --max-messages 10

# Check consumer group status
docker exec xmpp-plate-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group xmpp-plate-consumer-group
```

### Test 3: Verify Logs

```bash
# Producer logs
tail -f logs/xmpp-plate.log | grep "Publishing message to Kafka"

# Consumer logs
tail -f logs/xmpp-plate.log | grep "Consumed message from Kafka"

# OpenFire delivery logs
tail -f logs/xmpp-plate.log | grep "Message forwarded to OpenFire"
```

### Test 4: High Volume Test

```bash
# Send 50 messages
for i in {1..50}; do
  curl -s -X POST http://localhost:8080/api/messages/send \
    -H "Content-Type: application/json" \
    -d "{
      \"fromPlateNumber\": \"34ABC123\",
      \"toPlateNumber\": \"06XYZ789\",
      \"messageContent\": \"Test message $i\",
      \"messageType\": \"TEXT\"
    }" > /dev/null &
done
wait

# Check consumer lag
docker exec xmpp-plate-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group xmpp-plate-consumer-group

# Verify message count in database
curl http://localhost:8080/api/messages/06XYZ789 | jq length
```

### Test 5: Spam Filtering

```bash
# Send a message with offensive content (will be blocked)
curl -X POST http://localhost:8080/api/messages/send \
  -H "Content-Type: application/json" \
  -d '{
    "fromPlateNumber": "34ABC123",
    "toPlateNumber": "06XYZ789",
    "messageContent": "offensive spam content",
    "messageType": "TEXT"
  }'

# Check logs for spam detection
tail -f logs/xmpp-plate.log | grep "blocked as spam"
```

## Expected Behavior

### Success Indicators

1. **REST API Response**: Returns HTTP 202 Accepted immediately
2. **Kafka Producer**: Logs "Message published successfully to Kafka"
3. **Kafka Consumer**: Logs "Consumed message from Kafka"
4. **OpenFire**: Logs "Message forwarded to OpenFire successfully"
5. **Database**: Message saved with isDelivered=true
6. **Consumer Lag**: Should be 0 or very low (< 10 messages)

### Performance Expectations

- REST API response time: < 100ms
- End-to-end message delivery: < 1 second
- Throughput: 100+ messages per second

## Troubleshooting

### Messages Not Consumed

**Symptoms**: Consumer lag increasing, messages stuck in Kafka

**Solutions**:
1. Check application logs for consumer errors
2. Verify consumer group is active
3. Check OpenFire connectivity
4. Restart consumer: `mvn spring-boot:run`

### Kafka Connection Failed

**Symptoms**: Producer logs show connection errors

**Solutions**:
1. Verify Kafka is running: `docker ps | grep kafka`
2. Check Kafka logs: `docker logs xmpp-plate-kafka`
3. Restart Kafka: `docker-compose restart kafka`

### Messages Not Appearing in History

**Symptoms**: Consumer processes but no database records

**Solutions**:
1. Check database connection
2. Verify PostgreSQL is running
3. Check application logs for database errors

## Cleanup

```bash
# Stop application
Ctrl+C

# Stop all services
docker-compose down

# Remove all data (optional)
docker-compose down -v
```

## Success Criteria

✅ REST API returns HTTP 202 for message submission
✅ Messages published to Kafka topic
✅ Consumer processes messages without errors
✅ Messages delivered to OpenFire
✅ Messages saved in database
✅ WebSocket broadcasts message updates
✅ Spam filtering works correctly
✅ Consumer lag remains low
✅ No security vulnerabilities (CodeQL passed)
✅ Code compiles without errors

## Next Steps

1. Manual testing using the scenarios above
2. Performance testing under load
3. Integration with front-end application
4. Production deployment configuration
