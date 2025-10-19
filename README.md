# Temporal Workflow Framework

A comprehensive Java 17 framework for orchestrating complex workflows using Temporal and Kafka messaging.

## 🏗️ **Architecture**

This project demonstrates a **microservices architecture** with **event-driven workflows** using:
- **Temporal** for workflow orchestration
- **Kafka** for asynchronous messaging
- **Spring Boot** for service implementation
- **Gradle** for multi-module build

## 📦 **Modules**

### **workflow-core**
- Core workflow implementations
- Temporal workflow definitions
- Kafka message listeners
- Activity implementations

### **index-master-service** 
- Microservice for Index Master operations
- Kafka command handlers
- CRUD operations for Index Master entries

### **workflow-common**
- Shared DTOs and data models
- Common configuration
- Message definitions

## 🚀 **Features**

- ✅ **Index Master Correction Workflow** - Complete CRUD workflow with rollback capabilities
- ✅ **Kafka Integration** - Asynchronous messaging between services
- ✅ **Signal-based Coordination** - Temporal signals for workflow state management
- ✅ **Separate Topics** - Dedicated Kafka topics for different message types
- ✅ **Error Handling** - Comprehensive error handling and logging

## 🛠️ **Prerequisites**

- **Java 17**
- **Temporal Server** (running on localhost:7233)
- **Kafka** (running on localhost:9092)
- **Gradle 8+**

## 🏃‍♂️ **Quick Start**

### 1. Build the project
```bash
./gradlew build
```

### 2. Start Temporal Server
```bash
temporal server start-dev
```

### 3. Start Kafka
```bash
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka
bin/kafka-server-start.sh config/server.properties
```

### 4. Run the services
```bash
# Start workflow-core
./gradlew :workflow-core:bootRun

# Start index-master-service  
./gradlew :index-master-service:bootRun
```

### 5. Test the workflow
```bash
curl -X POST http://localhost:8085/api/workflow/start \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: 550e8400-e29b-41d4-a716-446655440002" \
  -d '{
    "taskId": "123e4567-e89b-12d3-a456-426614174000",
    "taskName": "correct-index-master-entry",
    "refid": "REF123456",
    "uid": "UID789012", 
    "eid": "EID345678"
  }'
```

## 📋 **Workflow Process**

The **Index Master Correction Workflow** performs these steps:

1. **Delete** existing Index Master entry
2. **Delete** corresponding Origin Tracker entry  
3. **Create** new Index Master entry
4. **Create** new Origin Tracker entry

Each step sends Kafka messages and waits for confirmation signals before proceeding.

## 🔧 **Configuration**

### Kafka Topics
- `index-master-commands` - Commands to Index Master service
- `index-master-reply` - Replies from Index Master operations
- `origin-tracker-commands` - Commands to Origin Tracker operations
- `origin-tracker-reply` - Replies from Origin Tracker operations

### Temporal Configuration
- **Namespace**: `default`
- **Task Queue**: `index-master-queue`
- **Service Address**: `localhost:7233`

## 📊 **Monitoring**

- **Temporal Web UI**: http://localhost:8233
- **Workflow Logs**: Check application logs for detailed execution traces
- **Kafka**: Monitor topics for message flow

## 🤝 **Contributing**

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## 📄 **License**

This project is licensed under the MIT License.

