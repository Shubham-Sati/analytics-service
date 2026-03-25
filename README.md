# Analytics Service (Go)

Analytics Service for Learning Backend Concepts with Go and Gin framework

## ✅ Completed Tasks

- [x] **Basic Server Setup**: Gin HTTP server with proper middleware configuration
- [x] **Go Module Initialization**: Proper go.mod setup with required dependencies
- [x] **Health Endpoints**: GET /build and GET /health endpoints for monitoring
- [x] **Development Environment**: Makefile setup for formatting and building
- [x] **Configuration System**: Environment variable handling with godotenv
- [x] **Middleware Stack**: CORS middleware for cross-origin requests
- [x] **Logging System**: Zap logger for structured logging
- [x] **Code Quality Tools**: Go formatting and linting via Makefile

## 🚀 Quick Start

### Prerequisites
- Go 1.25+
- Make (for running Makefile commands)

### Installation
```bash
go mod tidy
```

### Development
```bash
make run        # Start development server
make build      # Build binary
make format     # Format all Go files
make lint       # Lint and vet code
make clean      # Clean build artifacts
```

### Available Commands
- `make run` - Start the server directly with `go run`
- `make build` - Build the `analytics-service` binary
- `make format` - Format all Go files with `go fmt`
- `make lint` - Run `go fmt` and `go vet`
- `make clean` - Remove built binaries

## 📡 API Endpoints

### Health Check
```bash
GET /           # Basic service response
GET /health     # Service health status
GET /build      # Build and version information
```

### Example Response
```json
{
  "status": "healthy",
  "service": "analytics-service"
}
```

## 🏗️ Architecture

Based on **billing-payment-service** patterns:
- **Gin framework** for HTTP routing
- **Modular structure** with handlers and configs
- **Environment configuration** with godotenv and envconfig
- **Structured logging** with Zap logger
- **Clean middleware chain** for CORS and request handling

## 🔄 Next Steps (From Documentation)

Navigate to these documentation sections for next implementation steps:

### Immediate Next Steps
- [ ] **Basic CRUD Operations** (`/documentation/02-basic-services/04-basic-crud/`)
  - Implement analytics data endpoints
  - Add report generation endpoints
  - Set up statistics collection

### Database Integration
- [ ] **Database Setup** (`/documentation/05-database-integration/`)
  - Connect to PostgreSQL database
  - Implement analytics data models
  - Add database migrations

### Analytics Features
- [ ] **Data Collection** (Custom implementation)
  - Implement event tracking
  - Add metrics collection
  - Set up data aggregation

### Advanced Features  
- [ ] **Authentication** (`/documentation/06-authentication/`)
- [ ] **Testing Framework** (`/documentation/02-basic-services/06-testing/`)
- [ ] **Caching Layer** (`/documentation/08-caching-layer/`)
- [ ] **Performance Optimization** (`/documentation/13-performance-testing/`)

## 🔧 Configuration

### Environment Variables
Create `.env` file:
```bash
PORT=8080
GIN_MODE=debug
```

### Go Module
- Module: `analytics-service`
- Go version: 1.25
- Main dependencies:
  - `github.com/gin-gonic/gin` - HTTP framework
  - `github.com/joho/godotenv` - Environment loading
  - `github.com/kelseyhightower/envconfig` - Config parsing
  - `go.uber.org/zap` - Structured logging

## 🛡️ Security Features

- **CORS Middleware**: Cross-origin request handling
- **Gin Recovery**: Panic recovery middleware
- **Request Logging**: Built-in Gin logger
- **Input Validation**: JSON binding and validation

## 📁 Project Structure

```
analytics-service/
├── app/
│   └── routes.go           # HTTP routes and server setup
├── configs/
│   └── config.go           # Configuration management
├── controllers/v1/
│   └── healthcheck/
│       └── healthcheck.go  # Health check handlers
├── logs/
│   └── logs.go             # Logging utilities
├── main.go                 # Application entry point
├── go.mod                  # Go module definition
├── Makefile               # Build and format commands
└── README.md              # This file
```

## 🚀 Performance Features

### Gin Framework Benefits
- **High Performance**: ~57k requests/sec
- **Low Memory Usage**: Efficient memory pooling
- **JSON Optimization**: Built-in fast JSON rendering
- **Middleware Pipeline**: Efficient request processing

### Memory Monitoring
The service includes basic memory monitoring in health checks for development insights.

## 🧪 Testing

```bash
go test ./...              # Run all tests
go test -v ./...           # Verbose output
go test -cover ./...       # With coverage
```

---

**Status**: ✅ Basic server setup complete. Ready for next phase implementation.