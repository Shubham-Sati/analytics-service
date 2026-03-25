# Analytics Service Makefile
# Go formatting and linting commands

.PHONY: format lint build run

# Format all Go files
format:
	go fmt ./...

# Lint and check formatting
lint:
	go fmt ./...
	go vet ./...

# Build the service
build:
	go build -o analytics-service .

# Run the service
run:
	go run .

# Clean build artifacts
clean:
	rm -f analytics-service