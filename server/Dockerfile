# Use the official golang image as the builder
FROM golang:1.22-alpine AS builder

# Set necessary environment variables
ENV CGO_ENABLED=0

# Set the working directory inside the container
WORKDIR /app

# Copy the server source code
COPY . .

# Build the executable
# We compile the main package into a binary named 'server'
RUN go build -o /server server.go

# --- Final lightweight image ---
FROM alpine:latest

# Expose the port the server listens on
EXPOSE 8083

# Set the entry point to the built executable
CMD ["/server"]

# Copy the static binary from the builder stage
COPY --from=builder /server /server