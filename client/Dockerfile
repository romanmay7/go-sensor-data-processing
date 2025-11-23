# Use the official golang image
FROM golang:1.22-alpine

# Set the working directory inside the container
WORKDIR /app

# Copy the client source code and go.mod/go.sum
COPY . .

# Build the executable
# The client is built to run once and exit.
RUN go build -o /client client.go

# Set the entry point to the built executable
ENTRYPOINT ["/client"]