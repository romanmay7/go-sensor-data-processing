# Sensor Data Processing System (Server/Client)

This project demonstrates an asynchronous sensor data processing pipeline implemented in Go. It consists of a concurrent HTTP server (server.go) that enforces all business validation rules and a client (client.go) that generates mock sensor data, uploads it, and polls the server for results.

## Prerequisites

To run this project, you need:

Go 1.22 or later installed.

A terminal or Go IDE (like GoLand) to run two separate processes or Docker + Docker-Compose.

## How to Run (using Docker Compose)

Docker Compose simplifies the build and run process and is required for testing multiple client instances.

### 1. Build and Start Services

Run this command from the directory containing the docker-compose.yml file. This command builds the images, starts the server, and runs a single instance of the client.

`docker compose up --build`

### 2. Scaling the Client (Load Testing)

To test the server's concurrency, you can easily scale up the client service. This command will start the server and run five separate, concurrent client containers.

First, stop any existing containers: docker compose down

Start the scaled environment:

### This starts the server and 5 client containers concurrently
`docker compose up --build --scale client=5`

## How to Run(Plain way as Local Processes)

You must start the server first, as the client relies on the server running on http://localhost:8083.

#### 1. Start the Server (server.go)

The server will initialize and listen for incoming data uploads.

Open your terminal/console (or a GoLand Run configuration).

Navigate to the directory containing server.go.

Run the server:

`go run server.go`


Expected Output:

`2025/11/23 22:30:00 Server started on :8083. Ready to accept data...`

(Keep this console/tab open and running.)

#### 2. Run the Client (client.go)

The client handles the entire workflow: CSV loading/creation, structural parsing, data upload, and polling for the job status.
If 'sensor_data.csv' is not exist in client folder it will be generated and recreated(you can swap it with your version)

Open a second terminal/console window (or a new GoLand Run configuration).

Navigate to the directory containing client.go.

Run the client:

`go run client.go`

Expected Output:


2025/11/23 22:31:12 Successfully created dummy file: sensor_data.csv with 14 records (includes bad data).
2025/11/23 22:31:12 Rejected client CSV line (Structural Error): invalid value '200Lux'. Raw line: [1763929932947 S003 light 200Lux]
2025/11/23 22:31:12 Error reading raw CSV record (skipping): record on line 13: wrong number of fields
2025/11/23 22:31:12 Client finished reading CSV: 12 records prepared for upload, 2 records rejected locally (due to structural errors).

---------------------------------------------------------
Upload successful! Server message: Data received and processing started for 12 records.
Received Job ID: job-1763929872965111100 (Now polling for results...)
---------------------------------------------------------
Polling: Job job-1763929872965111100 Status: Completed (Accepted: 6, Rejected: 6)

=========================================================

✅ Processing Complete! Results for Job ID: job-1763929872965111100

Total Accepted Lines: 6

Total Rejected Lines: 6

---------------------------------------------------------
CHANNEL: acc_x (Count: 4)

Max Value: 0.620

Min Value: 0.455

Avg Value: 0.522

CHANNEL: acc_y (Count: 2)

Max Value: 0.900

Min Value: 0.101

Avg Value: 0.501

=========================================================

--- SERVER DIAGNOSTICS ---

Total Received Samples: 12

Total Processed Samples: 6

Total Invalid Lines (Server-side): 6

Pending Work/Backlog: 0

=========================================================
