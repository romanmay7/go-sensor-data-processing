# SYSTEM DESIGN for Sensor Data Processing System (Server/Client)

# 1. Data Validation

## 1.1 Validation Rules

The server (server.go) performs robust business-level validation. A sample is rejected if:

* Structural/Format Failure (Client-Side Pre-Check): If the CSV line cannot be parsed into a valid JSON object (e.g., non-numeric value, missing fields). (Client is primarily responsible for filtering these, but the server handles JSON unmarshaling.)

* Missing Data: Channel field is empty or consists only of whitespace.

* Business Constraint (Channel Prefix): The Channel does not start with the mandatory prefix acc_.

* Business Constraint (Value): The Value is exactly zero (r.Value == 0). (This example constraint filters stationary accelerometer readings.)

* Timestamp Validity: TimestampMs is unreasonably small (e.g., less than 1,000,000,000,000 ms, which is approximately the year 2001).

* Data Integrity (Printability): The Channel string contains non-printable, control, or unexpected characters, which could indicate injection attempts or data corruption.


## 1.2. The server keeps two key metrics for each job:

* Job-Level Tracking: The JobStatus struct tracks AcceptedLines and RejectedLines specific to that upload batch. Rejected lines are incremented inside the processData goroutine when a validation check fails.

* Global Tracking: The global Diagnostics struct uses TotalProcessedSamples (valid) and TotalInvalidLines (rejected server-side) to provide an overall quality view.

## 1.3. Future Enhancements for reporting/monitoring data quality issues in production grade system

* GMetrics Dashboard (Grafana): Use a dashboard tool like Grafana fed by a metrics system like Prometheus to visualize rejection rates (Rejected Lines / Total Received) aggregated by DeviceID, Channel, and ValidationRuleType (e.g., "Invalid Timestamp," "Missing Channel").

* GAlerting (Prometheus Alertmanager): Set up alerts in Prometheus Alertmanager for high-volume clients/devices with a sustained rejection rate above a threshold (e.g., >5% for 5 minutes).

# 2. Concurrency & Processing Model

## 2.1  Non-Blocking Behaviour for Clients

* Server uses an Asynchronous Processing model .

* In Server, the uploadHandler immediately validates the JSON structure and generates a jobID.
   It then stores an initial status (Status: "Processing") in the global map.

* Crucially, it starts the heavy data processing and statistics calculation in a separate Go routine(lightweight thread) (go processData(...)).

* The handler immediately responds with HTTP 202 Accepted and the job_id, without waiting for the processData goroutine to finish.

## 2.2 Handling Concurrent Multiple Clients Requests

*  Job Creation: Each client request is handled by a separate request handling Go routine. These routines quickly create unique jobIDs and return immediately.

* Concurrency Control (Processing): Multiple processData goroutines run concurrently. Go's runtime scheduler efficiently handles the distribution of CPU time among these tasks.

* Shared State Protection: Access to the global jobs map (for status updates) and diagnostics counters is protected by separate sync.RWMutex locks (mu and diagnosticMu), ensuring thread-safe access and preventing data races.

## 2.3 Competition 

* The client with the larger payload will consume more processing time within its dedicated processData goroutine. This design ensures fairness at the job-level:

* Large jobs do not block the acceptance and initial status return of small jobs.

* The large job will take longer, but it won't indefinitely starve other jobs waiting in the Go scheduler queue, as the OS/runtime scheduler manages the time slicing fairly.

## 2.4 Preventing the system from falling behind indefinitely

 In this single-instance design, the system can fall behind if the total ingress rate exceeds the CPU capacity for validation and aggregation. To mitigate this:

* Rate Limiting would be essential In a real-world scenario, you would implement a rate limiter on the uploadHandler based on IP or API key to reject requests when the system is saturated.

* Monitoring: Use the /admin/diagnostics endpoint (specifically PendingJobs) to monitor the size of the backlog.

# 3. Transfer Rates, Buffering, and Backpressure

| Metric         | Value (per client)  | Total (5 clients) |
|----------------|---------------------|-------------------|
 | Samples/Second |50 devices * 100 samples/device = 5,000| 25,000   |

* Chunk Sizes / Message Sizes: Messages should be large enough to minimize HTTP overhead but small enough to guarantee quick API response times and survivability in transit. A common approach is batching 5,000 to 10,000 samples per upload, corresponding to 1-2 seconds of data from a single client.

* Internal Buffer Sizes (Go Runtime): The Go HTTP stack uses internal buffers (usually 4KB or 8KB). Since we read the entire body via io.ReadAll(r.Body), the buffer size is effectively limited by the request body size (batch size).

# 4. Response Time

## 4.1 latency possible causes

Where latency may come from in your current design

The current design is optimized for high ingress throughput, sacrificing latency for the status endpoint:

* Processing Latency: The primary latency source is the aggregation loop (processData). While asynchronous, the total time to calculate Max, Min, Sum, and Avg for thousands of samples determines how long the job remains in "Processing" status.

* Locking Contention: Write access to the global jobs map (via mu.Lock()) and diagnostics (via diagnosticMu.Lock()) can cause temporary blocking, though it's brief.

* To achieve 100 ms p95 response time for recent statistics, you must separate the "write path" (data ingestion) from the "read path" (statistics query)
and use a highly optimized storage layer to address Processing latency .We can implement a small, fast in-memory cache (like Redis or Memcached) storing the last 5 minutes of aggregated stats for common queries. The statusHandler would query the cache first.
Alternatively we can use Dedicated Time-Series Database (TSDB).Instead of calculating stats in memory, push raw data immediately to a TSDB (e.g., Prometheus, InfluxDB). The TSDB is designed to perform aggregate queries (Max, Min, Avg) over time ranges in milliseconds, meeting the requirement.

# 5. Scaling Out

## 5.1 Introducing Load Balancer
* Our Current Server is stateful (state is held in memory in jobs and diagnostics).

* To scale, we can add a smart load balancer (L7 or application-aware). Since any server instance can start processing a job, traffic can be routed randomly (Round Robin). The crucial part is that the polling request for a specific jobID must be routed to the same server that created it. This requires sticky sessions (client affinity) based on the jobID or the client IP.

## 5.2 Adding Message Broker
When scaling out ,adding multiple server instances we can avoid double-processing the same data by moving the state out of the application memory and Introducing a Central Message Broker (e.g., Kafka, RabbitMQ).

* Stateless Servers: The uploadHandler would only validate the request and push the raw JSON payload to a Kafka topic, immediately returning the jobID (which is now a message ID or a reference to a database entry).

* Dedicated Consumer Group: A separate pool of processing workers (or the scaled-out server instances, acting as consumers) would pull the data from Kafka. Kafka's consumer groups ensure that each message is processed exactly once by only one worker, eliminating double processing.

## 5.3 Data Consistency
When different instances  handling different uploads Consistency can be ensured by a shared, central persistence layer.

* Shared Database: All processing instances must read and write statistics (the StatsByChannel map) to a shared, transactional database (e.g., Cassandra, PostgreSQL, or a TSDB).

* Atomic Updates: When a worker calculates new stats for a channel, it must use atomic operations (like Compare-and-Swap or transactions) to safely update the shared statistics aggregate, ensuring that concurrent writes don't corrupt the data.

# 6. Logging & Observability

## 6.1 Log Levels

| Log Level | Type of Event | Example Message |
| :---: | :--- | :--- |
| ERROR | Critical Failures/Data Loss. | Failed to marshal response JSON: <error> |
| WARN | Business Rule Rejections/Potential Misbehavior. | Job <id>: Rejected 5% of lines due to Invalid Channel Prefix from Client <IP/DeviceID>. |
| INFO | Standard Operational Milestones. | Server started on :8083. Client upload received: <N> records. Assigned JobID: <id>. Job <id> status request received. |
| DEBUG | Deep Visibility (Disabled in Production). | Job <id>: Updating stats for 'acc_x'. Previous Count: 100, New Count: 101. |

## 6.2 Metrics

* These metrics would be exposed via a Prometheus endpoint (/metrics) and visualized in Grafana dashboards.

| Area | Metric (Type) | Use Case |
| :--- | :--- | :--- |
| **Processing Performance** | job_processing_duration_seconds (Histogram/Summary) | P95/P99 latency of the processData goroutine. |
| **Backlog Size** | current_pending_jobs (Gauge, from /admin/diagnostics) | Monitor queue depth. |
| **Error Rates** | total_invalid_lines_count (Counter, by reason/client) | Track data quality and device health. |
| **Per-Client Load** | client_requests_received_total (Counter, labeled by DeviceID) | Track data quality and device health. |

## 6.3 Detecting the problems in production with Metrics:

### The system is overloaded:

* Metric: current_pending_jobs (Spiking or sustained high value).

* Action: Trigger autoscaling to add more processing instances.

### A particular client is misbehaving:

* Metric: total_invalid_lines_count (High number of rejections tied to a single DeviceID).

* Action: Alert to investigate the client/device software version. Implement a temporary ban or throttling for that specific client.








