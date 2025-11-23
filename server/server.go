package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode" // Added for character printability check
)

// SensorReading defines the structure of the data received from the client, matching the new CSV format.
type SensorReading struct {
	TimestampMs int64   `json:"timestamp_ms"` // Unix time in milliseconds
	DeviceID    string  `json:"device_id"`
	Channel     string  `json:"channel"`
	Value       float64 `json:"value"`
}

// Stats holds the computed statistics for a specific channel or overall.
type Stats struct {
	Max   float64 `json:"max"`
	Min   float64 `json:"min"`
	Avg   float64 `json:"avg"`
	Count int     `json:"count"` // Number of valid samples used in this calculation
	Sum   float64 `json:"-"`     // Temporary sum used during calculation, excluded from JSON
}

// JobStatus holds the state and results of a processing job.
type JobStatus struct {
	Status         string           `json:"status"` // e.g., "Processing", "Completed", "Error"
	AcceptedLines  int              `json:"accepted_lines"`
	RejectedLines  int              `json:"rejected_lines"`
	StatsByChannel map[string]Stats `json:"stats_by_channel,omitempty"`
	UploadTime     time.Time        `json:"upload_time"`
}

// Diagnostics holds the global runtime server metrics.
type Diagnostics struct {
	TotalReceivedSamples  int64 `json:"total_received_samples"`  // Total records received across all successful uploads
	TotalProcessedSamples int64 `json:"total_processed_samples"` // Total records processed (accepted)
	TotalInvalidLines     int64 `json:"total_invalid_lines"`     // Total records rejected due to server validation
	PendingJobs           int64 `json:"pending_jobs"`            // Number of jobs currently in the processing queue
}

// Global state to manage all jobs.
var (
	jobs = make(map[string]JobStatus)
	mu   sync.RWMutex // Mutex to protect the jobs map

	// Diagnostics
	diagnosticMu sync.RWMutex // Separate mutex for diagnostic counters
	diagnostics  Diagnostics
)

// generateJobID creates a simple unique identifier for the job.
func generateJobID() string {
	return fmt.Sprintf("job-%d", time.Now().UnixNano())
}

// isStringPrintable checks if every rune in the input string is a printable character.
func isStringPrintable(s string) bool {
	for _, r := range s {
		if !unicode.IsPrint(r) {
			return false
		}
	}
	return true
}

// processData is the core asynchronous function run in a goroutine.
func processData(jobID string, readings []SensorReading) {
	log.Printf("Starting processing for JobID: %s. Total records received: %d", jobID, len(readings))

	// Decrement pending jobs when the goroutine finishes
	defer func() {
		diagnosticMu.Lock()
		diagnostics.PendingJobs--
		diagnosticMu.Unlock()
	}()

	statsByChannel := make(map[string]Stats)
	acceptedCount := 0
	rejectedCount := 0

	// Define what constitutes a valid sample for business logic:
	// 1. Channel must not be empty.
	// 2. Channel must start with 'acc_'.
	// 3. Value must be finite and not zero (for this example).
	// 4. Channel must contain only printable characters (FIXED).
	const MinValidTimestampMs = 1000000000000 // approx. 2001, to filter out clearly bad timestamps

	for _, r := range readings {
		// Business Logic Validation (All validation happens here on the server)
		if strings.TrimSpace(r.Channel) == "" || // Check 1: Empty channel
			!strings.HasPrefix(r.Channel, "acc_") || // Check 2: Channel must start with acc_
			r.Value == 0 || // Check 3: Value is zero (example business rule)
			!isStringPrintable(r.Channel) || // General check: printable characters (using fixed function)
			r.TimestampMs < MinValidTimestampMs { // General check: reasonable timestamp

			rejectedCount++
			diagnosticMu.Lock()
			diagnostics.TotalInvalidLines++
			diagnosticMu.Unlock()
			continue // Reject and move to the next reading
		}

		// Data accepted
		acceptedCount++

		// Initialize/Update stats for the channel
		channel := r.Channel
		s, exists := statsByChannel[channel]

		if !exists {
			// Initialize for the first time
			s = Stats{Max: r.Value, Min: r.Value, Count: 0, Sum: 0}
		}

		// Update max/min
		if r.Value > s.Max {
			s.Max = r.Value
		}
		if r.Value < s.Min {
			s.Min = r.Value
		}

		// Update aggregate sum and count
		s.Sum += r.Value
		s.Count++

		statsByChannel[channel] = s // Store the updated struct
	}

	// Finalize Averages
	for channel, s := range statsByChannel {
		if s.Count > 0 {
			s.Avg = s.Sum / float64(s.Count)
		}
		s.Sum = 0 // Remove temporary sum before saving
		statsByChannel[channel] = s
	}

	// Final updates to global diagnostics
	diagnosticMu.Lock()
	diagnostics.TotalProcessedSamples += int64(acceptedCount)
	diagnosticMu.Unlock()

	// Update job status in the global map
	mu.Lock()
	jobs[jobID] = JobStatus{
		Status:         "Completed",
		AcceptedLines:  acceptedCount,
		RejectedLines:  rejectedCount,
		StatsByChannel: statsByChannel,
		UploadTime:     jobs[jobID].UploadTime,
	}
	mu.Unlock()

	log.Printf("Finished processing for JobID: %s. Accepted: %d, Rejected: %d.", jobID, acceptedCount, rejectedCount)
}

// uploadHandler handles POST requests for new data uploads.
func uploadHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Error reading request body", http.StatusInternalServerError)
		return
	}

	var readings []SensorReading
	if err := json.Unmarshal(body, &readings); err != nil {
		http.Error(w, "Invalid JSON format: "+err.Error(), http.StatusBadRequest)
		return
	}

	jobID := generateJobID()

	// Update global diagnostics
	diagnosticMu.Lock()
	diagnostics.TotalReceivedSamples += int64(len(readings))
	diagnostics.PendingJobs++
	diagnosticMu.Unlock()

	// 1. Store initial job status
	mu.Lock()
	jobs[jobID] = JobStatus{Status: "Processing", UploadTime: time.Now()}
	mu.Unlock()

	// 2. Start asynchronous processing (non-blocking)
	go processData(jobID, readings)

	// 3. Immediately return the JobID and 202 Accepted status
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{
		"job_id":  jobID,
		"message": fmt.Sprintf("Data received and processing started for %d records.", len(readings)),
	})
	log.Printf("Client requested upload. Assigned JobID: %s", jobID)
}

// statusHandler handles GET requests to check the status or retrieve results.
func statusHandler(w http.ResponseWriter, r *http.Request) {
	// Path example: /status/job-123456789
	jobID := strings.TrimPrefix(r.URL.Path, "/status/")
	if jobID == "" || jobID == "status" {
		http.Error(w, "Missing Job ID", http.StatusBadRequest)
		return
	}

	mu.RLock()
	status, exists := jobs[jobID]
	mu.RUnlock()

	if !exists {
		http.Error(w, "Job ID not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}

// diagnosticsHandler exposes runtime information about the server state.
func diagnosticsHandler(w http.ResponseWriter, r *http.Request) {
	diagnosticMu.RLock()
	currentDiagnostics := diagnostics
	diagnosticMu.RUnlock()

	// Count running/pending jobs
	// The `PendingJobs` counter is kept up to date by uploadHandler and processData defer.

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(currentDiagnostics)
	log.Printf("Admin requested diagnostics. Pending jobs: %d", currentDiagnostics.PendingJobs)
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/upload", uploadHandler)
	mux.HandleFunc("/status/", statusHandler)
	mux.HandleFunc("/admin/diagnostics", diagnosticsHandler) // New admin endpoint

	port := "8083"
	log.Printf("Server started on :%s. Ready to accept data...", port)

	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatalf("Could not start server: %v", err)
	}
}
