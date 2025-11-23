package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"
)

const (
	serverURL       = "http://localhost:8083"
	csvFile         = "sensor_data.csv"
	pollingInterval = 1 * time.Second
	maxAttempts     = 10
)

// SensorReading defines the structure for the data.
type SensorReading struct {
	TimestampMs int64   `json:"timestamp_ms"`
	DeviceID    string  `json:"device_id"`
	Channel     string  `json:"channel"`
	Value       float64 `json:"value"`
}

// ServerResponse is used to parse the initial upload response.
type ServerResponse struct {
	JobID   string `json:"job_id"`
	Message string `json:"message"`
}

// JobStatus matches the server's JobStatus structure.
type JobStatus struct {
	Status         string           `json:"status"`
	AcceptedLines  int              `json:"accepted_lines"`
	RejectedLines  int              `json:"rejected_lines"`
	StatsByChannel map[string]Stats `json:"stats_by_channel,omitempty"`
}

// Stats matches the server's Stats struct.
type Stats struct {
	Max   float64 `json:"max"`
	Min   float64 `json:"min"`
	Avg   float64 `json:"avg"`
	Count int     `json:"count"`
}

// createDummyCSV generates a sample CSV file with the new 4-column format.
// It includes intentionally malformed lines to test server robustness.
func createDummyCSV(filename string) error {
	file, err := os.Create(filename)
	if err != nil {
		return fmt.Errorf("failed to create CSV file: %w", err)
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	// Write header (timestamp_ms, device_id, channel, value)
	writer.Write([]string{"timestamp_ms", "device_id", "channel", "value"})

	// Write sample data (14 lines in total)
	data := [][]string{
		// Good data: acc_x (Accepted by server)
		{strconv.FormatInt(time.Now().Add(-5*time.Minute).UnixMilli(), 10), "S001", "acc_x", "0.512"},
		{strconv.FormatInt(time.Now().Add(-4*time.Minute).UnixMilli(), 10), "S001", "acc_x", "0.620"},
		{strconv.FormatInt(time.Now().Add(-3*time.Minute).UnixMilli(), 10), "S001", "acc_x", "0.455"},
		// Bad data: temp (Rejected by NEW server rule)
		{strconv.FormatInt(time.Now().Add(-2*time.Minute).UnixMilli(), 10), "S002", "temp", "25.9"},
		{strconv.FormatInt(time.Now().Add(-1*time.Minute).UnixMilli(), 10), "S002", "temp", "26.3"},
		// Good data: acc_y (Accepted by server)
		{strconv.FormatInt(time.Now().UnixMilli(), 10), "S001", "acc_y", "0.101"},
		// Intentionally corrupt data (Rejected by client parsing)
		{strconv.FormatInt(time.Now().Add(1*time.Minute).UnixMilli(), 10), "S003", "light", "200Lux"}, // Invalid value type
		// Rejected by server (Value=0, but client passes acc_ check)
		{strconv.FormatInt(time.Now().Add(2*time.Minute).UnixMilli(), 10), "S001", "acc_x", "0.0"},
		// Intentionally malformed data (Rejected by server empty channel)
		{strconv.FormatInt(time.Now().Add(3*time.Minute).UnixMilli(), 10), "S004", "", "55.0"},
		// Bad data: temp (Rejected by NEW server rule)
		{strconv.FormatInt(time.Now().Add(4*time.Minute).UnixMilli(), 10), "S002", "temp", "25.0"},
		// Good data: acc_y (Accepted by server)
		{strconv.FormatInt(time.Now().Add(5*time.Minute).UnixMilli(), 10), "S001", "acc_y", "0.900"},
		// Malformed rows (Rejected by client field count)
		{strconv.FormatInt(time.Now().Add(6*time.Minute).UnixMilli(), 10), "S005", "press"},
		// Bad data: temp (Rejected by NEW server rule)
		{strconv.FormatInt(time.Now().Add(7*time.Minute).UnixMilli(), 10), "S002", "temp", "25.5"},
		// Another acc_x (Accepted by server)
		{strconv.FormatInt(time.Now().Add(8*time.Minute).UnixMilli(), 10), "S001", "acc_x", "0.500"},
	}

	for _, record := range data {
		if err := writer.Write(record); err != nil {
			return fmt.Errorf("failed to write record to CSV: %w", err)
		}
	}

	log.Printf("Successfully created dummy file: %s with %d records (includes bad data).", filename, len(data))
	return nil
}

// readCSV reads the local CSV, performs minimal structural parsing, and converts
// successfully parsed lines into SensorReading structs.
func readCSV(filename string) ([]SensorReading, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("could not open CSV file: %w", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)

	// Read the header row (and discard it)
	if _, err := reader.Read(); err != nil && err != io.EOF {
		return nil, fmt.Errorf("failed to read CSV header: %w", err)
	}

	var readings []SensorReading
	var rejectedLines int
	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Printf("Error reading raw CSV record (skipping): %v", err)
			rejectedLines++
			continue
		}

		// --- Minimal Structural Parsing (Necessary to create a valid Go struct/JSON) ---

		// 1. Field Count Check (Essential to prevent index out of bounds panic)
		if len(record) < 4 {
			log.Printf("Rejected client CSV line (Structural Error): too few fields (%d). Raw line: %v", len(record), record)
			rejectedLines++
			continue
		}

		// 2. Parse timestamp_ms (int64)
		tsMs, err := strconv.ParseInt(record[0], 10, 64)
		if err != nil {
			log.Printf("Rejected client CSV line (Structural Error): invalid timestamp '%s'. Raw line: %v", record[0], record)
			rejectedLines++
			continue
		}

		// 3. Parse value (float64)
		value, err := strconv.ParseFloat(record[3], 64)
		if err != nil {
			log.Printf("Rejected client CSV line (Structural Error): invalid value '%s'. Raw line: %v", record[3], record)
			rejectedLines++
			continue
		}

		// Create the struct and proceed to upload.
		reading := SensorReading{
			TimestampMs: tsMs,
			DeviceID:    record[1],
			Channel:     record[2],
			Value:       value,
		}

		readings = append(readings, reading)
	}
	log.Printf("Client finished reading CSV: %d records prepared for upload, %d records rejected locally (due to structural errors).", len(readings), rejectedLines)
	return readings, nil
}

// sendDataToServer uploads the sensor data and retrieves the JobID.
func sendDataToServer(readings []SensorReading) (string, error) {
	payload, err := json.Marshal(readings)
	if err != nil {
		return "", fmt.Errorf("failed to marshal data to JSON: %w", err)
	}

	resp, err := http.Post(serverURL+"/upload", "application/json", bytes.NewBuffer(payload))
	if err != nil {
		return "", fmt.Errorf("failed to connect to server at %s: %w", serverURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("server responded with status %d: %s", resp.StatusCode, string(body))
	}

	var serverResp ServerResponse
	if err := json.NewDecoder(resp.Body).Decode(&serverResp); err != nil {
		return "", fmt.Errorf("failed to decode server response: %w", err)
	}

	fmt.Println("\n---------------------------------------------------------")
	fmt.Printf("Upload successful! Server message: %s\n", serverResp.Message)
	fmt.Printf("Received Job ID: %s (Now polling for results...)\n", serverResp.JobID)
	fmt.Println("---------------------------------------------------------")

	return serverResp.JobID, nil
}

// pollStatus polls the server until the job is complete or max attempts are reached.
func pollStatus(jobID string) (*JobStatus, error) {
	url := fmt.Sprintf("%s/status/%s", serverURL, jobID)

	for i := 0; i < maxAttempts; i++ {
		resp, err := http.Get(url)
		if err != nil {
			log.Printf("Polling attempt %d/%d failed: %v", i+1, maxAttempts, err)
			time.Sleep(pollingInterval)
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusNotFound {
			return nil, fmt.Errorf("job ID %s not found on server", jobID)
		}

		var status JobStatus
		if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
			return nil, fmt.Errorf("failed to decode job status: %w", err)
		}

		fmt.Printf("Polling: Job %s Status: %s (Accepted: %d, Rejected: %d)\n", jobID, status.Status, status.AcceptedLines, status.RejectedLines)

		if status.Status == "Completed" {
			return &status, nil
		}

		if status.Status == "Error" {
			return nil, fmt.Errorf("job processing failed on the server side")
		}

		time.Sleep(pollingInterval)
	}

	return nil, fmt.Errorf("max polling attempts reached. Job %s is still not completed", jobID)
}

// getDiagnostics retrieves the server's runtime information.
func getDiagnostics() {
	url := fmt.Sprintf("%s/admin/diagnostics", serverURL)
	resp, err := http.Get(url)
	if err != nil {
		log.Printf("Could not retrieve diagnostics: %v", err)
		return
	}
	defer resp.Body.Close()

	var diag map[string]int64
	if err := json.NewDecoder(resp.Body).Decode(&diag); err != nil {
		log.Printf("Failed to decode diagnostics: %v", err)
		return
	}

	fmt.Println("\n--- SERVER DIAGNOSTICS ---")
	fmt.Printf("Total Received Samples: %d\n", diag["total_received_samples"])
	fmt.Printf("Total Processed Samples: %d\n", diag["total_processed_samples"])
	fmt.Printf("Total Invalid Lines (Server-side): %d\n", diag["total_invalid_lines"])
	fmt.Printf("Pending Work/Backlog: %d\n", diag["pending_jobs"])
	fmt.Println("--------------------------")
}

func main() {
	// 1. Check if the CSV file exists. Create it only if it doesn't.
	if _, err := os.Stat(csvFile); os.IsNotExist(err) {
		if err := createDummyCSV(csvFile); err != nil {
			log.Fatal(err)
		}
	} else if err != nil {
		// Handle other possible errors from os.Stat
		log.Fatalf("Error checking file existence: %v", err)
	} else {
		log.Printf("Using existing CSV file: %s", csvFile)
	}

	// 2. Read the data from the CSV file (robustly)
	readings, err := readCSV(csvFile)
	if err != nil {
		log.Fatalf("Fatal error reading CSV: %v", err)
	}

	// 3. Send data to the server and get the JobID
	jobID, err := sendDataToServer(readings)
	if err != nil {
		log.Fatalf("Fatal error sending data: %v", err)
	}

	// 4. Poll the server for the result using the JobID
	status, err := pollStatus(jobID)
	if err != nil {
		log.Fatalf("Fatal error during polling: %v", err)
	}

	// 5. Display the final detailed statistics
	fmt.Println("\n=========================================================")
	fmt.Printf("✅ Processing Complete! Results for Job ID: %s\n", jobID)
	fmt.Printf("   Total Accepted Lines: %d\n", status.AcceptedLines)
	fmt.Printf("   Total Rejected Lines: %d\n", status.RejectedLines)
	fmt.Println("---------------------------------------------------------")

	// Display stats grouped by channel
	for channel, stats := range status.StatsByChannel {
		fmt.Printf("   CHANNEL: %s (Count: %d)\n", channel, stats.Count)
		fmt.Printf("     Max Value: %.3f\n", stats.Max)
		fmt.Printf("     Min Value: %.3f\n", stats.Min)
		fmt.Printf("     Avg Value: %.3f\n", stats.Avg)
	}
	fmt.Println("=========================================================")

	// 6. Retrieve and display server diagnostics
	getDiagnostics()
}
