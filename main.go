package main

import (
	"bufio"
	"flag"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/yafaaa/pulse/internal/stats"
	"github.com/yafaaa/pulse/pinger"
	"github.com/yafaaa/pulse/storage"
)

const (
	colorReset  = "\033[0m"
	colorRed    = "\033[31m"
	colorGreen  = "\033[32m"
	colorYellow = "\033[33m"
	colorCyan   = "\033[36m"
	colorBold   = "\033[1m"
)

func readURLS(filepath string) ([]string, error) {
	file, err := os.Open(filepath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	var urls []string
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		urls = append(urls, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return urls, nil
}

func runHistoryCommand(store *storage.Store, args []string) {
	historyCmd := flag.NewFlagSet("history", flag.ExitOnError)
	urlFlag := historyCmd.String("url", "", "Target URL to inspect (e.g., https://google.com)")
	lastFlag := historyCmd.String("last", "1h", "Lookback duration (e.g., 15m, 1h, 24h)")
	_ = historyCmd.Parse(args)

	duration, err := time.ParseDuration(*lastFlag)
	if err != nil {
		fmt.Printf("Invalid --last duration %q: %v (use formats like 30m, 1h, 24h)\n", *lastFlag, err)
		os.Exit(1)
	}

	targetURL := strings.TrimSpace(*urlFlag)
	if targetURL == "" {
		fmt.Println("Error: --url flag is required (e.g., pulse history --url https://google.com --last 1h)")
		os.Exit(1)
	}
	if !strings.HasPrefix(targetURL, "http://") && !strings.HasPrefix(targetURL, "https://") {
		targetURL = "https://" + targetURL
	}

	hist, err := store.GetHistory(targetURL, time.Now().Add(-duration))
	if err != nil {
		fmt.Printf("Database query failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("\n=== Pulse History: %s (last %s) ===\n", targetURL, duration)
	if hist.Count == 0 {
		fmt.Println("No successful pings recorded in this time window.")
		return
	}

	fmt.Printf("Successful Pings : %d\n", hist.Count)
	fmt.Printf("Average Latency  : %.2f ms\n", hist.AvgLatency)
	fmt.Printf("Min Latency      : %.2f ms\n", hist.MinLatency)
	fmt.Printf("Max Latency      : %.2f ms\n", hist.MaxLatency)
}

func printStatsTable(report stats.Report, score int) {
	scoreColor := colorGreen
	statusLabel := "HEALTHY"
	if score < 50 {
		scoreColor = colorRed
		statusLabel = "CRITICAL"
	} else if score < 80 {
		scoreColor = colorYellow
		statusLabel = "DEGRADED"
	}

	trendColor := colorCyan
	if report.Trend == "DEGRADING" || report.Trend == "DOWN" {
		trendColor = colorRed
	} else if report.Trend == "IMPROVING" {
		trendColor = colorGreen
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "METRIC\tVALUE\tSTATUS")
	fmt.Fprintln(w, "------\t-----\t------")
	fmt.Fprintf(w, "Health Score\t%s%d / 100%s\t%s\n", scoreColor, score, colorReset, statusLabel)
	fmt.Fprintf(w, "Packet Loss\t%.1f%%\t(%d/%d succeeded)\n", report.PacketLoss, report.SuccessCount, report.TotalCount)
	fmt.Fprintf(w, "Avg Latency\t%.2f ms\tmin: %.2f ms | max: %.2f ms\n", report.AvgLatency, report.MinLatency, report.MaxLatency)
	fmt.Fprintf(w, "Jitter (StdDev)\t%.2f ms\t-\n", report.JitterMs)
	fmt.Fprintf(w, "Trend\t%s%s%s\t(last 5 vs baseline)\n", trendColor, report.Trend, colorReset)
	w.Flush()
}

func printASCIIGraph(records []storage.PingRecord) {
	fmt.Printf("\n%sLast %d Pings (Oldest -> Newest):%s\n", colorBold, len(records), colorReset)

	var maxLat float64
	for _, r := range records {
		if r.StatusCode > 0 && r.LatencyMs > maxLat {
			maxLat = r.LatencyMs
		}
	}
	if maxLat == 0 {
		maxLat = 1.0
	}

	const maxBarWidth = 35
	for i, r := range records {
		if r.StatusCode == 0 {
			fmt.Printf("  #%02d | %s✖ FAILED / TIMEOUT (%.0f ms)%s\n", i+1, colorRed, r.LatencyMs, colorReset)
			continue
		}

		barLen := int(math.Round((r.LatencyMs / maxLat) * maxBarWidth))
		if barLen < 1 {
			barLen = 1
		}

		barColor := colorGreen
		if r.LatencyMs > 250.0 {
			barColor = colorYellow
		}

		bar := strings.Repeat("█", barLen)
		fmt.Printf("  #%02d | %s%s%s %.2f ms\n", i+1, barColor, bar, colorReset, r.LatencyMs)
	}
}

func runAnalyzeCommand(store *storage.Store, args []string) {
	analysisCmd := flag.NewFlagSet("analyze", flag.ExitOnError)
	urlFlag := analysisCmd.String("url", "", "Target URL to analyze (e.g., google.com)")
	_ = analysisCmd.Parse(args)

	targetURL := strings.TrimSpace(*urlFlag)
	if targetURL == "" {
		fmt.Println("Error: --url flag is required")
		os.Exit(1)
	}
	if !strings.HasPrefix(targetURL, "http://") && !strings.HasPrefix(targetURL, "https://") {
		targetURL = "https://" + targetURL
	}

	records, err := store.GetRecentPings(targetURL, 20)
	if err != nil {
		fmt.Printf("Failed to fetch ping records: %v\n", err)
		os.Exit(1)
	}
	if len(records) == 0 {
		fmt.Printf("No ping records found for %s. Run `./pulse urls.txt` first.\n", targetURL)
		return
	}

	// Translate storage.PingRecord -> stats.Sample so storage and stats stay decoupled.
	samples := make([]stats.Sample, len(records))
	for i, r := range records {
		samples[i] = stats.Sample{
			StatusCode: r.StatusCode,
			LatencyMs:  r.LatencyMs,
		}
	}

	report := stats.Calculate(samples)
	score := stats.HealthScore(report)

	fmt.Printf("\n%s=== Pulse Network Analysis: %s ===%s\n\n", colorBold, targetURL, colorReset)
	printStatsTable(report, score)
	printASCIIGraph(records)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage:")
		fmt.Println("  pulse <urls-file>")
		fmt.Println("  pulse history --url <url> --last <duration>")
		fmt.Println("  pulse analyze --url <url>")
		os.Exit(1)
	}

	store, err := storage.New("pulse.db")
	if err != nil {
		fmt.Printf("Failed to initialize database: %v\n", err)
		os.Exit(1)
	}
	defer store.Close()

	if os.Args[1] == "history" {
		runHistoryCommand(store, os.Args[2:])
		return
	}
	if os.Args[1] == "analyze" {
		runAnalyzeCommand(store, os.Args[2:])
		return
	}

	urls, err := readURLS(os.Args[1])
	if err != nil {
		fmt.Printf("Unable to open file: %v\n", err)
		os.Exit(1)
	}

	p := pinger.New(5*time.Second, 5)

	var wg sync.WaitGroup
	results := make(chan pinger.Result)

	for _, url := range urls {
		wg.Add(1)
		go p.CheckURL(url, 5, &wg, results)
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	for res := range results {
		errMsg := ""
		if res.Err != nil {
			errMsg = res.Err.Error()
		}

		// Translate pinger.Result -> storage.PingRecord at the composition root.
		rec := storage.PingRecord{
			URL:        res.URL,
			StatusCode: res.StatusCode,
			LatencyMs:  res.LatencyMs,
			ErrorMsg:   errMsg,
		}
		if err := store.SavePing(rec); err != nil {
			fmt.Printf("  [DB Error] %s: %v\n", res.URL, err)
		}

		if res.Err != nil {
			fmt.Printf("  [Ping %d/5] %-35s | ERROR (%.2f ms): %v\n", res.PingNum, res.URL, res.LatencyMs, res.Err)
			continue
		}
		fmt.Printf("  [Ping %d/5] %-35s | Status: %d | Latency: %.2f ms\n", res.PingNum, res.URL, res.StatusCode, res.LatencyMs)
	}
}