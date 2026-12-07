package storage

import (
	"database/sql"
	"time"

	_ "modernc.org/sqlite"
)


type PingRecord struct {
	URL        string
	StatusCode int
	LatencyMs  float64
	ErrorMsg   string
	CreatedAt  string
}


type HistoryStats struct {
	Count      int
	AvgLatency float64
	MinLatency float64
	MaxLatency float64
}


type Store struct {
	db *sql.DB
}


func New(dbPath string) (*Store, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}

	schema := `
	CREATE TABLE IF NOT EXISTS pings (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		url TEXT NOT NULL,
		status_code INTEGER NOT NULL,
		latency_ms REAL NOT NULL,
		error_msg TEXT,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);
	CREATE INDEX IF NOT EXISTS idx_pings_url_created_at ON pings (url, created_at);
	`

	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}

	return &Store{db: db}, nil
}


func (s *Store) Close() error {
	return s.db.Close()
}


func (s *Store) SavePing(r PingRecord) error {
	query := `INSERT INTO pings (url, status_code, latency_ms, error_msg) VALUES (?, ?, ?, ?)`
	_, err := s.db.Exec(query, r.URL, r.StatusCode, r.LatencyMs, r.ErrorMsg)
	return err
}


func (s *Store) GetHistory(url string, since time.Time) (HistoryStats, error) {
	cutoff := since.UTC().Format("2006-01-02 15:04:05")

	query := `
	SELECT COUNT(*), AVG(latency_ms), MIN(latency_ms), MAX(latency_ms)
	FROM pings
	WHERE url = ? AND created_at >= ? AND status_code > 0;`

	var count int
	var avgLat, minLat, maxLat sql.NullFloat64

	err := s.db.QueryRow(query, url, cutoff).Scan(&count, &avgLat, &minLat, &maxLat)
	if err != nil {
		return HistoryStats{}, err
	}

	if count == 0 || !avgLat.Valid {
		return HistoryStats{}, nil
	}

	return HistoryStats{
		Count:      count,
		AvgLatency: avgLat.Float64,
		MinLatency: minLat.Float64,
		MaxLatency: maxLat.Float64,
	}, nil
}

func (s *Store) GetRecentPings(url string, limit int) ([]PingRecord, error) {
	query := `
	SELECT status_code, latency_ms, created_at
	FROM pings
	WHERE url = ?
	ORDER BY id DESC
	LIMIT ?;`

	dbRows, err := s.db.Query(query, url, limit)
	if err != nil {
		return nil, err
	}
	defer dbRows.Close()

	var records []PingRecord
	for dbRows.Next() {
		r := PingRecord{URL: url}
		if err := dbRows.Scan(&r.StatusCode, &r.LatencyMs, &r.CreatedAt); err != nil {
			return nil, err
		}
		records = append(records, r)
	}
	if err := dbRows.Err(); err != nil {
		return nil, err
	}

	// Reverse to chronological order (oldest -> newest) for trend and graph output.
	for i, j := 0, len(records)-1; i < j; i, j = i+1, j-1 {
		records[i], records[j] = records[j], records[i]
	}

	return records, nil
}