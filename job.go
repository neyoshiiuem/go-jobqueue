package jobqueue

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"
)

// Job is a unit of work stored by a Backend.
type Job struct {
	ID          string    `json:"id"`
	Type        string    `json:"type"`
	Payload     []byte    `json:"payload"`
	Attempts    int       `json:"attempts"`     // claims so far, including the current one
	MaxAttempts int       `json:"max_attempts"` // claims allowed before the job is dead-lettered
	UniqueKey   string    `json:"unique_key,omitempty"`
	LastError   string    `json:"last_error,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	RunAt       time.Time `json:"run_at"` // earliest time the job may be claimed

	// LeaseToken identifies the current claim. Ack, Retry, Kill and
	// Heartbeat must present it, so a worker whose lease expired cannot
	// complete a job that has since been handed to another worker.
	LeaseToken string `json:"-"`
}

// Stats is a point-in-time count of jobs per state.
type Stats struct {
	Ready     int64 `json:"ready"`     // pending and due now
	Scheduled int64 `json:"scheduled"` // pending with run_at in the future
	InFlight  int64 `json:"in_flight"` // leased to a worker
	Dead      int64 `json:"dead"`      // in the dead-letter queue
}

var (
	// ErrNoJob is returned by Backend.Claim when no job is due.
	ErrNoJob = errors.New("jobqueue: no job available")
	// ErrLeaseLost is returned when a lease token no longer owns the job,
	// usually because the lease expired and the job was reclaimed.
	ErrLeaseLost = errors.New("jobqueue: lease lost")
	// ErrNotFound is returned when a job does not exist in the expected state.
	ErrNotFound = errors.New("jobqueue: job not found")
)

// NewID returns a random 128-bit identifier in hex.
func NewID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("jobqueue: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}
