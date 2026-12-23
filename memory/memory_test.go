package memory_test

import (
	"testing"

	"github.com/neyoshiiuem/go-jobqueue"
	"github.com/neyoshiiuem/go-jobqueue/jobqueuetest"
	"github.com/neyoshiiuem/go-jobqueue/memory"
)

func newBackend(*testing.T) jobqueue.Backend { return memory.New() }

func TestBackendContract(t *testing.T) { jobqueuetest.RunBackendTests(t, newBackend) }

func TestWorker(t *testing.T) { jobqueuetest.RunWorkerTests(t, newBackend) }
