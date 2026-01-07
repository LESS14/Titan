package core

import (
	"context"
	"math/rand"
	"net/http"
	"sync"

	"golang.org/x/time/rate"
)

type DownloadMode int

const (
	ModeUnknown DownloadMode = iota
	ModeDirect
	ModeHLS
)

type Job struct {
	ID       string
	URL      string
	Filename string
}

type DownloadStatus struct {
	ID          string
	Mode        DownloadMode
	TotalUnits  int64
	DoneUnits   int64
	BytesLoaded int64
	Status      string
	LastBytes   int64
	Speed       float64
	Errors      int
}

type Titan struct {
	Client      *http.Client
	Status      map[string]*DownloadStatus
	StatusMu    sync.RWMutex
	BufferPool  *sync.Pool
	RateLimiter *rate.Limiter
	Ctx         context.Context
	Cancel      context.CancelFunc
	Rand        *rand.Rand
	HasFFmpeg   bool
}
