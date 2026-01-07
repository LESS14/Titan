package core

import (
	"context"
	"crypto/tls"
	"math/rand"
	"net"
	"net/http"
	"net/http/cookiejar"
	"sync"
	"time"
	"titan-engine/internal/config"

	"golang.org/x/time/rate"
)

func NewTitan() (*Titan, error) {
	jar, _ := cookiejar.New(nil)

	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   config.Current.GetTimeout(),
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     true,
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: config.Current.Network.InsecureTLS,
			MinVersion:         tls.VersionTLS12,
		},
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 50,
		IdleConnTimeout:     90 * time.Second,
	}

	var limiter *rate.Limiter
	if ms := config.Current.Network.RateLimitMs; ms > 0 {
		limit := rate.Every(time.Duration(ms) * time.Millisecond)
		limiter = rate.NewLimiter(limit, 5)
	} else {
		limiter = rate.NewLimiter(rate.Inf, 0)
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Titan{
		Status: make(map[string]*DownloadStatus),
		BufferPool: &sync.Pool{
			New: func() interface{} {
				// Allocate buffer once
				return make([]byte, config.Current.System.BufferSizeKB*1024)
			},
		},
		Client:      &http.Client{Jar: jar, Transport: transport, Timeout: 0}, // Timeout handled in loops
		RateLimiter: limiter,
		Ctx:         ctx,
		Cancel:      cancel,
		Rand:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

func MimicHeaders(req *http.Request) {
	req.Header.Set("User-Agent", config.Current.Network.UserAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Connection", "keep-alive")
	req.Header.Set("Sec-Fetch-Dest", "empty")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
}
