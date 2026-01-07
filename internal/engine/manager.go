package engine

import (
	"fmt"
	"runtime/debug"
	"sync"
	"time"
	"titan-engine/internal/config"
	"titan-engine/internal/core"
)

func RunBatch(app *core.Titan, jobs []core.Job) {
	sem := make(chan struct{}, config.Current.Network.MaxConcurrentJobs)
	var wg sync.WaitGroup

	for i, job := range jobs {
		if app.Ctx.Err() != nil {
			break
		}

		// Jitter here prevents Thundering Herd
		if i > 0 {
			time.Sleep(time.Duration(500+app.Rand.Intn(1500)) * time.Millisecond)
		}

		app.StatusMu.Lock()
		app.Status[job.ID] = &core.DownloadStatus{ID: job.ID, Status: "Pending"}
		app.StatusMu.Unlock()

		sem <- struct{}{}
		wg.Add(1)

		go func(j core.Job) {
			defer wg.Done()
			defer func() { <-sem }()
			defer func() {
				if r := recover(); r != nil {
					core.Log.Error(fmt.Sprintf("Panic in %s", j.ID), fmt.Errorf("%v\n%s", r, debug.Stack()))
					UpdateStatus(app, j.ID, "Crashed")
				}
			}()
			ProcessJob(app, j)
		}(job)
	}
	wg.Wait()
}

func UpdateStatus(app *core.Titan, id, msg string) {
	app.StatusMu.Lock()
	if s, ok := app.Status[id]; ok {
		s.Status = msg
	}
	app.StatusMu.Unlock()
}
