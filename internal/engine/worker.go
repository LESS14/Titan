package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"titan-engine/internal/config"
	"titan-engine/internal/core"
	"titan-engine/internal/hls"
)

type ResumeState struct {
	Mode         core.DownloadMode `json:"mode"`
	TotalSize    int64             `json:"total_size"`
	Completed    []bool            `json:"completed_chunks"`
	DoneSegments []bool            `json:"done_segments"`
}

// PipeResult carries the path to the temporary file on disc so we're sure memory usage remains O(1) regardless of stream size
type PipeResult struct {
	Index    int
	TempPath string
	Size     int64
	Err      error
}

func ProcessJob(app *core.Titan, job core.Job) {
	finalPath := job.Filename
	tsPath := finalPath + ".ts"
	statePath := finalPath + ".state"

	if err := os.MkdirAll(filepath.Dir(finalPath), 0755); err != nil {
		UpdateStatus(app, job.ID, "Dir Error")
		core.Log.Error(job.ID, fmt.Errorf("mkdir failed: %w", err))
		return
	}

	UpdateStatus(app, job.ID, "Connecting...")
	cleanURL := strings.Trim(strings.ReplaceAll(job.URL, "\\", ""), "\"'")

	mode, resolvedUrl, err := sniffURL(app, cleanURL)
	if err != nil {
		core.Log.Error(fmt.Sprintf("%s Sniff", job.ID), err)
		UpdateStatus(app, job.ID, "Conn Fail")
		return
	}

	app.StatusMu.Lock()
	app.Status[job.ID].Mode = mode
	app.StatusMu.Unlock()

	if mode == core.ModeHLS {
		processHLS(app, job.ID, resolvedUrl, tsPath, finalPath, statePath)
	} else {
		processDirect(app, job.ID, resolvedUrl, finalPath, statePath)
	}
}

func sniffURL(app *core.Titan, raw string) (core.DownloadMode, string, error) {
	if err := app.RateLimiter.Wait(app.Ctx); err != nil {
		return core.ModeUnknown, "", err
	}
	u, err := url.Parse(raw)
	if err != nil {
		return core.ModeUnknown, "", err
	}
	if strings.HasSuffix(strings.ToLower(u.Path), ".m3u8") {
		return core.ModeHLS, raw, nil
	}

	req, _ := http.NewRequestWithContext(app.Ctx, "HEAD", raw, nil)
	core.MimicHeaders(req)
	resp, err := app.Client.Do(req)

	if err != nil || resp.StatusCode != 200 {
		req, _ = http.NewRequestWithContext(app.Ctx, "GET", raw, nil)
		req.Header.Set("Range", "bytes=0-0")
		core.MimicHeaders(req)
		resp, err = app.Client.Do(req)
	}
	if err != nil {
		return core.ModeUnknown, "", err
	}
	defer resp.Body.Close()

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.Contains(ct, "mpegurl") || strings.Contains(ct, "hls") {
		return core.ModeHLS, resp.Request.URL.String(), nil
	}
	return core.ModeDirect, resp.Request.URL.String(), nil
}

func processHLS(app *core.Titan, id, m3u8Url, tsPath, finalPath, statePath string) {
	UpdateStatus(app, id, "Parsing")
	segments, isComplex, err := hls.ParseM3U8(app, m3u8Url)
	if err != nil {
		core.Log.Error(fmt.Sprintf("%s Parse", id), err)
		UpdateStatus(app, id, "Parse Err")
		return
	}

	// We handle it to FFmpeg if encryption is too complex
	if isComplex {
		handleComplexHLS(app, id, m3u8Url, finalPath)
		return
	}
	state, _ := loadState(statePath)
	if state == nil || state.Mode != core.ModeHLS || len(state.DoneSegments) != len(segments) {
		state = &ResumeState{
			Mode:         core.ModeHLS,
			TotalSize:    int64(len(segments)),
			DoneSegments: make([]bool, len(segments)),
		}
	}
	setTotal(app, id, int64(len(segments)))
	allDone := true
	doneCount := 0
	for _, d := range state.DoneSegments {
		if !d {
			allDone = false
		} else {
			doneCount++
		}
	}
	if allDone {
		finalizeHLS(app, id, tsPath, finalPath, statePath)
		return
	}
	atomic.StoreInt64(&app.Status[id].DoneUnits, int64(doneCount))
	resultChan := make(chan PipeResult, config.Current.Network.HLSConcurrency)
	mergeDone := make(chan error, 1)

	go func() {
		mergeDone <- pipelineMerger(app, id, tsPath, len(segments), resultChan, statePath, state)
	}()

	jobChan := make(chan hls.SegmentJob, len(segments))
	for _, seg := range segments {
		if !state.DoneSegments[seg.Index] {
			jobChan <- seg
		}
	}
	close(jobChan)

	UpdateStatus(app, id, "Streaming")
	var wg sync.WaitGroup

	for w := 0; w < config.Current.Network.HLSConcurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seg := range jobChan {
				if app.Ctx.Err() != nil {
					return
				}

				tmpSegPath := fmt.Sprintf("%s.%d.seg", finalPath, seg.Index)
				n, err := downloadSegmentToDisk(app, seg, tmpSegPath)

				res := PipeResult{Index: seg.Index, TempPath: tmpSegPath, Size: n, Err: err}

				select {
				case resultChan <- res:
				case <-app.Ctx.Done():
					os.Remove(tmpSegPath)
				}

				if err == nil {
					atomic.AddInt64(&app.Status[id].DoneUnits, 1)
					atomic.AddInt64(&app.Status[id].BytesLoaded, n)
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	mErr := <-mergeDone
	if mErr != nil {
		if !errors.Is(mErr, context.Canceled) {
			UpdateStatus(app, id, "Failed")
			core.Log.Error(id, mErr)
		}
	} else if app.Ctx.Err() == nil {
		finalizeHLS(app, id, tsPath, finalPath, statePath)
	}
}

func pipelineMerger(app *core.Titan, id, finalPath string, totalSegments int, incoming <-chan PipeResult, statePath string, state *ResumeState) error {
	f, err := os.OpenFile(finalPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	cache := make(map[int]string)
	nextIdx := 0
	for nextIdx < totalSegments && state.DoneSegments[nextIdx] {
		nextIdx++
	}

	for nextIdx < totalSegments {
		if path, exists := cache[nextIdx]; exists {
			if err := appendAndDelete(f, path); err != nil {
				return err
			}
			delete(cache, nextIdx)
			state.DoneSegments[nextIdx] = true
			nextIdx++
			continue
		}
		select {
		case res, ok := <-incoming:
			if !ok {
				return fmt.Errorf("stream incomplete or broken pipe")
			}

			if res.Err != nil {
				if config.Current.System.AllowSkipSegments {
					app.StatusMu.Lock()
					app.Status[id].Errors++
					app.StatusMu.Unlock()
					state.DoneSegments[res.Index] = true // skips
					if res.Index == nextIdx {
						nextIdx++
					}
					if res.TempPath != "" {
						os.Remove(res.TempPath)
					}
					continue
				} else {
					return res.Err
				}
			}

			if res.Index == nextIdx {
				if err := appendAndDelete(f, res.TempPath); err != nil {
					return err
				}
				state.DoneSegments[nextIdx] = true
				nextIdx++
			} else {
				// prevent cache explosion if (it) hits the fan
				if len(cache) > 2000 {
					os.Remove(res.TempPath)
					return errors.New("pipeline cache overflow: too many out-of-order segments")
				}
				cache[res.Index] = res.TempPath
			}

			if nextIdx%10 == 0 {
				saveState(state, statePath)
			}

		case <-time.After(config.Current.GetPipelineInterval()):
			continue
		case <-app.Ctx.Done():
			return app.Ctx.Err()
		}
	}
	saveState(state, statePath)
	return nil
}

func appendAndDelete(dst *os.File, srcPath string) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	_, err = io.Copy(dst, src)
	src.Close()
	rErr := os.Remove(srcPath)

	if err != nil {
		return err
	}
	return rErr
}

func downloadSegmentToDisk(app *core.Titan, seg hls.SegmentJob, destPath string) (int64, error) {
	app.RateLimiter.Wait(app.Ctx)

	var lastErr error
	backoff := 500 * time.Millisecond

	for i := 0; i < 5; i++ {
		n, err := func() (int64, error) {
			req, _ := http.NewRequestWithContext(app.Ctx, "GET", seg.URL, nil)
			core.MimicHeaders(req)
			resp, err := app.Client.Do(req)
			if err != nil {
				return 0, err
			}
			defer resp.Body.Close()

			if resp.StatusCode != 200 {
				return 0, fmt.Errorf("status %d", resp.StatusCode)
			}

			limit := int64(50 * 1024 * 1024)
			data, err := io.ReadAll(io.LimitReader(resp.Body, limit))
			if err != nil {
				return 0, err
			}

			if seg.Key != nil {
				data, err = hls.DecryptAES128(data, seg.Key.Key, seg.Key.IV, seg.SeqID)
				if err != nil {
					return 0, err
				}
			}
			if err := os.WriteFile(destPath, data, 0644); err != nil {
				return 0, err
			}
			return int64(len(data)), nil
		}()

		if err == nil {
			return n, nil
		}

		lastErr = err
		if errors.Is(err, context.Canceled) {
			return 0, err
		}
		time.Sleep(backoff)
		backoff *= 2
	}
	return 0, lastErr
}

func processDirect(app *core.Titan, id, urlStr, finalPath, statePath string) {
	tempPath := finalPath + ".tmp"
	size, err := getContentLength(app, urlStr)

	if err != nil && size != -1 {
		core.Log.Error(fmt.Sprintf("%s Size", id), err)
		UpdateStatus(app, id, "Size Err")
		return
	}

	if size == -1 {
		UpdateStatus(app, id, "DL (Single)")
		f, _ := os.Create(tempPath)
		defer f.Close()
		if err := downloadRange(app, urlStr, f, 0, -1, id); err != nil {
			UpdateStatus(app, id, "Fail")
			return
		}
		os.Rename(tempPath, finalPath)
		verifyIntegrity(app, id, finalPath)
		return
	}

	chunks := config.Current.System.ChunksPerFile
	state, err := loadState(statePath)
	if err != nil || state.Mode != core.ModeDirect || state.TotalSize != size {
		state = &ResumeState{Mode: core.ModeDirect, TotalSize: size, Completed: make([]bool, chunks)}
		f, _ := os.Create(tempPath)
		f.Truncate(size)
		f.Close()
	}

	setTotal(app, id, size)
	chunkSize := size / int64(chunks)
	downloaded := int64(0)
	for i, done := range state.Completed {
		if done {
			if i == chunks-1 {
				downloaded += size - (int64(i) * chunkSize)
			} else {
				downloaded += chunkSize
			}
		}
	}
	atomic.StoreInt64(&app.Status[id].DoneUnits, downloaded)
	atomic.StoreInt64(&app.Status[id].BytesLoaded, downloaded)
	UpdateStatus(app, id, "Downloading")

	f, err := os.OpenFile(tempPath, os.O_WRONLY, 0644)
	if err != nil {
		core.Log.Error(id, err)
		return
	}
	defer f.Close()

	var wg sync.WaitGroup
	errChan := make(chan error, chunks)

	for i := 0; i < chunks; i++ {
		if state.Completed[i] {
			continue
		}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			start := int64(idx) * chunkSize
			end := start + chunkSize - 1
			if idx == chunks-1 {
				end = size - 1
			}
			var cErr error
			for r := 0; r < 3; r++ {
				if app.Ctx.Err() != nil {
					return
				}
				cErr = downloadRange(app, urlStr, f, start, end, id)
				if cErr == nil {
					break
				}
				time.Sleep(1 * time.Second)
			}

			if cErr != nil {
				errChan <- cErr
			} else {
				state.Completed[idx] = true
				// Note: In highly concurrent direct DL, we avoid saving state
				// inside the loop to avoid lock contention on the file.
				// We save only if the job pauses or finishes.
			}
		}(i)
	}
	wg.Wait()
	close(errChan)

	if len(errChan) > 0 {
		saveState(state, statePath)
		UpdateStatus(app, id, "Retrying")
		return
	}

	if app.Ctx.Err() == nil {
		os.Rename(tempPath, finalPath)
		os.Remove(statePath)
		verifyIntegrity(app, id, finalPath)
	}
}

func downloadRange(app *core.Titan, urlStr string, f *os.File, start, end int64, id string) error {
	app.RateLimiter.Wait(app.Ctx)

	req, _ := http.NewRequestWithContext(app.Ctx, "GET", urlStr, nil)
	if end != -1 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	}
	core.MimicHeaders(req)

	resp, err := app.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 && resp.StatusCode != 206 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}

	bufPtr := app.BufferPool.Get().([]byte)
	defer app.BufferPool.Put(bufPtr)

	offset := start
	for {
		n, rErr := resp.Body.Read(bufPtr)
		if n > 0 {
			_, wErr := f.WriteAt(bufPtr[:n], offset)
			if wErr != nil {
				return wErr
			}
			offset += int64(n)
			atomic.AddInt64(&app.Status[id].DoneUnits, int64(n))
			atomic.AddInt64(&app.Status[id].BytesLoaded, int64(n))
		}
		if rErr != nil {
			if rErr == io.EOF {
				return nil
			}
			return rErr
		}
	}
}

func getContentLength(app *core.Titan, urlStr string) (int64, error) {
	app.RateLimiter.Wait(app.Ctx)
	req, _ := http.NewRequestWithContext(app.Ctx, "HEAD", urlStr, nil)
	core.MimicHeaders(req)
	resp, err := app.Client.Do(req)
	if err == nil && resp.StatusCode == 200 && resp.ContentLength > 0 {
		resp.Body.Close()
		return resp.ContentLength, nil
	}

	req, _ = http.NewRequestWithContext(app.Ctx, "GET", urlStr, nil)
	req.Header.Set("Range", "bytes=0-0")
	core.MimicHeaders(req)
	resp, err = app.Client.Do(req)
	if err != nil {
		return -1, err
	}
	defer resp.Body.Close()

	// In case the server returns total length in Content-Range (bytes 0-0/12345)
	if cr := resp.Header.Get("Content-Range"); cr != "" {
		parts := strings.Split(cr, "/")
		if len(parts) == 2 {
			var total int64
			fmt.Sscanf(parts[1], "%d", &total)
			if total > 0 {
				return total, nil
			}
		}
	}
	if resp.ContentLength > 0 {
		return resp.ContentLength, nil
	}
	return -1, nil
}

func handleComplexHLS(app *core.Titan, id, urlStr, finalPath string) {
	UpdateStatus(app, id, "FFmpeg DL")
	if !app.HasFFmpeg {
		UpdateStatus(app, id, "Err: No FFmpeg")
		core.Log.Error(id, errors.New("complex encryption requires ffmpeg"))
		return
	}
	setTotal(app, id, -1)

	err := downloadWithFFmpeg(app, urlStr, finalPath)
	if err != nil {
		core.Log.Error(fmt.Sprintf("%s FFmpeg", id), err)
		UpdateStatus(app, id, "FFmpeg Fail")
	} else {
		setTotal(app, id, 100)
		atomic.StoreInt64(&app.Status[id].DoneUnits, 100)
		verifyIntegrity(app, id, finalPath)
	}
}

func downloadWithFFmpeg(app *core.Titan, urlStr, finalPath string) error {
	ua := config.Current.Network.UserAgent
	os.Remove(finalPath)

	args := []string{
		"-y", "-hide_banner", "-loglevel", "error",
		"-http_persistent", "0",
		"-rw_timeout", "15000000",
		"-user_agent", ua,
		"-probesize", "50M",
		"-analyzeduration", "100M",
		"-i", urlStr,
		"-c", "copy",
		"-bsf:a", "aac_adtstoasc",
		finalPath,
	}

	cmd := exec.CommandContext(app.Ctx, "ffmpeg", args...)
	cmd.Stdin = nil
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%v\nOutput: %s", err, string(out))
	}
	return nil
}

func finalizeHLS(app *core.Titan, id, tsPath, finalPath, statePath string) {
	if _, err := os.Stat(tsPath); err != nil {
		UpdateStatus(app, id, "File Missing")
		return
	}

	if app.HasFFmpeg {
		UpdateStatus(app, id, "Muxing")
		cmd := exec.CommandContext(app.Ctx, "ffmpeg", "-y", "-v", "error",
			"-i", tsPath, "-c", "copy", "-bsf:a", "aac_adtstoasc", finalPath)

		output, err := cmd.CombinedOutput()
		if err != nil {
			core.Log.Error(fmt.Sprintf("%s Mux", id), fmt.Errorf("%s", string(output)))
			os.Rename(tsPath, finalPath)
			UpdateStatus(app, id, "Mux Fail (Saved TS)")
		} else {
			os.Remove(tsPath)
			os.Remove(statePath)
			verifyIntegrity(app, id, finalPath)
		}
	} else {
		os.Rename(tsPath, finalPath)
		os.Remove(statePath)
		UpdateStatus(app, id, "Done (.ts)")
	}
}

func verifyIntegrity(app *core.Titan, id, path string) {
	UpdateStatus(app, id, "Verifying")
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	h := sha256.New()

	// Note: we only hash the first 10MB for the sake of performance
	io.CopyN(h, f, 10*1024*1024)
	sum := hex.EncodeToString(h.Sum(nil))[:6]
	UpdateStatus(app, id, "Done ["+sum+"]")
}

func loadState(path string) (*ResumeState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s ResumeState
	if json.Unmarshal(data, &s) != nil {
		return nil, err
	}
	return &s, nil
}

func saveState(s *ResumeState, path string) {
	data, _ := json.Marshal(s)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err == nil {
		os.Rename(tmp, path)
	}
}

func setTotal(app *core.Titan, id string, total int64) {
	app.StatusMu.Lock()
	if s, ok := app.Status[id]; ok {
		s.TotalUnits = total
	}
	app.StatusMu.Unlock()
}
