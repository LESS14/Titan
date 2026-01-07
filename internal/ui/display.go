package ui

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"titan-engine/internal/core"
)

var lastLineCount int

func ClearScreen() {
	fmt.Print("\033[H\033[2J")
}

func StartLoop(app *core.Titan) {
	fmt.Print("\033[?25l") // hides Cursor
	ticker := time.NewTicker(200 * time.Millisecond)
	speedTicker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	defer speedTicker.Stop()

	ClearScreen()
	fmt.Printf("\033[1;36mTITAN ENGINE\033[0m | Goroutines: %d\n", runtime.NumGoroutine())
	fmt.Println("════════════════════════════════════════════════════════════════════════════")
	fmt.Printf("%-10s %-25s %-12s %-11s %-20s\n", "ID", "PROGRESS", "SIZE/SEGS", "SPEED", "STATUS")
	fmt.Println("────────────────────────────────────────────────────────────────────────────")

	for {
		select {
		case <-app.Ctx.Done():
			fmt.Print("\033[?25h") // get our cursor back
			return
		case <-speedTicker.C:
			calcSpeed(app)
		case <-ticker.C:
			renderUI(app)
		}
	}
}

func calcSpeed(app *core.Titan) {
	app.StatusMu.RLock()
	defer app.StatusMu.RUnlock()
	for _, s := range app.Status {
		curr := atomic.LoadInt64(&s.BytesLoaded)
		diff := curr - s.LastBytes
		if diff < 0 {
			diff = 0
		}

		s.Speed = float64(diff) / 1024 / 1024
		s.LastBytes = curr
	}
}

func renderUI(app *core.Titan) {
	app.StatusMu.RLock()
	defer app.StatusMu.RUnlock()

	// We move UP N lines, where N is the number of lines we printed last time - this prevents flickering
	if lastLineCount > 0 {
		fmt.Printf("\033[%dA", lastLineCount)
	}

	keys := make([]string, 0, len(app.Status))
	for k := range app.Status {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	linesPrinted := 0
	for _, k := range keys {
		s := app.Status[k]
		currUnits := atomic.LoadInt64(&s.DoneUnits)

		pct := 0.0
		info := ""

		if s.TotalUnits > 0 {
			pct = float64(currUnits) / float64(s.TotalUnits) * 100
			if pct > 100 {
				pct = 100
			}
			if s.Mode == core.ModeHLS {
				info = fmt.Sprintf("%d/%d", currUnits, s.TotalUnits)
			} else {
				info = fmt.Sprintf("%.0f MB", float64(s.TotalUnits)/1024/1024)
			}
		} else {
			pct = -1
			info = fmt.Sprintf("%.0f MB", float64(currUnits)/1024/1024)
		}

		bar := drawBar(pct)
		statusCol := "\033[37m" // White
		if strings.Contains(s.Status, "Done") {
			statusCol = "\033[32m" // Green
		}
		if strings.Contains(s.Status, "Fail") || strings.Contains(s.Status, "Err") || strings.Contains(s.Status, "Crashed") {
			statusCol = "\033[31m" // Red
		}

		// Print line with Clear-Right (\033[K)
		fmt.Printf("\033[K\033[1m%-10s\033[0m %s %5.1f%% %-12s %5.1f MB/s %s%-20s\033[0m\n",
			s.ID, bar, pct, info, s.Speed, statusCol, s.Status)
		linesPrinted++
	}

	for i := linesPrinted; i < lastLineCount; i++ {
		fmt.Print("\033[K\n")
	}

	lastLineCount = linesPrinted
}

func drawBar(pct float64) string {
	width := 15
	if pct < 0 {
		return fmt.Sprintf("[\033[33m%s\033[0m]", "?? WAIT ??   ")
	}
	if pct > 100 {
		pct = 100
	}

	fill := int(float64(width) * pct / 100)
	if fill < 0 {
		fill = 0
	}
	if fill > width {
		fill = width
	}

	empty := width - fill
	return fmt.Sprintf("[\033[36m%s\033[30m%s\033[0m]", strings.Repeat("=", fill), strings.Repeat(".", empty))
}

func GetJobs() []core.Job {
	scanner := bufio.NewScanner(os.Stdin)
	read := func(label string) string {
		fmt.Printf("\033[1;32m? \033[0m%s: ", label)
		scanner.Scan()
		return strings.TrimSpace(scanner.Text())
	}

	ClearScreen()
	fmt.Println("TITAN ENGINE - DOWNLOADER")
	fmt.Println("─────────────────────────")
	mode := read("1. TV Pattern  2. Single  3. Batch List")
	baseDir := getDownloadDir(read)

	var jobs []core.Job
	switch mode {
	case "1":
		jobs = inputPattern(read, baseDir)
	case "2":
		jobs = inputSingle(read, baseDir)
	case "3":
		jobs = inputBatch(read, baseDir)
	default:
		fmt.Println("Invalid Selection.")
		time.Sleep(1 * time.Second)
		os.Exit(1)
	}
	return jobs
}

func getDownloadDir(ask func(string) string) string {
	home, _ := os.UserHomeDir()
	def := filepath.Join(home, "Downloads", "Titan")
	path := ask(fmt.Sprintf("Folder (Enter for '%s')", def))
	if path == "" {
		path = def
	}
	if err := os.MkdirAll(path, 0755); err != nil {
		fmt.Printf("Error creating directory: %v\n", err)
		os.Exit(1)
	}
	return path
}

func inputPattern(ask func(string) string, baseDir string) []core.Job {
	sName := ask("Series Name")
	seasonStr := ask("Season #")
	season, _ := strconv.Atoi(seasonStr)
	urlTpl := ask("URL ({ep} placeholder)")
	start, _ := strconv.Atoi(ask("Start Ep"))
	end, _ := strconv.Atoi(ask("End Ep"))

	if start == 0 || end == 0 || end < start {
		fmt.Println("Invalid Episode Range")
		return nil
	}

	safeName := regexp.MustCompile(`[^a-zA-Z0-9_\-\.]`).ReplaceAllString(sName, "_")
	dest := filepath.Join(baseDir, fmt.Sprintf("%s_S%02d", safeName, season))
	os.MkdirAll(dest, 0755)

	var jobs []core.Job
	for i := start; i <= end; i++ {
		ep := fmt.Sprintf("%02d", i)
		jobs = append(jobs, core.Job{
			ID:       fmt.Sprintf("S%02dE%s", season, ep),
			URL:      strings.ReplaceAll(urlTpl, "{ep}", ep),
			Filename: filepath.Join(dest, fmt.Sprintf("%s_S%02dE%s.mp4", safeName, season, ep)),
		})
	}
	return jobs
}

func inputSingle(ask func(string) string, baseDir string) []core.Job {
	url := ask("URL")
	name := ask("Filename")
	if name == "" {
		name = "video.mp4"
	} else if !strings.HasSuffix(name, ".mp4") && !strings.HasSuffix(name, ".mkv") {
		name += ".mp4"
	}
	return []core.Job{{ID: "Single", URL: url, Filename: filepath.Join(baseDir, name)}}
}

func inputBatch(ask func(string) string, baseDir string) []core.Job {
	path := ask("Path to file")
	f, err := os.Open(path)
	if err != nil {
		fmt.Printf("Cannot open file: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()

	var jobs []core.Job
	sc := bufio.NewScanner(f)
	i := 1
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Split(line, ",")
		url := strings.TrimSpace(parts[0])
		name := ""
		if len(parts) > 1 {
			name = strings.TrimSpace(parts[1])
		} else {
			name = fmt.Sprintf("file_%d.mp4", i)
		}

		jobs = append(jobs, core.Job{
			ID:       fmt.Sprintf("#%d", i),
			URL:      url,
			Filename: filepath.Join(baseDir, name),
		})
		i++
	}
	return jobs
}
