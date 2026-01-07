package main

import (
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"titan-engine/internal/config"
	"titan-engine/internal/core"
	"titan-engine/internal/engine"
	"titan-engine/internal/ui"
)

func main() {
	if err := config.Load("config.json"); err != nil {
		fmt.Printf("Config Error: %v\nCreating default...\n", err)
		config.Current.Sanitize()
	}
	core.InitLogger("titan.log")
	defer core.CloseLogger()
	app, err := core.NewTitan()
	if err != nil {
		core.Log.Fatal("Core Init Error", err)
	}

	checkSystem(app)

	jobs := ui.GetJobs()
	if len(jobs) == 0 {
		return
	}
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigChan
		ui.ClearScreen()
		fmt.Println("\n\n🚨 GRACEFUL SHUTDOWN INITIATED...")
		app.Cancel()
	}()

	go ui.StartLoop(app)
	engine.RunBatch(app, jobs)

	app.Cancel()
	time.Sleep(500 * time.Millisecond)
	ui.ClearScreen()
	fmt.Println("Done.")
}

func checkSystem(app *core.Titan) {
	if _, err := exec.LookPath("ffmpeg"); err == nil {
		app.HasFFmpeg = true
	} else {
		fmt.Println("\033[33m[WARN] FFmpeg missing. Files will remain as .ts\033[0m")
		time.Sleep(2 * time.Second)
	}

	testFile := "write_test.tmp"
	if err := os.WriteFile(testFile, []byte("test"), 0644); err != nil {
		core.Log.Fatal("Disk Write Error", fmt.Errorf("cannot write to current directory: %v", err))
	}
	os.Remove(testFile)
}
