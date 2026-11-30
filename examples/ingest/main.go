package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	pulse "github.com/m6yf/pulse-go"
)

func run() (err error) {
	seeds, token, spool := os.Getenv("PULSE_SEEDS"), os.Getenv("PULSE_TOKEN"), os.Getenv("PULSE_SPOOL")
	if seeds == "" || token == "" || spool == "" {
		return errors.New("set PULSE_SEEDS, PULSE_TOKEN and PULSE_SPOOL")
	}
	if err := os.MkdirAll(filepath.Dir(spool), 0700); err != nil {
		return err
	}
	writer, err := pulse.OpenWriter(pulse.WriterConfig{
		Config: pulse.Config{
			Cluster: "quickstart", Seeds: strings.Split(seeds, ","),
			Token: token, SpoolPath: spool,
		},
		Batch: pulse.BatchPolicy{MaxEvents: 1000, MaxDelay: 2 * time.Second},
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, writer.Close()) }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	line := fmt.Sprintf("sdk_demo,host=quickstart value=1i %d", time.Now().UnixNano())
	if err := writer.WriteEvent([]byte(line)); err != nil {
		return err
	}
	if err := writer.Flush(ctx); err != nil {
		return err
	}
	fmt.Println("Pulse confirmed the write to sdk_demo.")
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
