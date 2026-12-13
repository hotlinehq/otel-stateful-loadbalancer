package run

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// errProfilePage says the Collector's profile page did not serve a profile.
var errProfilePage = errors.New("the profile page did not serve a profile")

// The processor profile starts this long after k6 and ends this long
// before it, so it holds the run, not its start or its end.
const profileMargin = 2 * time.Second

// startProfiles takes the Collector's processor profile over the middle of
// a run of length, from its profile pages at addr. The function it gives
// waits for it, then saves the memory profile, so call it once k6 is done.
// Both go into folder, as cpu.pprof and allocs.pprof.
func startProfiles(ctx context.Context, length time.Duration, addr, folder string) func() error {
	seconds := max(1, int((length - 2*profileMargin).Seconds()))
	cpu := make(chan error, 1)
	// uncaught: a test tool; a panic here should stop the run loudly.
	go func() {
		select {
		case <-ctx.Done():
			cpu <- ctx.Err()
			return
		case <-time.After(profileMargin):
		}
		cpu <- fetchProfile(ctx, fmt.Sprintf("http://%s/debug/pprof/profile?seconds=%d", addr, seconds), filepath.Join(folder, "cpu.pprof"))
	}()
	return func() error {
		if err := <-cpu; err != nil {
			return fmt.Errorf("processor profile: %w", err)
		}
		if err := fetchProfile(ctx, "http://"+addr+"/debug/pprof/allocs", filepath.Join(folder, "allocs.pprof")); err != nil {
			return fmt.Errorf("memory profile: %w", err)
		}
		return nil
	}
}

// fetchProfile saves the profile a profile page at address serves into
// file. A processor profile takes as long as it asks for, so the wait is
// generous.
func fetchProfile(ctx context.Context, address, file string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: %s answered %s", errProfilePage, address, resp.Status)
	}
	out, err := os.Create(filepath.Clean(file))
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, resp.Body); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
