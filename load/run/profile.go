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
// the run, from its profile pages at addr. The function it gives waits for
// it, then saves the memory profile, so call it once k6 is done. Both go
// into folder and, when Pyroscope is set, to Pyroscope; a failed upload is
// only a warning, as the files are in the results anyway.
func startProfiles(o Options, line Line, build Build, addr, folder string) func() error {
	began := time.Now()
	seconds := max(1, int((line.Duration - 2*profileMargin).Seconds()))
	cpu := make(chan error, 1)
	// uncaught: a test tool; a panic here should stop the run loudly.
	go func() {
		time.Sleep(profileMargin)
		cpu <- fetchProfile(fmt.Sprintf("http://%s/debug/pprof/profile?seconds=%d", addr, seconds), filepath.Join(folder, "cpu.pprof"))
	}()
	return func() error {
		if err := <-cpu; err != nil {
			return fmt.Errorf("processor profile: %w", err)
		}
		if err := fetchProfile("http://"+addr+"/debug/pprof/allocs", filepath.Join(folder, "allocs.pprof")); err != nil {
			return fmt.Errorf("memory profile: %w", err)
		}
		pyroscope := PyroscopeFromEnv(o.Env)
		if pyroscope == nil {
			return nil
		}
		for _, name := range []string{"cpu.pprof", "allocs.pprof"} {
			if err := pyroscope.Upload(filepath.Join(folder, name), PyroscopeName(line, build.Commit), began, time.Now()); err != nil {
				o.say("warning: sending %s to Pyroscope failed: %v\n", name, err)
			}
		}
		return nil
	}
}

// fetchProfile saves the profile a profile page at address serves into
// file. A processor profile takes as long as it asks for, so the wait is
// generous.
func fetchProfile(address, file string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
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
