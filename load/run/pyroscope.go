package run

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// uploadLimit is how long one profile may take to reach Pyroscope.
const uploadLimit = time.Minute

// errPyroscopeRefused says Pyroscope did not take a profile.
var errPyroscopeRefused = errors.New("pyroscope refused the profile")

// Pyroscope is Grafana Cloud's store for profiles, where the load test
// sends the profiles it saves: URL is its address, Username the stack's
// user id and Password a token that may write profiles.
type Pyroscope struct{ URL, Username, Password string }

// PyroscopeFromEnv reads GRAFANA_PYROSCOPE_URL, GRAFANA_PYROSCOPE_USERNAME
// and GRAFANA_PYROSCOPE_PASSWORD. Without the address it is nil, and no
// profile is sent.
func PyroscopeFromEnv(env map[string]string) *Pyroscope {
	if env["GRAFANA_PYROSCOPE_URL"] == "" {
		return nil
	}
	return &Pyroscope{URL: env["GRAFANA_PYROSCOPE_URL"], Username: env["GRAFANA_PYROSCOPE_USERNAME"], Password: env["GRAFANA_PYROSCOPE_PASSWORD"]}
}

// PyroscopeName is the name a line's profiles are stored under: the same
// service name and labels as the Collector's own numbers in Grafana, where
// dots become underscores, so a profile and its numbers are found by the
// same words and never mixed with another program's. Pyroscope keeps quote
// marks as part of a value, so values are written bare. An unknown commit
// is left out rather than sent empty.
func PyroscopeName(line Line, commit string) string {
	labels := []string{"load_line=" + line.Name, "load_signal=" + string(line.Signal), "load_rate=" + strconv.Itoa(line.Rate)}
	if commit != "" {
		labels = append(labels, "service_version="+commit)
	}
	return ServiceName + "{" + strings.Join(labels, ",") + "}"
}

// Upload sends one saved profile file, in Go's pprof format, as the profile
// of the time from start to end.
func (p *Pyroscope) Upload(file, name string, start, end time.Time) error {
	raw, err := os.ReadFile(filepath.Clean(file))
	if err != nil {
		return err
	}
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	part, err := form.CreateFormFile("profile", "profile.pprof")
	if err != nil {
		return err
	}
	if _, err := part.Write(raw); err != nil {
		return err
	}
	if err := form.Close(); err != nil {
		return err
	}
	query := url.Values{"name": {name}, "from": {strconv.FormatInt(start.Unix(), 10)}, "until": {strconv.FormatInt(end.Unix(), 10)}}
	ctx, cancel := context.WithTimeout(context.Background(), uploadLimit)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(p.URL, "/")+"/ingest?"+query.Encode(), &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", form.FormDataContentType())
	req.SetBasicAuth(p.Username, p.Password)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		reason, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return fmt.Errorf("%w: it answered %s: %s", errPyroscopeRefused, resp.Status, strings.TrimSpace(string(reason)))
	}
	return nil
}
