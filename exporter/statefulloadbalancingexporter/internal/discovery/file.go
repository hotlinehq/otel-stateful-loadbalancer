package discovery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"go.yaml.in/yaml/v3"
)

var (
	// errNoEndMarker refuses a file whose last line is not YAML's end
	// marker: it may have been read while half written (Peter, 2026-12-10,
	// Q9).
	errNoEndMarker = errors.New("the file does not end with the YAML end marker ... on its own line, so it may be half written")
	// errUnusableAddress refuses a file that lists an address the
	// protocol cannot use.
	errUnusableAddress = errors.New("the file lists an address the protocol cannot use")
)

// File reads the receivers from a YAML file: `receivers:` and a list of
// addresses, as `static` takes them, then `...` on the last line (Peter,
// 2026-12-10, Q8 and Q9). usable says whether the protocol can use an
// address; one it cannot refuses the whole file.
func File(path string, usable func(address string) bool) Lookup {
	return func(context.Context) ([]string, error) {
		content, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return nil, err
		}
		if !endsWithMarker(content) {
			return nil, errNoEndMarker
		}
		var listed struct {
			Receivers []string `yaml:"receivers"`
		}
		decoder := yaml.NewDecoder(bytes.NewReader(content))
		decoder.KnownFields(true)
		if err := decoder.Decode(&listed); err != nil {
			return nil, err
		}
		for _, address := range listed.Receivers {
			if !usable(address) {
				return nil, fmt.Errorf("%w: %q", errUnusableAddress, address)
			}
		}
		return listed.Receivers, nil
	}
}

// endsWithMarker says whether the last line that is not blank is `...`.
func endsWithMarker(content []byte) bool {
	trimmed := bytes.TrimRight(content, " \t\r\n")
	return bytes.Equal(trimmed, []byte("...")) || bytes.HasSuffix(trimmed, []byte("\n..."))
}
