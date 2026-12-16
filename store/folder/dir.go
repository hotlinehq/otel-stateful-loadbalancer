package folder

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

// tempPrefix starts the name of a file still being written. A chain reads
// no such name, so a crash that leaves one behind does no harm.
const tempPrefix = ".tmp-"

// dir is a real folder, as the chain calls it. A file is made whole before
// its name shows: written under a temporary name and synced, then linked to
// its name, which fails if the name is taken, then the folder is synced, so
// the name is on disk before Create returns (requirements.md, point 2).
// Link works the same on a local disk and on NFS 4.1.
type dir struct {
	path string
}

func (d dir) List(context.Context) ([]string, error) {
	entries, err := os.ReadDir(d.path)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names, nil
}

// Read opens the name inside the folder only: a name the chain gives never
// leaves it, and the root makes sure of that.
func (d dir) Read(_ context.Context, name string) ([]byte, error) {
	file, err := os.OpenInRoot(d.path, name)
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(file)
	return body, errors.Join(err, file.Close())
}

func (d dir) Create(_ context.Context, name string, body []byte) (bool, error) {
	temp, err := d.writeTemp(body)
	defer func() { _ = os.Remove(temp) }()
	if err != nil {
		return false, err
	}
	err = os.Link(temp, filepath.Join(d.path, name))
	if errors.Is(err, fs.ErrExist) {
		return false, nil
	}
	if err == nil {
		err = d.sync()
	}
	return err == nil, err
}

// writeTemp writes body to a new file under a temporary name, synced, and
// gives its path.
func (d dir) writeTemp(body []byte) (string, error) {
	temp, err := os.CreateTemp(d.path, tempPrefix+"*")
	if err != nil {
		return "", err
	}
	_, err = temp.Write(body)
	if err == nil {
		err = temp.Sync()
	}
	return temp.Name(), errors.Join(err, temp.Close())
}

func (d dir) Remove(_ context.Context, name string) error {
	err := os.Remove(filepath.Join(d.path, name))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// sync writes the folder's names to disk.
func (d dir) sync() error {
	folder, err := os.Open(d.path)
	if err == nil {
		err = errors.Join(folder.Sync(), folder.Close())
	}
	return err
}
