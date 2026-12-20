package resilient

import (
	"container/list"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// DiskCache is a Cache storing one file per entry under a directory (dir/<h[:2]>/<h>, h = SHA-256 of the key, mode
// 0600), bounded to maxBytes with least-recently-used eviction. Writes go through a temp file and a rename, so readers
// never see a partial entry. Files are not synced, so a crash can leave one cut short or damaged; its length and
// checksum (see EncodeCachedResponse) then fail to match, and it is removed and treated as a miss. An entry in another
// release's format (see ErrCacheEntryVersion) is a miss left in place until a Set replaces it or eviction removes it.
// The index is rebuilt from the directory at start-up, looking only at its own two-hex-character shard directories, so
// dir may be shared with other files, and ordered by the files' modification times, which a Get also updates, so that
// entries read often, such as Vary markers and URL generation records, outlive those that aren't. Those count against
// maxBytes, and in Len, as any entry does (see NewCacheTransport). One process per directory is expected (others are
// tolerated but make size accounting approximate, and one's start-up may remove another's in-flight temp files).
type DiskCache struct {
	dir      string
	maxBytes int64
	mu       sync.Mutex
	// front = most recently used; values are *diskItem.
	lru *list.List

	items map[string]*list.Element
	bytes int64
}

// NewDiskCache opens (creating if needed) a disk cache in dir. maxBytes <= 0 means unlimited.
//
//nolint:gocyclo
func NewDiskCache(dir string, maxBytes int64) (*DiskCache, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("client: creating disk cache: %w", err)
	}

	d := &DiskCache{dir: dir, maxBytes: maxBytes, lru: list.New(), items: make(map[string]*list.Element)}
	// WalkDir doesn't follow a symlinked root, so scan the directory it names.
	root := dir
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		root = resolved
	}

	type found struct {
		name string
		size int64
		mod  time.Time
	}

	var files []found

	err := filepath.WalkDir(root, func(path string, e fs.DirEntry, err error) error {
		if err != nil {
			if path == root {
				return err
			}

			return nil // an unreadable entry isn't ours to worry about.
		}

		if e.IsDir() {
			// Only descend into our shard directories (two hex characters, directly under the root): the directory may
			// be shared.
			if path != root && (filepath.Dir(path) != root || !isShardName(e.Name())) {
				return fs.SkipDir
			}

			return nil
		}

		if filepath.Dir(path) == root {
			return nil
		}

		name := e.Name()
		if strings.HasPrefix(name, ".tmp-") {
			//nolint:gosec // Only removes a temporary file inside the cache directory left by an interrupted write.
			_ = os.Remove(path)

			return nil
		}

		if !isEntryName(name) || filepath.Base(filepath.Dir(path)) != name[:2] {
			return nil
		}

		if info, err := e.Info(); err == nil {
			files = append(files, found{name, info.Size(), info.ModTime()})
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("client: scanning disk cache: %w", err)
	}

	slices.SortFunc(files, func(a, b found) int { return a.mod.Compare(b.mod) })

	for _, f := range files { // oldest first, so the newest ends up most recent.
		d.touch(f.name, f.size)
	}

	for _, victim := range d.evict() {
		os.Remove(d.path(victim))
	}

	return d, nil
}

func isShardName(s string) bool {
	return len(s) == 2 && isLowerHex(s)
}

func isEntryName(s string) bool {
	return len(s) == 64 && isLowerHex(s)
}

func isLowerHex(s string) bool {
	if strings.ToLower(s) != s {
		return false
	}

	_, err := hex.DecodeString(s)

	return err == nil
}

func (d *DiskCache) path(name string) string {
	return filepath.Join(d.dir, name[:2], name)
}

// Get implements [Cache], reading the entry stored for key.
func (d *DiskCache) Get(_ context.Context, key string) (*CachedResponse, bool, error) {
	name := hashCacheKey(key)

	data, read, err := readFile(d.path(name))
	if errors.Is(err, fs.ErrNotExist) {
		d.forget(name)
		return nil, false, nil
	}

	if err != nil {
		return nil, false, err
	}

	r, err := DecodeCachedResponse(key, data)
	if errors.Is(err, ErrCacheEntryVersion) {
		return nil, false, nil // another release's entry: leave it, and let a Set replace it.
	}

	if err != nil {
		d.removeCorrupt(name, read)
		return nil, false, nil
	}

	// Index it only if the file read is still the one in place: a Delete or eviction since may have removed it, and a
	// Set since has indexed its own file.
	d.mu.Lock()
	if cur, err := os.Stat(d.path(name)); err == nil && os.SameFile(cur, read) {
		d.touch(name, int64(len(data)))
	}
	d.mu.Unlock()
	// The index is rebuilt in modification-time order, so a read must count as a use there too: a Vary marker, written
	// once, is read for every request for its resource. Best effort: a failure only makes the entry look older.
	now := time.Now()
	_ = os.Chtimes(d.path(name), now, now)

	return r, true, nil
}

// Set implements [Cache], writing r for key.
func (d *DiskCache) Set(_ context.Context, key string, r *CachedResponse) error {
	_, err := d.write(key, r, false)
	return err
}

// Add stores r under key unless key holds an entry file already, and reports whether it did (see CacheAdder). The file
// is linked into place, which fails if one is there, so Add is atomic between processes sharing the directory too, on
// file systems with hard links; on others, it checks for the file first under the lock, which only covers this process.
func (d *DiskCache) Add(_ context.Context, key string, r *CachedResponse) (bool, error) {
	return d.write(key, r, true)
}

// write writes r to key's file, through a temp file, and reports whether it did: with exclusive set, it doesn't replace
// an existing file.
//
//nolint:gocyclo
func (d *DiskCache) write(key string, r *CachedResponse, exclusive bool) (bool, error) {
	data, err := EncodeCachedResponse(key, r)
	if err != nil {
		return false, err
	}

	name := hashCacheKey(key)

	if d.maxBytes > 0 && int64(len(data)) > d.maxBytes {
		if exclusive {
			return false, nil
		}

		return false, d.remove(name)
	}

	sub := filepath.Dir(d.path(name))

	if err := os.MkdirAll(sub, 0o700); err != nil {
		return false, err
	}

	tmp, err := os.CreateTemp(sub, ".tmp-*") // mode 0600.
	if err != nil {
		return false, err
	}
	defer os.Remove(tmp.Name()) // fails once renamed.

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return false, err
	}

	if err := tmp.Close(); err != nil {
		return false, err
	}
	// The rename, the index update and evicting victims' files happen under the lock, so that no other Set or Delete
	// can put a file in place between an entry leaving the index and its file being removed.
	d.mu.Lock()
	defer d.mu.Unlock()

	if exclusive {
		err := os.Link(tmp.Name(), d.path(name))
		switch {
		case errors.Is(err, fs.ErrExist):
			return false, nil
		case err != nil:
			// No hard links here: check, then rename, under the lock.
			if _, serr := os.Stat(d.path(name)); !errors.Is(serr, fs.ErrNotExist) {
				return false, serr
			}

			if err := os.Rename(tmp.Name(), d.path(name)); err != nil {
				return false, err
			}
		}
	} else if err := os.Rename(tmp.Name(), d.path(name)); err != nil {
		return false, err
	}

	d.touch(name, int64(len(data)))

	for _, victim := range d.evict() {
		os.Remove(d.path(victim))
	}

	return true, nil
}

// Delete implements [Cache], removing the entry stored for key.
func (d *DiskCache) Delete(_ context.Context, key string) error {
	return d.remove(hashCacheKey(key))
}

// Len reports the number of indexed entries, the cache transport's Vary markers and URL generation records included.
func (d *DiskCache) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.lru.Len()
}

func (d *DiskCache) remove(name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if el, ok := d.items[name]; ok {
		d.drop(el)
	}

	if err := os.Remove(d.path(name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	return nil
}

// readFile returns the contents of the file at path and the identity of the file they were read from.
func readFile(path string) ([]byte, os.FileInfo, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}

	data, err := io.ReadAll(f)

	return data, info, err
}

// removeCorrupt removes name's entry if its file is still the one read, which Get found corrupt. Set renames files into
// place under the lock, so checking and removing under it never removes a valid file a concurrent Set just wrote.
func (d *DiskCache) removeCorrupt(name string, read os.FileInfo) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if cur, err := os.Stat(d.path(name)); err != nil || !os.SameFile(cur, read) {
		return
	}

	if el, ok := d.items[name]; ok {
		d.drop(el)
	}

	os.Remove(d.path(name))
}

// forget drops name from the index after Get found no file, unless a concurrent Set has put one in place since.
func (d *DiskCache) forget(name string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, err := os.Stat(d.path(name)); !errors.Is(err, fs.ErrNotExist) {
		return
	}

	if el, ok := d.items[name]; ok {
		d.drop(el)
	}
}

func (d *DiskCache) touch(name string, size int64) {
	if el, ok := d.items[name]; ok {
		it := el.Value.(*diskItem)
		d.bytes += size - it.size
		it.size = size

		d.lru.MoveToFront(el)

		return
	}

	d.items[name] = d.lru.PushFront(&diskItem{name: name, size: size})
	d.bytes += size
}

func (d *DiskCache) drop(el *list.Element) {
	it := d.lru.Remove(el).(*diskItem)
	delete(d.items, it.name)
	d.bytes -= it.size
}

func (d *DiskCache) evict() []string {
	var victims []string

	for d.maxBytes > 0 && d.bytes > d.maxBytes && d.lru.Len() > 0 {
		back := d.lru.Back()
		victims = append(victims, back.Value.(*diskItem).name)
		d.drop(back)
	}

	return victims
}

// Clear removes every entry file from dir's shard directories, its own or another process's, leaving any other file in
// place, and empties the index. It holds the lock that Set renames files into place under, so an entry is either
// removed or written after Clear returns; a Get that read an entry's file before Clear may still return it.
func (d *DiskCache) Clear(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	shards, err := os.ReadDir(d.dir)
	if err != nil {
		return fmt.Errorf("client: clearing disk cache: %w", err)
	}

	var errs []error

	for _, shard := range shards {
		if !shard.IsDir() || !isShardName(shard.Name()) {
			continue
		}

		sub := filepath.Join(d.dir, shard.Name())

		files, err := os.ReadDir(sub)
		if err != nil {
			errs = append(errs, err)
			continue
		}

		for _, f := range files {
			if name := f.Name(); f.Type().IsRegular() && isEntryName(name) && name[:2] == shard.Name() {
				if err := os.Remove(filepath.Join(sub, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
					errs = append(errs, err)
				}
			}
		}
	}

	d.lru.Init()
	clear(d.items)
	d.bytes = 0

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("client: clearing disk cache: %w", err)
	}

	return nil
}
