package csraw

import (
	"errors"
	"fmt"
	"io"
	"os"
)

// ErrNoHeader is returned when the archive holds no header.json: the file
// is not a csraw archive, or it was cut before its first entry.
var ErrNoHeader = errors.New("missing " + HeaderName + " in archive")

// VersionError is returned when the csraw_version of an archive is not the
// Version this package reads.
type VersionError struct {
	Got int
}

func (e *VersionError) Error() string {
	return fmt.Sprintf("csraw version %d not supported (build expects %d)", e.Got, Version)
}

// Archive is an opened .csraw2.tar: the decoded header and the streams,
// still encoded. Rows decodes one stream at a time, so a caller pays only
// for the streams and columns it uses.
type Archive struct {
	Header Header

	files map[string][]byte
}

// Open reads an archive from r and decodes its header. With no stream
// names every stream is kept for Rows; with names (the Stream* constants)
// only those are kept, and the others are skipped without being buffered.
//
// The errors for a missing header and for an unsupported version are
// ErrNoHeader and *VersionError.
func Open(r io.Reader, streams ...string) (*Archive, error) {
	var keep map[string]bool
	if len(streams) > 0 {
		keep = make(map[string]bool, len(streams))
		for _, name := range streams {
			keep[name] = true
		}
	}
	files, err := readArchive(r, keep)
	if err != nil {
		return nil, err
	}
	a := &Archive{files: files}
	if err := decodeHeader(files, &a.Header); err != nil {
		return nil, err
	}
	delete(a.files, HeaderName)
	return a, nil
}

// OpenFile is Open on the file at path.
func OpenFile(path string, streams ...string) (*Archive, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	a, err := Open(f, streams...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return a, nil
}

// Has reports whether the archive holds the stream, even with no rows. The
// writer emits every stream of its schema version, so a stream is absent
// only from an archive older than the stream, from a damaged archive, or
// when Open was told not to keep it.
func (a *Archive) Has(stream string) bool {
	_, ok := a.files[stream]
	return ok
}

// Match decodes every stream the archive holds into the row types of this
// package. Streams that are absent, or that Open was told not to keep, are
// nil. Unlike Read, a damaged stream gives an error and never a panic.
func (a *Archive) Match() (*Match, error) {
	m := &Match{Header: a.Header}
	if err := decodeStreams(a.files, m, true); err != nil {
		return nil, err
	}
	return m, nil
}

// Rows decodes the stream called name into rows of T. T is one of the row types of
// this package, or any struct whose `parquet` tags name columns of the
// stream: columns T does not declare are left out of the rows, and a column
// the archive does not have (an older schema version) reads as the zero
// value. An absent or empty stream gives nil rows and no error; use Has to
// tell the two apart. A damaged stream gives an error.
func Rows[T any](a *Archive, name string) ([]T, error) {
	return stream[T](a.files, name, true)
}
