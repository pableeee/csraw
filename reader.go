package csraw

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/parquet-go/parquet-go"
)

// Read decodes a .csraw2.tar archive from r into a Match. The archive is
// fully buffered in memory; per-match payload is small enough (a few MB)
// that streaming each parquet stream individually buys little.
//
// A damaged stream gives an error and never a panic, so that one bad file does
// not end a program that is reading many.
func Read(r io.Reader) (*Match, error) {
	files, err := readArchive(r, nil)
	if err != nil {
		return nil, err
	}
	return decodeMatch(files)
}

// ReadHeader decodes only the header.json from a .csraw2.tar archive. The
// writer always emits header.json as the first archive entry, so this stops
// reading as soon as the header is found — useful for cheap pre-checks
// (quick-hash existence lookup, info display) without paying for parquet
// decode of every stream.
func ReadHeader(r io.Reader) (*Header, error) {
	tr := tar.NewReader(r)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil, ErrNoHeader
		}
		if err != nil {
			return nil, fmt.Errorf("tar next: %w", err)
		}
		if hdr.Name != HeaderName {
			continue
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			return nil, fmt.Errorf("tar read %s: %w", hdr.Name, err)
		}
		var h Header
		if err := json.Unmarshal(data, &h); err != nil {
			return nil, fmt.Errorf("unmarshal header: %w", err)
		}
		if h.CSRawVersion != Version {
			return nil, &VersionError{Got: h.CSRawVersion}
		}
		return &h, nil
	}
}

// readArchive buffers the entries of the tar. With a non-nil keep, only
// header.json and the entries keep names are buffered.
func readArchive(r io.Reader, keep map[string]bool) (map[string][]byte, error) {
	tr := tar.NewReader(r)
	files := map[string][]byte{}
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("tar next: %w", err)
		}
		if keep != nil && hdr.Name != HeaderName && !keep[hdr.Name] {
			continue
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			return nil, fmt.Errorf("tar read %s: %w", hdr.Name, err)
		}
		files[hdr.Name] = data
	}
	return files, nil
}

func decodeMatch(files map[string][]byte) (*Match, error) {
	m := &Match{}
	if err := decodeHeader(files, &m.Header); err != nil {
		return nil, err
	}
	if err := decodeStreams(files, m); err != nil {
		return nil, err
	}
	return m, nil
}

// decodeStreams fills the row slices of m from the streams in files.
func decodeStreams(files map[string][]byte, m *Match) error {
	var err error
	if m.Kills, err = readStream[Kill](files, StreamKills); err != nil {
		return err
	}
	if m.Damages, err = readStream[Damage](files, StreamDamages); err != nil {
		return err
	}
	if m.WeaponFires, err = readStream[WeaponFire](files, StreamWeaponFires); err != nil {
		return err
	}
	if m.Flashes, err = readStream[Flash](files, StreamFlashes); err != nil {
		return err
	}
	if m.FirstSights, err = readStream[FirstSight](files, StreamFirstSights); err != nil {
		return err
	}
	if m.GrenadeThrows, err = readStream[GrenadeThrow](files, StreamGrenadeThrows); err != nil {
		return err
	}
	if m.GrenadeDetonations, err = readStream[GrenadeDetonate](files, StreamGrenadeDetonations); err != nil {
		return err
	}
	if m.BombActions, err = readStream[BombAction](files, StreamBombActions); err != nil {
		return err
	}
	if m.ItemPickups, err = readStream[ItemPickup](files, StreamItemPickups); err != nil {
		return err
	}
	if m.ItemDrops, err = readStream[ItemDrop](files, StreamItemDrops); err != nil {
		return err
	}
	if m.EquipChanges, err = readStream[EquipChange](files, StreamEquipChanges); err != nil {
		return err
	}
	if m.ChatCommands, err = readStream[ChatCommand](files, StreamChatCommands); err != nil {
		return err
	}
	if m.PlayerSamples, err = readStream[PlayerSample](files, StreamPlayerSamples); err != nil {
		return err
	}
	if m.ProjectileSamples, err = readStream[ProjectileSample](files, StreamProjectileSamples); err != nil {
		return err
	}
	// Added in schema 2.5.0: older archives have no inventory stream and
	// readStream returns nil for a missing entry. Columns added to existing
	// streams in 2.5.0 (place ids) decode as 0 from older files because
	// parquet-go fills struct fields absent from the file schema with their
	// zero value.
	if m.Inventory, err = readStream[InventoryItem](files, StreamInventory); err != nil {
		return err
	}
	// Added in schema 2.6.0; nil from older archives, like Inventory.
	if m.Infernos, err = readStream[Inferno](files, StreamInfernos); err != nil {
		return err
	}
	if m.InfernoFires, err = readStream[InfernoFire](files, StreamInfernoFires); err != nil {
		return err
	}
	// Added in schema 2.9.0; nil from older archives.
	if m.Sounds, err = readStream[Sound](files, StreamSounds); err != nil {
		return err
	}
	if m.SoundNames, err = readStream[SoundName](files, StreamSoundNames); err != nil {
		return err
	}

	return nil
}

// decodeHeader decodes header.json into h and checks the container version.
func decodeHeader(files map[string][]byte, h *Header) error {
	headerBytes, ok := files[HeaderName]
	if !ok {
		return ErrNoHeader
	}
	if err := json.Unmarshal(headerBytes, h); err != nil {
		return fmt.Errorf("unmarshal header: %w", err)
	}
	if h.CSRawVersion != Version {
		return &VersionError{Got: h.CSRawVersion}
	}
	return nil
}

// readStream decodes the parquet file called name into rows of T. A missing or empty
// entry gives nil rows.
func readStream[T any](files map[string][]byte, name string) (rows []T, err error) {
	data, ok := files[name]
	if !ok || len(data) == 0 {
		return nil, nil
	}
	// parquet-go panics on some damaged files.
	defer func() {
		if p := recover(); p != nil {
			rows, err = nil, fmt.Errorf("parquet read %s: %v", name, p)
		}
	}()
	pr := parquet.NewGenericReader[T](bytes.NewReader(data))
	defer pr.Close()

	n := pr.NumRows()
	if n == 0 {
		return nil, nil
	}
	rows = make([]T, n)
	read := 0
	for read < int(n) {
		nr, err := pr.Read(rows[read:])
		read += nr
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("parquet read %s: %w", name, err)
		}
	}
	return rows[:read], nil
}
