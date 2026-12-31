package csraw

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// narrowSample declares three of the columns of player_samples.parquet, in
// another order than the file.
type narrowSample struct {
	PosX       int16 `parquet:"pos_x"`
	Tick       int32 `parquet:"tick"`
	PlayerSlot uint8 `parquet:"player_slot"`
}

func archiveBytes(t *testing.T, m *Match) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := Write(&buf, m); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func sampleMatch() *Match {
	return &Match{
		Header: minimalHeader(),
		Kills:  []Kill{{Tick: 350, Round: 1, KillerSlot: 0, VictimSlot: 1, WeaponID: 7, VictimPlaceID: 3}},
		PlayerSamples: []PlayerSample{
			{Tick: 64, Round: 1, PlayerSlot: 0, PosX: -1200, HP: 100, EquipValue: 4700},
			{Tick: 68, Round: 1, PlayerSlot: 1, PosX: 300, HP: 87},
		},
	}
}

// TestOpenRows reads part of an archive: the header, a stream into the
// package's row type and a stream into a narrower one.
func TestOpenRows(t *testing.T) {
	a, err := Open(bytes.NewReader(archiveBytes(t, sampleMatch())))
	if err != nil {
		t.Fatal(err)
	}
	if a.Header.Map != minimalHeader().Map || len(a.Header.Players) != len(minimalHeader().Players) {
		t.Errorf("header = %+v", a.Header)
	}

	kills, err := Rows[Kill](a, StreamKills)
	if err != nil {
		t.Fatal(err)
	}
	checkSlice(t, "kills", sampleMatch().Kills, kills)

	samples, err := Rows[narrowSample](a, StreamPlayerSamples)
	if err != nil {
		t.Fatal(err)
	}
	checkSlice(t, "samples", []narrowSample{{PosX: -1200, Tick: 64}, {PosX: 300, Tick: 68, PlayerSlot: 1}}, samples)

	// A stream with no rows is there, and reads as nil.
	if !a.Has(StreamFlashes) {
		t.Error("flashes: Has = false")
	}
	if rows, err := Rows[Flash](a, StreamFlashes); err != nil || rows != nil {
		t.Errorf("flashes: %v, %v", rows, err)
	}
	if a.Has("no_such.parquet") {
		t.Error("unknown stream: Has = true")
	}
}

// TestOpenKeepsOnlyNamedStreams checks that the other streams are not kept.
func TestOpenKeepsOnlyNamedStreams(t *testing.T) {
	a, err := Open(bytes.NewReader(archiveBytes(t, sampleMatch())), StreamKills)
	if err != nil {
		t.Fatal(err)
	}
	if !a.Has(StreamKills) || a.Has(StreamPlayerSamples) || a.Has(HeaderName) {
		t.Errorf("kept: kills %v, samples %v, header %v", a.Has(StreamKills), a.Has(StreamPlayerSamples), a.Has(HeaderName))
	}
	if rows, err := Rows[PlayerSample](a, StreamPlayerSamples); err != nil || rows != nil {
		t.Errorf("samples not kept: %v, %v", rows, err)
	}
	if rows, err := Rows[Kill](a, StreamKills); err != nil || len(rows) != 1 {
		t.Errorf("kills: %v, %v", rows, err)
	}
}

// rawArchive packs entries as they are, to build archives the writer does
// not make.
func rawArchive(t *testing.T, header []byte, streams map[string][]byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if header != nil {
		if err := writeFile(tw, HeaderName, header); err != nil {
			t.Fatal(err)
		}
	}
	for name, data := range streams {
		if err := writeFile(tw, name, data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func headerJSON(t *testing.T, version int) []byte {
	t.Helper()
	h := minimalHeader()
	h.CSRawVersion = version
	b, err := json.Marshal(&h)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestRowsOlderArchive checks that a column the archive does not have reads
// as zero, also through Rows.
func TestRowsOlderArchive(t *testing.T) {
	var old bytes.Buffer
	tw := tar.NewWriter(&old)
	if err := writeFile(tw, HeaderName, headerJSON(t, Version)); err != nil {
		t.Fatal(err)
	}
	if err := writeStream(tw, StreamKills, []killV24{{Tick: 350, Round: 1, VictimSlot: 1, WeaponID: 7}}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}

	a, err := Open(bytes.NewReader(old.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	kills, err := Rows[Kill](a, StreamKills)
	if err != nil || len(kills) != 1 {
		t.Fatalf("kills: %v, %v", kills, err)
	}
	if k := kills[0]; k.Tick != 350 || k.WeaponID != 7 || k.VictimPlaceID != PlaceUnknown || k.KillerHP != 0 {
		t.Errorf("kill = %+v", k)
	}
	if a.Has(StreamInventory) {
		t.Error("inventory: Has = true on an archive without it")
	}
	if rows, err := Rows[InventoryItem](a, StreamInventory); err != nil || rows != nil {
		t.Errorf("inventory: %v, %v", rows, err)
	}
}

func TestOpenErrors(t *testing.T) {
	_, err := Open(bytes.NewReader(rawArchive(t, nil, map[string][]byte{StreamKills: nil})))
	if !errors.Is(err, ErrNoHeader) {
		t.Errorf("no header: %v", err)
	}

	var ve *VersionError
	_, err = Open(bytes.NewReader(rawArchive(t, headerJSON(t, 3), nil)))
	if !errors.As(err, &ve) || ve.Got != 3 {
		t.Errorf("other version: %v", err)
	}
	// Read and ReadHeader give the same errors.
	if _, err = Read(bytes.NewReader(rawArchive(t, headerJSON(t, 3), nil))); !errors.As(err, &ve) {
		t.Errorf("Read, other version: %v", err)
	}
	if _, err = ReadHeader(bytes.NewReader(rawArchive(t, nil, nil))); !errors.Is(err, ErrNoHeader) {
		t.Errorf("ReadHeader, no header: %v", err)
	}

	if _, err = Open(strings.NewReader("not a tar archive, and long enough to fill a first block of five hundred and twelve bytes" + strings.Repeat(".", 512))); err == nil {
		t.Error("not a tar: no error")
	}

	// A damaged stream is an error of Rows, not a panic, and names the stream.
	a, err := Open(bytes.NewReader(rawArchive(t, headerJSON(t, Version), map[string][]byte{StreamKills: []byte("not parquet at all")})))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Rows[Kill](a, StreamKills); err == nil || !strings.Contains(err.Error(), StreamKills) {
		t.Errorf("damaged stream: %v", err)
	}
}

// TestArchiveMatch checks Match against Read, on the whole archive and on a
// part of it.
func TestArchiveMatch(t *testing.T) {
	data := archiveBytes(t, newSyntheticMatch())
	want, err := Read(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	a, err := Open(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	got, err := a.Match()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(want, got) {
		t.Errorf("Match differs from Read:\n want: %+v\n got:  %+v", want, got)
	}

	if a, err = Open(bytes.NewReader(data), StreamKills, StreamBombActions); err != nil {
		t.Fatal(err)
	}
	if got, err = a.Match(); err != nil {
		t.Fatal(err)
	}
	part := &Match{Header: want.Header, Kills: want.Kills, BombActions: want.BombActions}
	if len(want.Kills) == 0 || !reflect.DeepEqual(part, got) {
		t.Errorf("part of the archive:\n want: %+v\n got:  %+v", part, got)
	}

	// A damaged stream is an error, as in Rows.
	a, err = Open(bytes.NewReader(rawArchive(t, headerJSON(t, Version), map[string][]byte{StreamDamages: []byte("not parquet at all")})))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.Match(); err == nil || !strings.Contains(err.Error(), StreamDamages) {
		t.Errorf("damaged stream: %v", err)
	}
}

// TestReadDamagedStream checks that Read, which decodes every stream, turns the
// panics of the parquet library into an error that names the stream.
func TestReadDamagedStream(t *testing.T) {
	good, err := Open(bytes.NewReader(archiveBytes(t, newSyntheticMatch())))
	if err != nil {
		t.Fatal(err)
	}
	data := good.files[StreamKills]
	footer := bytes.Clone(data)
	clear(footer[len(footer)-100 : len(footer)-8])
	for name, bad := range map[string][]byte{
		"not parquet":    []byte("not parquet at all"),
		"cut short":      data[:len(data)/2],
		"damaged footer": footer,
	} {
		m, err := Read(bytes.NewReader(rawArchive(t, headerJSON(t, Version), map[string][]byte{StreamKills: bad})))
		if m != nil || err == nil || !strings.Contains(err.Error(), StreamKills) {
			t.Errorf("%s: %v, %v", name, m, err)
		}
	}
}

func TestHeaderLookups(t *testing.T) {
	h := minimalHeader()
	if got := h.Weapon(7); got != "ak47" {
		t.Errorf("Weapon(7) = %q", got)
	}
	if got := h.Weapon(200); got != "" {
		t.Errorf("Weapon(200) = %q", got)
	}
	if got := h.Place(2); got != "BombsiteA" {
		t.Errorf("Place(2) = %q", got)
	}
	// 0 is "no place", even if a table lists it.
	h.PlaceTable["0"] = "Nowhere"
	if got := h.Place(PlaceUnknown); got != "" {
		t.Errorf("Place(0) = %q", got)
	}
	if got := h.DemoSHA256(); got != "test" {
		t.Errorf("DemoSHA256 = %q", got)
	}
}

func TestOpenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "match"+Ext)
	if err := os.WriteFile(path, archiveBytes(t, sampleMatch()), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := OpenFile(path, StreamKills)
	if err != nil || !a.Has(StreamKills) {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := OpenFile(filepath.Join(t.TempDir(), "missing"+Ext)); err == nil {
		t.Error("missing file: no error")
	}
}
