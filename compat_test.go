package csraw

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"testing"

	"github.com/parquet-go/parquet-go"
)

// killV24 is the kills.parquet row layout of schema 2.4.0, before the
// place-id columns were added.
type killV24 struct {
	Tick       int32 `parquet:"tick"`
	Round      int16 `parquet:"round"`
	KillerSlot int8  `parquet:"killer_slot"`
	VictimSlot uint8 `parquet:"victim_slot"`
	WeaponID   uint8 `parquet:"weapon_id"`
	IsHeadshot bool  `parquet:"is_headshot"`
}

// TestReadPre25Archive checks that an archive written before schema 2.5.0
// (no place-id columns, no place_table, no inventory stream) still decodes
// with the current reader, with the new fields reading as zero / nil.
func TestReadPre25Archive(t *testing.T) {
	h := minimalHeader()
	h.CSRawSchemaVersion = "2.4.0"
	h.PlaceTable = nil
	hb, err := json.Marshal(&h)
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := writeFile(tw, HeaderName, hb); err != nil {
		t.Fatal(err)
	}
	if err := writeStream(tw, StreamKills, []killV24{
		{Tick: 350, Round: 1, KillerSlot: 0, VictimSlot: 1, WeaponID: 7, IsHeadshot: true},
	}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}

	m, err := Read(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("read pre-2.5.0 archive: %v", err)
	}
	if len(m.Kills) != 1 {
		t.Fatalf("kills: want 1, got %d", len(m.Kills))
	}
	k := m.Kills[0]
	if k.Tick != 350 || k.WeaponID != 7 || !k.IsHeadshot {
		t.Errorf("legacy columns not decoded: %+v", k)
	}
	if k.KillerPlaceID != PlaceUnknown || k.VictimPlaceID != PlaceUnknown {
		t.Errorf("place ids on old archive: want 0, got %d/%d", k.KillerPlaceID, k.VictimPlaceID)
	}
	if m.Inventory != nil {
		t.Errorf("inventory on old archive: want nil, got %d rows", len(m.Inventory))
	}
	if len(m.Header.PlaceTable) != 0 {
		t.Errorf("place_table on old archive: want empty, got %v", m.Header.PlaceTable)
	}
}

// TestOldReaderIgnoresNewColumns checks the other direction: a reader
// built against the 2.4.0 row layout decodes a 2.5.0 kills stream.
func TestOldReaderIgnoresNewColumns(t *testing.T) {
	src := newSyntheticMatch()
	var pbuf bytes.Buffer
	pw := parquet.NewGenericWriter[Kill](&pbuf)
	if _, err := pw.Write(src.Kills); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := readStream[killV24](map[string][]byte{StreamKills: pbuf.Bytes()}, StreamKills)
	if err != nil {
		t.Fatalf("legacy read of 2.5.0 kills: %v", err)
	}
	if len(got) != 1 || got[0].Tick != src.Kills[0].Tick || got[0].WeaponID != src.Kills[0].WeaponID {
		t.Errorf("legacy read mismatch: %+v", got)
	}
}

// damageV25 is the tail of the damages.parquet layout of schema 2.5.0,
// before the projectile link columns were added.
type damageV25 struct {
	Tick          int32  `parquet:"tick"`
	Round         int16  `parquet:"round"`
	AttackerSlot  int8   `parquet:"attacker_slot"`
	HealthDamage  uint16 `parquet:"health_damage"`
	IsUtility     bool   `parquet:"is_utility"`
	VictimPlaceID uint8  `parquet:"victim_place_id"`
}

// TestReadPre26Archive checks that a 2.5.0 archive (no projectile link on
// damages, no inferno streams) decodes with the new fields zero / nil.
func TestReadPre26Archive(t *testing.T) {
	h := minimalHeader()
	h.CSRawSchemaVersion = "2.5.0"
	hb, err := json.Marshal(&h)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := writeFile(tw, HeaderName, hb); err != nil {
		t.Fatal(err)
	}
	if err := writeStream(tw, StreamDamages, []damageV25{
		{Tick: 520, Round: 1, AttackerSlot: 0, HealthDamage: 8, IsUtility: true, VictimPlaceID: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}

	m, err := Read(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("read 2.5.0 archive: %v", err)
	}
	if len(m.Damages) != 1 {
		t.Fatalf("damages: want 1, got %d", len(m.Damages))
	}
	d := m.Damages[0]
	if d.Tick != 520 || d.HealthDamage != 8 || !d.IsUtility || d.VictimPlaceID != 2 {
		t.Errorf("2.5.0 columns not decoded: %+v", d)
	}
	if d.ProjectileID != 0 || d.ProjectileLink != ProjectileLinkNone {
		t.Errorf("projectile link on old archive: want 0/0, got %d/%d", d.ProjectileID, d.ProjectileLink)
	}
	if m.Infernos != nil || m.InfernoFires != nil {
		t.Errorf("infernos on old archive: want nil, got %d/%d rows", len(m.Infernos), len(m.InfernoFires))
	}
}

// TestV25ReaderIgnoresProjectileLink: a reader built against the 2.5.0
// layout decodes a 2.6.0 damages stream.
func TestV25ReaderIgnoresProjectileLink(t *testing.T) {
	src := newSyntheticMatch()
	var pbuf bytes.Buffer
	pw := parquet.NewGenericWriter[Damage](&pbuf)
	if _, err := pw.Write(src.Damages); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := readStream[damageV25](map[string][]byte{StreamDamages: pbuf.Bytes()}, StreamDamages)
	if err != nil {
		t.Fatalf("legacy read of 2.6.0 damages: %v", err)
	}
	if len(got) != len(src.Damages) || got[1].HealthDamage != src.Damages[1].HealthDamage || !got[1].IsUtility {
		t.Errorf("legacy read mismatch: %+v", got)
	}
}

// TestReadPre29Archive checks that a 2.8.0 archive (no sound streams, no
// sounds_recorded in the header) decodes with the new fields nil / false,
// and that Has tells the missing stream from an empty one.
func TestReadPre29Archive(t *testing.T) {
	h := minimalHeader()
	h.CSRawSchemaVersion = "2.8.0"
	h.SoundsRecorded = false
	hb, err := json.Marshal(&h)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(hb, []byte("sounds_recorded")) {
		t.Fatalf("a header without recorded sounds must not carry the key: %s", hb)
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := writeFile(tw, HeaderName, hb); err != nil {
		t.Fatal(err)
	}
	if err := writeStream(tw, StreamKills, newSyntheticMatch().Kills); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}

	m, err := Read(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("read 2.8.0 archive: %v", err)
	}
	if len(m.Kills) != 1 {
		t.Fatalf("kills: want 1, got %d", len(m.Kills))
	}
	if m.Sounds != nil || m.SoundNames != nil || m.Header.SoundsRecorded {
		t.Errorf("sounds on old archive: want nil/nil/false, got %d/%d/%v", len(m.Sounds), len(m.SoundNames), m.Header.SoundsRecorded)
	}
	if len(m.SoundNameTable()) != 0 {
		t.Errorf("sound name table on old archive: want empty")
	}

	a, err := Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if a.Has(StreamSounds) || a.Has(StreamSoundNames) {
		t.Error("old archive: Has reports a sound stream")
	}

	// A current archive whose writer recorded no sounds has the streams,
	// empty, and the header says they were not recorded.
	cur := &Match{Header: minimalHeader()}
	cur.Header.SoundsRecorded = false
	var cbuf bytes.Buffer
	if err := Write(&cbuf, cur); err != nil {
		t.Fatal(err)
	}
	ca, err := Open(bytes.NewReader(cbuf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if !ca.Has(StreamSounds) || !ca.Has(StreamSoundNames) || ca.Header.SoundsRecorded {
		t.Errorf("current archive without sounds: Has=%v/%v recorded=%v", ca.Has(StreamSounds), ca.Has(StreamSoundNames), ca.Header.SoundsRecorded)
	}
}

// headerV28 is part of the header layout of schema 2.8.0, which does not know
// the sounds_recorded key.
type headerV28 struct {
	CSRawVersion       int               `json:"csraw_version"`
	CSRawSchemaVersion string            `json:"csraw_schema_version"`
	Map                string            `json:"map"`
	WeaponTable        map[string]string `json:"weapon_table"`
}

// TestV28ReaderIgnoresSounds: a reader built against schema 2.8.0 reads a
// 2.9.0 archive. The unknown tar members and the unknown header key do not
// get in its way, and the streams it knows are the same.
func TestV28ReaderIgnoresSounds(t *testing.T) {
	src := newSyntheticMatch()
	var buf bytes.Buffer
	if err := Write(&buf, src); err != nil {
		t.Fatal(err)
	}

	known := map[string]bool{StreamKills: true, StreamPlayerSamples: true}
	files, err := readArchive(bytes.NewReader(buf.Bytes()), known)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := files[StreamSounds]; ok {
		t.Fatal("the old reader buffered a stream it does not know")
	}
	var h headerV28
	if err := json.Unmarshal(files[HeaderName], &h); err != nil {
		t.Fatalf("old header layout: %v", err)
	}
	if h.CSRawVersion != Version || h.Map != src.Header.Map {
		t.Errorf("old header layout: %+v", h)
	}
	kills, err := readStream[Kill](files, StreamKills)
	if err != nil || len(kills) != len(src.Kills) || kills[0] != src.Kills[0] {
		t.Errorf("kills through the old reader: %v %+v", err, kills)
	}
}

// TestSoundColumns pins the column names of the sound streams: scripts read
// them by name.
func TestSoundColumns(t *testing.T) {
	want := map[string][]string{
		StreamSounds:     {"tick", "round", "sound_hash", "player_slot", "pos_x", "pos_y", "pos_z", "source"},
		StreamSoundNames: {"sound_hash", "name"},
	}
	got := map[string][]string{}
	for _, f := range parquet.SchemaOf(Sound{}).Fields() {
		got[StreamSounds] = append(got[StreamSounds], f.Name())
	}
	for _, f := range parquet.SchemaOf(SoundName{}).Fields() {
		got[StreamSoundNames] = append(got[StreamSoundNames], f.Name())
	}
	for name, cols := range want {
		if len(got[name]) != len(cols) {
			t.Fatalf("%s: columns %v, want %v", name, got[name], cols)
		}
		for i := range cols {
			if got[name][i] != cols[i] {
				t.Errorf("%s: column %d is %q, want %q", name, i, got[name][i], cols[i])
			}
		}
	}
	// "Not a player" is negative, as in every other stream where the player
	// can be missing: a filter on player_slot >= 0 keeps the players.
	if SoundNoPlayer >= 0 {
		t.Errorf("SoundNoPlayer is %d, want a negative slot", SoundNoPlayer)
	}
}
