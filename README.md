# csraw

The CSRaw intermediate format for parsed Counter-Strike 2 demos: the specification and
the Go package that reads and writes it.

A `.csraw2.tar` archive is one match: a tar holding `header.json` (match metadata,
players, rounds, the weapon and place tables) plus one zstd-compressed parquet file per
event stream (kills, damages, weapon fires, flashes, grenades, bomb actions, items,
player samples at 16 Hz and denser around events, projectile samples, inventories,
fires). The format version is data in the header (`csraw_version`, currently 2, and the
schema version `csraw_schema_version`); this module carries no number in its name.

- Specification: [`docs/csraw-v2-spec.md`](docs/csraw-v2-spec.md)
- Types: `types.go` (header and one row type per stream), constants in `csraw.go`

Archives are written by `go-cs-metrics convert`. This repository does not parse demos.

## Reading

Whole match, every stream:

```go
m, err := csraw.Read(r)            // *csraw.Match
h, err := csraw.ReadHeader(r)      // header only, stops at the first tar entry
```

Part of a match: open the container once, then decode only what is needed.

```go
a, err := csraw.OpenFile(path, csraw.StreamKills, csraw.StreamPlayerSamples)
// a.Header is decoded; the streams not named above were skipped

m, err := a.Match()                                         // the kept streams, as a *csraw.Match
kills, err := csraw.Rows[csraw.Kill](a, csraw.StreamKills)  // or one stream at a time

type position struct {                                      // or into a narrower row type
	Tick int32 `parquet:"tick"`
	PosX int16 `parquet:"pos_x"`
	PosY int16 `parquet:"pos_y"`
}
pos, err := csraw.Rows[position](a, csraw.StreamPlayerSamples)
```

- With no stream names `Open` keeps every stream.
- A stream the archive does not have reads as nil rows, and a column it does not have
  reads as zero: that is how archives of an older schema version stay readable.
  `a.Has(stream)` tells an absent stream from an empty one.
- `Open` returns `csraw.ErrNoHeader` when the file is not an archive and a
  `*csraw.VersionError` when its `csraw_version` is not the one this package reads.
- `Rows` and `Archive.Match` turn a damaged parquet stream into an error. `Read` keeps
  its original behaviour and may panic on one.
- `Header.Weapon(id)`, `Header.Place(id)` and `Header.DemoSHA256()` resolve the ids and
  the hash stored in the header.

A narrower row type saves memory for the rows that are kept, not decoding time: measured
on real archives, decoding `player_samples` into 9 columns takes as long as into all 27.

## Writing

```go
err := csraw.Write(w, m)           // header.json, then one parquet file per stream
```

Empty streams are still written, with their schema, so a reader can rely on every stream
of the archive's schema version being present.

## Using the module

```sh
go get github.com/pableeee/csraw@latest
```

Versions are git tags (`v0.x.y`). A consumer stays on the version its `go.mod` names until
it is updated on purpose. The version of the module is not the version of the format,
which is `csraw.SchemaVersion`.

To try a change of this module in a consumer before it has a tag, use a `go.work` file
that is not committed, in the directory of the consumer:

```sh
go work init . ../csraw
```

Consumers from before the module had versions require `github.com/pable/csraw v0.0.0` and
replace it with `../csraw`. That keeps working with a checkout of this repository.

## Development

```sh
go build ./...
go vet ./...
go test ./...
```
