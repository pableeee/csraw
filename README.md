# csraw

The CSRaw intermediate format for parsed Counter-Strike 2 demos: the specification and
the Go package that reads and writes it.

A `.csraw2.tar` archive is one match: a tar holding `header.json` (match metadata,
players, rounds, the weapon and place tables) plus one zstd-compressed parquet file per
event stream (kills, damages, weapon fires, flashes, grenades, bomb actions, items,
player samples at 16 Hz, projectile samples, inventories, fires, and the positional
sounds of the recording). The format version is data in the header (`csraw_version`,
currently 2, and the schema version `csraw_schema_version`, currently 2.9.0); this module
carries no number in its name.

- Specification: [`docs/csraw-v2-spec.md`](docs/csraw-v2-spec.md)
- Types: `types.go` (header and one row type per stream), constants in `csraw.go`

Archives are written by [`go-cs-metrics convert`](https://github.com/pableeee/go-cs-metrics). This repository does not parse demos.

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
- `Read`, `Rows` and `Archive.Match` turn a damaged parquet stream into an error.
- `Header.Weapon(id)`, `Header.Place(id)` and `Header.DemoSHA256()` resolve the ids and
  the hash stored in the header.

A narrower row type saves memory for the rows that are kept, not decoding time: measured
on real archives, decoding `player_samples` into 9 columns takes as long as into all 27.

## Older archives

This package reads every `.csraw2.tar`, whatever its schema version: there is nothing to
migrate. What an old archive does not hold reads as 0 or nil, so **0 and nil mean "not
recorded"**, never "none". When the difference matters, compare
`Header.CSRawSchemaVersion`:

| Schema | Added or corrected |
|---|---|
| 2.5.0 | Place names, `inventory`, exact state of killer and victim on kills, bomb carrier flag, money spent, ranks |
| 2.6.0 | `infernos` and `inferno_fires`, `damages.projectile_id`, in-smoke and in-flames flags |
| 2.7.0 | Weapon id 0 means "unknown"; before, the first weapon of the match also had it |
| 2.8.0 | `pre_damage_*` and `post_damage_*` hold the values around the hit; before, both were too high, by the same amount |
| 2.9.0 | `sounds`, `sound_names`, `Header.SoundsRecorded` |

To fill what is missing, convert the original `.dem` again; an archive cannot be upgraded
in place. The guide of go-cs-metrics says [when that is worth it and
how](https://github.com/pableeee/go-cs-metrics/blob/master/docs/upgrading-archives.md).

`.csdem.gz` files are a different, earlier format. This package does not read them.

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
