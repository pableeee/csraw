# CLAUDE.md — csraw

## Purpose

This repository owns the CSRaw intermediate format (`.csraw2.tar`): the specification
(`docs/csraw-v2-spec.md`) and the Go package with the types, the reader and the writer.
Nothing else defines the format. User guide: `README.md`; update it when the API
changes.

The package depends only on `parquet-go` (and its zstd codec). It must not import a demo
parser, a database driver or any of the tools that use it.

## Layout

```
csraw.go     version constants, stream names, enums
types.go     Header, one row type per stream, Match, header lookups
reader.go    Read, ReadHeader, stream decoding
archive.go   Open / OpenFile, Archive.Has, Archive.Match, Rows: reading part of an archive
writer.go    Write
docs/csraw-v2-spec.md   the specification
```

## Commands

```sh
go build ./...
go vet ./...
go test ./...
```

Run them without asking.

## Who uses the format

| Consumer | How it reads |
|---|---|
| go-cs-metrics | imports this module. The only **writer** (`convert`, through its `internal/parserv2`); also reads with `Read` / `ReadHeader` (`parse`, `replay`, `info`, `query`) |
| cs-demo-viewer | imports this module: `Open` with the streams it draws, then `Archive.Match` |
| other Go tools | import this module in the same way |
| scripts | open the tar and read the parquet files directly, by column name. They follow the specification, not this code |

Consumers that are not public are not named in this repository. When the checkouts sit
under a workspace with its own `CLAUDE.md` one level up, that file lists every consumer
(its section on cross-tool contracts).

The module path is `github.com/pableeee/csraw` and its versions are git tags. Consumers
that still have `replace github.com/pable/csraw => ../csraw` build against whatever is
checked out here, and their CI checks this repository out next to them.

After merging a change that consumers need, tag it (`v0.x.y`: a new minor version when
the API or the format changes, a patch otherwise) and update their `go.mod`.

## Changing the format

Changes to the format are made here, never in a consumer.

1. Follow the versioning rules of the specification ("Schema follows semver"). A new
   column or stream is a minor version and must be additive: **0 / nil must mean
   "unknown or not recorded"**, because that is what older archives read as.
   Removing or retyping a column is a major version and needs every archive converted
   again; avoid it.
2. In one change: the row type or header field in `types.go` (name the schema version in
   its comment), the stream name in `csraw.go` and its line in `Read` and `Write` if it
   is a new stream, `SchemaVersion`, the specification, and a test in `compat_test.go`
   that reads an archive of the previous schema.
3. Then the writer: go-cs-metrics fills the new field in `internal/parserv2`.
4. Before renaming or retyping anything, grep every consumer, the scripts included:
   they name parquet columns as strings.
5. The API of this package is used by several repositories. Do not change the behaviour
   of `Read`, `ReadHeader` or `Write` without checking all of them.

## Tests are synthetic

Every test builds its archive in memory. Never add a real archive, a real demo, or data
taken from one (player names, SteamIDs, match ids, file names of real matches, hashes,
dates) to this repository, in code, comments, tests, documentation or commit messages.
Write evidence generically ("measured on a 45-demo corpus"). `.gitignore` refuses
`.csraw2.tar`, `.dem` and `.parquet` files.

## Written artifacts are in English

Code comments, documentation, commit messages.
