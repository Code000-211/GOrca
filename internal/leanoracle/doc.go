// Package leanoracle provides the test-only Lean-4 differential-fuzzing oracle
// harness described in ADR-0010 (`//go:build leanoracle`).
//
// Production binaries (`orcad`, `orca`, and Wails v3 desktop) must never import
// this package or enable the `leanoracle` build tag; when built without
// `-tags leanoracle`, the package compiles cleanly with `CGO_ENABLED=0` and
// zero C dependencies, exposing all strongly-typed state/action structs and
// wire codecs while returning ErrOracleDisabled from init/step calls.
//
// To compile the static Lean archive and enable `-tags leanoracle` tests:
//
//	./scripts/build-lean-oracle.sh
//	go test -tags leanoracle -race -v ./internal/leanoracle/...
package leanoracle
