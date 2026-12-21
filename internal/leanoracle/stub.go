//go:build !leanoracle

package leanoracle

// Available reports whether the compiled Lean-4 oracle archive is linked into this build.
func Available() bool { return false }

// Version returns ErrOracleDisabled when built without `-tags leanoracle`.
func Version() (string, error) { return "", ErrOracleDisabled }

func callInit(OracleModule) (string, error) { return "", ErrOracleDisabled }

func callStep(OracleModule, string, string) (string, error) { return "", ErrOracleDisabled }

func callIsSqliteWalResetUnsafe(uint64, uint64, uint64) (bool, error) {
	return false, ErrOracleDisabled
}

func callWalCheckpointSafe(bool, string) (string, error) { return "", ErrOracleDisabled }

func callCanMarkFreshByTimestamp(uint64, uint64) (bool, error) {
	return false, ErrOracleDisabled
}

func callEvaluateDagConvergence(uint64, uint64, uint64, uint64, uint64, uint64) (string, error) {
	return "", ErrOracleDisabled
}
