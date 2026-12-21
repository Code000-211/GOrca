package orchestration

import "sync"

// TokenLedger manages the bounded single-use, reservation-bound dispatch token
// table from formal/OrchestrationDispatch.lean (maxTokensDefault = 1024).
//
// Eviction strictly skips every token with InFlight == true; issuing at
// capacity when all tokens are InFlight fails closed with ErrTokenPoolExhausted.
type TokenLedger struct {
	mu        sync.Mutex
	maxTokens int
	tokens    []TokenRecord
}

// NewTokenLedger constructs a TokenLedger. If maxTokens <= 0, it defaults to
// MaxTokensDefault (1024) to preserve the Lean invariant.
func NewTokenLedger(maxTokens int) *TokenLedger {
	if maxTokens <= 0 {
		maxTokens = MaxTokensDefault
	}
	return &TokenLedger{
		maxTokens: maxTokens,
	}
}

// Issue registers a fresh unused, non-inFlight, non-expired token.
// At capacity, it evicts the oldest non-inFlight token or returns ErrTokenPoolExhausted.
func (l *TokenLedger) Issue(tokenID, reservationID uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _, err := l.issueLocked(tokenID, reservationID)
	return err
}

// issueLocked inserts the token and returns the ID of any evicted token (ok=true).
func (l *TokenLedger) issueLocked(tokenID, reservationID uint64) (evictedID uint64, evicted bool, err error) {
	if _, _, found := findToken(tokenID, l.tokens); found {
		return 0, false, ErrDuplicateTokenID
	}
	newTok := TokenRecord{
		ID:            tokenID,
		ReservationID: reservationID,
	}
	if len(l.tokens) < l.maxTokens {
		l.tokens = append(l.tokens, newTok)
		return 0, false, nil
	}
	next, ok := evictFirstEvictableWithID(l.tokens)
	if !ok {
		return 0, false, ErrTokenPoolExhausted
	}
	evictedID = next.evictedID
	l.tokens = append(next.tokens, newTok)
	return evictedID, true, nil
}

// EvictOne evicts the oldest non-inFlight token or fails closed with ErrNoEvictableToken.
func (l *TokenLedger) EvictOne() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _, err := l.evictOneLocked()
	return err
}

func (l *TokenLedger) evictOneLocked() (uint64, bool, error) {
	next, ok := evictFirstEvictableWithID(l.tokens)
	if !ok {
		return 0, false, ErrNoEvictableToken
	}
	l.tokens = next.tokens
	return next.evictedID, true, nil
}

// Expire marks tokenID expired so subsequent dispatches fail with ErrTokenExpired.
func (l *TokenLedger) Expire(tokenID uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.expireLocked(tokenID)
}

func (l *TokenLedger) expireLocked(tokenID uint64) error {
	if _, _, found := findToken(tokenID, l.tokens); !found {
		return ErrTokenNotFound
	}
	l.tokens = updateToken(tokenID, l.tokens, func(t TokenRecord) TokenRecord {
		t.Expired = true
		return t
	})
	return nil
}

// Finish clears InFlight on tokenID while preserving Used (so replay remains rejected).
func (l *TokenLedger) Finish(tokenID uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.finishLocked(tokenID)
}

func (l *TokenLedger) finishLocked(tokenID uint64) error {
	if _, _, found := findToken(tokenID, l.tokens); !found {
		return ErrTokenNotFound
	}
	l.tokens = updateToken(tokenID, l.tokens, func(t TokenRecord) TokenRecord {
		t.InFlight = false
		return t
	})
	return nil
}

// ConsumeForDispatch atomically validates and marks tokenID as Used and InFlight.
// Precondition order matches Orca.OrchestrationDispatch.step:
// tokenNotFound -> tokenExpired -> tokenReplay -> tokenInFlight -> tokenReservationMismatch.
func (l *TokenLedger) ConsumeForDispatch(tokenID, reservationID uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.consumeForDispatchLocked(tokenID, reservationID)
}

func (l *TokenLedger) consumeForDispatchLocked(tokenID, reservationID uint64) error {
	tok, _, found := findToken(tokenID, l.tokens)
	if !found {
		return ErrTokenNotFound
	}
	if tok.Expired {
		return ErrTokenExpired
	}
	if tok.Used {
		return ErrTokenReplay
	}
	if tok.InFlight {
		return ErrTokenInFlight
	}
	if tok.ReservationID != reservationID {
		return ErrTokenReservationMismatch
	}
	l.tokens = updateToken(tokenID, l.tokens, func(t TokenRecord) TokenRecord {
		t.Used = true
		t.InFlight = true
		return t
	})
	return nil
}

// Len returns the number of currently tracked tokens.
func (l *TokenLedger) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.tokens)
}

// MaxTokens returns the configured token table capacity bound.
func (l *TokenLedger) MaxTokens() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.maxTokens
}

// Get looks up a copy of tokenID's record.
func (l *TokenLedger) Get(tokenID uint64) (TokenRecord, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	tok, _, ok := findToken(tokenID, l.tokens)
	return tok, ok
}

// Snapshot returns an immutable copy of all tracked token records.
func (l *TokenLedger) Snapshot() []TokenRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	return cloneTokens(l.tokens)
}

type evictResult struct {
	tokens    []TokenRecord
	evictedID uint64
}

func evictFirstEvictableWithID(tokens []TokenRecord) (evictResult, bool) {
	evictIdx := -1
	for i, tok := range tokens {
		if !tok.InFlight {
			evictIdx = i
			break
		}
	}
	if evictIdx < 0 {
		return evictResult{}, false
	}
	out := make([]TokenRecord, 0, len(tokens)-1)
	out = append(out, tokens[:evictIdx]...)
	out = append(out, tokens[evictIdx+1:]...)
	return evictResult{
		tokens:    out,
		evictedID: tokens[evictIdx].ID,
	}, true
}
