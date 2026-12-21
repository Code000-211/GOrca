package auth

import "sync"

// CipherSession tracks strict monotonic 64-bit transmit and receive counters
// for one E2EE v2 connection, preventing nonce reuse and replay attacks.
// Matches txCounter, rxCounter, sendFrame, and receiveFrame in
// formal/OAuthPairing.lean.
type CipherSession struct {
	mu        sync.Mutex
	txCounter uint64
	rxCounter uint64
}

// NewCipherSession returns a CipherSession with both counters initialized to 0.
func NewCipherSession() *CipherSession {
	return &CipherSession{}
}

// NewCipherSessionWithCounters returns a CipherSession seeded at tx and rx
// (primarily for boundary testing near MaxE2EECounter).
func NewCipherSessionWithCounters(tx, rx uint64) *CipherSession {
	return &CipherSession{
		txCounter: tx,
		rxCounter: rx,
	}
}

// NextTxSeq strictly increments and returns the next transmit sequence number
// (1..MaxE2EECounter). Returns ErrCounterOverflow when txCounter == MaxE2EECounter.
func (s *CipherSession) NextTxSeq() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.txCounter >= MaxE2EECounter {
		return 0, ErrCounterOverflow
	}
	s.txCounter++
	return s.txCounter, nil
}

// AcceptRxSeq enforces strict monotonicity on inbound frames: any seq <= rxCounter
// fails closed with ErrReplayDetected without modifying rxCounter.
func (s *CipherSession) AcceptRxSeq(seq uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seq <= s.rxCounter {
		return ErrReplayDetected
	}
	s.rxCounter = seq
	return nil
}

// TxCounter returns the last allocated transmit sequence number.
func (s *CipherSession) TxCounter() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.txCounter
}

// RxCounter returns the highest accepted receive sequence number.
func (s *CipherSession) RxCounter() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rxCounter
}
