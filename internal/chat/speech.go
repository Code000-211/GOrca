package chat

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// Default speech limits.
const (
	MaxSpeechBufferBytes = 32 * 1024 * 1024 // 32 MiB bounded PCM intake buffer
)

// SpeechSessionState identifies lifecycle states of a streaming speech session.
type SpeechSessionState string

const (
	SpeechIdle      SpeechSessionState = "idle"
	SpeechStreaming SpeechSessionState = "streaming"
	SpeechFinished  SpeechSessionState = "finished"
	SpeechCancelled SpeechSessionState = "cancelled"
)

// AudioFormat describes incoming PCM frame encoding.
type AudioFormat struct {
	SampleRate    int `json:"sampleRate"`
	Channels      int `json:"channels"`
	BitsPerSample int `json:"bitsPerSample"`
}

// Validate checks that audio parameters are sane and non-zero.
func (f AudioFormat) Validate() error {
	if f.SampleRate < 8000 || f.SampleRate > 192000 {
		return fmt.Errorf("%w: invalid sample rate %d", contracts.ErrInvalidParams, f.SampleRate)
	}
	if f.Channels < 1 || f.Channels > 8 {
		return fmt.Errorf("%w: invalid channel count %d", contracts.ErrInvalidParams, f.Channels)
	}
	if f.BitsPerSample != 16 && f.BitsPerSample != 24 && f.BitsPerSample != 32 {
		return fmt.Errorf("%w: unsupported bits per sample %d", contracts.ErrInvalidParams, f.BitsPerSample)
	}
	return nil
}

// TranscriptionResult holds output from a speech provider.
type TranscriptionResult struct {
	Text        string        `json:"text"`
	CleanedText string        `json:"cleanedText,omitempty"`
	Language    string        `json:"language,omitempty"`
	Duration    time.Duration `json:"duration,omitempty"`
	Provider    string        `json:"provider"`
	Model       string        `json:"model,omitempty"`
}

// SpeechProvider abstracts cloud or local speech transcription engines.
type SpeechProvider interface {
	Name() string
	Transcribe(ctx context.Context, audio []byte, format AudioFormat, language string) (TranscriptionResult, error)
}

// DictationCleanupFunc optionally normalizes/cleans raw transcripts (punctuation, filler words).
type DictationCleanupFunc func(ctx context.Context, raw string) (string, error)

// SpeechSession handles streaming PCM frame intake with bounded buffering,
// state transitions, and provider dispatch on Finish.
type SpeechSession struct {
	mu       sync.Mutex
	provider SpeechProvider
	format   AudioFormat
	language string
	cleanup  DictationCleanupFunc
	maxBytes int
	state    SpeechSessionState
	buf      bytes.Buffer
	ctx      context.Context
	cancel   context.CancelFunc
}

// NewSpeechSession creates a streaming speech session ready for PCM frames.
func NewSpeechSession(ctx context.Context, provider SpeechProvider, format AudioFormat, language string, cleanup DictationCleanupFunc) (*SpeechSession, error) {
	if provider == nil {
		return nil, fmt.Errorf("%w: speech provider is required", contracts.ErrInvalidParams)
	}
	if err := format.Validate(); err != nil {
		return nil, err
	}
	sctx, cancel := context.WithCancel(ctx)
	return &SpeechSession{
		provider: provider,
		format:   format,
		language: language,
		cleanup:  cleanup,
		maxBytes: MaxSpeechBufferBytes,
		state:    SpeechStreaming,
		ctx:      sctx,
		cancel:   cancel,
	}, nil
}

// State returns the current session lifecycle state.
func (s *SpeechSession) State() SpeechSessionState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// BufferedBytes returns the current PCM byte count buffered in the session.
func (s *SpeechSession) BufferedBytes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Len()
}

// PushPCM appends one raw PCM frame to the bounded session buffer.
func (s *SpeechSession) PushPCM(frame []byte) error {
	if len(frame) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != SpeechStreaming {
		return fmt.Errorf("%w: speech session state is %s", contracts.ErrInvalidState, s.state)
	}
	if s.buf.Len()+len(frame) > s.maxBytes {
		return fmt.Errorf("%w: speech buffer limit exceeded", contracts.ErrMessageTooBig)
	}
	_, _ = s.buf.Write(frame)
	return nil
}

// Finish closes intake, wraps buffered PCM into a WAV container, invokes the provider,
// and runs the optional dictation cleanup hook.
func (s *SpeechSession) Finish(ctx context.Context) (TranscriptionResult, error) {
	s.mu.Lock()
	if s.state != SpeechStreaming {
		st := s.state
		s.mu.Unlock()
		return TranscriptionResult{}, fmt.Errorf("%w: cannot finish speech session in state %s", contracts.ErrInvalidState, st)
	}
	s.state = SpeechFinished
	pcm := append([]byte(nil), s.buf.Bytes()...)
	s.buf.Reset()
	format := s.format
	lang := s.language
	prov := s.provider
	cleanup := s.cleanup
	cancel := s.cancel
	s.mu.Unlock()
	defer cancel()

	if len(pcm) == 0 {
		return TranscriptionResult{Provider: prov.Name()}, nil
	}
	wav := encodeWAV(pcm, format)
	res, err := prov.Transcribe(ctx, wav, format, lang)
	if err != nil {
		return TranscriptionResult{}, err
	}
	if res.Provider == "" {
		res.Provider = prov.Name()
	}
	if res.Duration == 0 {
		bytesPerSec := format.SampleRate * format.Channels * (format.BitsPerSample / 8)
		if bytesPerSec > 0 {
			res.Duration = time.Duration(float64(len(pcm)) / float64(bytesPerSec) * float64(time.Second))
		}
	}
	if cleanup != nil && res.Text != "" {
		cleaned, err := cleanup(ctx, res.Text)
		if err != nil {
			return res, err
		}
		res.CleanedText = cleaned
	}
	return res, nil
}

// Cancel aborts the session and discards buffered PCM bytes.
func (s *SpeechSession) Cancel() {
	s.mu.Lock()
	if s.state == SpeechStreaming || s.state == SpeechIdle {
		s.state = SpeechCancelled
	}
	s.buf.Reset()
	cancel := s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// encodeWAV prepends a canonical 44-byte RIFF/WAVE header to raw PCM samples.
func encodeWAV(pcm []byte, f AudioFormat) []byte {
	byteRate := uint32(f.SampleRate * f.Channels * (f.BitsPerSample / 8))
	blockAlign := uint16(f.Channels * (f.BitsPerSample / 8))
	dataLen := uint32(len(pcm))
	out := make([]byte, 44+len(pcm))
	copy(out[0:4], "RIFF")
	binary.LittleEndian.PutUint32(out[4:8], 36+dataLen)
	copy(out[8:12], "WAVE")
	copy(out[12:16], "fmt ")
	binary.LittleEndian.PutUint32(out[16:20], 16)
	binary.LittleEndian.PutUint16(out[20:22], 1) // PCM
	binary.LittleEndian.PutUint16(out[22:24], uint16(f.Channels))
	binary.LittleEndian.PutUint32(out[24:28], uint32(f.SampleRate))
	binary.LittleEndian.PutUint32(out[28:32], byteRate)
	binary.LittleEndian.PutUint16(out[32:34], blockAlign)
	binary.LittleEndian.PutUint16(out[34:36], uint16(f.BitsPerSample))
	copy(out[36:40], "data")
	binary.LittleEndian.PutUint32(out[40:44], dataLen)
	copy(out[44:], pcm)
	return out
}

// OpenAITranscriptionConfig configures OpenAI or OpenAI-compatible transcription endpoints.
type OpenAITranscriptionConfig struct {
	Name         string
	BaseURL      string
	Model        string
	AuthProvider auth.AccountProvider
	AccountID    string
	HTTPClient   *http.Client
}

// OpenAITranscriptionClient implements SpeechProvider over HTTP multipart POST,
// retrieving API keys strictly through CredentialLookup (internal/auth).
type OpenAITranscriptionClient struct {
	cfg   OpenAITranscriptionConfig
	creds CredentialLookup
}

// NewOpenAITranscriptionClient builds a cloud/compatible transcription client.
func NewOpenAITranscriptionClient(cfg OpenAITranscriptionConfig, creds CredentialLookup) *OpenAITranscriptionClient {
	if cfg.Name == "" {
		cfg.Name = "openai"
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://api.openai.com/v1"
	}
	if cfg.Model == "" {
		cfg.Model = "whisper-1"
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	return &OpenAITranscriptionClient{cfg: cfg, creds: creds}
}

func (c *OpenAITranscriptionClient) Name() string {
	return c.cfg.Name
}

// Transcribe sends WAV audio via multipart/form-data to <BaseURL>/audio/transcriptions.
func (c *OpenAITranscriptionClient) Transcribe(ctx context.Context, audio []byte, _ AudioFormat, language string) (TranscriptionResult, error) {
	if c.creds == nil || c.cfg.AuthProvider == "" {
		return TranscriptionResult{}, fmt.Errorf("%w: speech credential lookup not configured", contracts.ErrUnauthorized)
	}
	accountID := c.cfg.AccountID
	if accountID == "" {
		var err error
		accountID, err = c.creds.SelectedAccountID(c.cfg.AuthProvider)
		if err != nil {
			return TranscriptionResult{}, err
		}
	}
	if accountID == "" {
		return TranscriptionResult{}, fmt.Errorf("%w: no speech account selected", contracts.ErrUnauthorized)
	}
	apiKey, err := c.creds.GetCredential(c.cfg.AuthProvider, accountID)
	if err != nil {
		return TranscriptionResult{}, fmt.Errorf("%w: %v", contracts.ErrUnauthorized, err)
	}

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", "audio.wav")
	if err != nil {
		return TranscriptionResult{}, err
	}
	if _, err := fw.Write(audio); err != nil {
		return TranscriptionResult{}, err
	}
	if err := mw.WriteField("model", c.cfg.Model); err != nil {
		return TranscriptionResult{}, err
	}
	if language != "" {
		if err := mw.WriteField("language", language); err != nil {
			return TranscriptionResult{}, err
		}
	}
	if err := mw.Close(); err != nil {
		return TranscriptionResult{}, err
	}

	endpoint := strings.TrimRight(c.cfg.BaseURL, "/") + "/audio/transcriptions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &body)
	if err != nil {
		return TranscriptionResult{}, err
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", mw.FormDataContentType())

	resp, err := c.cfg.HTTPClient.Do(req)
	if err != nil {
		return TranscriptionResult{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return TranscriptionResult{}, fmt.Errorf("transcription failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	var parsed struct {
		Text     string `json:"text"`
		Language string `json:"language"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return TranscriptionResult{}, err
	}
	return TranscriptionResult{
		Text:     parsed.Text,
		Language: parsed.Language,
		Provider: c.cfg.Name,
		Model:    c.cfg.Model,
	}, nil
}

// SpeechModelEntry describes a local or remote transcription model in the catalog.
type SpeechModelEntry struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Filename    string `json:"filename"`
	SizeBytes   int64  `json:"sizeBytes"`
	Language    string `json:"language"`
	Installed   bool   `json:"installed"`
	CachedBytes int64  `json:"cachedBytes,omitempty"`
}

// DefaultSpeechModelCatalog returns the baseline local STT model entries.
func DefaultSpeechModelCatalog() []SpeechModelEntry {
	return []SpeechModelEntry{
		{ID: "whisper-tiny-en", Name: "Whisper Tiny (EN)", Filename: "ggml-tiny.en.bin", SizeBytes: 77_000_000, Language: "en"},
		{ID: "whisper-base", Name: "Whisper Base (Multilingual)", Filename: "ggml-base.bin", SizeBytes: 147_000_000, Language: "multi"},
		{ID: "whisper-small", Name: "Whisper Small (Multilingual)", Filename: "ggml-small.bin", SizeBytes: 488_000_000, Language: "multi"},
	}
}

// SpeechModelCache manages local speech model catalog inspection and deletion
// with strict path traversal protection.
type SpeechModelCache struct {
	mu       sync.RWMutex
	cacheDir string
	catalog  []SpeechModelEntry
}

// NewSpeechModelCache creates a model cache manager rooted at cacheDir.
func NewSpeechModelCache(cacheDir string, catalog []SpeechModelEntry) (*SpeechModelCache, error) {
	if cacheDir == "" {
		return nil, fmt.Errorf("%w: cacheDir is required", contracts.ErrInvalidParams)
	}
	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		return nil, err
	}
	if len(catalog) == 0 {
		catalog = DefaultSpeechModelCatalog()
	}
	cp := make([]SpeechModelEntry, len(catalog))
	copy(cp, catalog)
	return &SpeechModelCache{
		cacheDir: cacheDir,
		catalog:  cp,
	}, nil
}

// List returns catalog entries enriched with local installation state and cached size.
func (c *SpeechModelCache) List() []SpeechModelEntry {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]SpeechModelEntry, len(c.catalog))
	for i, e := range c.catalog {
		out[i] = e
		if p, err := ResolveSafePath(c.cacheDir, e.Filename); err == nil {
			if info, err := os.Stat(p); err == nil && info.Mode().IsRegular() {
				out[i].Installed = true
				out[i].CachedBytes = info.Size()
			}
		}
	}
	return out
}

// Delete removes a cached model file safely within cacheDir.
func (c *SpeechModelCache) Delete(modelID string) error {
	c.mu.RLock()
	idx := slices.IndexFunc(c.catalog, func(e SpeechModelEntry) bool { return e.ID == modelID })
	if idx < 0 {
		c.mu.RUnlock()
		return fmt.Errorf("%w: unknown speech model %q", contracts.ErrInvalidParams, modelID)
	}
	filename := c.catalog[idx].Filename
	c.mu.RUnlock()
	p, err := ResolveSafePath(c.cacheDir, filename)
	if err != nil {
		return err
	}
	if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// ModelPath returns the safe absolute path for a catalog model ID.
func (c *SpeechModelCache) ModelPath(modelID string) (string, error) {
	c.mu.RLock()
	idx := slices.IndexFunc(c.catalog, func(e SpeechModelEntry) bool { return e.ID == modelID })
	if idx < 0 {
		c.mu.RUnlock()
		return "", fmt.Errorf("%w: unknown speech model %q", contracts.ErrInvalidParams, modelID)
	}
	filename := c.catalog[idx].Filename
	c.mu.RUnlock()
	return ResolveSafePath(c.cacheDir, filename)
}
