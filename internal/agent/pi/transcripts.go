package pi

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/Code000-211/GORCA/internal/agent/pi/jsonlrpc"
)

// TranscriptHeader represents the initial session metadata line in a Pi JSONL transcript.
type TranscriptHeader struct {
	Type      string `json:"type"`
	ID        string `json:"id"`
	Version   int    `json:"version,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
	Cwd       string `json:"cwd,omitempty"`
}

// TranscriptMessage is a normalized message record extracted from a Pi JSONL transcript.
type TranscriptMessage struct {
	ID         string          `json:"id,omitempty"`
	Type       string          `json:"type"`
	Role       string          `json:"role,omitempty"`
	Content    string          `json:"content,omitempty"`
	ToolName   string          `json:"toolName,omitempty"`
	ToolCallID string          `json:"toolCallId,omitempty"`
	IsError    bool            `json:"isError,omitempty"`
	Timestamp  int64           `json:"timestamp,omitempty"`
	Raw        json.RawMessage `json:"raw,omitempty"`
}

// TranscriptOptions configures ReadTranscript limits.
type TranscriptOptions struct {
	// MaxLineBytes bounds individual JSONL record size (defaults to jsonlrpc.DefaultMaxLineBytes).
	MaxLineBytes int
	// MaxMessages caps how many normalized messages are returned (0 = unlimited).
	MaxMessages int
	// IncludeRaw preserves the original JSON line on each TranscriptMessage.
	IncludeRaw bool
}

// Transcript contains a parsed Pi session header and normalized message history.
type Transcript struct {
	Path         string              `json:"path"`
	Header       *TranscriptHeader   `json:"header,omitempty"`
	Messages     []TranscriptMessage `json:"messages"`
	SkippedLines int                 `json:"skippedLines,omitempty"`
}

// ReadSessionHeader reads and decodes the first valid JSONL line of a Pi transcript file.
func ReadSessionHeader(path string) (*TranscriptHeader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, 64*1024)
	for {
		line, err := readTranscriptLine(br, jsonlrpc.DefaultMaxLineBytes)
		if len(line) > 0 {
			var hdr TranscriptHeader
			if jsonErr := json.Unmarshal(line, &hdr); jsonErr == nil {
				return &hdr, nil
			}
			return nil, fmt.Errorf("pi: invalid transcript header in %s", path)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("pi: empty transcript %s", path)
			}
			return nil, err
		}
	}
}

// ReadTranscript loads and normalizes a Pi JSONL transcript for at-rest browsing and resume.
// Malformed non-JSON or oversized lines are skipped and counted in SkippedLines.
func ReadTranscript(path string, opts TranscriptOptions) (*Transcript, error) {
	maxBytes := opts.MaxLineBytes
	if maxBytes <= 0 {
		maxBytes = jsonlrpc.DefaultMaxLineBytes
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	out := &Transcript{Path: path}
	br := bufio.NewReaderSize(f, 64*1024)

	for {
		line, readErr := readTranscriptLine(br, maxBytes)
		if len(line) > 0 {
			var obj map[string]any
			if err := json.Unmarshal(line, &obj); err != nil {
				out.SkippedLines++
			} else if out.Header == nil && isHeaderRecord(obj) {
				var hdr TranscriptHeader
				if err := json.Unmarshal(line, &hdr); err == nil {
					out.Header = &hdr
				} else {
					out.SkippedLines++
				}
			} else {
				msg := normalizeTranscriptRecord(obj, line, opts.IncludeRaw)
				if opts.MaxMessages == 0 || len(out.Messages) < opts.MaxMessages {
					out.Messages = append(out.Messages, msg)
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			if errors.Is(readErr, jsonlrpc.ErrLineTooLong) {
				out.SkippedLines++
				continue
			}
			return nil, readErr
		}
	}
	return out, nil
}

// DefaultSessionsDir returns the default JSONL sessions directory for the given
// Pi-family agent ("pi" -> ~/.pi/agent/sessions, "micropi" -> ~/.micropi/agent/sessions).
func DefaultSessionsDir(agentID string) string {
	var agentDir string
	if EffectiveAgentID(agentID) == MicroPiAgentID {
		agentDir = DefaultMicroPiAgentDir()
	} else {
		agentDir = DefaultPiAgentDir()
	}
	if agentDir == "" {
		return ""
	}
	return filepath.Join(agentDir, "sessions")
}

// ListAgentTranscripts returns sorted paths to all .jsonl transcripts in the
// default sessions directory for agentID ("pi" or "micropi"). If the sessions
// directory does not exist, it returns nil, nil.
func ListAgentTranscripts(agentID string) ([]string, error) {
	dir := DefaultSessionsDir(agentID)
	if dir == "" {
		return nil, nil
	}
	if _, err := os.Stat(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return ListTranscripts(dir)
}

// ListMicroPiTranscripts returns sorted paths to all .jsonl transcripts under
// ~/.micropi/agent/sessions/. If the directory does not exist, it returns nil, nil.
func ListMicroPiTranscripts() ([]string, error) {
	return ListAgentTranscripts(MicroPiAgentID)
}

// ListTranscripts returns sorted paths to all .jsonl files under sessionsDir.
func ListTranscripts(sessionsDir string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(sessionsDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.EqualFold(filepath.Ext(d.Name()), ".jsonl") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

func isHeaderRecord(obj map[string]any) bool {
	t, _ := obj["type"].(string)
	return t == "session" || t == "header"
}

func normalizeTranscriptRecord(obj map[string]any, rawLine []byte, includeRaw bool) TranscriptMessage {
	msg := TranscriptMessage{}
	msg.ID, _ = obj["id"].(string)
	msg.Type, _ = obj["type"].(string)
	msg.ToolName, _ = obj["toolName"].(string)
	msg.ToolCallID, _ = obj["toolCallId"].(string)
	msg.IsError, _ = obj["isError"].(bool)
	if ts, ok := obj["timestamp"].(float64); ok {
		msg.Timestamp = int64(ts)
	}

	if inner, ok := obj["message"].(map[string]any); ok {
		msg.Role, _ = inner["role"].(string)
		msg.Content = extractContentText(inner["content"])
		if msg.Timestamp == 0 {
			if ts, ok := inner["timestamp"].(float64); ok {
				msg.Timestamp = int64(ts)
			}
		}
	} else {
		msg.Role, _ = obj["role"].(string)
		msg.Content = extractContentText(obj["content"])
	}

	if includeRaw {
		cp := make(json.RawMessage, len(rawLine))
		copy(cp, rawLine)
		msg.Raw = cp
	}
	return msg
}

func extractContentText(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, item := range c {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if text, ok := m["text"].(string); ok && text != "" {
				parts = append(parts, text)
			} else if thinking, ok := m["thinking"].(string); ok && thinking != "" {
				parts = append(parts, thinking)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

func readTranscriptLine(br *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	oversized := false
	for {
		frag, err := br.ReadSlice('\n')
		if !oversized {
			if len(buf)+len(frag) > maxBytes {
				oversized = true
				buf = nil
			} else {
				buf = append(buf, frag...)
			}
		}
		if err == nil {
			if oversized {
				return nil, jsonlrpc.ErrLineTooLong
			}
			return bytes.TrimSpace(buf), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if oversized {
			return nil, jsonlrpc.ErrLineTooLong
		}
		return bytes.TrimSpace(buf), err
	}
}
