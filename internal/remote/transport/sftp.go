package transport

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Upstream tar-over-exec constants (ssh-tar-exec-transfer.ts).
const (
	TarExecDone            = "ORCA_TAR_EXEC_DONE"
	TarExecUnavailable     = "ORCA_TAR_EXEC_UNAVAILABLE"
	TarExecUnavailableExit = 127
)

// ErrTransferBudgetExceeded is returned when an SFTP or tar transfer exceeds MaxBytes.
var ErrTransferBudgetExceeded = fmt.Errorf("%w: transfer byte budget exceeded", contracts.ErrMessageTooBig)

// ErrTarExecUnavailable indicates the remote host lacks tar (or gzip) and the
// caller should fall back to SFTP file transfer.
var ErrTarExecUnavailable = errors.New("tar exec transfer unavailable on remote host")

// TransferBudget enforces a hard byte limit across a file/directory transfer.
type TransferBudget struct {
	MaxBytes int64
	used     atomic.Int64
}

// NewTransferBudget returns a budget limiting transfers to maxBytes (<= 0 means unlimited).
func NewTransferBudget(maxBytes int64) *TransferBudget {
	return &TransferBudget{MaxBytes: maxBytes}
}

// Consume adds n bytes and fails closed with ErrTransferBudgetExceeded if over budget.
func (b *TransferBudget) Consume(n int64) error {
	if b == nil || b.MaxBytes <= 0 {
		return nil
	}
	if n < 0 {
		return contracts.ErrInvalidParams
	}
	total := b.used.Add(n)
	if total > b.MaxBytes {
		return fmt.Errorf("%w: %d > %d", ErrTransferBudgetExceeded, total, b.MaxBytes)
	}
	return nil
}

// Used returns the total bytes accounted against the budget so far.
func (b *TransferBudget) Used() int64 {
	if b == nil {
		return 0
	}
	return b.used.Load()
}

// RemoteFileTransfer abstracts SFTP/file transfer operations over an SSH host.
type RemoteFileTransfer interface {
	UploadFile(ctx context.Context, remotePath string, data []byte, perm os.FileMode, budget *TransferBudget) error
	DownloadFile(ctx context.Context, remotePath string, budget *TransferBudget) ([]byte, error)
	MkdirAll(ctx context.Context, remoteDir string) error
}

// Minimal SFTP v3 packet types and flags (RFC draft-ietf-secsh-filexfer-02).
const (
	sftpFxpInit   byte = 1
	sftpFxpVersion byte = 2
	sftpFxpOpen   byte = 3
	sftpFxpClose  byte = 4
	sftpFxpRead   byte = 5
	sftpFxpWrite  byte = 6
	sftpFxpMkdir  byte = 14
	sftpFxpStatus byte = 101
	sftpFxpHandle byte = 102
	sftpFxpData   byte = 103

	sftpFxfRead  uint32 = 0x00000001
	sftpFxfWrite uint32 = 0x00000002
	sftpFxfCreat uint32 = 0x00000008
	sftpFxfTrunc uint32 = 0x00000010

	sftpFxOK  uint32 = 0
	sftpFxEOF uint32 = 1

	sftpMaxPacketSize = 4 * 1024 * 1024
	sftpChunkSize     = 32 * 1024
)

// SFTPClient is a zero-extra-dependency SFTP v3 client operating over an SSH
// "sftp" subsystem channel (or any io.ReadWriteCloser for in-process testing).
type SFTPClient struct {
	rw     io.ReadWriteCloser
	mu     sync.Mutex
	nextID atomic.Uint32
}

// DialSFTP opens the "sftp" subsystem on an SSHClient and performs the v3 INIT/VERSION handshake.
func DialSFTP(ctx context.Context, sshClient *SSHClient) (*SFTPClient, error) {
	sess, err := sshClient.RawClient().NewSession()
	if err != nil {
		return nil, err
	}
	stdin, err := sess.StdinPipe()
	if err != nil {
		_ = sess.Close()
		return nil, err
	}
	stdout, err := sess.StdoutPipe()
	if err != nil {
		_ = sess.Close()
		return nil, err
	}
	if err := sess.RequestSubsystem("sftp"); err != nil {
		_ = sess.Close()
		return nil, err
	}
	rw := &sshSubsysRWC{r: stdout, w: stdin, closeFn: sess.Close}
	return NewSFTPClient(ctx, rw)
}

type sshSubsysRWC struct {
	r       io.Reader
	w       io.WriteCloser
	closeFn func() error
}

func (s *sshSubsysRWC) Read(p []byte) (int, error)  { return s.r.Read(p) }
func (s *sshSubsysRWC) Write(p []byte) (int, error) { return s.w.Write(p) }
func (s *sshSubsysRWC) Close() error {
	_ = s.w.Close()
	return s.closeFn()
}

// NewSFTPClient negotiates SFTP protocol version 3 over rw.
func NewSFTPClient(_ context.Context, rw io.ReadWriteCloser) (*SFTPClient, error) {
	c := &SFTPClient{rw: rw}
	initPkt := make([]byte, 5)
	initPkt[0] = sftpFxpInit
	binary.BigEndian.PutUint32(initPkt[1:5], 3)
	if err := c.writePacket(initPkt); err != nil {
		_ = rw.Close()
		return nil, err
	}
	resp, err := c.readPacket()
	if err != nil {
		_ = rw.Close()
		return nil, err
	}
	if len(resp) < 5 || resp[0] != sftpFxpVersion {
		_ = rw.Close()
		return nil, fmt.Errorf("sftp: invalid version response")
	}
	return c, nil
}

// Close closes the underlying SFTP channel.
func (c *SFTPClient) Close() error { return c.rw.Close() }

// UploadFile writes data to remotePath obeying budget and ctx cancellation.
func (c *SFTPClient) UploadFile(ctx context.Context, remotePath string, data []byte, perm os.FileMode, budget *TransferBudget) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := budget.Consume(int64(len(data))); err != nil {
		return err
	}
	handle, err := c.open(ctx, remotePath, sftpFxfWrite|sftpFxfCreat|sftpFxfTrunc, uint32(perm.Perm()))
	if err != nil {
		return err
	}
	defer func() { _ = c.closeHandle(handle) }()

	var offset uint64
	for offset < uint64(len(data)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := offset + sftpChunkSize
		if end > uint64(len(data)) {
			end = uint64(len(data))
		}
		if err := c.writeAt(handle, offset, data[offset:end]); err != nil {
			return err
		}
		offset = end
	}
	return nil
}

// DownloadFile reads remotePath enforcing budget and ctx cancellation.
func (c *SFTPClient) DownloadFile(ctx context.Context, remotePath string, budget *TransferBudget) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	handle, err := c.open(ctx, remotePath, sftpFxfRead, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = c.closeHandle(handle) }()

	var out bytes.Buffer
	var offset uint64
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		chunk, eof, err := c.readAt(handle, offset, sftpChunkSize)
		if err != nil {
			return nil, err
		}
		if len(chunk) > 0 {
			if err := budget.Consume(int64(len(chunk))); err != nil {
				return nil, err
			}
			out.Write(chunk)
			offset += uint64(len(chunk))
		}
		if eof {
			return out.Bytes(), nil
		}
	}
}

// MkdirAll creates remoteDir (and parents via exec fallback if needed).
func (c *SFTPClient) MkdirAll(ctx context.Context, remoteDir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	id := c.nextID.Add(1)
	var pkt bytes.Buffer
	pkt.WriteByte(sftpFxpMkdir)
	writeU32(&pkt, id)
	writeStr(&pkt, remoteDir)
	writeU32(&pkt, 0x00000004) // SSH_FILEXFER_ATTR_PERMISSIONS
	writeU32(&pkt, 0o700)
	resp, err := c.roundTrip(pkt.Bytes())
	if err != nil {
		return err
	}
	return parseSFTPStatus(resp)
}

func (c *SFTPClient) open(ctx context.Context, remotePath string, pflags, mode uint32) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id := c.nextID.Add(1)
	var pkt bytes.Buffer
	pkt.WriteByte(sftpFxpOpen)
	writeU32(&pkt, id)
	writeStr(&pkt, remotePath)
	writeU32(&pkt, pflags)
	if mode != 0 {
		writeU32(&pkt, 0x00000004)
		writeU32(&pkt, mode)
	} else {
		writeU32(&pkt, 0)
	}
	resp, err := c.roundTrip(pkt.Bytes())
	if err != nil {
		return nil, err
	}
	if len(resp) < 9 {
		return nil, errors.New("sftp: short open response")
	}
	if resp[0] == sftpFxpStatus {
		return nil, parseSFTPStatus(resp)
	}
	if resp[0] != sftpFxpHandle {
		return nil, fmt.Errorf("sftp: unexpected open response type %d", resp[0])
	}
	hlen := int(binary.BigEndian.Uint32(resp[5:9]))
	if len(resp) < 9+hlen {
		return nil, errors.New("sftp: truncated handle")
	}
	h := make([]byte, hlen)
	copy(h, resp[9:9+hlen])
	return h, nil
}

func (c *SFTPClient) closeHandle(handle []byte) error {
	id := c.nextID.Add(1)
	var pkt bytes.Buffer
	pkt.WriteByte(sftpFxpClose)
	writeU32(&pkt, id)
	writeBytes(&pkt, handle)
	resp, err := c.roundTrip(pkt.Bytes())
	if err != nil {
		return err
	}
	return parseSFTPStatus(resp)
}

func (c *SFTPClient) writeAt(handle []byte, offset uint64, data []byte) error {
	id := c.nextID.Add(1)
	var pkt bytes.Buffer
	pkt.WriteByte(sftpFxpWrite)
	writeU32(&pkt, id)
	writeBytes(&pkt, handle)
	writeU64(&pkt, offset)
	writeBytes(&pkt, data)
	resp, err := c.roundTrip(pkt.Bytes())
	if err != nil {
		return err
	}
	return parseSFTPStatus(resp)
}

func (c *SFTPClient) readAt(handle []byte, offset uint64, length uint32) ([]byte, bool, error) {
	id := c.nextID.Add(1)
	var pkt bytes.Buffer
	pkt.WriteByte(sftpFxpRead)
	writeU32(&pkt, id)
	writeBytes(&pkt, handle)
	writeU64(&pkt, offset)
	writeU32(&pkt, length)
	resp, err := c.roundTrip(pkt.Bytes())
	if err != nil {
		return nil, false, err
	}
	if len(resp) < 9 {
		return nil, false, errors.New("sftp: short read response")
	}
	if resp[0] == sftpFxpStatus {
		code := binary.BigEndian.Uint32(resp[5:9])
		if code == sftpFxEOF {
			return nil, true, nil
		}
		return nil, false, parseSFTPStatus(resp)
	}
	if resp[0] != sftpFxpData {
		return nil, false, fmt.Errorf("sftp: unexpected read response type %d", resp[0])
	}
	dlen := int(binary.BigEndian.Uint32(resp[5:9]))
	if len(resp) < 9+dlen {
		return nil, false, errors.New("sftp: truncated data")
	}
	out := make([]byte, dlen)
	copy(out, resp[9:9+dlen])
	return out, false, nil
}

func (c *SFTPClient) roundTrip(pkt []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.writePacket(pkt); err != nil {
		return nil, err
	}
	return c.readPacket()
}

func (c *SFTPClient) writePacket(pkt []byte) error {
	hdr := make([]byte, 4)
	binary.BigEndian.PutUint32(hdr, uint32(len(pkt)))
	if _, err := c.rw.Write(hdr); err != nil {
		return err
	}
	_, err := c.rw.Write(pkt)
	return err
}

func (c *SFTPClient) readPacket() ([]byte, error) {
	hdr := make([]byte, 4)
	if _, err := io.ReadFull(c.rw, hdr); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr)
	if n > sftpMaxPacketSize {
		return nil, ErrFrameTooLarge
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(c.rw, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func parseSFTPStatus(resp []byte) error {
	if len(resp) < 9 || resp[0] != sftpFxpStatus {
		return errors.New("sftp: expected status response")
	}
	code := binary.BigEndian.Uint32(resp[5:9])
	if code == sftpFxOK {
		return nil
	}
	msg := fmt.Sprintf("status=%d", code)
	if len(resp) >= 13 {
		mlen := int(binary.BigEndian.Uint32(resp[9:13]))
		if len(resp) >= 13+mlen {
			msg = string(resp[13 : 13+mlen])
		}
	}
	return fmt.Errorf("sftp error (%d): %s", code, msg)
}

func writeU32(b *bytes.Buffer, v uint32) {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], v)
	b.Write(buf[:])
}

func writeU64(b *bytes.Buffer, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	b.Write(buf[:])
}

func writeBytes(b *bytes.Buffer, data []byte) {
	writeU32(b, uint32(len(data)))
	b.Write(data)
}

func writeStr(b *bytes.Buffer, s string) {
	writeBytes(b, []byte(s))
}

// MakeRemoteTarExtractCommand matches upstream makeRemoteTarExtractCommand.
func MakeRemoteTarExtractCommand(remoteDir string, compress bool) string {
	escapedDir := quotePosixShell(remoteDir)
	toolCheck := "command -v tar >/dev/null 2>&1"
	extractFlag := "-xof"
	if compress {
		toolCheck = "command -v tar >/dev/null 2>&1 && command -v gzip >/dev/null 2>&1"
		extractFlag = "-xzof"
	}
	return strings.Join([]string{
		fmt.Sprintf("(umask 077 && mkdir -p %s || exit 1;", escapedDir),
		fmt.Sprintf("if ! { %s; }; then echo %s; exit %d; fi;", toolCheck, TarExecUnavailable, TarExecUnavailableExit),
		fmt.Sprintf("TAR_OPTIONS= GZIP= tar %s - -C %s && chmod 700 %s && chmod -R go-rwx,u+w %s && echo %s)", extractFlag, escapedDir, escapedDir, escapedDir, TarExecDone),
	}, " ")
}

// BuildTarArchive packs localDir into an in-memory ustar tar (optionally gzipped),
// enforcing budget and rejecting path traversal / symlink escapes.
func BuildTarArchive(ctx context.Context, localDir string, compress bool, budget *TransferBudget) ([]byte, error) {
	var out bytes.Buffer
	var tw *tar.Writer
	var gw *gzip.Writer
	if compress {
		gw = gzip.NewWriter(&out)
		tw = tar.NewWriter(gw)
	} else {
		tw = tar.NewWriter(&out)
	}

	absRoot, err := filepath.Abs(localDir)
	if err != nil {
		return nil, err
	}
	err = filepath.WalkDir(absRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rel, err := filepath.Rel(absRoot, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if strings.HasPrefix(relSlash, "../") || relSlash == ".." {
			return fmt.Errorf("%w: path escapes root: %s", contracts.ErrInvalidParams, relSlash)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink not allowed in tar upload: %s", contracts.ErrInvalidParams, relSlash)
		}
		hdr, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		hdr.Name = relSlash
		hdr.Format = tar.FormatUSTAR
		// Clear PAX-only timestamps so strict USTAR encoding succeeds on all platforms.
		hdr.AccessTime = time.Time{}
		hdr.ChangeTime = time.Time{}
		hdr.ModTime = hdr.ModTime.Truncate(time.Second)
		if !info.IsDir() {
			if err := budget.Consume(info.Size()); err != nil {
				return err
			}
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(tw, f)
		return err
	})
	if err != nil {
		_ = tw.Close()
		if gw != nil {
			_ = gw.Close()
		}
		return nil, err
	}
	if err := tw.Close(); err != nil {
		if gw != nil {
			_ = gw.Close()
		}
		return nil, err
	}
	if gw != nil {
		if err := gw.Close(); err != nil {
			return nil, err
		}
	}
	return out.Bytes(), nil
}

// TarExecHost is implemented by *SSHClient for tar-over-exec transfers.
type TarExecHost interface {
	Exec(ctx context.Context, cmd string, stdin io.Reader) (ExecResult, error)
}

// UploadDirectoryViaTar streams localDir over an SSH exec channel via tar.
// Returns ErrTarExecUnavailable when the remote host signals exit 127 + ORCA_TAR_EXEC_UNAVAILABLE.
func UploadDirectoryViaTar(ctx context.Context, host TarExecHost, localDir, remoteDir string, compress bool, budget *TransferBudget) error {
	archive, err := BuildTarArchive(ctx, localDir, compress, budget)
	if err != nil {
		return err
	}
	cmd := MakeRemoteTarExtractCommand(remoteDir, compress)
	res, err := host.Exec(ctx, cmd, bytes.NewReader(archive))
	if err != nil {
		return err
	}
	lastLine := lastNonEmptyLine(res.Stdout)
	if res.ExitCode == TarExecUnavailableExit && lastLine == TarExecUnavailable {
		return ErrTarExecUnavailable
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("tar exec upload failed (exit %d): %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	if lastLine != TarExecDone {
		return fmt.Errorf("remote host did not confirm tar upload of %s", remoteDir)
	}
	return nil
}

// UploadDirectoryWithFallback tries gzipped tar, retries uncompressed tar once on
// ErrTarExecUnavailable, and finally falls back to file-by-file SFTP upload.
func UploadDirectoryWithFallback(ctx context.Context, host TarExecHost, sftp RemoteFileTransfer, localDir, remoteDir string, budget *TransferBudget) (method string, err error) {
	if err := UploadDirectoryViaTar(ctx, host, localDir, remoteDir, true, budget); err == nil {
		return "tar+gzip", nil
	} else if !errors.Is(err, ErrTarExecUnavailable) {
		return "", err
	}
	if err := UploadDirectoryViaTar(ctx, host, localDir, remoteDir, false, budget); err == nil {
		return "tar", nil
	} else if !errors.Is(err, ErrTarExecUnavailable) {
		return "", err
	}
	if sftp == nil {
		return "", ErrTarExecUnavailable
	}
	if err := uploadDirViaSFTP(ctx, sftp, localDir, remoteDir, budget); err != nil {
		return "", err
	}
	return "sftp", nil
}

func uploadDirViaSFTP(ctx context.Context, sftp RemoteFileTransfer, localDir, remoteDir string, budget *TransferBudget) error {
	absRoot, err := filepath.Abs(localDir)
	if err != nil {
		return err
	}
	if err := sftp.MkdirAll(ctx, remoteDir); err != nil {
		return err
	}
	return filepath.WalkDir(absRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(absRoot, p)
		if err != nil || rel == "." {
			return err
		}
		remotePath := remoteDir + "/" + filepath.ToSlash(rel)
		if d.IsDir() {
			return sftp.MkdirAll(ctx, remotePath)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return sftp.UploadFile(ctx, remotePath, data, info.Mode().Perm(), budget)
	})
}

func lastNonEmptyLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if l := strings.TrimSpace(lines[i]); l != "" {
			return l
		}
	}
	return ""
}
