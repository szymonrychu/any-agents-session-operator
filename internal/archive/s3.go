package archive

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

const (
	transcriptName = "transcript.jsonl"
	eventsDir      = "events/"
	subagentsDir   = "subagents/"
	sessionIDMeta  = "Claude-Session-Id"
	// partSize is the largest transcript that goes up in one request.
	partSize = 16 << 20
	// subagentsPartSize is smaller: such an upload runs beside everything else of an ending run.
	subagentsPartSize = 5 << 20
)

type Config struct {
	Endpoint  string // URL, e.g. https://rgw.example:443
	Region    string
	Bucket    string
	Prefix    string
	AccessKey string
	SecretKey string
	CABundle  []byte // PEM, added to the system roots
	PathStyle bool
}

// S3 is the Archive on minio-go: it streams uploads with bounded memory and needs far fewer
// modules than the AWS SDK.
type S3 struct {
	s3     *minio.Client
	bucket string
	prefix string
}

var _ Archive = (*S3)(nil)

// core exposes the one-request GET that returns body and headers together.
func (a *S3) core() minio.Core { return minio.Core{Client: a.s3} }

func New(c Config) (*S3, error) {
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, fmt.Errorf("archive: endpoint %q is not an http(s) URL", c.Endpoint)
	}
	secure := u.Scheme == "https"
	transport, err := minio.DefaultTransport(secure)
	if err != nil {
		return nil, fmt.Errorf("archive: %w", err)
	}
	if len(c.CABundle) > 0 {
		roots, err := x509.SystemCertPool()
		if err != nil {
			return nil, fmt.Errorf("archive: %w", err)
		}
		if !roots.AppendCertsFromPEM(c.CABundle) {
			return nil, errors.New("archive: no certificate in the CA bundle")
		}
		transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
	}
	lookup := minio.BucketLookupAuto
	if c.PathStyle {
		lookup = minio.BucketLookupPath
	}
	core, err := minio.NewCore(u.Host, &minio.Options{
		Creds:        credentials.NewStaticV4(c.AccessKey, c.SecretKey, ""),
		Secure:       secure,
		Region:       cmp.Or(c.Region, "us-east-1"),
		Transport:    transport,
		BucketLookup: lookup,
	})
	if err != nil {
		return nil, fmt.Errorf("archive: %w", err)
	}
	prefix := strings.Trim(c.Prefix, "/")
	if prefix != "" {
		prefix += "/"
	}
	return &S3{s3: core.Client, bucket: c.Bucket, prefix: prefix}, nil
}

// dir ends in a slash, so it never matches another session.
func (a *S3) dir(k SessionKey) string {
	return a.prefix + k.Namespace + "/" + k.Name + "/" + k.UID + "/"
}

func (k SessionKey) valid() error {
	for _, s := range []string{k.Namespace, k.Name, k.UID} {
		if s == "" || s == "." || s == ".." || strings.Contains(s, "/") {
			return fmt.Errorf("archive: invalid session key %+v", k)
		}
	}
	return nil
}

// sourceReader hides io.ErrUnexpectedEOF, which minio-go takes for the end of the data.
type sourceReader struct{ r io.Reader }

func (s sourceReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		err = fmt.Errorf("source truncated: %v", err)
	}
	return n, err
}

// whole fails a read of a source that does not hold exactly size bytes, so that a file that
// shrank or grew is not stored as a whole one.
type whole struct {
	r    io.ReaderAt
	size int64
}

func (w whole) ReadAt(p []byte, off int64) (int, error) {
	n, err := w.r.ReadAt(p, off)
	end := off + int64(n)
	if err != nil && end < w.size {
		// %v: minio-go takes io.ErrUnexpectedEOF for the end of the data.
		return n, fmt.Errorf("source truncated at %d of %d bytes: %v", end, w.size, err)
	}
	if end == w.size {
		if more, _ := w.r.ReadAt(make([]byte, 1), w.size); more > 0 {
			// No bytes with the error: what reads a full chunk drops the error that comes with it.
			return 0, fmt.Errorf("source grew over %d bytes", w.size)
		}
	}
	return n, err
}

func (a *S3) PutTranscript(ctx context.Context, k SessionKey, run int, claudeSessionID string, r io.ReaderAt, size int64) error {
	if err := k.valid(); err != nil {
		return err
	}
	// One object: S3 shows it, with its metadata, only once it is complete.
	// With a known size and ReadAt, minio-go buffers no part, neither in one request nor in several.
	body := io.NewSectionReader(whole{r, size}, 0, size)
	_, err := a.s3.PutObject(ctx, a.bucket, a.dir(k)+transcriptName, body, size, minio.PutObjectOptions{
		PartSize:     partSize,
		UserMetadata: map[string]string{sessionIDMeta: claudeSessionID, "Run": strconv.Itoa(run)},
		ContentType:  "application/x-ndjson",
	})
	if err != nil {
		return fmt.Errorf("archive: put transcript: %w", err)
	}
	return nil
}

func (a *S3) Transcript(ctx context.Context, k SessionKey) (io.ReadCloser, string, error) {
	if err := k.valid(); err != nil {
		return nil, "", err
	}
	// A single GET, so the body and the id belong to the same object.
	body, info, _, err := a.core().GetObject(ctx, a.bucket, a.dir(k)+transcriptName, minio.GetObjectOptions{})
	if err != nil {
		if minio.ToErrorResponse(err).Code == minio.NoSuchKey {
			return nil, "", ErrNotFound
		}
		return nil, "", fmt.Errorf("archive: get transcript: %w", err)
	}
	return body, info.UserMetadata[sessionIDMeta], nil
}

type storedEvent struct {
	Seq  int64           `json:"seq"`
	Data json.RawMessage `json:"data"`
}

// runPrefix begins the names of the chunks of one run.
func runPrefix(run int) string { return fmt.Sprintf("%s%010d-", eventsDir, run) }

func chunkName(run int, first, last int64) string {
	return fmt.Sprintf("%s%010d-%019d-%019d.jsonl", eventsDir, run, first, last)
}

func (a *S3) AppendEvents(ctx context.Context, k SessionKey, run int, events []Event) error {
	if err := k.valid(); err != nil {
		return err
	}
	if len(events) == 0 {
		return nil
	}
	if len(events) > MaxChunkEvents {
		return fmt.Errorf("archive: %d events in one append, above %d", len(events), MaxChunkEvents)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	previous := int64(-1)
	for _, e := range events {
		if run < 0 || e.Seq < 0 || previous >= 0 && e.Seq != previous+1 {
			return fmt.Errorf("archive: run %d, seq %d after %d: seqs must follow one another from 0", run, e.Seq, previous)
		}
		previous = e.Seq
		if err := enc.Encode(storedEvent{e.Seq, e.Data}); err != nil {
			return fmt.Errorf("archive: event %d: %w", e.Seq, err)
		}
	}
	name := a.dir(k) + chunkName(run, events[0].Seq, previous)
	_, err := a.s3.PutObject(ctx, a.bucket, name, &buf, int64(buf.Len()), minio.PutObjectOptions{ContentType: "application/x-ndjson"})
	if err != nil {
		return fmt.Errorf("archive: put events: %w", err)
	}
	return nil
}

// parseChunk reads what chunkName wrote.
func parseChunk(key string) (run int, first, last int64, err error) {
	if _, err = fmt.Sscanf(path.Base(key), "%d-%d-%d.jsonl", &run, &first, &last); err != nil {
		err = fmt.Errorf("archive: unexpected object %s", key)
	}
	return run, first, last, err
}

// LastSeq is the seq of the last archived event of a run, 0 when there is none, and the bytes its
// events take. It reads the listing only.
func (a *S3) LastSeq(ctx context.Context, k SessionKey, run int) (seq, size int64, err error) {
	if err := k.valid(); err != nil {
		return 0, 0, err
	}
	for c, err := range a.objects(ctx, a.dir(k)+runPrefix(run), "") {
		if err != nil {
			return 0, 0, err
		}
		_, _, last, err := parseChunk(c.Key)
		if err != nil {
			return 0, 0, err
		}
		if last != RunCompleteSeq {
			seq, size = max(seq, last), size+c.Size
		}
	}
	return seq, size, nil
}

// PutSubagents replaces the subagent files of a run; a source that fails stores nothing.
func (a *S3) PutSubagents(ctx context.Context, k SessionKey, run int, r io.Reader) error {
	if err := k.valid(); err != nil {
		return err
	}
	name := a.dir(k) + fmt.Sprintf("%s%010d.tar.gz", subagentsDir, run)
	_, err := a.s3.PutObject(ctx, a.bucket, name, sourceReader{r}, -1, minio.PutObjectOptions{
		PartSize:    subagentsPartSize,
		ContentType: "application/gzip",
	})
	if err != nil {
		return fmt.Errorf("archive: put subagents: %w", err)
	}
	return nil
}

// objects yields the objects under prefix whose key sorts after after. It asks for the next
// page of the listing only when it is read.
func (a *S3) objects(ctx context.Context, prefix, after string) iter.Seq2[minio.ObjectInfo, error] {
	return func(yield func(minio.ObjectInfo, error) bool) {
		for o := range a.s3.ListObjectsIter(ctx, a.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true, StartAfter: after}) {
			if o.Err != nil {
				yield(minio.ObjectInfo{}, fmt.Errorf("archive: list: %w", o.Err))
				return
			}
			if !yield(o, nil) {
				return
			}
		}
		// A canceled listing just ends.
		if err := ctx.Err(); err != nil {
			yield(minio.ObjectInfo{}, err)
		}
	}
}

func (a *S3) readChunk(ctx context.Context, key string, run int, after Cursor, into []Event) ([]Event, error) {
	body, _, _, err := a.core().GetObject(ctx, a.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		// Erased since it was listed.
		if minio.ToErrorResponse(err).Code == minio.NoSuchKey {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("archive: get events: %w", err)
	}
	defer func() { _ = body.Close() }()
	for dec := json.NewDecoder(body); ; {
		var e storedEvent
		if err := dec.Decode(&e); errors.Is(err, io.EOF) {
			return into, nil
		} else if err != nil {
			return nil, fmt.Errorf("archive: %s: %w", key, err)
		}
		if run > after.Run || e.Seq > after.Seq {
			into = append(into, Event{Run: run, Seq: e.Seq, Data: e.Data})
		}
	}
}

func (a *S3) Events(ctx context.Context, k SessionKey, after Cursor) iter.Seq2[Event, error] {
	return a.read(ctx, k, eventsDir, after)
}

func (a *S3) RunEvents(ctx context.Context, k SessionKey, run int, after int64) iter.Seq2[Event, error] {
	return a.read(ctx, k, runPrefix(run), Cursor{Run: run, Seq: after})
}

// read yields the events after the cursor of the chunks under prefix.
func (a *S3) read(ctx context.Context, k SessionKey, prefix string, after Cursor) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		if err := k.valid(); err != nil {
			yield(Event{}, err)
			return
		}
		// A chunk with events past the cursor begins less than MaxChunkEvents before it.
		from := fmt.Sprintf("%s%s%010d-%019d", a.dir(k), eventsDir, after.Run, max(0, after.Seq-MaxChunkEvents))
		// held are events of one run that a later chunk may still precede.
		var held []Event
		current := 0
		emit := func(below func(Event) bool) bool {
			for len(held) > 0 && below(held[0]) {
				if !yield(held[0], nil) {
					return false
				}
				held[0] = Event{} // or what was sent stays in memory until the chunk is done
				held = held[1:]
			}
			return true
		}
		all := func(Event) bool { return true }
		// The listing is sorted, so chunks come by run, then first seq.
		for c, err := range a.objects(ctx, a.dir(k)+prefix, from) {
			if err != nil {
				yield(Event{}, err)
				return
			}
			run, first, last, err := parseChunk(c.Key)
			if err != nil {
				yield(Event{}, err)
				return
			}
			if run < after.Run || run == after.Run && last <= after.Seq {
				continue
			}
			below := all
			if run == current {
				below = func(e Event) bool { return e.Seq < first }
			}
			if !emit(below) {
				return
			}
			current = run
			if held, err = a.readChunk(ctx, c.Key, run, after, held); err != nil {
				yield(Event{}, err)
				return
			}
			slices.SortStableFunc(held, func(x, y Event) int { return cmp.Compare(x.Seq, y.Seq) })
			held = slices.CompactFunc(held, func(x, y Event) bool { return x.Seq == y.Seq })
		}
		emit(all)
	}
}

func (a *S3) Delete(ctx context.Context, k SessionKey, keep ...int) error {
	if err := k.valid(); err != nil {
		return err
	}
	// Parts of an upload that died are invisible to listing.
	for u := range a.s3.ListIncompleteUploads(ctx, a.bucket, a.dir(k), true) {
		if u.Err != nil {
			return fmt.Errorf("archive: list uploads: %w", u.Err)
		}
		if err := a.s3.RemoveIncompleteUpload(ctx, a.bucket, u.Key); err != nil {
			return fmt.Errorf("archive: delete upload: %w", err)
		}
	}
	return a.remove(ctx, a.dir(k), func(key string) bool {
		if !strings.HasPrefix(key, a.dir(k)+eventsDir) {
			return false
		}
		run, _, _, err := parseChunk(key)
		return err == nil && slices.Contains(keep, run)
	})
}

func (a *S3) DeleteRun(ctx context.Context, k SessionKey, run int) error {
	if err := k.valid(); err != nil {
		return err
	}
	return a.remove(ctx, a.dir(k)+runPrefix(run), func(string) bool { return false })
}

// remove deletes the objects under prefix that keep does not name.
func (a *S3) remove(ctx context.Context, prefix string, keep func(key string) bool) error {
	var found []minio.ObjectInfo
	for o, err := range a.objects(ctx, prefix, "") {
		if err != nil {
			return err
		}
		if !keep(o.Key) {
			found = append(found, o)
		}
	}
	objects := make(chan minio.ObjectInfo, len(found))
	for _, o := range found {
		objects <- o
	}
	close(objects)
	var errs []error
	for e := range a.s3.RemoveObjects(ctx, a.bucket, objects, minio.RemoveObjectsOptions{}) {
		errs = append(errs, fmt.Errorf("archive: delete %s: %w", e.ObjectName, e.Err))
	}
	return errors.Join(append(errs, ctx.Err())...)
}
