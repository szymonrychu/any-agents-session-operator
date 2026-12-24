package archive

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

var prefixes atomic.Int64

var testConfig = Config{Region: "us-east-1", Bucket: "aaso", AccessKey: "test-access", SecretKey: "test-secret-key", PathStyle: true}

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func newCert(tmpl, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*x509.Certificate, []byte, *ecdsa.PrivateKey) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		log.Fatal(err)
	}
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	if parent == nil {
		parent, parentKey = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, parentKey)
	if err != nil {
		log.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		log.Fatal(err)
	}
	return cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), key
}

func newCA() (*x509.Certificate, []byte, *ecdsa.PrivateKey) {
	return newCert(&x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ca"},
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil, nil)
}

// serverFiles writes a certificate for 127.0.0.1 signed by a private CA and returns the CA.
func serverFiles(dir string) ([]byte, error) {
	ca, caPEM, caKey := newCA()
	_, certPEM, key := newCert(&x509.Certificate{SerialNumber: big.NewInt(2), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, ca, caKey)
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})
	return caPEM, errors.Join(
		os.WriteFile(filepath.Join(dir, "s.crt"), certPEM, 0o644),
		os.WriteFile(filepath.Join(dir, "s.key"), keyPEM, 0o644))
}

func run(m *testing.M) int {
	if err := exec.Command("docker", "info").Run(); err != nil {
		if os.Getenv("CI") != "" {
			log.Printf("FAIL: the archive tests need Docker: %v", err)
			return 1
		}
		log.Printf("SKIP internal/archive: the tests need Docker: %v", err)
		return 0
	}
	dir, err := os.MkdirTemp("", "aaso-archive")
	if err != nil {
		log.Print(err)
		return 1
	}
	defer func() { _ = os.RemoveAll(dir) }()
	if testConfig.CABundle, err = serverFiles(dir); err != nil {
		log.Print(err)
		return 1
	}
	// timeout stops the container even if the test binary dies without cleanup.
	out, err := exec.Command("docker", "run", "-d", "--rm", "-p", "127.0.0.1::7070", "-v", dir+":/certs:ro",
		"-e", "ROOT_ACCESS_KEY="+testConfig.AccessKey, "-e", "ROOT_SECRET_KEY="+testConfig.SecretKey,
		"--entrypoint", "timeout", "versity/versitygw:v1.12.0",
		"900", "versitygw", "--cert", "/certs/s.crt", "--key", "/certs/s.key", "posix", "/tmp").Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			log.Printf("%s", ee.Stderr)
		}
		log.Printf("FAIL: start the S3 server: %v", err)
		return 1
	}
	id := strings.TrimSpace(string(out))
	defer func() { _ = exec.Command("docker", "rm", "-f", "-v", id).Run() }()
	port, err := exec.Command("docker", "port", id, "7070/tcp").Output()
	if err != nil {
		log.Printf("FAIL: container port: %v", err)
		return 1
	}
	addr, _, _ := strings.Cut(strings.TrimSpace(string(port)), "\n")
	testConfig.Endpoint = "https://" + addr
	a, err := New(testConfig)
	if err != nil {
		log.Printf("FAIL: %v", err)
		return 1
	}
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		err := a.s3.MakeBucket(context.Background(), testConfig.Bucket, minio.MakeBucketOptions{})
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			log.Printf("FAIL: S3 server not ready: %v", err)
			return 1
		}
	}
	return m.Run()
}

func newArchive(t *testing.T) *S3 {
	t.Helper()
	t.Parallel()
	c := testConfig
	c.Prefix = fmt.Sprintf("/p/%d/", prefixes.Add(1))
	a, err := New(c)
	check(t, err)
	return a
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

var key = SessionKey{"ns", "a", "uid-1"}

func read(t *testing.T, a *S3, k SessionKey) (string, string) {
	t.Helper()
	r, id, err := a.Transcript(t.Context(), k)
	check(t, err)
	defer func() { _ = r.Close() }()
	b, err := io.ReadAll(r)
	check(t, err)
	return string(b), id
}

func TestTranscript(t *testing.T) {
	a := newArchive(t)
	ctx := t.Context()
	if _, _, err := a.Transcript(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("empty: %v", err)
	}
	big := strings.Repeat("0123456789abcdef", 40<<20/16) // several parts
	check(t, a.PutTranscript(ctx, key, 1, "one", strings.NewReader(big), int64(len(big))))
	if body, id := read(t, a, key); id != "one" || body != big {
		t.Fatalf("id %q, %d bytes", id, len(body))
	}
	check(t, a.PutTranscript(ctx, key, 2, "two", strings.NewReader("short"), 5))
	// A source that breaks off must not replace the transcript, whatever its error, and neither
	// may one that shrank or grew, in one request or in parts.
	for _, size := range []int{1 << 20, len(big)} {
		for _, cause := range []error{errors.New("boom"), io.ErrUnexpectedEOF, io.EOF} {
			broken := breaksOff{strings.NewReader(big[:size/2]), cause}
			if err := a.PutTranscript(ctx, key, 3, "three", broken, int64(size)); err == nil {
				t.Fatalf("%d bytes, %v: stored", size, cause)
			}
		}
		if err := a.PutTranscript(ctx, key, 3, "three", strings.NewReader(big[:size]), int64(size-1)); err == nil {
			t.Fatalf("%d bytes, grown: stored", size)
		}
	}
	if body, id := read(t, a, key); id != "two" || body != "short" {
		t.Fatalf("id %q, %d bytes", id, len(body))
	}
	if _, _, err := a.Transcript(ctx, SessionKey{"ns", "a", "uid-2"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("recreated session sees history: %v", err)
	}
}

// breaksOff answers cause where its bytes end.
type breaksOff struct {
	r     *strings.Reader
	cause error
}

func (b breaksOff) ReadAt(p []byte, off int64) (int, error) {
	n, err := b.r.ReadAt(p, off)
	if err != nil {
		err = b.cause
	}
	return n, err
}

func TestTranscriptRace(t *testing.T) {
	a := newArchive(t)
	ctx := t.Context()
	body := func(n int) string { return strings.Repeat(fmt.Sprintf("id%03d;", n), 1000+n*500) }
	put := func(n int) {
		if err := a.PutTranscript(ctx, key, n, fmt.Sprintf("id%03d", n), strings.NewReader(body(n)), int64(len(body(n)))); err != nil {
			t.Error(err)
		}
	}
	put(0)
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				r, id, err := a.Transcript(ctx, key)
				if err != nil {
					t.Error(err)
					return
				}
				b, err := io.ReadAll(r)
				_ = r.Close()
				var n int
				if _, scanErr := fmt.Sscanf(id, "id%d", &n); err != nil || scanErr != nil || string(b) != body(n) {
					t.Errorf("id %q does not match %d bytes: %v", id, len(b), err)
					return
				}
			}
		})
	}
	for n := 1; n <= 50; n++ {
		put(n)
	}
	close(done)
	wg.Wait()
}

func events(seqs ...int64) []Event {
	var out []Event
	for _, s := range seqs {
		out = append(out, Event{Seq: s, Data: json.RawMessage(fmt.Sprintf(`{"n":%d,"html":"<a&b>"}`, s))})
	}
	return out
}

func list(t *testing.T, a *S3, k SessionKey, after Cursor) []string {
	t.Helper()
	var got []string
	for e, err := range a.Events(t.Context(), k, after) {
		check(t, err)
		if want := string(events(e.Seq)[0].Data); string(e.Data) != want {
			t.Fatalf("data %s, want %s", e.Data, want)
		}
		got = append(got, fmt.Sprintf("%d/%d", e.Run, e.Seq))
	}
	return got
}

func TestEvents(t *testing.T) {
	a := newArchive(t)
	ctx := t.Context()
	check(t, a.AppendEvents(ctx, key, 2, events(1, 2)))
	check(t, a.AppendEvents(ctx, key, 1, events(1, 2, 3)))
	check(t, a.AppendEvents(ctx, key, 1, events(3, 4, 5)))
	check(t, a.AppendEvents(ctx, key, 1, events(2, 3)))
	check(t, a.AppendEvents(ctx, key, 1, events(6)))
	if a.AppendEvents(ctx, key, 1, events(7, 9)) == nil || a.AppendEvents(ctx, key, 1, events(make([]int64, MaxChunkEvents+1)...)) == nil {
		t.Fatal("took a jump or too many events")
	}
	check(t, a.AppendEvents(ctx, key, 1, events(3, 4, 5))) // repeated
	check(t, a.AppendEvents(ctx, key, 10, events(1)))
	all := []string{"1/1", "1/2", "1/3", "1/4", "1/5", "1/6", "2/1", "2/2", "10/1"}
	if got := list(t, a, key, Cursor{}); !slices.Equal(got, all) {
		t.Fatalf("got %v", got)
	}
	if got := list(t, a, key, Cursor{1, 4}); !slices.Equal(got, all[4:]) {
		t.Fatalf("after 1/4: %v", got)
	}
	for _, err := range a.Events(ctx, key, Cursor{}) {
		check(t, err)
		break
	}

	// Chunks wholly before the cursor are not read: a broken one goes unnoticed.
	_, err := a.s3.PutObject(ctx, a.bucket, a.dir(key)+chunkName(1, 1, 3), strings.NewReader("junk"), 4, minio.PutObjectOptions{})
	check(t, err)
	if got := list(t, a, key, Cursor{1, 3}); !slices.Equal(got, all[3:]) {
		t.Fatalf("after 1/3: %v", got)
	}
}

// listed counts the keys the listings returned.
type listed struct {
	next http.RoundTripper
	keys *atomic.Int64
}

func (l listed) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := l.next.RoundTrip(r)
	if err != nil || r.URL.Query().Get("list-type") == "" {
		return res, err
	}
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	l.keys.Add(int64(bytes.Count(body, []byte("<Key>"))))
	res.Body = io.NopCloser(bytes.NewReader(body))
	return res, err
}

// fill appends n chunks of one event each, from seq 1.
func fill(t *testing.T, a *S3, k SessionKey, run, n int) {
	t.Helper()
	work := make(chan int64)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for seq := range work {
				if err := a.AppendEvents(t.Context(), k, run, events(seq)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	for seq := range n {
		work <- int64(seq + 1)
	}
	close(work)
	wg.Wait()
}

// countKeys makes a count the keys its listings return.
func countKeys(t *testing.T, a *S3) *atomic.Int64 {
	t.Helper()
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(testConfig.CABundle)
	keys := new(atomic.Int64)
	client, err := minio.New(strings.TrimPrefix(testConfig.Endpoint, "https://"), &minio.Options{
		Creds:        credentials.NewStaticV4(testConfig.AccessKey, testConfig.SecretKey, ""),
		Secure:       true,
		Region:       testConfig.Region,
		BucketLookup: minio.BucketLookupPath,
		Transport:    listed{&http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}}, keys},
	})
	check(t, err)
	a.s3 = client
	return keys
}

func TestEventsListOnlyWhatFollows(t *testing.T) {
	a := newArchive(t)
	fill(t, a, key, 1, 3000)
	keys := countKeys(t, a)
	if got := list(t, a, key, Cursor{1, 2990}); !slices.Equal(got, []string{"1/2991", "1/2992", "1/2993", "1/2994", "1/2995", "1/2996", "1/2997", "1/2998", "1/2999", "1/3000"}) {
		t.Fatalf("got %v", got)
	}
	if n := keys.Load(); n == 0 || n > MaxChunkEvents+20 {
		t.Errorf("listed %d keys", n)
	}
}

func TestLastSeqAndSubagents(t *testing.T) {
	a := newArchive(t)
	ctx := t.Context()
	lastSeq := func(run int) (int64, int64) {
		seq, size, err := a.LastSeq(ctx, key, run)
		check(t, err)
		return seq, size
	}
	if seq, size := lastSeq(1); seq != 0 || size != 0 {
		t.Fatalf("empty: %d, %d", seq, size)
	}
	check(t, a.AppendEvents(ctx, key, 1, events(1, 2)))
	check(t, a.AppendEvents(ctx, key, 1, events(5)))
	_, two := lastSeq(1)
	check(t, a.AppendEvents(ctx, key, 1, []Event{RunComplete()}))
	check(t, a.AppendEvents(ctx, key, 2, events(9)))
	if seq, size := lastSeq(1); seq != 5 || size != two || size < int64(3*len(events(1)[0].Data)) {
		t.Fatalf("seq %d, size %d, %d before the marker", seq, size, two)
	}

	// Several parts, and a source that breaks off stores nothing over them.
	files := strings.Repeat("0123456789abcdef", 12<<20/16)
	check(t, a.PutSubagents(ctx, key, 1, strings.NewReader(files)))
	broken := io.MultiReader(strings.NewReader(files[:7<<20]), iotest.ErrReader(io.ErrUnexpectedEOF))
	if err := a.PutSubagents(ctx, key, 1, broken); err == nil {
		t.Fatal("stored a broken source")
	}
	name := a.dir(key) + "subagents/0000000001.tar.gz"
	stored, _, _, err := a.core().GetObject(ctx, a.bucket, name, minio.GetObjectOptions{})
	check(t, err)
	got, err := io.ReadAll(stored)
	check(t, err)
	_ = stored.Close()
	if string(got) != files {
		t.Fatalf("%d bytes", len(got))
	}
	_, err = a.core().NewMultipartUpload(ctx, a.bucket, a.dir(key)+"subagents/0000000002.tar.gz", minio.PutObjectOptions{})
	check(t, err)
	check(t, a.Delete(ctx, key))
	for o := range a.s3.ListObjects(ctx, a.bucket, minio.ListObjectsOptions{Prefix: a.dir(key), Recursive: true}) {
		t.Fatalf("left: %s %v", o.Key, o.Err)
	}
	for u := range a.s3.ListIncompleteUploads(ctx, a.bucket, a.dir(key), true) {
		t.Fatalf("upload left: %s %v", u.Key, u.Err)
	}
}

func TestDelete(t *testing.T) {
	a := newArchive(t)
	ctx := t.Context()
	others := []SessionKey{{"ns", "ab", "uid-1"}, {"ns-2", "a", "uid-1"}, {"ns", "a", "uid-10"}}
	for _, k := range append(others, key) {
		check(t, a.PutTranscript(ctx, k, 1, "id", strings.NewReader("body"), 4))
		check(t, a.AppendEvents(ctx, k, 1, events(1)))
	}
	work := make(chan int64)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for n := range work {
				if err := a.AppendEvents(ctx, key, 1, events(n)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	for n := range int64(1100) {
		work <- n + 1
	}
	close(work)
	wg.Wait()
	_, err := a.core().NewMultipartUpload(ctx, a.bucket, a.dir(key)+transcriptName, minio.PutObjectOptions{})
	check(t, err)

	check(t, a.Delete(ctx, key))
	check(t, a.Delete(ctx, key))
	for o := range a.s3.ListObjects(ctx, a.bucket, minio.ListObjectsOptions{Prefix: a.dir(key), Recursive: true}) {
		t.Fatalf("left: %s %v", o.Key, o.Err)
	}
	for u := range a.s3.ListIncompleteUploads(ctx, a.bucket, a.dir(key)+transcriptName, true) {
		t.Fatalf("upload left: %s %v", u.Key, u.Err)
	}
	for _, k := range others {
		if body, _ := read(t, a, k); body != "body" || len(list(t, a, k, Cursor{})) != 1 {
			t.Fatalf("%v damaged", k)
		}
	}
	if err := a.Delete(ctx, SessionKey{"ns", "", ""}); err == nil {
		t.Fatal("deleted with an incomplete key")
	}
}

func runEvents(t *testing.T, a *S3, run int, after int64) (got []int64) {
	t.Helper()
	for e, err := range a.RunEvents(t.Context(), key, run, after) {
		check(t, err)
		if e.Run != run {
			t.Fatalf("event of run %d in run %d", e.Run, run)
		}
		got = append(got, e.Seq)
	}
	return got
}

func TestRunEvents(t *testing.T) {
	a := newArchive(t)
	ctx := t.Context()
	check(t, a.AppendEvents(ctx, key, 1, events(1, 2, 3)))
	check(t, a.AppendEvents(ctx, key, 10, events(7)))
	check(t, a.AppendEvents(ctx, key, 2, events(1, 2, 3)))
	check(t, a.AppendEvents(ctx, key, 2, events(2, 3, 4)))
	check(t, a.AppendEvents(ctx, key, 2, []Event{{Seq: OperatorSeq, Data: events(0)[0].Data}}))
	for _, c := range []struct {
		run   int
		after int64
		want  []int64
	}{
		{2, -1, []int64{0, 1, 2, 3, 4}},
		{2, 0, []int64{1, 2, 3, 4}},
		{2, 2, []int64{3, 4}},
		{3, -1, nil},
	} {
		if got := runEvents(t, a, c.run, c.after); !slices.Equal(got, c.want) {
			t.Errorf("run %d after %d: %v, want %v", c.run, c.after, got, c.want)
		}
	}
}

func TestRunEventsListsOnlyWhatIsRead(t *testing.T) {
	a := newArchive(t)
	fill(t, a, key, 1, 3000)
	check(t, a.AppendEvents(t.Context(), key, 2, events(1)))
	keys := countKeys(t, a)
	for e, err := range a.RunEvents(t.Context(), key, 1, -1) {
		check(t, err)
		if e.Seq != 1 {
			t.Fatalf("seq %d", e.Seq)
		}
		break
	}
	if n := keys.Load(); n == 0 || n > 1000 {
		t.Errorf("listed %d keys", n)
	}
}

func TestDeleteKeepsTheNamedRuns(t *testing.T) {
	a := newArchive(t)
	ctx := t.Context()
	other := SessionKey{"ns", "a", "uid-2"}
	for _, k := range []SessionKey{key, other} {
		check(t, a.PutTranscript(ctx, k, 1, "id", strings.NewReader("body"), 4))
		check(t, a.PutSubagents(ctx, k, 1, strings.NewReader("files")))
		for _, run := range []int{1, 2, 12} {
			check(t, a.AppendEvents(ctx, k, run, events(1)))
		}
	}
	_, err := a.core().NewMultipartUpload(ctx, a.bucket, a.dir(key)+transcriptName, minio.PutObjectOptions{})
	check(t, err)
	objects := func(k SessionKey) (names []string) {
		for o := range a.s3.ListObjects(ctx, a.bucket, minio.ListObjectsOptions{Prefix: a.dir(k), Recursive: true}) {
			check(t, o.Err)
			names = append(names, strings.TrimPrefix(o.Key, a.dir(k)))
		}
		return names
	}
	before := objects(other)

	check(t, a.Delete(ctx, key, 1))
	check(t, a.Delete(ctx, key, 1))
	if got, want := objects(key), []string{chunkName(1, 1, 1)}; !slices.Equal(got, want) {
		t.Fatalf("left %v, want %v", got, want)
	}
	for u := range a.s3.ListIncompleteUploads(ctx, a.bucket, a.dir(key)+transcriptName, true) {
		t.Fatalf("upload left: %s %v", u.Key, u.Err)
	}
	check(t, a.DeleteRun(ctx, key, 1))
	check(t, a.DeleteRun(ctx, key, 1))
	if got := objects(key); len(got) != 0 {
		t.Fatalf("left %v", got)
	}
	if got := objects(other); !slices.Equal(got, before) {
		t.Fatalf("other session: %v, had %v", got, before)
	}
}

func TestUntrustedCertificate(t *testing.T) {
	_, other, _ := newCA()
	for name, bundle := range map[string][]byte{"system roots": nil, "another CA": other} {
		c := testConfig
		c.CABundle = bundle
		a, err := New(c)
		check(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		err = a.PutTranscript(ctx, key, 1, "id", bytes.NewReader(nil), 0)
		cancel()
		var unknown x509.UnknownAuthorityError
		if !errors.As(err, &unknown) && (err == nil || !strings.Contains(err.Error(), "certificate")) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}
