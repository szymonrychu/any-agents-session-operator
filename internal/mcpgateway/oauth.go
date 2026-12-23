package mcpgateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

const (
	exchangeTimeout = 15 * time.Second
	storeTimeout    = 10 * time.Second
	// leaseDuration outlasts an exchange and its storing.
	leaseDuration = time.Minute
	leasePoll     = 100 * time.Millisecond
	// minRenewal keeps a server that always answers 401 from renewing on every request.
	minRenewal = 2 * time.Second

	maxTokenAnswer  = 64 << 10
	defaultLifetime = time.Hour
	maxLifetime     = 30 * 24 * time.Hour

	oauthSuffix = "-mcp-oauth"
)

var errSuperseded = errors.New("another copy stored a newer token")

// token is an access token, with what renews it.
type token struct {
	access, refresh         string
	issued, renewAt, expiry time.Time
	// source is a hash of everything the admin gave: a change replaces the access token. origin
	// is a hash of what a refresh token belongs to: it goes only where it came from.
	source, origin string
	// loaded is when it was read from its Secret.
	loaded time.Time
}

// pending is an exchanged token that is not stored yet, and the refresh token the Secret held
// before the exchange.
type pending struct {
	token *token
	base  string
}

const (
	firstBackoff = 2 * time.Second
	maxBackoff   = time.Minute
)

// failure is the last failed exchange of a server.
type failure struct {
	source string
	err    error
	until  time.Time
	pause  time.Duration
}

// pausing returns the error of a failed exchange while the next one has to wait. A changed
// configuration or Secret does not wait.
func (s *serverLogin) pausing(source string, now time.Time) error {
	if s.failed.source == source && now.Before(s.failed.until) {
		return s.failed.err
	}
	return nil
}

func (s *serverLogin) failure(source string, err error, now time.Time) {
	pause := firstBackoff
	if s.failed.source == source {
		pause = min(2*s.failed.pause, maxBackoff)
	}
	s.failed = failure{source: source, err: err, until: now.Add(pause), pause: pause}
}

// usable reports whether t may still be sent.
func (t *token) usable(source, rejected string, now time.Time) bool {
	return t != nil && t.source == source && t.access != "" && t.access != rejected && now.Before(t.expiry)
}

// valid reports whether t needs no renewal.
func (t *token) valid(source, rejected string, now time.Time) bool {
	return t.usable(source, rejected, now) && now.Before(t.renewAt)
}

func hashOf(values ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(values, "\x00")))
	return hex.EncodeToString(sum[:])
}

// oauthName names the Secret and the Lease of a server; a long name is cut and made unique.
func oauthName(server string) string {
	const limit = 253 - len(oauthSuffix)
	if len(server) > limit {
		server = strings.TrimRight(server[:limit-17], "-.") + "-" + hashOf(server)[:16]
	}
	return server + oauthSuffix
}

// accessToken of a server with oidc. rejected is the one the server just refused.
func (l *logins) accessToken(ctx context.Context, s *serverLogin, server *v1alpha1.AgentMcpServer, rejected string,
	read func(v1alpha1.SecretKeyRef) (string, error)) (string, error) {
	spec := server.Spec.Auth.Oidc
	var clientSecret string
	var err error
	if spec.ClientSecretRef != nil {
		if clientSecret, err = read(*spec.ClientSecretRef); err != nil {
			return "", err
		}
	}
	// A server that refuses even a new token gets it again instead of another one.
	tooSoon := func(t *token) bool { return t != nil && t.access == rejected && l.now().Sub(t.issued) < minRenewal }
	switch spec.Grant {
	case v1alpha1.GrantClientCredentials:
		source := hashOf(spec.TokenURL, spec.ClientID, clientSecret, strings.Join(spec.Scopes, " "))
		if s.token.valid(source, rejected, l.now()) {
			return s.token.access, nil
		}
		if tooSoon(s.token) && s.token.source == source {
			return rejected, nil
		}
		// old is the token of before, while it still works.
		old := func(err error) (string, error) {
			if s.token.usable(source, rejected, l.now()) {
				return s.token.access, nil
			}
			return "", err
		}
		if err := s.pausing(source, l.now()); err != nil {
			return old(err)
		}
		t, err := l.exchange(ctx, spec, clientSecret, url.Values{"grant_type": {"client_credentials"}})
		if err != nil {
			// A request that ended tells nothing about the token endpoint.
			if ctx.Err() == nil {
				s.failure(source, err, l.now())
				slog.Warn("renewing a token failed", "namespace", server.Namespace, "server", server.Name, "err", err)
			}
			return old(err)
		}
		t.source = source
		s.token, s.failed = t, failure{}
		return t.access, nil
	case v1alpha1.GrantRefreshToken:
		if spec.RefreshTokenRef == nil {
			return "", errors.New("oidc.refreshTokenRef is not set")
		}
		admin, err := read(*spec.RefreshTokenRef)
		if err != nil {
			return "", err
		}
		return l.refreshed(ctx, s, server, rejected, admin, clientSecret, tooSoon)
	}
	return "", fmt.Errorf("unknown grant %q", spec.Grant)
}

// refreshed is the access token of the grant RefreshToken, kept in the Secret of the server. A
// Lease lets one copy at a time exchange the refresh token, which works once at many servers.
func (l *logins) refreshed(ctx context.Context, s *serverLogin, server *v1alpha1.AgentMcpServer,
	rejected, admin, clientSecret string, tooSoon func(*token) bool) (string, error) {
	spec := server.Spec.Auth.Oidc
	var source, origin string
	hash := func() {
		source = hashOf(spec.TokenURL, spec.ClientID, clientSecret, strings.Join(spec.Scopes, " "), admin)
		origin = hashOf(spec.TokenURL, spec.ClientID, admin)
	}
	hash()
	if s.pending != nil {
		if err := l.flush(ctx, s, server); err != nil {
			return "", err
		}
		l.release(ctx, server)
	}
	if s.token.valid(source, rejected, l.now()) && l.now().Sub(s.token.loaded) < secretTTL {
		return s.token.access, nil
	}
	stored, err := l.load(ctx, server)
	if err != nil {
		return "", err
	}
	done := func() bool {
		if stored.valid(source, rejected, l.now()) || (stored != nil && stored.source == source && tooSoon(stored)) {
			s.token = stored
			return true
		}
		return false
	}
	if done() {
		return stored.access, nil
	}
	old := func(err error) (string, error) {
		if stored.usable(source, rejected, l.now()) {
			return stored.access, nil
		}
		return "", err
	}
	if err := s.pausing(source, l.now()); err != nil {
		return old(err)
	}
	deadline := time.NewTimer(exchangeTimeout + storeTimeout)
	defer deadline.Stop()
	for {
		held, err := l.lease(ctx, server)
		if err != nil {
			return "", err
		}
		if held {
			break
		}
		// Another copy renews; a token that still works need not wait for it.
		if stored.usable(source, rejected, l.now()) {
			return stored.access, nil
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("waiting for another copy: %w", ctx.Err())
		case <-deadline.C:
			return "", errors.New("another copy holds the renewal for too long")
		case <-time.After(leasePoll):
		}
		if stored, err = l.load(ctx, server); err != nil {
			return "", err
		}
		if done() {
			return stored.access, nil
		}
	}
	// The exchange and the storing go on when the request that caused them ends: a new refresh
	// token must not be lost.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), exchangeTimeout+storeTimeout)
	defer cancel()
	defer func() {
		if s.pending == nil {
			l.release(ctx, server)
		}
	}()
	// Another copy may have used up the admin's value of a moment ago: it is read anew, and the
	// copy that held the Lease may have renewed since.
	if admin, err = l.secretValue(ctx, s, server.Namespace, *spec.RefreshTokenRef, true); err != nil {
		return "", err
	}
	hash()
	if stored, err = l.load(ctx, server); err != nil {
		return "", err
	}
	if done() {
		return stored.access, nil
	}
	refresh, base := admin, ""
	if stored != nil {
		base = stored.refresh
		if stored.origin == origin && stored.refresh != "" {
			refresh = stored.refresh
		}
	}
	t, err := l.exchange(ctx, spec, clientSecret,
		url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refresh}})
	if err != nil {
		s.failure(source, err, l.now())
		slog.Warn("renewing a token failed", "namespace", server.Namespace, "server", server.Name, "err", err)
		return old(err)
	}
	s.failed = failure{}
	if t.refresh == "" {
		t.refresh = refresh
	}
	t.source, t.origin = source, origin
	s.pending = &pending{token: t, base: base}
	if err := l.flush(ctx, s, server); err != nil {
		go l.retry(s, server.DeepCopy())
		return "", err
	}
	if s.token == t {
		return t.access, nil
	}
	// Another copy stored a newer one meanwhile.
	if stored, err = l.load(ctx, server); err != nil {
		return "", err
	}
	if !stored.usable(source, rejected, l.now()) {
		return "", errSuperseded
	}
	s.token = stored
	return stored.access, nil
}

// flush stores the pending token; only then may it be used.
func (l *logins) flush(ctx context.Context, s *serverLogin, server *v1alpha1.AgentMcpServer) error {
	err := l.store(ctx, server, s.pending)
	superseded := errors.Is(err, errSuperseded)
	if err != nil && !superseded {
		return fmt.Errorf("the new token is not stored: %w", err)
	}
	if !superseded {
		s.token = s.pending.token
		s.token.loaded = l.now()
	}
	s.pending = nil
	if s.gone {
		l.drop(server.UID)
	}
	return nil
}

// retry stores the pending token until it works or the gateway closes. It keeps the Lease, so no
// other copy exchanges the refresh token that was used up.
func (l *logins) retry(s *serverLogin, server *v1alpha1.AgentMcpServer) {
	for pause := l.retryStore; ; pause = min(2*pause, leaseDuration/4) {
		select {
		case <-l.closing:
			return
		case <-time.After(pause):
		}
		if done := func() bool {
			s.lock <- struct{}{}
			defer func() { <-s.lock }()
			if s.pending == nil {
				return true
			}
			ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
			defer cancel()
			if _, err := l.lease(ctx, server); err != nil {
				slog.Warn("renewing the Lease failed", "namespace", server.Namespace, "server", server.Name, "err", err)
			}
			if err := l.flush(ctx, s, server); err != nil {
				slog.Warn("storing a token failed", "namespace", server.Namespace, "server", server.Name, "err", err)
				return false
			}
			l.release(ctx, server)
			return true
		}(); done {
			return
		}
	}
}

func ownerOf(server *v1alpha1.AgentMcpServer) []metav1.OwnerReference {
	return []metav1.OwnerReference{{
		APIVersion: v1alpha1.GroupVersion.String(), Kind: "AgentMcpServer", Name: server.Name, UID: server.UID,
		Controller: ptr.To(true),
	}}
}

// secret reads the Secret of a server, nil when there is none. One of the same name that the
// server does not own is never read for tokens or written.
func (l *logins) secret(ctx context.Context, server *v1alpha1.AgentMcpServer) (*corev1.Secret, error) {
	name := oauthName(server.Name)
	var secret corev1.Secret
	err := l.kube.Get(ctx, types.NamespacedName{Namespace: server.Namespace, Name: name}, &secret)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading the Secret %s: %w", name, err)
	}
	for _, o := range secret.OwnerReferences {
		if o.UID == server.UID {
			return &secret, nil
		}
	}
	return nil, fmt.Errorf("the Secret %s exists and is not owned by this AgentMcpServer", name)
}

const (
	keyAccess  = "accessToken"
	keyRefresh = "refreshToken"
	keyIssued  = "issued"
	keyRenewAt = "renewAt"
	keyExpiry  = "expiry"
	keySource  = "adminHash"
	keyOrigin  = "originHash"
)

func (l *logins) load(ctx context.Context, server *v1alpha1.AgentMcpServer) (*token, error) {
	secret, err := l.secret(ctx, server)
	if secret == nil || err != nil {
		return nil, err
	}
	at := func(key string) time.Time {
		t, err := time.Parse(time.RFC3339Nano, string(secret.Data[key]))
		if err != nil {
			return time.Time{} // long past: the token is renewed
		}
		return t
	}
	return &token{
		access: string(secret.Data[keyAccess]), refresh: string(secret.Data[keyRefresh]), source: string(secret.Data[keySource]),
		origin: string(secret.Data[keyOrigin]),
		issued: at(keyIssued), renewAt: at(keyRenewAt), expiry: at(keyExpiry), loaded: l.now(),
	}, nil
}

func (l *logins) store(ctx context.Context, server *v1alpha1.AgentMcpServer, p *pending) error {
	secret, err := l.secret(ctx, server)
	if err != nil {
		return err
	}
	t := p.token
	format := func(at time.Time) []byte { return []byte(at.UTC().Format(time.RFC3339Nano)) }
	data := map[string][]byte{
		keyAccess: []byte(t.access), keyRefresh: []byte(t.refresh), keySource: []byte(t.source), keyOrigin: []byte(t.origin),
		keyIssued: format(t.issued), keyRenewAt: format(t.renewAt), keyExpiry: format(t.expiry),
	}
	if secret == nil {
		err = l.kube.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: server.Namespace, Name: oauthName(server.Name), OwnerReferences: ownerOf(server)},
			Data:       data,
		})
	} else {
		if now := string(secret.Data[keyRefresh]); now != p.base && now != t.refresh {
			return errSuperseded
		}
		secret.Data = data
		err = l.kube.Update(ctx, secret)
	}
	if err != nil {
		return fmt.Errorf("writing the Secret %s: %w", oauthName(server.Name), err)
	}
	return nil
}

// lease takes or renews the Lease of a server, and reports false while another copy holds it.
func (l *logins) lease(ctx context.Context, server *v1alpha1.AgentMcpServer) (bool, error) {
	name := oauthName(server.Name)
	now := metav1.NewMicroTime(l.now())
	spec := coordinationv1.LeaseSpec{
		HolderIdentity: &l.identity, LeaseDurationSeconds: ptr.To(int32(leaseDuration.Seconds())), RenewTime: &now,
	}
	var lease coordinationv1.Lease
	err := l.kube.Get(ctx, types.NamespacedName{Namespace: server.Namespace, Name: name}, &lease)
	switch {
	case apierrors.IsNotFound(err):
		err = l.kube.Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: server.Namespace, Name: name, OwnerReferences: ownerOf(server)},
			Spec:       spec,
		})
	case err != nil:
		return false, fmt.Errorf("reading the Lease %s: %w", name, err)
	default:
		held := ptr.Deref(lease.Spec.HolderIdentity, "")
		if held != "" && held != l.identity && lease.Spec.RenewTime != nil &&
			now.Time.Before(lease.Spec.RenewTime.Add(time.Duration(ptr.Deref(lease.Spec.LeaseDurationSeconds, 0))*time.Second)) {
			return false, nil
		}
		lease.Spec = spec
		err = l.kube.Update(ctx, &lease)
	}
	if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("taking the Lease %s: %w", name, err)
	}
	return true, nil
}

func (l *logins) release(ctx context.Context, server *v1alpha1.AgentMcpServer) {
	var lease coordinationv1.Lease
	err := l.kube.Get(ctx, types.NamespacedName{Namespace: server.Namespace, Name: oauthName(server.Name)}, &lease)
	if err == nil && ptr.Deref(lease.Spec.HolderIdentity, "") == l.identity {
		lease.Spec.HolderIdentity = nil
		err = l.kube.Update(ctx, &lease)
	}
	if err != nil {
		// It runs out by itself.
		slog.Warn("releasing the Lease failed", "namespace", server.Namespace, "server", server.Name, "err", err)
	}
}

// exchange asks the token endpoint. Its errors hold nothing of the request or the answer.
func (l *logins) exchange(ctx context.Context, spec *v1alpha1.McpOidcAuth, clientSecret string, form url.Values) (*token, error) {
	u, err := url.Parse(spec.TokenURL)
	if err != nil {
		return nil, errors.New("oidc.tokenURL is not a URL")
	}
	if err := checkURL(u, l.namespaces, true); err != nil {
		return nil, fmt.Errorf("oidc.tokenURL: %w", err)
	}
	if len(spec.Scopes) > 0 {
		form.Set("scope", strings.Join(spec.Scopes, " "))
	}
	if clientSecret == "" {
		form.Set("client_id", spec.ClientID)
	}
	ctx, cancel := context.WithTimeout(ctx, exchangeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	if clientSecret != "" {
		req.SetBasicAuth(url.QueryEscape(spec.ClientID), url.QueryEscape(clientSecret))
	}
	issued := l.now()
	resp, err := l.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("the token endpoint does not answer: %w", transportError(err))
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			slog.Debug("closing the answer failed", "err", transportError(err))
		}
	}()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the token endpoint answers %d", resp.StatusCode)
	}
	bad := errors.New("the answer of the token endpoint cannot be used")
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenAnswer+1))
	if err != nil || len(data) > maxTokenAnswer {
		return nil, bad
	}
	var answer struct {
		AccessToken  string      `json:"access_token"`
		TokenType    string      `json:"token_type"`
		ExpiresIn    json.Number `json:"expires_in"`
		RefreshToken string      `json:"refresh_token"`
	}
	// The error of a decoder may quote the answer.
	if json.Unmarshal(data, &answer) != nil || answer.AccessToken == "" ||
		strings.ContainsFunc(answer.AccessToken, func(r rune) bool { return r <= 0x20 || r > 0x7e }) ||
		(answer.TokenType != "" && !strings.EqualFold(answer.TokenType, "bearer")) {
		return nil, bad
	}
	lifetime := defaultLifetime
	if seconds, err := answer.ExpiresIn.Int64(); err == nil && seconds > 0 {
		lifetime = time.Duration(min(seconds, int64(maxLifetime.Seconds()))) * time.Second
	}
	return &token{
		access: answer.AccessToken, refresh: answer.RefreshToken,
		issued: issued, expiry: issued.Add(lifetime), renewAt: issued.Add(lifetime - min(lifetime/4, time.Minute)),
		loaded: issued,
	}, nil
}
