// Package agent joins other machines to a nodelab server.
//
// The agent dials the server's agent port over TLS and posts a heartbeat every second. The join token is
// "<secret>.<sha256 of the server cert>": the agent pins the cert (it's self-signed), the server checks the secret.
package agent

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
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
	"path/filepath"
	"strings"
	"time"

	"github.com/Jmarquez03/nodelab/internal/sim"
)

const (
	Interval = time.Second
	Timeout  = 3 * time.Second // a host silent this long is lost
)

// Credentials loads the server's cert and join token from dir, creating them on first use.
func Credentials(dir string) (tls.Certificate, string, error) {
	certFile, keyFile, secretFile := filepath.Join(dir, "agent-cert.pem"), filepath.Join(dir, "agent-key.pem"), filepath.Join(dir, "agent-secret")
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	secret, serr := os.ReadFile(secretFile)
	if err != nil || serr != nil {
		if cert, secret, err = create(dir, certFile, keyFile, secretFile); err != nil {
			return tls.Certificate{}, "", err
		}
	}
	sum := sha256.Sum256(cert.Certificate[0])
	return cert, strings.TrimSpace(string(secret)) + "." + hex.EncodeToString(sum[:]), nil
}

func create(dir, certFile, keyFile, secretFile string) (tls.Certificate, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "nodelab"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().AddDate(10, 0, 0), // pinned by hash, so expiry buys nothing
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	secret := make([]byte, 16)
	rand.Read(secret)
	hexSecret := []byte(hex.EncodeToString(secret))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return tls.Certificate{}, nil, err
	}
	for f, b := range map[string][]byte{
		certFile:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyFile:    pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		secretFile: hexSecret,
	} {
		if err := os.WriteFile(f, b, 0o600); err != nil {
			return tls.Certificate{}, nil, err
		}
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	return cert, hexSecret, err
}

// Serve accepts agent heartbeats on ln until ctx ends, and marks silent agents lost.
func Serve(ctx context.Context, ln net.Listener, l *sim.Lab, cert tls.Certificate, token string) error {
	secret, _, _ := strings.Cut(token, ".")
	mux := http.NewServeMux()
	mux.HandleFunc("POST /agent/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+secret)) != 1 {
			http.Error(w, "bad join token", http.StatusUnauthorized)
			return
		}
		var rep report
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20)).Decode(&rep); err != nil || rep.Host.Name == "" {
			http.Error(w, "bad heartbeat", http.StatusBadRequest)
			return
		}
		rep.Host.Addr, _, _ = net.SplitHostPort(r.RemoteAddr)
		via := ""
		if a, ok := r.Context().Value(http.LocalAddrContextKey).(net.Addr); ok {
			via, _, _ = net.SplitHostPort(a.String())
		}
		specs, err := l.Heartbeat(rep.Host, via, rep.Nodes)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		json.NewEncoder(w).Encode(specs)
	})
	srv := &http.Server{Handler: mux, TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		t := time.NewTicker(Interval / 2)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				srv.Close()
				return
			case <-t.C:
				l.SweepHosts(Timeout)
			}
		}
	}()
	if err := srv.ServeTLS(ln, "", ""); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// report is one heartbeat: who the agent is and how its nodes are doing.
type report struct {
	Host  sim.Host         `json:"host"`
	Nodes []sim.NodeStatus `json:"nodes,omitempty"`
}

// Run joins the server at addr, sends heartbeats describing h, and runs the nodes the server places here,
// until ctx ends. workCmd starts built-in roles on this machine; the role is appended.
func Run(ctx context.Context, addr, token string, h sim.Host, workCmd []string) error {
	secret, pin, ok := strings.Cut(token, ".")
	if !ok || secret == "" || len(pin) != 64 {
		return errors.New("bad join token; copy it from the server's log")
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // the cert is self-signed; VerifyPeerCertificate pins it instead
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			if len(raw) > 0 {
				if sum := sha256.Sum256(raw[0]); hex.EncodeToString(sum[:]) == pin {
					return nil
				}
			}
			return errors.New("server certificate doesn't match the join token")
		},
	}}}
	nodes, err := newRunner(workCmd)
	if err != nil {
		return err
	}
	defer nodes.stopAll() // no orphaned processes or containers when the agent quits
	joined, lastErr := false, ""
	for {
		statuses, done := nodes.report()
		specs, err := beat(ctx, client, "https://"+addr+"/agent/heartbeat", secret, report{Host: h, Nodes: statuses})
		switch {
		case ctx.Err() != nil:
			return nil
		case err == nil && !joined:
			log.Printf("joined %s as %s", addr, h.Name)
			joined, lastErr = true, ""
		case err != nil && err.Error() != lastErr:
			log.Printf("heartbeat failed: %v", err) // logged once per distinct error, not every second
			joined, lastErr = false, err.Error()
		}
		if err == nil {
			nodes.ack(done)
			nodes.reconcile(specs)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(Interval):
		}
	}
}

func beat(ctx context.Context, c *http.Client, url, secret string, rep report) ([]sim.Spec, error) {
	body, _ := json.Marshal(rep)
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("server said %s: %s", resp.Status, bytes.TrimSpace(msg))
	}
	var specs []sim.Spec
	return specs, json.NewDecoder(resp.Body).Decode(&specs)
}
