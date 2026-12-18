package valkey

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"strings"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast-valkey/internal/testkit"
)

// tlsFixture creates a fresh test trust root and dual-purpose fixture identity.
func tlsFixture(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pool
}

func TestTLSVerifiedAboveIngressGuard(t *testing.T) {
	cert, roots := tlsFixture(t)
	serverConfig := &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12}
	srv := testkit.StartTLS(t, serverConfig, func(c *testkit.Conn, args []string) bool {
		if strings.ToLower(args[0]) != "subscribe" {
			return testkit.DefaultReply(c, args)
		}
		if err := testkit.Ack(c, "subscribe", args[1], 1); err != nil {
			return false
		}
		_, err := io.WriteString(c, "*3\r\n$7\r\nmessage\r\n$1\r\nx\r\n$999999999\r\n")
		return err == nil
	})
	o := testOptions(srv.Addr)
	o.ClientOptions.TLSConfig = &tls.Config{ServerName: "localhost", RootCAs: roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	f := owned(t, o)
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Subscribe(t.Context(), "room:1")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err = s.Receive(ctx); !errors.Is(err, broadcast.ErrTooLarge) {
		t.Fatalf("TLS did not expose plaintext guard: %v", err)
	}
}

func TestTLSRejectsWrongHostnameAndMissingClientCertificate(t *testing.T) {
	cert, roots := tlsFixture(t)
	srv := testkit.StartTLS(t, &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}, nil)
	for _, mode := range []string{"wrong-host", "no-client-cert", "no-trust"} {
		t.Run(mode, func(t *testing.T) {
			config := &tls.Config{ServerName: "localhost", RootCAs: roots, Certificates: []tls.Certificate{cert}}
			switch mode {
			case "wrong-host":
				config.ServerName = "wrong.example"
			case "no-client-cert":
				config.Certificates = nil
			case "no-trust":
				config.RootCAs = x509.NewCertPool()
			}
			o := testOptions(srv.Addr)
			o.ClientOptions.TLSConfig = config
			f := owned(t, o)
			if _, err := f.Open(t.Context()); !errors.Is(err, broadcast.ErrUnavailable) {
				t.Fatal(err)
			} else if mode == "wrong-host" {
				var mismatch x509.HostnameError
				if !errors.As(err, &mismatch) {
					t.Fatal("lost TLS verification cause")
				}
			}
		})
	}
}
