package valkey

import (
	"bytes"
	"crypto/tls"
	"net"
	"slices"
	"strings"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/valkey-io/valkey-go"
)

// Options contains typed common limits and explicit single-node native options.
type Options struct {
	Fanout        broadcast.FanoutOptions // Fanout requires an explicit deployment namespace.
	ClientOptions sdk.ClientOption        // ClientOptions requires an explicit endpoint list.
}

// normalize owns retry/cache/topology/queue policies and snapshots mutable input.
func normalize(o Options) (Options, error) {
	var err error
	o.Fanout, err = o.Fanout.Normalize()
	if err != nil {
		return o, err
	}
	n := o.ClientOptions
	n.Dialer.LocalAddr, err = cloneLocalAddress(n.Dialer.LocalAddr)
	if err != nil {
		return o, err
	}
	if r := n.Dialer.Resolver; r != nil {
		n.Dialer.Resolver = &net.Resolver{PreferGo: r.PreferGo, StrictErrors: r.StrictErrors, Dial: r.Dial}
	}
	if len(n.InitAddress) == 0 || n.SelectDB < 0 || n.Sentinel.MasterSet != "" || n.Standalone.EnableRedirect || len(n.Standalone.ReplicaAddress) > 0 || n.ReplicaOnly || n.SendToReplicas != nil || n.AuthCredentialsFn != nil || n.NewCacheStoreFn != nil || n.OnInvalidations != nil || n.DialFn != nil {
		return o, broadcast.ErrInvalidOptions
	}
	for _, addr := range n.InitAddress {
		if strings.TrimSpace(addr) == "" {
			return o, broadcast.ErrInvalidOptions
		}
	}
	n.InitAddress = slices.Clone(n.InitAddress)
	n.ClientSetInfo = []string{}
	n.ClientTrackingOptions = nil
	if n.TLSConfig != nil {
		if n.TLSConfig.InsecureSkipVerify {
			return o, broadcast.ErrInvalidOptions
		}
		n.TLSConfig = cloneTLS(n.TLSConfig)
	}
	n.ForceSingleClient = true
	n.DisableCache = true
	n.DisableRetry = true
	n.DisableAutoPipelining = true
	n.AlwaysPipelining = false
	n.AlwaysRESP2 = false
	n.ShuffleInit = false
	n.PipelineMultiplex = -1
	n.BlockingPoolSize = 1
	n.BlockingPoolCleanup = 0
	n.BlockingPoolMinSize = 0
	n.RingScaleEachConn = 1
	n.ReadBufferEachConn = 4096
	n.WriteBufferEachConn = 4096
	n.ConnLifetime = 0
	n.ConnWriteTimeout = o.Fanout.Timeout
	n.Dialer.Timeout = o.Fanout.Timeout
	n.MaxFlushDelay = 0
	o.ClientOptions = n
	return o, nil
}

// cloneCertificate snapshots mutable wire representations; parsed Leaf and
// PrivateKey are borrowed immutable crypto objects, not copied mutexes.
func cloneCertificate(c tls.Certificate) tls.Certificate {
	c.Certificate = slices.Clone(c.Certificate)
	for i := range c.Certificate {
		c.Certificate[i] = bytes.Clone(c.Certificate[i])
	}
	c.OCSPStaple = bytes.Clone(c.OCSPStaple)
	c.SignedCertificateTimestamps = slices.Clone(c.SignedCertificateTimestamps)
	for i := range c.SignedCertificateTimestamps {
		c.SignedCertificateTimestamps[i] = bytes.Clone(c.SignedCertificateTimestamps[i])
	}
	c.SupportedSignatureAlgorithms = slices.Clone(c.SupportedSignatureAlgorithms)
	return c
}

// cloneTLS preserves verification while snapshotting exposed mutable collections.
//
//nolint:staticcheck // Snapshot the deprecated NameToCertificate map if a caller supplies it.
func cloneTLS(c *tls.Config) *tls.Config {
	n := c.Clone()
	if c.RootCAs != nil {
		n.RootCAs = c.RootCAs.Clone()
	}
	if c.ClientCAs != nil {
		n.ClientCAs = c.ClientCAs.Clone()
	}
	n.NextProtos = slices.Clone(c.NextProtos)
	n.CipherSuites = slices.Clone(c.CipherSuites)
	n.CurvePreferences = slices.Clone(c.CurvePreferences)
	n.EncryptedClientHelloConfigList = bytes.Clone(c.EncryptedClientHelloConfigList)
	n.Certificates = slices.Clone(c.Certificates)
	for i := range n.Certificates {
		n.Certificates[i] = cloneCertificate(n.Certificates[i])
	}
	if c.NameToCertificate != nil {
		n.NameToCertificate = make(map[string]*tls.Certificate, len(c.NameToCertificate))
		for key, cert := range c.NameToCertificate {
			if cert != nil {
				copy := cloneCertificate(*cert)
				n.NameToCertificate[key] = &copy
			} else {
				n.NameToCertificate[key] = nil
			}
		}
	}
	return n
}

// cloneLocalAddress snapshots standard mutable address values and their IP data.
// Opaque net.Addr implementations cannot promise a snapshot and are rejected.
func cloneLocalAddress(addr net.Addr) (net.Addr, error) {
	switch a := addr.(type) {
	case nil:
		return nil, nil
	case *net.TCPAddr:
		if a == nil {
			return nil, broadcast.ErrInvalidOptions
		}
		n := *a
		n.IP = slices.Clone(a.IP)
		return &n, nil
	case *net.UDPAddr:
		if a == nil {
			return nil, broadcast.ErrInvalidOptions
		}
		n := *a
		n.IP = slices.Clone(a.IP)
		return &n, nil
	case *net.IPAddr:
		if a == nil {
			return nil, broadcast.ErrInvalidOptions
		}
		n := *a
		n.IP = slices.Clone(a.IP)
		return &n, nil
	case *net.UnixAddr:
		if a == nil {
			return nil, broadcast.ErrInvalidOptions
		}
		n := *a
		return &n, nil
	default:
		return nil, broadcast.ErrInvalidOptions
	}
}
