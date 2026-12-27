// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package tls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetCipherSuiteIDs(t *testing.T) {
	supported := tls.CipherSuites()
	require.NotEmpty(t, supported, "tls.CipherSuites() must return at least one suite")

	first := supported[0]
	second := supported[1]

	tests := []struct {
		name        string
		input       []string
		wantIDs     []uint16
		wantErr     bool
		errContains string
	}{
		{
			name:    "empty input returns nil",
			input:   []string{},
			wantIDs: nil,
		},
		{
			name:    "nil input returns nil",
			input:   nil,
			wantIDs: nil,
		},
		{
			name:    "single valid cipher",
			input:   []string{first.Name},
			wantIDs: []uint16{first.ID},
		},
		{
			name:    "multiple valid ciphers preserves order",
			input:   []string{second.Name, first.Name},
			wantIDs: []uint16{second.ID, first.ID},
		},
		{
			name:    "duplicate cipher returns duplicate IDs",
			input:   []string{first.Name, first.Name},
			wantIDs: []uint16{first.ID, first.ID},
		},
		{
			name:        "unknown cipher returns error",
			input:       []string{"INVALID_CIPHER"},
			wantErr:     true,
			errContains: "INVALID_CIPHER",
		},
		{
			name:        "error message contains valid cipher names",
			input:       []string{"BAD_CIPHER"},
			wantErr:     true,
			errContains: first.Name,
		},
		{
			name:        "valid cipher followed by invalid returns error",
			input:       []string{first.Name, "UNKNOWN"},
			wantErr:     true,
			errContains: "UNKNOWN",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ids, err := getCipherSuiteIDs(tc.input)
			if tc.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantIDs, ids)
		})
	}
}

func TestGetCurveIDs(t *testing.T) {
	tests := []struct {
		name        string
		input       []string
		wantIDs     []tls.CurveID
		wantErr     bool
		errContains string
	}{
		{
			name:    "empty input returns nil",
			input:   []string{},
			wantIDs: nil,
		},
		{
			name:    "nil input returns nil",
			input:   nil,
			wantIDs: nil,
		},
		{
			name:    "single valid curve",
			input:   []string{"X25519"},
			wantIDs: []tls.CurveID{tls.X25519},
		},
		{
			name:    "multiple valid curves preserves order",
			input:   []string{"CurveP384", "X25519"},
			wantIDs: []tls.CurveID{tls.CurveP384, tls.X25519},
		},
		{
			name:    "all valid curves",
			input:   []string{"CurveP256", "CurveP384", "CurveP521", "X25519"},
			wantIDs: []tls.CurveID{tls.CurveP256, tls.CurveP384, tls.CurveP521, tls.X25519},
		},
		{
			name:    "duplicate curve returns duplicate IDs",
			input:   []string{"CurveP256", "CurveP256"},
			wantIDs: []tls.CurveID{tls.CurveP256, tls.CurveP256},
		},
		{
			name:        "unknown curve returns error",
			input:       []string{"INVALID_CURVE"},
			wantErr:     true,
			errContains: "INVALID_CURVE",
		},
		{
			name:        "error message contains valid curve names",
			input:       []string{"BAD_CURVE"},
			wantErr:     true,
			errContains: "CurveP256",
		},
		{
			name:        "valid curve followed by invalid returns error",
			input:       []string{"X25519", "UNKNOWN"},
			wantErr:     true,
			errContains: "UNKNOWN",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ids, err := getCurveIDs(tc.input)
			if tc.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantIDs, ids)
		})
	}
}

func TestTlsOptions(t *testing.T) {
	var tests = []struct {
		input  string
		fail   bool
		result uint16
	}{
		{
			input: "",
			fail:  true,
		}, {
			input: "ab",
			fail:  true,
		}, {
			input: "1",
			fail:  true,
		}, {
			input:  "1.0",
			result: tls.VersionTLS10,
		},
		{
			input:  "1.1",
			result: tls.VersionTLS11,
		},
		{
			input:  "1.2",
			result: tls.VersionTLS12,
		},
		{
			input:  "1.3",
			result: tls.VersionTLS13,
		},
	}

	for _, test := range tests {
		minTlsVersion, err := GetTlsVersion(test.input)

		if test.fail {
			require.Error(t, err)
			continue
		}

		require.NoError(t, err)
		assert.Equal(t, test.result, minTlsVersion)
	}
}

func writeSelfSignedCert(t *testing.T, dir string) (certPath, keyPath string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "thanos-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certPath, keyPath
}

func TestNewServerConfigInvalidClientCA(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeSelfSignedCert(t, dir)

	caPath := filepath.Join(dir, "ca.pem")
	require.NoError(t, os.WriteFile(caPath, []byte("this is not a PEM certificate"), 0o600))

	cfg, err := NewServerConfig(log.NewNopLogger(), certPath, keyPath, caPath, "1.2", nil, nil)
	require.Error(t, err, "a client CA without any valid certificate must not silently disable TLS")
	require.Nil(t, cfg)
}

func TestNewClientConfigInvalidCA(t *testing.T) {
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caPath, []byte("this is not a PEM certificate"), 0o600))

	cfg, err := NewClientConfig(log.NewNopLogger(), "", "", caPath, "", false, "1.2")
	require.Error(t, err)
	require.Nil(t, cfg)
}

// A self-signed certificate is its own CA, so it doubles as a valid CA bundle.
func TestNewConfigValidCA(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeSelfSignedCert(t, dir)

	srvCfg, err := NewServerConfig(log.NewNopLogger(), certPath, keyPath, certPath, "1.2", nil, nil)
	require.NoError(t, err)
	require.NotNil(t, srvCfg)
	require.Equal(t, tls.RequireAndVerifyClientCert, srvCfg.ClientAuth)
	require.NotNil(t, srvCfg.ClientCAs)

	clientCfg, err := NewClientConfig(log.NewNopLogger(), "", "", certPath, "", false, "1.2")
	require.NoError(t, err)
	require.NotNil(t, clientCfg)
	require.NotNil(t, clientCfg.RootCAs)
}
