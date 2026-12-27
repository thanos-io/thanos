// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package main

import (
	"testing"

	"github.com/efficientgo/core/testutil"
)

func TestPerEndpointTLSConfig(t *testing.T) {
	globalTLSConfig := &tlsConfig{
		Enabled:  new(true),
		CertFile: new("/mock-path.pem"),
		KeyFile:  new("/mock-key-path.pem"),
		CAFile:   new("/mock-ca-path.pem"),
	}

	var (
		useGlobalConfigCount = 0
		tlsEnabledNilCount   = 0
		tlsEnabledTrueCount  = 0
		tlsEnabledFalseCount = 0
	)

	var testCases = []struct {
		endpointConfig        endpointSettings
		testName              string
		endpointEnableChanged bool
	}{
		{
			testName: "Empty endpoint config uses global TLS settings",
			endpointConfig: endpointSettings{
				Address:      "store1:9091",
				ClientConfig: clientConfig{},
			},
		},
		{
			testName: "Enabled is Nil but CertFile provided so will",
			endpointConfig: endpointSettings{
				Address: "store2:9091",
				ClientConfig: clientConfig{
					TLSConfig: tlsConfig{CertFile: new("/mock-endpoint-cert-path.pem")},
				},
			},
			endpointEnableChanged: true,
		},
		{
			testName: "Only MinVersion set, inherits global enabled",
			endpointConfig: endpointSettings{
				Address: "store3:9091",
				ClientConfig: clientConfig{
					TLSConfig: tlsConfig{MinVersion: new("1.2")},
				},
			},
			endpointEnableChanged: true,
		},
		{
			testName: "Enabled is explicitly set to true use defaults",
			endpointConfig: endpointSettings{
				Address: "store4:9091",
				ClientConfig: clientConfig{
					TLSConfig: tlsConfig{Enabled: new(true)},
				},
			},
		},
		{
			testName: "Enabled explicitly set to false",
			endpointConfig: endpointSettings{
				Address: "store5:9091",
				ClientConfig: clientConfig{
					TLSConfig: tlsConfig{Enabled: new(false)},
				},
			},
		},
	}

	for _, tc := range testCases {
		ecfg := tc.endpointConfig
		tlsEnabled := ecfg.ClientConfig.TLSConfig.Enabled
		useGlobalConfig := ecfg.ClientConfig.UseGlobalTLSOpts()

		if useGlobalConfig {
			useGlobalConfigCount++
		} else if tlsEnabled == nil {
			ecfg.ClientConfig.TLSConfig.applyDefaults(globalTLSConfig)
			tlsEnabledNilCount++

			// only checking if we inherited globalTLSConfig.Enabled
			// we are testing only global as enabled so just checking enabled=true
			if tc.endpointEnableChanged {
				testutil.Assert(t, ecfg.ClientConfig.TLSConfig.Enabled != nil, "%s: enabled should not be nil after merge", tc.testName)
				testutil.Equals(t, true, *ecfg.ClientConfig.TLSConfig.Enabled, "%s: enabled should be inferred as true", tc.testName)
			}
		} else if *tlsEnabled {
			ecfg.ClientConfig.TLSConfig.applyDefaults(nil)
			tlsEnabledTrueCount++
		} else {
			tlsEnabledFalseCount++
		}
	}

	testutil.Equals(t, 1, useGlobalConfigCount)
	testutil.Equals(t, 2, tlsEnabledNilCount)
	testutil.Equals(t, 1, tlsEnabledTrueCount)
	testutil.Equals(t, 1, tlsEnabledFalseCount)
}

func TestResolveCompression(t *testing.T) {
	// Bare per-endpoint compression must win over the global/default value,
	// including when UseGlobalTLSOpts is still true (#9211 cases C/D).
	testutil.Equals(t, "snappy", resolveCompression("snappy", "none"))
	testutil.Equals(t, "none", resolveCompression("none", "snappy"))
	testutil.Equals(t, "snappy", resolveCompression("", "snappy"))
	testutil.Equals(t, "none", resolveCompression("", ""))
	testutil.Equals(t, "none", resolveCompression("", "none"))
}

func TestValidateEndpointConfigDefaultCompression(t *testing.T) {
	cfg := &EndpointConfig{
		DefaultClientConfig: clientConfig{Compression: "snappy"},
		Endpoints: []endpointSettings{
			{Address: "store:10901", ClientConfig: clientConfig{Compression: "snappy"}},
		},
	}
	testutil.Ok(t, validateEndpointConfig(cfg))
	testutil.Equals(t, "snappy", cfg.DefaultClientConfig.Compression)
	// Empty stays empty so hasExplicitCompression can tell unset from "none".
	cfg.DefaultClientConfig.Compression = ""
	testutil.Ok(t, validateEndpointConfig(cfg))
	testutil.Equals(t, "", cfg.DefaultClientConfig.Compression)

	cfg.DefaultClientConfig.Compression = "gzip"
	err := validateEndpointConfig(cfg)
	testutil.NotOk(t, err)
}

func TestHasExplicitCompressionIndependentOfTLS(t *testing.T) {
	// Issue #9211 case D: compression alone must not be treated as "use global".
	cfg := clientConfig{Compression: "snappy"}
	testutil.Equals(t, true, cfg.UseGlobalTLSOpts())
	testutil.Equals(t, true, cfg.hasExplicitCompression())
	testutil.Equals(t, "snappy", resolveCompression(cfg.Compression, "none"))
}

func TestEffectiveCompression(t *testing.T) {
	testutil.Equals(t, "snappy", effectiveCompression("none", clientConfig{Compression: "snappy"}))
	// Without a config override (including after a reload removes it), the flag value applies.
	testutil.Equals(t, "gzip", effectiveCompression("gzip", clientConfig{}))
	testutil.Equals(t, "none", effectiveCompression("none", clientConfig{}))
}
