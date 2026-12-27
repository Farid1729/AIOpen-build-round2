package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"
)

func TestRedisOptionsFromURLUsesCustomTLSRoot(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test Redis CA"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})

	options, err := redisOptionsFromURL("rediss://default:secret@127.0.0.1:6378/0", string(caPEM))
	if err != nil {
		t.Fatal(err)
	}
	if options.TLSConfig == nil || options.TLSConfig.RootCAs == nil {
		t.Fatal("custom CA was not configured for TLS")
	}
}

func TestRedisOptionsFromURLRejectsInvalidTLSCAConfiguration(t *testing.T) {
	if _, err := redisOptionsFromURL("redis://redis:6379/0", "not a certificate"); err == nil {
		t.Fatal("expected a CA with a non-TLS URL to fail")
	}
	if _, err := redisOptionsFromURL("rediss://redis:6379/0", "not a certificate"); err == nil {
		t.Fatal("expected an invalid CA to fail")
	}
}
