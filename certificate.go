package http_client

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/hex"
	"errors"
)

// verifyPeer checks an explicit pin against the leaf and its signed ancestors.
// An empty fingerprint disables only pinning, not the standard TLS checks.
func verifyPeer(rawCerts [][]byte, fingerprint string) error {
	if fingerprint == "" {
		return nil
	}

	chain, err := signedChain(rawCerts)
	if err != nil {
		return err
	}

	for _, cert := range chain {
		// Existing pins are lowercase hex SHA-256 digests of the full DER certificate.
		sum := sha256.Sum256(cert.Raw)
		if subtle.ConstantTimeCompare([]byte(hex.EncodeToString(sum[:])), []byte(fingerprint)) == 1 {
			return nil
		}
	}

	return errors.New("certificate not verified")
}

// signedChain excludes unrelated certificates appended to the peer's chain.
func signedChain(rawCerts [][]byte) ([]*x509.Certificate, error) {
	certs := make([]*x509.Certificate, 0, len(rawCerts))
	for _, raw := range rawCerts {
		cert, err := x509.ParseCertificate(raw)
		if err != nil {
			return nil, err
		}

		certs = append(certs, cert)
	}

	for i := 1; i < len(certs); i++ {
		// CheckSignatureFrom also rejects parents that are not CAs, so a
		// pinned leaf cannot be used as a fake issuer.
		if certs[i-1].CheckSignatureFrom(certs[i]) != nil {
			return certs[:i], nil
		}
	}

	return certs, nil
}
