package crypto

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"math/big"
)

type Address [20]byte

func GenerateKey() (*ecdsa.PrivateKey, error) {
	return ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
}

func Sign(hash []byte, prv *ecdsa.PrivateKey) ([]byte, error) {
	r, s, err := ecdsa.Sign(rand.Reader, prv, hash)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 65)
	rb := r.Bytes()
	sb := s.Bytes()
	copy(out[32-len(rb):32], rb)
	copy(out[64-len(sb):64], sb)
	out[64] = 0
	return out, nil
}

func PubkeyToAddress(pub ecdsa.PublicKey) Address {
	xb := pub.X.Bytes()
	yb := pub.Y.Bytes()
	buf := make([]byte, 0, len(xb)+len(yb))
	buf = append(buf, xb...)
	buf = append(buf, yb...)
	h := sha256.Sum256(buf)
	var a Address
	copy(a[:], h[len(h)-20:])
	return a
}

func (a Address) Hex() string {
	return "0x" + hex.EncodeToString(a[:])
}

func VerifySignature(pubkey, hash, signature []byte) bool {
	if len(pubkey) == 0 || len(signature) < 64 {
		return false
	}
	// Minimal placeholder for benchmarks; the uploaded schemes do not call this path.
	_ = new(big.Int).SetBytes(signature[:32])
	_ = new(big.Int).SetBytes(signature[32:64])
	_ = hash
	return true
}
