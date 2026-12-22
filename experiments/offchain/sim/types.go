package sim

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math/big"
	"time"
)

type Config struct {
	Nodes          int           `json:"nodes"`
	Epochs         int           `json:"epochs"`
	Total          int           `json:"payments_per_epoch"`
	Window         time.Duration `json:"window_ns"`
	Seed           int64         `json:"seed"`
	Dist           string        `json:"distribution"`
	LinkMbps       int           `json:"link_mbps"`
	FullDuplex     bool          `json:"full_duplex"`
	LinkQueue      time.Duration `json:"link_wait_limit_ns"`
	MaxDrain       time.Duration `json:"epoch_drain_limit_ns"`
	CPUWorkers     int           `json:"workers_per_node"`
	CPUQueue       int           `json:"cpu_queue_limit"`
	InitialBalance int64         `json:"initial_balance"`
	Pipeline       bool          `json:"pipepay_pipeline"`
	PreSettle      bool          `json:"pipepay_pre_settlement"`
}

type Payment struct {
	ID     uint64 `json:"id"`
	Epoch  int    `json:"epoch"`
	From   int    `json:"from"`
	To     int    `json:"to"`
	Amount int64  `json:"amount"`
}

type Protocol interface {
	Name() string
	Start(*Epoch)
	Submit(*Epoch, Payment)
	Close(*Epoch)
}

// Encode is the deterministic JSON encoding of the protocol's typed message.
// Protocols should sign fixed structs with an explicit message domain.
func Encode(value any) []byte {
	data, err := json.Marshal(value)
	if err != nil {
		panic(fmt.Sprintf("encode protocol value %T: %v", value, err))
	}
	return data
}

// Hash uses the same base64 wire encoding as signatures. The decoder
// requires a full SHA-256 digest.
type Hash [32]byte

func (h Hash) MarshalJSON() ([]byte, error) {
	return json.Marshal(h[:])
}

func (h *Hash) UnmarshalJSON(data []byte) error {
	var bytes []byte
	if err := json.Unmarshal(data, &bytes); err != nil {
		return err
	}
	if len(bytes) != len(*h) {
		return fmt.Errorf("invalid SHA-256 digest length %d", len(bytes))
	}
	copy(h[:], bytes)
	return nil
}

// Digest accepts CanonicalBytes to bind a fixed-width contract encoding while
// retaining the common JSON transport, SHA-256 and P-256 signing path.
func Digest(value any) Hash {
	if v, ok := value.(interface{ CanonicalBytes() []byte }); ok {
		return sha256.Sum256(v.CanonicalBytes())
	}
	return sha256.Sum256(Encode(value))
}

// PublicKey returns the two padded coordinates in EIP-7951 order.
func (e *Epoch) PublicKey(node int) [64]byte {
	k := &e.engine.keys[node].PublicKey
	var xy [64]byte
	k.X.FillBytes(xy[:32])
	k.Y.FillBytes(xy[32:])
	return xy
}

func MerklePair(left, right Hash) Hash {
	var pair [64]byte
	copy(pair[:32], left[:])
	copy(pair[32:], right[:])
	return sha256.Sum256(pair[:])
}

// Merkle hashes adjacent leaves together and duplicates an odd last leaf.
func Merkle(leaves []Hash) Hash {
	if len(leaves) == 0 {
		return sha256.Sum256(nil)
	}
	level := append([]Hash(nil), leaves...)
	for len(level) > 1 {
		for i := 0; i < len(level); i += 2 {
			j := i + 1
			if j == len(level) {
				j = i
			}
			level[i/2] = MerklePair(level[i], level[j])
		}
		level = level[:(len(level)+1)/2]
	}
	return level[0]
}

func createKeys(n int) ([]*ecdsa.PrivateKey, error) {
	keys := make([]*ecdsa.PrivateKey, n)
	for i := range keys {
		key, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
		if err != nil {
			return nil, err
		}
		keys[i] = key
	}
	return keys, nil
}

// Sign and Verify share one signature algorithm, including its fixed 64-byte
// r||s representation, across all four protocols.
func (e *Epoch) Sign(node int, value any) []byte {
	digest := Digest(value)
	r, s, err := ecdsa.Sign(cryptorand.Reader, e.engine.keys[node], digest[:])
	if err != nil {
		panic(fmt.Sprintf("sign at node %d: %v", node, err))
	}
	e.stats.Signatures++
	signature := make([]byte, 64)
	r.FillBytes(signature[:32])
	s.FillBytes(signature[32:])
	return signature
}

func (e *Epoch) Verify(node int, value any, signature []byte) bool {
	e.stats.Verifications++
	if node < 0 || node >= len(e.engine.keys) || len(signature) != 64 {
		return false
	}
	digest := Digest(value)
	r := new(big.Int).SetBytes(signature[:32])
	s := new(big.Int).SetBytes(signature[32:])
	return ecdsa.Verify(&e.engine.keys[node].PublicKey, digest[:], r, s)
}
