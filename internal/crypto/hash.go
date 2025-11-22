package crypto

import "github.com/ethereum/go-ethereum/crypto"

func Hash(data []byte) []byte {
	return crypto.Keccak256Hash(data).Bytes()
}
