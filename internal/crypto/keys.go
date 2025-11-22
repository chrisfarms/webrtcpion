package crypto

import "github.com/ethereum/go-ethereum/crypto"

func GenerateKeyPair() (privateKey []byte, publicKey []byte, err error) {
	ecdsaKey, err := crypto.GenerateKey()
	if err != nil {
		return nil, nil, err
	}
	return ecdsaKey.D.Bytes(), crypto.CompressPubkey(&ecdsaKey.PublicKey), nil
}
