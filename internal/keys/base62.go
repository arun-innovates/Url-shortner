package keys

import (
	"crypto/rand"
	"math/big"
)

const (
	alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	CodeLen  = 7
)

var alphabetLen = big.NewInt(int64(len(alphabet)))

// Random returns a cryptographically random 7-char base62 code.
// crypto/rand keeps the codes unguessable, which matters for privacy:
// users will share short_code links and nothing else should be inferrable
// about traffic volume or other users' codes.
func Random() (string, error) {
	out := make([]byte, CodeLen)
	for i := range out {
		n, err := rand.Int(rand.Reader, alphabetLen)
		if err != nil {
			return "", err
		}
		out[i] = alphabet[n.Int64()]
	}
	return string(out), nil
}
