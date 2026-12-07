# Wycheproof vectors

Test vectors from [Wycheproof](https://github.com/C2SP/wycheproof), module
`github.com/c2sp/wycheproof@v0.0.0-20260625212325-ee7b4f7e6119` (the version Go 1.27's own tests
use), directory `testvectors_v1`, under the Apache License 2.0 in [LICENSE](LICENSE). They are read
by `tls/kex_vectors_test.go`.

Each file is the original with fewer tests, its `numberOfTests` counted again; the tests kept are
unchanged:

| File | Kept |
| --- | --- |
| `mlkem_768_encaps_test.json`, `mlkem_1024_encaps_test.json` | every invalid key, the first 20 valid encapsulations |
| `mlkem_768_test.json`, `mlkem_1024_test.json` | every ciphertext of the wrong size, the first 20 valid decapsulations and the `Strcmp` one; not the private keys of the wrong size, which are crypto/mlkem's to refuse |
| `x25519_test.json`, `ecdh_secp256r1_ecpoint_test.json`, `ecdh_secp384r1_ecpoint_test.json` | every invalid and acceptable exchange, the first five valid ones of each set of flags |

To make them again, run `go mod download -json github.com/c2sp/wycheproof@<version>` and apply the
rule above to the files in its `Dir`.
