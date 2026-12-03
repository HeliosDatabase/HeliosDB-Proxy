# TLS test fixtures (test-only, NOT secrets)

Self-signed material used by the unit tests in `src/client_tls.rs`. The keys protect
nothing; they exist so `build_tls_acceptor` can be tested against every PEM key encoding
the proxy accepts. Regenerate with:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out ca.key.sec1
openssl req -x509 -new -key ca.key.sec1 -sha256 -days 36500 -subj "/CN=heliosproxy-test-ca" -out ca.pem
openssl ecparam -name prime256v1 -genkey -noout -out server-ec.sec1.pem        # SEC1 "EC PRIVATE KEY"
openssl pkcs8 -topk8 -nocrypt -in server-ec.sec1.pem -out server-ec.pkcs8.pem  # PKCS#8 "PRIVATE KEY"
openssl req -new -key server-ec.sec1.pem -subj "/CN=localhost" -out server-ec.csr
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' > san.ext
openssl x509 -req -in server-ec.csr -CA ca.pem -CAkey ca.key.sec1 -CAcreateserial -days 36500 -sha256 -extfile san.ext -out server-ec.pem
openssl genrsa -traditional -out server-rsa.pkcs1.pem 2048                      # PKCS#1 "RSA PRIVATE KEY"
openssl req -x509 -new -key server-rsa.pkcs1.pem -sha256 -days 36500 -subj "/CN=localhost" -addext "subjectAltName=DNS:localhost" -out server-rsa.pem
rm -f server-ec.csr san.ext ca.srl ca.key.sec1
```

Client certificates for the `[auth] mode = "cert"` tests (`src/auth/gateway.rs`,
`src/server/tests/auth_proxy.rs`), signed by their own throw-away CA (`client-ca.pem`).
`client-alice.pem` (key `client-alice.pkcs8.pem`): CN `alice`, SAN `email:alice@example.com`,
`DNS:alice.clients.example`, EKU clientAuth. `client-multi.pem`: CN `bob` and two e-mail SANs
(an ambiguous `san_email` identity), no DNS SAN. Regenerate with:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out client-ca.key.sec1
openssl req -x509 -new -key client-ca.key.sec1 -sha256 -days 36500 -subj "/CN=heliosproxy-test-client-ca" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" -out client-ca.pem
openssl ecparam -name prime256v1 -genkey -noout -out alice.sec1
openssl pkcs8 -topk8 -nocrypt -in alice.sec1 -out client-alice.pkcs8.pem
openssl req -new -key alice.sec1 -subj "/CN=alice" -out alice.csr
printf 'subjectAltName=email:alice@example.com,DNS:alice.clients.example\nextendedKeyUsage=clientAuth\nbasicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\n' > alice.ext
openssl x509 -req -in alice.csr -CA client-ca.pem -CAkey client-ca.key.sec1 -CAcreateserial -days 36500 -sha256 -extfile alice.ext -out client-alice.pem
openssl ecparam -name prime256v1 -genkey -noout -out bob.sec1
openssl req -new -key bob.sec1 -subj "/CN=bob" -out bob.csr
printf 'subjectAltName=email:bob@example.com,email:bob@corp.example\nextendedKeyUsage=clientAuth\nbasicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\n' > bob.ext
openssl x509 -req -in bob.csr -CA client-ca.pem -CAkey client-ca.key.sec1 -CAcreateserial -days 36500 -sha256 -extfile bob.ext -out client-multi.pem
rm -f client-ca.key.sec1 client-ca.srl alice.sec1 alice.csr alice.ext bob.sec1 bob.csr bob.ext
```
