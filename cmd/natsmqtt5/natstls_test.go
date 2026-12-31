package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"path/filepath"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startNATSVerifyAndMap runs a NATS server that refuses a client without a certificate from ca and
// takes its user from the certificate's subject, as verify_and_map does.
func startNATSVerifyAndMap(t *testing.T, ca *testCA, serverCert, serverKey string, users ...string) *natsserver.Server {
	t.Helper()
	cert, err := tls.LoadX509KeyPair(serverCert, serverKey)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	opts := &natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
		TLS: true, TLSVerify: true, TLSMap: true, TLSTimeout: 5,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{cert}, ClientCAs: pool,
			ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12,
		},
	}
	for _, u := range users {
		opts.Users = append(opts.Users, &natsserver.User{Username: u})
	}
	ns, err := natsserver.NewServer(opts)
	require.NoError(t, err)
	go ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second))
	t.Cleanup(ns.Shutdown)
	return ns
}

// writeClientCert issues a client certificate for cn and writes it to certPath and keyPath.
func writeClientCert(t *testing.T, ca *testCA, cn, certPath, keyPath string) {
	t.Helper()
	cert := ca.clientCert(t, cn)
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	require.NoError(t, err)
	writePEM(t, certPath, "CERTIFICATE", cert.Certificate[0])
	writePEM(t, keyPath, "PRIVATE KEY", key)
}

// The command signs in to a NATS server that identifies clients by certificate, and a certificate
// replaced on disk is the one the next connect presents.
func TestTheCommandSignsInToNATSWithAClientCertificate(t *testing.T) {
	dir := t.TempDir()
	serverCert, serverKey, _ := selfSigned(t, dir)
	ca := newTestCA(t, dir, "nats-clients")
	ns := startNATSVerifyAndMap(t, ca, serverCert, serverKey, "CN=broker", "CN=renewed")

	certPath, keyPath := filepath.Join(dir, "nats.pem"), filepath.Join(dir, "nats.key")
	writeClientCert(t, ca, "broker", certPath, keyPath)
	startCommand(t, ns, serverCert, serverKey,
		"-nats-tls-cert", certPath, "-nats-tls-key", keyPath, "-nats-tls-ca", serverCert)

	signedInAs := func(user string) (ids []uint64) {
		conns, err := ns.Connz(&natsserver.ConnzOptions{Username: true})
		require.NoError(t, err)
		for _, c := range conns.Conns {
			if c.AuthorizedUser == user {
				ids = append(ids, c.Cid)
			}
		}
		return ids
	}
	before := signedInAs("CN=broker")
	require.NotEmpty(t, before, "NATS should know the command by its certificate")

	writeClientCert(t, ca, "renewed", certPath, keyPath)
	for _, id := range before {
		require.NoError(t, ns.DisconnectClientByID(id))
	}
	require.Eventually(t, func() bool { return len(signedInAs("CN=renewed")) > 0 }, 15*time.Second, 50*time.Millisecond,
		"the reconnect should present the certificate now on disk")
}

func TestTheCommandIsRefusedByNATSWithoutAClientCertificate(t *testing.T) {
	dir := t.TempDir()
	serverCert, serverKey, _ := selfSigned(t, dir)
	ns := startNATSVerifyAndMap(t, newTestCA(t, dir, "nats-clients"), serverCert, serverKey, "CN=broker")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err := runContext(ctx, []string{"-nats", ns.ClientURL(), "-listen", freeAddr(t), "-nats-tls-ca", serverCert},
		env(nil), io.Discard, io.Discard)
	assert.Error(t, err)
}

func TestNATSTLSFlagsGoTogether(t *testing.T) {
	for _, args := range [][]string{{"-nats-tls-cert", "a.pem"}, {"-nats-tls-key", "a.key"}} {
		_, err := parseConfig(args, env(nil), io.Discard)
		assert.ErrorContains(t, err, "-nats-tls-cert and -nats-tls-key go together")
	}
}
