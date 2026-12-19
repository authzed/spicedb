package common

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/authzed/spicedb/internal/spiffetls"
)

// MaybeConfigureSPIFFE configures connConfig to connect over mutual TLS with
// the X.509-SVID and trust bundles of the SPIFFE Workload API described by
// opts, and returns the source to close along with the connections. It is a
// no-op returning nil when no option is set.
//
// The source resolves the SVID and bundles on every handshake, so the
// configuration is set once and every new connection uses the current ones:
// pgx clones the TLS configuration per connection, and the clone keeps
// resolving through the source.
//
// Any plaintext fallback pgx derived from the connection URI (sslmode=prefer
// or allow) is removed. With a SPIFFE identity, a connection that cannot do
// mutual TLS must fail, never fall back to plaintext.
func MaybeConfigureSPIFFE(ctx context.Context, connConfig *pgx.ConnConfig, opts spiffetls.Options) (*spiffetls.Source, error) {
	if !opts.IsSet() {
		return nil, nil
	}

	if err := opts.Validate(); err != nil {
		return nil, err
	}

	if err := checkSPIFFEURIConflicts(connConfig.ConnString()); err != nil {
		return nil, err
	}

	source, err := spiffetls.New(ctx, opts)
	if err != nil {
		return nil, err
	}

	connConfig.TLSConfig = source.ClientConfig()
	connConfig.Fallbacks = nil
	return source, nil
}

// checkSPIFFEURIConflicts rejects the TLS settings of the connection URI
// that a SPIFFE identity would silently replace: the certificate files of
// sslcert, sslkey and sslrootcert, and any sslmode weaker than require.
// sslmode=require and stronger ask for no less than the SPIFFE identity
// does, so they are accepted, as is pgx's ssl=true alias for it.
func checkSPIFFEURIConflicts(connString string) error {
	params := uriParameters(connString)

	for _, key := range []string{"sslcert", "sslkey", "sslrootcert", "sslcrl", "sslpassword"} {
		if _, ok := params[key]; ok {
			return fmt.Errorf("the connection URI sets %s, which conflicts with the datastore SPIFFE options; remove the %s parameter from the URI", key, key)
		}
	}

	switch sslmode := params["sslmode"]; sslmode {
	case "", "require", "verify-ca", "verify-full":
	default:
		return fmt.Errorf("the connection URI sets sslmode=%s, which conflicts with the datastore SPIFFE options; remove the sslmode parameter from the URI", sslmode)
	}

	if ssl, ok := params["ssl"]; ok && ssl != "true" {
		return fmt.Errorf("the connection URI sets ssl=%s, which conflicts with the datastore SPIFFE options; remove the ssl parameter from the URI", ssl)
	}

	// sslcertmode=disable tells pgx to present no client certificate at all.
	if params["sslcertmode"] == "disable" {
		return fmt.Errorf("the connection URI sets sslcertmode=disable, which conflicts with the datastore SPIFFE options; remove the sslcertmode parameter from the URI")
	}

	return nil
}

// uriParameters returns the parameters of a Postgres connection string, in
// URL or keyword/value form. Values are only ever compared against fixed
// strings, so the simple keyword/value split is enough: it does not have to
// reproduce pgx's parsing of quoted values with spaces.
func uriParameters(connString string) map[string]string {
	params := map[string]string{}

	if strings.HasPrefix(connString, "postgres://") || strings.HasPrefix(connString, "postgresql://") {
		if u, err := url.Parse(connString); err == nil {
			for key, values := range u.Query() {
				if len(values) > 0 {
					params[key] = values[0]
				}
			}
		}
		return params
	}

	for _, field := range strings.Fields(connString) {
		if key, value, found := strings.Cut(field, "="); found {
			params[key] = strings.Trim(value, "'")
		}
	}
	return params
}
