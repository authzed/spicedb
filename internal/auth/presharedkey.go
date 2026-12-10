package auth

import (
	"context"
	"crypto/subtle"
	"strings"

	grpcauth "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/auth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	errInvalidPresharedKey = "invalid preshared key: %s"
	errMissingPresharedKey = "missing preshared key"
)

var errInvalidToken = "invalid token"

// MustRequirePresharedKey requires that gRPC requests have a Bearer Token value
// equivalent to one of the provided preshared key(s).
func MustRequirePresharedKey(presharedKeys []string) grpcauth.AuthFunc {
	return mustRequirePresharedKey(presharedKeys, false)
}

// MustRequireDispatchPresharedKey accepts any matching bearer token sent by a dispatch peer.
func MustRequireDispatchPresharedKey(presharedKeys []string) grpcauth.AuthFunc {
	return mustRequirePresharedKey(presharedKeys, true)
}

func mustRequirePresharedKey(presharedKeys []string, allowMultipleTokens bool) grpcauth.AuthFunc {
	if len(presharedKeys) == 0 {
		panic("RequirePresharedKey was given an empty preshared keys slice")
	}

	for _, presharedKey := range presharedKeys {
		if len(presharedKey) == 0 {
			panic("RequirePresharedKey was given an empty preshared key")
		}
	}

	matches := func(token string) bool {
		for _, presharedKey := range presharedKeys {
			if subtle.ConstantTimeCompare([]byte(presharedKey), []byte(token)) == 1 {
				return true
			}
		}
		return false
	}

	return func(ctx context.Context) (context.Context, error) {
		token, err := grpcauth.AuthFromMD(ctx, "bearer")
		if err != nil {
			return nil, status.Errorf(codes.Unauthenticated, errInvalidPresharedKey, err.Error())
		}

		if token == "" {
			return nil, status.Errorf(codes.Unauthenticated, errMissingPresharedKey)
		}

		if matches(token) {
			return ctx, nil
		}

		if allowMultipleTokens {
			for _, value := range metadata.ValueFromIncomingContext(ctx, "authorization")[1:] {
				scheme, token, found := strings.Cut(value, " ")
				if found && strings.EqualFold(scheme, "bearer") && matches(token) {
					return ctx, nil
				}
			}
		}

		return nil, status.Errorf(codes.PermissionDenied, errInvalidPresharedKey, errInvalidToken)
	}
}
