package authx

import "testing"

func TestTenantCheckerIssuerWhitespaceNormalized(t *testing.T) {
	_, pub, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	for _, configured := range []string{" \tshop\n", "   "} {
		t.Setenv("AUTH_JWT_ISSUER", "  shop \n")
		cfg := Config{Enabled: true, Issuer: configured, PublicKeys: []string{pub}, Realm: RealmMember}
		for _, keys := range [][]string{{pub}, nil} {
			for _, issuer := range []string{configured, ""} {
				c, err := NewTenantTokenChecker(keys, issuer, cfg)
				if err != nil {
					t.Fatal(err)
				}
				if c.issuer != "shop" {
					t.Errorf("tenant checker issuer = %q", c.issuer)
				}
			}
		}
	}
}
