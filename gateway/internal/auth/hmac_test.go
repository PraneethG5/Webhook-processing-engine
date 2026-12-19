package auth

import "testing"

func TestVerifyHMACSHA256(t *testing.T) {
	payload := []byte(`{"order_id":"ord_123","amount":49.99}`)
	secret := "sec_inbound_alpha_9f8e7d"
	validHex := ComputeHMACSHA256Hex(payload, secret)

	cases := []struct {
		name      string
		payload   []byte
		secret    string
		signature string
		want      bool
	}{
		{"valid raw hex", payload, secret, validHex, true},
		{"valid sha256 prefix", payload, secret, "sha256=" + validHex, true},
		{"valid uppercase prefix and whitespace", payload, secret, "  SHA256=" + validHex + "  ", true},
		{"tampered body", []byte(`{"order_id":"ord_999"}`), secret, validHex, false},
		{"wrong secret", payload, "wrong_secret", validHex, false},
		{"forged hex", payload, secret, "deadbeef", false},
		{"non-hex signature", payload, secret, "sha256=not-hex!", false},
		{"empty signature", payload, secret, "", false},
		{"empty secret", payload, "", validHex, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := VerifyHMACSHA256(tc.payload, tc.secret, tc.signature)
			if got != tc.want {
				t.Fatalf("VerifyHMACSHA256() = %v, want %v", got, tc.want)
			}
		})
	}
}
