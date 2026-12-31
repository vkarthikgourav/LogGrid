package collector

import "testing"

func TestParseLine(t *testing.T) {
	tests := []struct {
		name          string
		input         string
		wantErr       bool
		wantTimestamp string
		wantLevel     string
		wantMessage   string
	}{
		{
			name:          "valid log",
			input:         "2026-12-30 19:30:00 ERROR Database failed",
			wantErr:       false,
			wantTimestamp: "2026-12-30 19:30:00",
			wantLevel:     "ERROR",
			wantMessage:   "Database failed",
		},
		{
			name:    "invalid log",
			input:   "ERROR Database failed",
			wantErr: true,
		},
		{
			name:    "empty log",
			input:   "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseLine(tt.input)

			if (err != nil) != tt.wantErr {
				t.Fatalf("ParseLine() error= %v, wantErr %v", err, tt.wantErr)
			}

			if tt.wantErr {
				return
			}

			if got.Timestamp != tt.wantTimestamp {
				t.Errorf("Timestmap = %q, want %q", got.Timestamp, tt.wantTimestamp)
			}

			if got.Level != tt.wantLevel {
				t.Errorf("Level = %q, want %q", got.Level, tt.wantLevel)
			}

			if got.Message != tt.wantMessage {
				t.Errorf("Message = %q, want %q", got.Message, tt.wantMessage)
			}
		})
	}
}
