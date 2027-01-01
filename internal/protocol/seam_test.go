// Package protocol tests: request bodies decoded with Unmarshal into the real
// api input structs, with the real types.AV, compared with DynamoDB Local.
package protocol

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/servicetest"
)

// TestSeamWithLocal replays testdata/local_seam.json: each body went to
// DynamoDB Local; here it is decoded by Unmarshal into the api input struct.
//
//   - Local 500 InternalFailure (its answer to a JSON type error) must be a
//     SerializationException here (the real service's class, see doc.go).
//   - A Local ValidationException about an attribute value must be the same
//     ValidationException, message included.
//   - Local success, or an error raised by the operation itself (handler
//     level), must decode without error.
//   - Local's coercions (1 for a string or a boolean, "5" for a number) are
//     not the service's: SerializationException. A string for a boolean is.
func TestSeamWithLocal(t *testing.T) {
	raw, err := os.ReadFile("testdata/local_seam.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Cases []struct {
			Name   string `json:"name"`
			Target string `json:"target"`
			Body   string `json:"body"`
			Local  struct {
				Status  int    `json:"status"`
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"local"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	service := servicetest.Load(t, "local_seam")
	handlerLevel := map[string]bool{
		"put_null_item":             true, // "Item to put in PutItem cannot be null"
		"put_case_key":              true, // "tablename" is not TableName: TableName missing
		"listtables_limit_neg_frac": true, // -0.5 truncates to 0: "Limit must be greater than or equal to 1"
	}
	coercion := map[string]bool{
		"put_s_number": true, "put_tablename_bool": true, "query_consistent_num": true,
		"query_ean_num": true, "scan_segment_str": true,
	}
	emptyBody := map[string]bool{"body_null": true} // decoded as {}; Local: 500
	for _, c := range golden.Cases {
		t.Run(c.Name, func(t *testing.T) {
			op, ok := api.LookupOperation(c.Target)
			if !ok {
				t.Fatalf("unknown target %s", c.Target)
			}
			err := unmarshalParameters([]byte(c.Body), op.NewInput())
			var gotType, gotMsg string
			if err != nil {
				e, ok := AsError(err)
				if !ok {
					t.Fatalf("error %v (%T) is not an *Error", err, err)
				}
				gotType, gotMsg = e.Name(), e.Message
			}
			switch {
			case coercion[c.Name]:
				if gotType != "SerializationException" {
					t.Errorf("got %q %q, want SerializationException (no coercion)", gotType, gotMsg)
				}
			case emptyBody[c.Name] || handlerLevel[c.Name] || c.Local.Status == 200:
				if err != nil {
					t.Errorf("got %v, want no decoding error (Local: %d %s %q)", err, c.Local.Status, c.Local.Type, c.Local.Message)
				}
			case c.Local.Type == "InternalFailure":
				if gotType != "SerializationException" {
					if diff, _ := service.Check(c.Name, servicetest.Answer{Type: c.Local.Type, Message: c.Local.Message}, servicetest.Answer{Type: gotType, Message: gotMsg}); diff != "" {
						t.Errorf("want SerializationException, %s", diff)
					}
				}
			case c.Local.Type == "ValidationException":
				if diff, _ := service.Check(c.Name, servicetest.Answer{Type: c.Local.Type, Message: c.Local.Message}, servicetest.Answer{Type: gotType, Message: gotMsg}); diff != "" {
					t.Error(diff)
				}
			default:
				t.Fatalf("unclassified case: Local %d %s", c.Local.Status, c.Local.Type)
			}
		})
	}
}
