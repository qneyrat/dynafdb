package api

import (
	"encoding/json"
	"testing"
)

// Java's Double.toString, which DynamoDB Local prints (checked on
// ConsumedCapacity: "CapacityUnits":1.0, 0.5).
func TestDoubleJSON(t *testing.T) {
	for f, want := range map[float64]string{
		0: "0.0", 1: "1.0", 0.5: "0.5", 2: "2.0", 1.5: "1.5", 153: "153.0", 40000: "40000.0",
		9999999: "9999999.0", 1e7: "1.0E7", 1.5e7: "1.5E7", 1.25e21: "1.25E21",
		0.001: "0.001", 0.0001: "1.0E-4", 0.00015: "1.5E-4", -2: "-2.0",
	} {
		b, err := json.Marshal(Double(f))
		if err != nil || string(b) != want {
			t.Errorf("%v: %s %v, want %s", f, b, err, want)
		}
		var back Double
		if err := json.Unmarshal(b, &back); err != nil || float64(back) != f {
			t.Errorf("%s decodes to %v %v", b, back, err)
		}
	}
	b, _ := json.Marshal(ConsumedCapacity{TableName: Ptr("t"), CapacityUnits: Ptr(Double(1)), Table: &Capacity{CapacityUnits: Ptr(Double(0.5))}})
	if string(b) != `{"CapacityUnits":1.0,"Table":{"CapacityUnits":0.5},"TableName":"t"}` {
		t.Errorf("ConsumedCapacity %s", b)
	}
}
