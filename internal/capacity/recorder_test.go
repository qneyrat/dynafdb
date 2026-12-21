package capacity

import (
	"context"
	"testing"
)

func TestRecorder(t *testing.T) {
	ctx := context.Background()
	Record(ctx, Write, Consumed{TableName: "x", Table: 1}) // no recorder: no-op
	r := &Recorder{}
	ctx = WithRecorder(ctx, r)
	if RecorderFrom(ctx) != r {
		t.Fatal("RecorderFrom")
	}
	c := Consumed{TableName: "a"}
	c.AddTable(1)
	c.AddGSI("g", 2)
	Record(ctx, Write, c)
	c.AddGSI("g", 5) // the recorder kept a copy
	var tl Tally
	tl.Table("b").AddTable(0.5)
	tl.Table("a").AddLSI("l", 1)
	RecordTally(ctx, Read, &tl)
	u := r.Usage()
	if len(u) != 3 || u[0].Kind != Write || u[0].Consumed.GSI["g"] != 2 || u[1].Consumed.TableName != "b" || u[2].Consumed.LSI["l"] != 1 {
		t.Fatalf("usage %+v", u)
	}
	if r.Total(Write) != 3 || r.Total(Read) != 1.5 {
		t.Fatalf("totals %v %v", r.Total(Write), r.Total(Read))
	}
}
