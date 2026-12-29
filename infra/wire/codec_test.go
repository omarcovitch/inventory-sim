package wire

import (
	"reflect"
	"testing"
)

func TestDocsRoundTrip(t *testing.T) {
	in := Docs{
		{"account": {K: KString, S: "a"}, "id": {K: KString, S: "v1"}, "size": {K: KInt, I: -42}, "at": {K: KTime, I: 1 << 60}, "ok": {K: KBool, B: true}},
		{},
		{"account": {K: KString, S: ""}, "zero": {K: KNull}},
	}
	b, err := in.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var out Docs
	if err := out.UnmarshalBinary(b); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip changed the documents:\n%v\n%v", in, out)
	}
	if err := out.UnmarshalBinary(b[:len(b)-3]); err == nil {
		t.Fatal("a truncated encoding decoded without error")
	}
}
