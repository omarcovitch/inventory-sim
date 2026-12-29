package wire

import (
	"encoding/binary"
	"errors"
	"sort"
)

// Docs is a page of documents. It has its own compact encoding: field
// names are written once per page.
type Docs []Doc

var errCorrupt = errors.New("wire: corrupt document encoding")

// MarshalBinary implements encoding.BinaryMarshaler.
func (ds Docs) MarshalBinary() ([]byte, error) {
	keys := map[string]uint64{}
	var names []string
	for _, d := range ds {
		for k := range d {
			if _, ok := keys[k]; !ok {
				keys[k] = 0
				names = append(names, k)
			}
		}
	}
	sort.Strings(names)
	for i, k := range names {
		keys[k] = uint64(i)
	}
	b := make([]byte, 0, 64+len(ds)*20*12)
	b = binary.AppendUvarint(b, uint64(len(names)))
	for _, k := range names {
		b = appendString(b, k)
	}
	b = binary.AppendUvarint(b, uint64(len(ds)))
	for _, d := range ds {
		b = binary.AppendUvarint(b, uint64(len(d)))
		for k, v := range d {
			b = binary.AppendUvarint(b, keys[k])
			b = appendValue(b, v)
		}
	}
	return b, nil
}

// UnmarshalBinary implements encoding.BinaryUnmarshaler.
func (ds *Docs) UnmarshalBinary(b []byte) error {
	r := reader{b: b}
	nk := r.uvarint()
	names := make([]string, 0, nk)
	for i := uint64(0); i < nk && r.err == nil; i++ {
		names = append(names, r.str())
	}
	nd := r.uvarint()
	out := make(Docs, 0, nd)
	for i := uint64(0); i < nd && r.err == nil; i++ {
		nf := r.uvarint()
		d := make(Doc, nf)
		for j := uint64(0); j < nf && r.err == nil; j++ {
			ki := r.uvarint()
			if ki >= uint64(len(names)) {
				return errCorrupt
			}
			d[names[ki]] = r.value()
		}
		out = append(out, d)
	}
	*ds = out
	return r.err
}

func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendValue(b []byte, v Value) []byte {
	b = append(b, byte(v.K))
	switch v.K {
	case KString:
		b = appendString(b, v.S)
	case KInt, KTime:
		b = binary.AppendVarint(b, v.I)
	case KBool:
		if v.B {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
	}
	return b
}

type reader struct {
	b   []byte
	err error
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errCorrupt
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) varint() int64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Varint(r.b)
	if n <= 0 {
		r.err = errCorrupt
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) str() string {
	n := r.uvarint()
	if r.err != nil || uint64(len(r.b)) < n {
		r.err = errCorrupt
		return ""
	}
	s := string(r.b[:n])
	r.b = r.b[n:]
	return s
}

func (r *reader) value() Value {
	if r.err != nil || len(r.b) == 0 {
		r.err = errCorrupt
		return Value{}
	}
	v := Value{K: Kind(r.b[0])}
	r.b = r.b[1:]
	switch v.K {
	case KString:
		v.S = r.str()
	case KInt, KTime:
		v.I = r.varint()
	case KBool:
		if len(r.b) == 0 {
			r.err = errCorrupt
			return v
		}
		v.B = r.b[0] == 1
		r.b = r.b[1:]
	}
	return v
}
