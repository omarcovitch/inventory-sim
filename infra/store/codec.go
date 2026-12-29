package store

import (
	"fmt"
	"reflect"
	"sync"
	"time"

	"inventory/infra/wire"
)

var timeType = reflect.TypeOf(time.Time{})

type fieldInfo struct {
	name  string
	index int
}

var fieldCache sync.Map // reflect.Type to []fieldInfo

func fieldsOf(t reflect.Type) []fieldInfo {
	if f, ok := fieldCache.Load(t); ok {
		return f.([]fieldInfo)
	}
	f := buildFields(t)
	fieldCache.Store(t, f)
	return f
}

func buildFields(t reflect.Type) []fieldInfo {
	if t.Kind() != reflect.Struct {
		panic(fmt.Sprintf("store: %s is not a struct", t))
	}
	var out []fieldInfo
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		name := f.Tag.Get("store")
		if name == "" || name == "-" || !f.IsExported() {
			continue
		}
		out = append(out, fieldInfo{name: name, index: i})
	}
	return out
}

// toValue converts a Go value to a stored value.
func toValue(v any) wire.Value {
	if v == nil {
		return wire.Value{K: wire.KNull}
	}
	if t, ok := v.(time.Time); ok {
		if t.IsZero() {
			return wire.Value{K: wire.KNull}
		}
		return wire.Value{K: wire.KTime, I: t.UnixNano()}
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.String:
		return wire.Value{K: wire.KString, S: rv.String()}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return wire.Value{K: wire.KInt, I: rv.Int()}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return wire.Value{K: wire.KInt, I: int64(rv.Uint())}
	case reflect.Bool:
		return wire.Value{K: wire.KBool, B: rv.Bool()}
	}
	panic(fmt.Sprintf("store: cannot store a %T", v))
}

func encode(doc any) wire.Doc {
	rv := reflect.ValueOf(doc)
	out := wire.Doc{}
	for _, f := range fieldsOf(rv.Type()) {
		val := toValue(rv.Field(f.index).Interface())
		if val.K == wire.KNull {
			continue
		}
		out[f.name] = val
	}
	return out
}

func decode[T any](d wire.Doc) T {
	var out T
	rv := reflect.ValueOf(&out).Elem()
	for _, f := range fieldsOf(rv.Type()) {
		val, ok := d[f.name]
		if !ok || val.K == wire.KNull {
			continue
		}
		fv := rv.Field(f.index)
		switch {
		case fv.Type() == timeType && val.K == wire.KTime:
			fv.Set(reflect.ValueOf(time.Unix(0, val.I).UTC()))
		case fv.Kind() == reflect.String && val.K == wire.KString:
			fv.SetString(val.S)
		case fv.CanInt() && val.K == wire.KInt:
			fv.SetInt(val.I)
		case fv.CanUint() && val.K == wire.KInt:
			fv.SetUint(uint64(val.I))
		case fv.Kind() == reflect.Bool && val.K == wire.KBool:
			fv.SetBool(val.B)
		}
	}
	return out
}

func encodeFields(f Fields) wire.Doc {
	if f == nil {
		return nil
	}
	out := wire.Doc{}
	for k, v := range f {
		out[k] = toValue(v)
	}
	return out
}
