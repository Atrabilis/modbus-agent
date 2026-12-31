package internal

import (
	"fmt"
	"os"
	"reflect"
	"strings"

	"gopkg.in/yaml.v3"
)

// UnknownKeys returns one message per key of the YAML file at path that none of
// the given structs declares. The YAML decoder ignores those keys, so without
// this a misspelled key looks like a missing one. The strict mode of the decoder
// (KnownFields) does not reach types with their own UnmarshalYAML, and stops the
// load instead of warning.
func UnknownKeys(path string, configs ...any) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	if len(doc.Content) == 0 {
		return nil, nil
	}
	types := make([]reflect.Type, 0, len(configs))
	for _, c := range configs {
		types = append(types, reflect.TypeOf(c))
	}
	w := keyWalker{seen: map[*yaml.Node]bool{}}
	w.walk(doc.Content[0], types, "")
	return w.found, nil
}

type keyWalker struct {
	found []string
	seen  map[*yaml.Node]bool // keys already reported: an anchor is visited once per alias
}

// walk compares node with types, the Go types it is decoded into.
func (w *keyWalker) walk(node *yaml.Node, types []reflect.Type, parent string) {
	switch node.Kind {
	case yaml.AliasNode:
		w.walk(node.Alias, types, parent)
	case yaml.SequenceNode:
		var items []reflect.Type
		for _, t := range types {
			if t = deref(t); t.Kind() == reflect.Slice {
				items = append(items, t.Elem())
			}
		}
		for _, item := range node.Content {
			w.walk(item, items, parent)
		}
	case yaml.MappingNode:
		w.walkMapping(node, types, parent)
	}
}

func (w *keyWalker) walkMapping(node *yaml.Node, types []reflect.Type, parent string) {
	fields := map[string][]reflect.Type{}
	isStruct := false
	var values []reflect.Type // of maps, where any key is valid
	for _, t := range types {
		switch t = deref(t); t.Kind() {
		case reflect.Struct:
			isStruct = true
			addFields(fields, t)
		case reflect.Map:
			values = append(values, t.Elem())
		}
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if key.Tag == "!!merge" {
			w.walkMerge(value, types, parent)
			continue
		}
		next, known := fields[key.Value]
		if isStruct && !known {
			if !w.seen[key] {
				w.seen[key] = true
				w.found = append(w.found, unknownKeyMessage(key, parent))
			}
			continue
		}
		w.walk(value, append(next, values...), key.Value)
	}
}

// walkMerge follows "<<", whose value is a mapping or a list of them.
func (w *keyWalker) walkMerge(value *yaml.Node, types []reflect.Type, parent string) {
	if value.Kind == yaml.SequenceNode {
		for _, item := range value.Content {
			w.walk(item, types, parent)
		}
		return
	}
	w.walk(value, types, parent)
}

func unknownKeyMessage(key *yaml.Node, parent string) string {
	where := "at the top level"
	if parent != "" {
		where = fmt.Sprintf("in %q", parent)
	}
	return fmt.Sprintf("line %d: unknown key %q %s; it is ignored", key.Line, key.Value, where)
}

// addFields adds the YAML keys of struct t, and of the structs inlined in it.
func addFields(fields map[string][]reflect.Type, t reflect.Type) {
	for i := range t.NumField() {
		f := t.Field(i)
		name, options, _ := strings.Cut(f.Tag.Get("yaml"), ",")
		if strings.Contains(options, "inline") {
			addFields(fields, deref(f.Type))
			continue
		}
		if name != "" && name != "-" {
			fields[name] = append(fields[name], f.Type)
		}
	}
}

func deref(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}
