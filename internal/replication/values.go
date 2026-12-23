package replication

import "strings"

// Values decodes column values in PostgreSQL's text format into the values
// change events carry, for rows read outside the replication stream. A
// value read with a connection whose session settings are pinned with
// PinSettings decodes to the same value as it does on the stream.
//
// A Values is not safe for concurrent use.
type Values struct {
	d *decoder
}

// NewValues returns a Values with its own type map.
func NewValues() *Values {
	return &Values{d: newDecoder()}
}

// Decode returns the value of a column of type oid whose text form is text,
// as Event.New holds it. A nil text is SQL NULL.
func (v *Values) Decode(oid uint32, text []byte) (any, error) {
	if text == nil {
		return nil, nil
	}
	val, err := v.d.decodeValue(oid, text)
	if err != nil {
		return nil, err
	}
	return jsonValue(val), nil
}

// PinSettings sets, in a connection's runtime parameters, the session
// settings that decide the text PostgreSQL writes for values, replacing any
// spelling of them already there. Setting names are case-insensitive.
func PinSettings(params map[string]string) {
	for name := range params {
		if _, pinned := sessionSettings[strings.ToLower(name)]; pinned {
			delete(params, name) // deleting while ranging over a map is allowed
		}
	}
	for name, value := range sessionSettings {
		params[name] = value
	}
}
