// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import "strconv"

const fieldPrefix = "iso8583.field."

// fieldKeys holds the names of the fields of a message, made once: the codecs
// look up every field of every message.
var fieldKeys = func() (keys [129]string) {
	for i := range keys {
		keys[i] = fieldPrefix + strconv.Itoa(i)
	}
	return keys
}()

// fieldKey is where a decoded message holds the field id: iso8583.field.<id>.
func fieldKey(id int) string {
	if id >= 0 && id < len(fieldKeys) {
		return fieldKeys[id]
	}
	return fieldPrefix + strconv.Itoa(id)
}
