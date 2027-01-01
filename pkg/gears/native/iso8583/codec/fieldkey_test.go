// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFieldKey(t *testing.T) {
	for _, id := range []int{0, 2, 128, 129, 1000, -1} {
		assert.Equal(t, fmt.Sprintf("iso8583.field.%d", id), fieldKey(id))
	}
}
