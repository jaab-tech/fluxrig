# ISO 8583-1 sample captures

`iso8583_ascii_sample.pcapng` and `iso8583_bin_sample.pcapng` come from the
Wireshark sample captures, copied unchanged. They are test data: the e2e
segment replays their TCP payloads into a listening codec with
`sample_injector.py`.

- Listed on: https://wiki.wireshark.org/SampleCaptures, under "ISO 8583-1", as
  "A collection of ISO8583-1 packets (taken from bug 12244)."
- Archive: https://wiki.wireshark.org/uploads/__moin_import__/attachments/SampleCaptures/iso8583_messages.tar.gz
- SHA-256 of the archive: `3064e8ac7a113b1e7d5d4ab8ed38cd76d191623b9b169213ed5b028c0463e081`
- Originally attached to Wireshark issue 12244, the request for the ISO 8583-1
  dissector: https://gitlab.com/wireshark/wireshark/-/issues/12244

| File | SHA-256 |
|---|---|
| `iso8583_ascii_sample.pcapng` | `b2d0147f251585cb36a1ff074e0de7b7d996701695591ce128ca06978788e787` |
| `iso8583_bin_sample.pcapng` | `b66dc587a8d12da18d8aae1a176f25b1661d32eeabfa467cade6e1efe186352a` |

## Licence

Neither the sample captures page nor the issue states a licence for these
files. The Wireshark wiki's licence page (https://wiki.wireshark.org/License)
says that original content on the site is available under the GNU General
Public License, and that contributors agree to the GPL. That is the only
statement that applies, and it does not name uploaded capture files. These
files are kept here under those terms, separately from the Apache-2.0 source of
this repository, and are not part of any fluxrig binary.

## What they contain

Sixteen frames each, every frame behind a two-byte little-endian length header:
one 1200, then requests and responses for 0100, 0200, 0400, 0600 and 0800, and
a last frame of a few bytes. The ASCII capture carries the MTI and fields as
text, the binary one in BCD. They use fields that the reference spec in
`examples/specs` does not define, so that spec reads only two of the ASCII
frames.
