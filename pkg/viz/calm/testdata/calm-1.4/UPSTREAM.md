# CALM 1.4 schemas

These are the JSON Schemas of the Common Architecture Language Model, release
1.4, copied unchanged from the published npm package `@finos/calm-schema`
version 1.4.0 (Apache-2.0, see `LICENSE` and `NOTICE`), which the
`finos/calm-schema` repository builds. They are test data: the tests of
the CALM generator validate its output against them.

- Package tarball: `finos-calm-schema-1.4.0.tgz`
- SHA-256 of the tarball: `048606241a3fe4662aa3452929f37353beb5caf8a68807f3af67b5fa788ce966`
- Files kept: `core`, `interface`, `control`, `flow`, `units`,
  `control-requirement`, `evidence`, `decorators` and `calm`. The package also
  has `timeline` and `calm-timeline`; the generator writes no timeline, so they
  are not kept.

To update them, download the new release, replace the files, and change the
version and the checksum above. The schema version the generator writes is a
constant of the generator; changing it is a deliberate change.
