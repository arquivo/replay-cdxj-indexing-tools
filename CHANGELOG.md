# CHANGELOG

<!-- version list -->

## v1.8.0 (2026-12-10)

### Features

- Identify the tools with a User-Agent when reading remote indexes
  ([`dfcd799`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/dfcd799497f2fa6f724a30c89b0e761ea380dd6e))


## v1.7.0 (2026-12-09)

### Features

- Skip and report CDXJ lines without a valid URL key and timestamp
  ([`8ad032c`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/8ad032c2f3110e695cbb0b90348d5d583c404942))


## v1.6.1 (2026-11-30)

### Bug Fixes

- Request uncompressed responses when reading remote indexes
  ([`f38557a`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/f38557a014d09b0654fd26af3c1ea9ffdcd2162b))


## v1.6.0 (2026-11-23)

### Features

- Read indexes from http(s):// and s3:// locations
  ([`f5e4f58`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/f5e4f585c3967b9d669a0745de66e4a276dcac6f))


## v1.5.0 (2026-11-23)

### Chores

- Drop Python 3.10 support
  ([`0d6de72`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/0d6de721f27fe7149ec5694d085ce587f98f2b5f))

### Features

- Support Python 3.13 and 3.14
  ([`dd5fa92`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/dd5fa92c1b749e9fdc363d697ab35c42266505f7))


## v1.4.1 (2026-11-23)

### Bug Fixes

- **zipnum**: Build .idx keys from the first two fields of the line
  ([`95f02c9`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/95f02c98c77d9bf78cea5989eaff76bbcc2d0bb0))

### Documentation

- Sort and check CDXJ in byte order with LC_ALL=C
  ([`cf99bf1`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/cf99bf1f12296626fd7f6265505a1db84d892438))


## v1.4.0 (2026-11-23)

### Bug Fixes

- Delete only regular partial output and index WARCs sorted
  ([`e183650`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/e18365006b04fc8271db6577cf2fb1882e6688c1))

### Features

- Stop merge and ZipNum conversion on input that is not sorted
  ([`92352f6`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/92352f6e2c1f3c73029664e8fd20969b557264c7))


## v1.3.1 (2026-11-23)

### Bug Fixes

- **pipeline**: Address review nits for zipnum invocation
  ([`41cbd6f`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/41cbd6f6104b7a90dd3f79d6a757bf7bbae69143))

- **pipeline**: Pass shard size to flat-cdxj-to-zipnum with -s
  ([`d38c630`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/d38c6301fd57e29db632765f3b2ee2572b4ac86a))


## v1.3.0 (2026-11-19)

### Features

- Add cdxj-to-csv to convert CDXJ records to CSV/TSV
  ([`51056b9`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/51056b9de186495a429989d9b562d28681025569))


## v1.2.8 (2026-10-20)

### Bug Fixes

- Skip blank lines in merge-flat-cdxj and flat-cdxj-to-zipnum
  ([`263bdd5`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/263bdd52abc2ca7bfecffd5541205c34500027ce))

- Skip corrupt CDXJ lines with a warning in merge and zipnum
  ([`c522c83`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/c522c8384b1f09022056a060eff7f7e091f959d8))


## v1.2.7 (2026-10-19)

### Bug Fixes

- **addfield**: Require ADDFIELD_PLUGIN_DIR for --function (fail closed)
  ([`59cbb00`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/59cbb00ad26b39505e6f4cdb71bd6cb888ffbfe7))


## v1.2.6 (2026-10-17)

### Bug Fixes

- **zipnum**: Share path containment check and accept base dir "/"
  ([#89](https://github.com/arquivo/replay-cdxj-indexing-tools/pull/89),
  [`e30b2e0`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/e30b2e003179a90152b49a7eec908592fb2d2b73))


## v1.2.5 (2026-10-17)

### Bug Fixes

- **zipnum**: Stream shard decompression; --workers is now a no-op
  ([#77](https://github.com/arquivo/replay-cdxj-indexing-tools/pull/77),
  [`910e9c4`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/910e9c45330ee16fbb1faeacbca0075ef1030176))


## v1.2.4 (2026-10-17)

### Bug Fixes

- **zipnum**: Keep only the anchor block before ZipNum search matches
  ([#73](https://github.com/arquivo/replay-cdxj-indexing-tools/pull/73),
  [`a779275`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/a77927578388fd1546180d33b285f9234f642af1))


## v1.2.3 (2026-10-17)

### Bug Fixes

- **extract-field**: Count missing-field lines as skipped in stats
  ([#80](https://github.com/arquivo/replay-cdxj-indexing-tools/pull/80),
  [`e6288ab`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/e6288abda87f557bff6c8b01fe2baeeff8f3ffdf))

### Refactoring

- **search**: Replace always-true elif branches in binary search forward scan
  ([#88](https://github.com/arquivo/replay-cdxj-indexing-tools/pull/88),
  [`0404758`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/0404758597fdec349dc5fca869491d0c4e13afbd))


## v1.2.2 (2026-10-17)

### Bug Fixes

- Validate shard/pool args and fail on zipnum shard close errors
  ([`8f48bc4`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/8f48bc43d124691d6398ae5bcb5aba7e7b91ec88))


## v1.2.1 (2026-10-17)

### Bug Fixes

- **zipnum**: Write idx line number in 5th column, not shard number
  ([`668d37d`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/668d37dcf971e0fdb331f447ab32539fb563fab9))


## v1.2.0 (2026-10-07)

### Bug Fixes

- Scope stats/ gitignore rule to repo root only
  ([`183393b`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/183393bbd688a1411aacc0d6f4f955bd7a8ea190))

- **cdxj-stats**: Read input file as UTF-8 regardless of process locale
  ([`28d084d`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/28d084d0aedcd9c95e8306544a71273d5d53a913))

- **cdxj-stats**: Stop sink-option blocks swallowing single-dash flags
  ([`b4afc64`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/b4afc64a3029c083c9ff1f2f9700ca797c7a0f3e))

- **deps**: Require tldextract>=5.3.0 for top_domain_under_public_suffix
  ([`24fb993`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/24fb993c8b0ce2a381ccc354d4b4c9cfcc8cdeea))

### Chores

- Ignore stats folder
  ([`0c54c5b`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/0c54c5bc8e48bc8ff3121188ac7247ea559d7528))

### Documentation

- **cdxj-stats**: Add explicit Top-N example for domain-etld1
  ([`0a9b6f5`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/0a9b6f5ed081a13dce43ac1131ae5130ef232ba8))

- **cdxj-stats**: Document per-sink parallelism via tee
  ([`960858c`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/960858c7aba5862a8e1b5602c29d36109114892c))

- **cdxj-stats**: Document running normal + group-by=year in parallel
  ([`d5c2a21`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/d5c2a21dbb5ec84fb225334558c6e97f28c5f63f))

- **cdxj-stats**: Fix Top-N sort recipe for tab default + domain column shift
  ([`dbc1962`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/dbc1962b813c50eb736823e6cd7b525d910c4f22))

- **cdxj-stats**: Make Top-N cutoff configurable via N variable
  ([`a68872a`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/a68872a5f9102d77501a32e3c17e9a51c8f134a6))

### Features

- Add cdxj-stats pluggable capture-statistics tool
  ([`45c56d6`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/45c56d6e725dabdd584148fd84d896bca63e93e7))

- **cdxj-stats**: Tab-separated output, readable domain column, non-SURT keys
  ([`4f5df9a`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/4f5df9a88df211b7357c27ccbebb59994aa6a2dc))


## v1.1.4 (2026-09-29)

### Bug Fixes

- **ci**: Stop chown's exit code from masking make ci's real result
  ([`0798dce`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/0798dcec6e406cc8c311df67fcc3bc8fec5f4709))

### Chores

- Add .claude to .gitignore
  ([`3956d77`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/3956d774463dec38663d05245bf77631fb2cdc6a))

- Drop support for EOL Python 3.8 and 3.9
  ([`98b5dd5`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/98b5dd51a04f84dec59853cb9121c1e26ae3646b))


## v1.1.3 (2026-07-20)

### Bug Fixes

- Add input validation for search_key/filters and cached regex compilation (#40 #22)
  ([`46ef86d`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/46ef86d290fffc08a6ff41e48de959037698e601))


## v1.1.2 (2026-07-20)

### Bug Fixes

- Add missing targeted pylint inline disables to pass CI
  ([`b72ea05`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/b72ea0561cda37d3400f17768da5919e7c491f89))

### Chores

- Re-enable targeted pylint checks and add operator guides
  ([`00a08a9`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/00a08a902c34e31098de80a9872aaf08058be3d4))


## v1.1.1 (2026-07-20)

### Bug Fixes

- Add audit logging for path traversal/validation and threat model docs
  ([`822b3cf`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/822b3cf54cb880ebbe6278b92ba0b410d5e72fc4))


## v1.1.0 (2026-07-20)

### Continuous Integration

- **docker**: Trigger versioned builds on GitHub Release published
  ([`c2eafb3`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/c2eafb3065e17b47548797506b25cda1050a0e14))

### Features

- **release**: Enable GitHub Release creation on semantic release
  ([`fefd802`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/fefd80270f2dbcb025c2ccb6e036fa25926c60c9))


## v1.0.1 (2026-07-17)

### Bug Fixes

- **tests**: Apply isort --profile black formatting to test imports
  ([`fd6bec3`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/fd6bec36336279ae8b12b333ec5ee0f0f5eee771))

### Continuous Integration

- Run semantic-release only after Tests workflow succeeds
  ([`45abf27`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/45abf27d5f22f77df59499826869aa9eb52535ff))

### Testing

- Add unit tests for arclist_index_to_redis and process_collection_wrapper
  ([`8c4d0e6`](https://github.com/arquivo/replay-cdxj-indexing-tools/commit/8c4d0e6b6fd2dcd0934648555817fe0f46e7c32c))


## v1.0.0 (2026-07-17)

- Initial Release
