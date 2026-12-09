# merge-flat-cdxj - K-Way Merge Tool for Flat CDXJ Files

Efficiently merges multiple sorted flat CDXJ files into a single sorted output using a k-way merge algorithm.

Inputs can also be `http(s)://` or `s3://` URLs, streamed without downloading them first; see [Remote Indexes](../remote-indexes.md).

## Command-Line Usage

### Basic Syntax

```bash
merge-flat-cdxj OUTPUT INPUT1 [INPUT2 INPUT3 ...]
```

### Examples

**Merge specific files:**
```bash
merge-flat-cdxj merged.cdxj file1.cdxj file2.cdxj file3.cdxj
```

**Merge all files from directories:**
```bash
merge-flat-cdxj output.cdxj /data/indexes/2023/ /data/indexes/2024/
```

**Mix files and directories:**
```bash
merge-flat-cdxj merged.cdxj /data/old/ file1.cdxj file2.cdxj /data/new/
```

**Output to stdout (for piping):**
```bash
merge-flat-cdxj - file1.cdxj file2.cdxj | gzip > merged.cdxj.gz
```

**Pipeline to next tool:**
```bash
merge-flat-cdxj - *.cdxj | filter-blocklist -i - -b blocklist.txt -o clean.cdxj
```

**Exclude files matching patterns:**
```bash
# Exclude open collections still being crawled
merge-flat-cdxj merged.cdxj /data/indexes/ --exclude '*-open.cdxj'

# Exclude temporary and open files
merge-flat-cdxj merged.cdxj /data/indexes/ --exclude '*-tmp.cdxj' --exclude '*-open.cdxj'
```

**Verbose progress reporting:**
```bash
# Show which files are included/excluded
merge-flat-cdxj merged.cdxj /data/indexes/ --exclude '*-open.cdxj' --verbose

# Combine with compression
merge-flat-cdxj - /data/indexes/ --exclude '*-open.cdxj' -v | gzip > merged.cdxj.gz
```

### Options

- **OUTPUT**: Output file path, or `-` for stdout
- **INPUT**: Input CDXJ files or directories (will recursively find .cdxj files)
- **--exclude PATTERN**: Exclude files matching glob pattern (can be used multiple times)
- **-v, --verbose**: Enable verbose output to stderr (progress, exclusions, statistics)
- **-q, --quiet**: Suppress all stderr output (overrides --verbose)

Use `merge-flat-cdxj --help` for full help.

## Python API

### Basic Merge

```python
from replay_cdxj_indexing_tools.merge.merge_sorted_files import merge_files

# Merge specific files
input_files = ['file1.cdxj', 'file2.cdxj', 'file3.cdxj']
output_file = 'merged.cdxj'

merge_files(input_files, output_file)
```

### Merge from Directories

```python
from replay_cdxj_indexing_tools.merge.merge_sorted_files import (
    merge_files,
    get_all_files
)

# Get all CDXJ files from directories
directories = ['/data/indexes/2023/', '/data/indexes/2024/']
all_files = list(get_all_files(directories))

print(f"Found {len(all_files)} files to merge")

# Merge them
merge_files(all_files, 'complete_index.cdxj')
```

### Merge to stdout

```python
import sys
from replay_cdxj_indexing_tools.merge.merge_sorted_files import merge_files

# Merge to stdout (for piping)
files = ['file1.cdxj', 'file2.cdxj']
merge_files(files, sys.stdout)
```

### Custom Buffer Size

```python
from replay_cdxj_indexing_tools.merge.merge_sorted_files import merge_files

# Use larger buffer for very large files
merge_files(
    input_files=['huge1.cdxj', 'huge2.cdxj'],
    output_file='merged.cdxj',
    buffer_size=10 * 1024 * 1024  # 10MB buffer
)
```

## Algorithm Details

### K-Way Merge

The tool uses a **min-heap** based k-way merge algorithm:

- **Time Complexity**: O(N log K)
  - N = total number of lines across all files
  - K = number of input files
- **Space Complexity**: O(K)
  - Only stores one line from each file in memory
  - Constant memory usage regardless of file sizes

### Sort Order

CDXJ records are sorted by:
1. **Primary**: SURT key (lexicographic)
2. **Secondary**: Timestamp (chronological)

Lines are compared byte by byte, the order `LC_ALL=C sort` produces. Every input file
must already be in that order: the merge stops at the first line that is not (see
[Unsorted Input](#unsorted-input)).

Example sorted order:
```
pt,governo,www)/ 20230101120000 {...}
pt,governo,www)/ 20230615120000 {...}
pt,sapo,www)/ 20230101120000 {...}
pt,sapo,www)/ 20230615120000 {...}
```

### Blank and Corrupt Lines

Blank and whitespace-only lines in the input files are skipped. An empty line sorts
before every real key, so it would otherwise become the first line of the merged output.

Corrupt lines are skipped too, with a warning on stderr naming the file and line number,
and the rest of the file is still merged. A line is corrupt when:

- it contains NUL bytes (for example a zero-filled region left by an unclean write);
- it has no key before the JSON block;
- its URL key is empty or holds a control character such as a tab;
- the key is not followed by one space and a timestamp of 4 to 14 digits (`YYYY` up to
  `YYYYMMDDhhmmss`), itself followed by a space or the end of the line.

The JSON block is not checked. Because corrupt lines are dropped before the sort-order
check, a sorted file holding a few broken lines (for example the tail of a line split in
two) is still merged instead of stopping the merge as unsorted.

Up to 10 warnings are printed for each input file. The summary at the end gives the total
and lists every file with corrupt lines and how many it had. Those lines are missing from
the output, so reindex the files listed.

```
[WARNING] /data/RAQ2017.cdxj:1234: skipping corrupt CDXJ line (807444 NUL bytes): '{"url": ...'
[WARNING] /data/AWP5.cdxj:88: skipping corrupt CDXJ line (invalid timestamp '"200"}'): '"status": "200"}'
[WARNING] Skipped 2 corrupt CDXJ line(s) in 2 input(s). These CDXJ files should be reindexed:
[WARNING]   /data/RAQ2017.cdxj: 1 corrupt line(s)
[WARNING]   /data/AWP5.cdxj: 1 corrupt line(s)
```

To list only the files to reindex, keep the indented summary lines:

```bash
merge-flat-cdxj merged.cdxj /data/indexes/ 2> merge.log
grep '^\[WARNING\]   ' merge.log
```

### Performance

Performance is primarily I/O bound - limited by disk read/write speed. Use fast storage (SSD/NVMe) for best results.

## Arquivo.pt Use Case: Excluding Open Collections

At Arquivo.pt, some collections are still being crawled and have files marked as "open" (e.g., `collection-open.cdxj`). These should be excluded from merges to avoid including incomplete data:

```bash
# Exclude all open collections
merge-flat-cdxj complete_index.cdxj /data/indexes/ \
    --exclude '*-open.cdxj' \
    --verbose

# Example verbose output to stderr:
# [DISCOVER] Scanning directory: /data/indexes/
# [INCLUDE] collection1.cdxj
# [INCLUDE] collection2.cdxj
# [EXCLUDE] collection3-open.cdxj (matches: *-open.cdxj)
# [INCLUDE] collection4.cdxj
# [DISCOVER] Directory /data/indexes/: 4 found, 1 excluded, 3 included
# [SUMMARY] Total: 4 found, 1 excluded, 3 included
# [MERGE] Starting merge of 3 files...
# [MERGE] Complete: 15234567 lines written
```

**Benefits:**
- Only stable, complete collections are merged
- Progress visibility shows what's included/excluded
- Stdout remains clean for pipeline compatibility
- Can combine multiple exclusion patterns

## Use Cases

### 1. Parallel Indexing Merge

After parallel indexing of WARC files:

```bash
# Each worker produces partial indexes
# Worker 1: /tmp/index_part_0.cdxj
# Worker 2: /tmp/index_part_1.cdxj
# Worker 3: /tmp/index_part_2.cdxj
# ...

# Merge all parts
merge-flat-cdxj final_index.cdxj /tmp/index_part_*.cdxj
```

### 2. Incremental Index Updates

Merge new indexes with existing ones:

```bash
# Merge old index with new captures
merge-flat-cdxj updated.cdxj old_index.cdxj new_captures.cdxj
```

### 3. Multi-Collection Merging

Combine indexes from different collections:

```bash
merge-flat-cdxj all_collections.cdxj \
    /data/collection1/index.cdxj \
    /data/collection2/index.cdxj \
    /data/collection3/index.cdxj
```

### 4. Pipeline Processing

As first step in processing pipeline:

```bash
# Merge → Filter → Convert
merge-flat-cdxj - /data/parts/*.cdxj | \
    filter-blocklist -i - -b blocklist.txt | \
    filter-excessive-urls remove -i - -b excessive.txt | \
    flat-cdxj-to-zipnum -o indexes -i -
```

### 5. Selective Merging with Exclusions

Merge only stable indexes, excluding temporary or incomplete files:

```bash
# Exclude temporary work files and open collections
merge-flat-cdxj production.cdxj /data/indexes/ \
    --exclude '*-tmp.cdxj' \
    --exclude '*-temp.cdxj' \
    --exclude '*-open.cdxj' \
    --verbose 2> merge.log

# Check the log to see what was excluded
cat merge.log
```

## Error Handling

### Unsorted Input

Each input file is checked while it is read. The k-way merge only produces sorted output
from sorted inputs, and an index built from unsorted data silently misses records on
lookup, so the merge stops at the first line that sorts before the line preceding it.
It prints the file and both line numbers to stderr, deletes the partially written output
file and exits with status 1. Only a regular file is deleted: a device or symlink given
as the output is left in place with a warning, and lines already written to stdout (`-`)
stay in the pipe.

Example:

```
[ERROR] Merge stopped: /data/indexes/AWP-2023.cdxj is not sorted: line 2 sorts before line 1
  line 1: 'pt,governo,www)/ 20230615120000 {"url": "https://www.governo.pt/"}'
  line 2: 'pt,Publico,www)/ 20230101120000 {"url": "https://www.publico.pt/"}'
CDXJ input must be sorted in byte order, e.g. with: LC_ALL=C sort
```

Lines are compared whole, without the line terminator, byte by byte. Equal lines are
allowed. The usual cause is a file sorted under a locale such as `en_US.UTF-8`, which
ignores case and punctuation; it has to be sorted with `LC_ALL=C`.

**Solution:** Re-sort the file named in the error and run the merge again:
```bash
LC_ALL=C sort file.cdxj > file_sorted.cdxj
```

When the output is stdout (`-`), the lines already written stay in the pipe. Run the
pipeline with `set -o pipefail` so the failure stops it, and discard what the next stage
produced.

### Memory Issues

For systems with limited RAM:

```python
# Use smaller buffer size
merge_files(files, output, buffer_size=512*1024)  # 512KB
```

### Too Many Open Files

If merging hundreds of files:

```bash
# Increase file descriptor limit
ulimit -n 4096

# Then run merge
merge-flat-cdxj output.cdxj /data/parts/*.cdxj
```

## Performance Tips

### 1. Use SSD Storage

Merge performance is I/O bound. Use SSD for best performance:
- **HDD**: Slower throughput
- **SSD**: Good performance for most use cases
- **NVMe**: Best performance for large merges

### 2. Pipe to Compression

Save disk space by compressing output:

```bash
merge-flat-cdxj - *.cdxj | gzip -9 > merged.cdxj.gz
```

### 3. Parallel Compression

Use pigz for parallel compression:

```bash
merge-flat-cdxj - *.cdxj | pigz -9 > merged.cdxj.gz
```

### 4. Avoid Network Filesystems

Don't merge files on NFS or slow network storage. Copy locally first:

```bash
# Bad: slow network I/O
merge-flat-cdxj output.cdxj /nfs/data/*.cdxj

# Good: local processing
cp /nfs/data/*.cdxj /tmp/
merge-flat-cdxj output.cdxj /tmp/*.cdxj
mv output.cdxj /nfs/data/
```

### 5. Monitor Progress

For large merges, monitor progress:

```bash
# Count input lines
total=$(cat /data/*.cdxj | wc -l)

# Watch output grow
watch -n 5 "wc -l merged.cdxj"
```

## Testing

Run merge tests:

```bash
# All merge tests
pytest tests/test_merge_sorted_files.py -v

# Specific test
pytest tests/test_merge_sorted_files.py::TestMergeSortedFiles::test_merge_large_files -v

# With coverage
pytest --cov=replay_cdxj_indexing_tools.merge tests/test_merge_sorted_files.py
```

## See Also

- [filter-blocklist.md](filter-blocklist.md) - Next step: filter unwanted content
- [filter-excessive-urls.md](filter-excessive-urls.md) - Remove crawler traps
- [pipeline-examples.md](pipeline-examples.md) - Complete processing examples
