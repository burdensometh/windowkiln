# WindowKiln v1 storage

All binary integers are little-endian. Signed values use two's-complement encoding. File headers and fixed-width records use CRC-32/ISO-HDLC (reflected polynomial `0xEDB88320`). When a record ends with its CRC, the checksum covers every preceding byte of that record. SHA-256 identities use raw 32-byte digests on disk. Offsets are zero-based byte offsets unless stated otherwise. Reserved bytes are zero.

## Common binary header

| Offset | Width | Content |
| ---: | ---: | --- |
| 0 | 8 | ASCII file tag padded with zeroes |
| 8 | 2 | Version 1 |
| 10 | 2 | Byte-order marker `0x4c45` |
| 12 | 4 | Header size |

A validity bitmap stores eight rows per byte, lowest bit first. A set bit denotes a present value. High unused bits of the last byte are zero. Value slots exist for every physical row. WindowKiln writers emit zero in NULL value slots. Readers use the validity bit as the authority.

## WKCB1 input

The 48-byte input header stores column count (u32 at 16), batch count (u64 at 20), row count (u64 at 28), reserved bytes at 36, and a CRC at 44.

There is one 72-byte schema record per column, in physical order. The type byte at 0 is 1 for `int64`. Byte 1 is nullable (0 or 1), byte 2 is the ASCII name length, byte 3 is reserved, and bytes 4–67 contain the zero-padded name. CRC occupies bytes 68–71.

Each batch consists of a 32-byte descriptor followed by all column payloads. The descriptor stores row count (u32 at 0), payload length (u64 at 8), payload CRC (u32 at 16) and descriptor CRC (u32 at 28). The ranges 4–7 and 20–27 are reserved. Each input column payload is `ceil(rows / 8)` validity bytes followed by `rows` signed 8-byte values. Required columns carry a physical bitmap with all row bits set. A zero-row batch has no payload. The absolute input row ordinal is the sum of preceding batch lengths plus the row's position within this batch.

The complete WKCB1 byte stream determines the input SHA-256. Physically different divisions of identical rows yield different input identities and the same result values.

### WKCB2 input with stable field identifiers

WKCB2 keeps the same 48-byte header, batch descriptors and column payloads as WKCB1; only the file tag (`WKCB2`) and the schema records change. A schema record is 80 bytes instead of 72.

| Offset | Width | Content |
| ---: | ---: | --- |
| 0 | 1 | Type byte, 1 for `int64` |
| 1 | 1 | Nullable (0 or 1) |
| 2 | 1 | ASCII name length |
| 3 | 1 | Reserved, zero |
| 4–67 | 64 | Zero-padded ASCII name |
| 68 | 8 | Stable field id (unsigned 64-bit, little endian, nonzero) |
| 76 | 4 | Record CRC over bytes 0–75 |

The stable field id is unique within one input and never reused for a different logical column. It survives physical reordering and renaming across input generations: a new WKCB2 file may place the same id at a different physical slot and give it a different name. Ids must be present on every column or on none; a zero id is reserved for the name-bound WKCB1 family. The 80-byte record carries one outer CRC covering the id and the shared data area; readers reject a missing, zero or duplicated id.

As with WKCB1, the complete WKCB2 byte stream determines the input SHA-256, so a reordered or renamed layout is always a distinct input identity even when its rows and logical ids match another file.

## WKB1 and WKB2 normalized specifications

`bound.wkb` is LF-delimited ASCII. A name-bound job begins with the `WKB1` line; an id-bound job begins with `WKB2`. The next line is `schema=` with comma-separated fields in physical order. WKB1 fields spell `name:nullable` or `name:required`. WKB2 fields spell `name#id:nullable` or `name#id:required`, carrying the stable id alongside the current physical name. A WKB2 document next contains `binding=id`; the default `binding=name` is implicit and never emitted for WKB1. The remaining lines use the public configuration grammar. Canonical encoding emits binding (WKB2 only), partition, order, direction, NULL policy only when FIRST, frame, project, and functions in that order. Zero offsets become current and numeric values have canonical decimal spelling. The spec SHA-256 covers the canonical encoding.

Under `binding=id`, the public grammar's `partition`, `order`, `project` entries and value-taking function sources reference decimal stable ids instead of names. Output aliases and projection column headers remain names: a projected column keeps the current physical name of the id it resolves to, so renaming an input column changes the output header while leaving every result value and the binding unchanged.

The name-bound comparator SHA-256 covers the ASCII string `WK.order.1:<partition_slot>:<order_slot>:<direction>:<nulls>`. The id-bound comparator covers `WK.order.2:<partition_id>:<order_id>:<direction>:<nulls>`. Slots are zero-based positions in the deduplicated scan projection. Direction is 0 for ascending and 1 for descending. NULL placement is 0 for FIRST and 1 for LAST. The scan projection gathers the partition and order columns first, then projection columns, then value-taking function inputs. Each first occurrence takes the next position. Because the v2 comparator names stable ids rather than physical slots, two WKCB2 layouts that reorder or rename the same logical columns share a comparator identity. Their input and spec SHA-256 still differ, so each physical file remains an independent job identity.

## WKR1, WKO1, and WKOUT1 paged files

The same 168-byte header and 40-byte page index entries serve four page roles.

| Role | Tag | Contents |
| ---: | --- | --- |
| 1 | WKR1 | One initial or merged ordered run |
| 2 | WKO1 | All ordered rows in the job |
| 3 | WKO1 | Ordered partition catalog |
| 4 | WKOUT1 | One result segment |

The paged header stores input, specification, and comparator SHA-256 at 16, 48, and 80. It then stores file ordinal (u64 at 112), generation (u64 at 120), field count (u32 at 128), page row capacity (u32 at 132), logical row count (u64 at 136), page count (u64 at 144), index byte offset (u64 at 152), role (u32 at 160), and header CRC (u32 at 164).

Page payloads start at byte 168. They are contiguous. An index entry holds first physical row (u64 at 0), absolute payload offset (u64 at 8), payload length (u64 at 16), physical row count (u32 at 24), payload CRC (u32 at 28), reserved bytes (32–35), and index entry CRC (u32 at 36). All pages except the last contain exactly the page row capacity. Empty files have no pages and their index starts at 168. The index has one entry per page, in order, and ends at EOF.

WKR1 and the ordered WKO1 store one required u64 row ordinal vector followed by the deduplicated projected int64 vectors. A nullable vector stores its bitmap and then all values, while a required vector stores only its values. Initial runs use generation 0. Merged runs use the merge round as generation. The ordered file has ordinal 0 and generation 1.

The WKO1 catalog has ordinal 0, generation 1 and capacity 32. Each 32-byte catalog entry holds global first ordered row (u64 at 0), row count (u64 at 8), partition key (int64 at 16), key presence (u8 at 24), and seven zero bytes. Catalog entry position determines partition ordinal. A NULL key has a zero payload. Entries are strictly increasing by key, with NULL first, and span the ordered file exactly.

WKOUT1 uses partition ordinal and commit generation. The resulting column order, widths and validity follow the bound output schema. Receipt coordinates, counts, and rankings are required u64. Key and projected input values follow their input int64 nullability. SUM uses nullable signed 16-byte values. Each page carries the actual number of rows and encodes each bitmap for that count, including a short last page. The first row in the page index is local to its segment.

## WKM1 manifest and prefix journal

The 320-byte `manifest.wkm` records the following fields.

| Offset | Width | Content |
| ---: | ---: | --- |
| 16, 48, 80 | 32 each | Input, specification, comparator SHA-256 |
| 112, 144 | 32 each | Ordered file and catalog SHA-256 |
| 176 | 32 | Prefix digest |
| 208, 212 | 4 each | Phase (0 preparing, 1 ordered, 2 complete), page row capacity |
| 216, 224, 232 | 8 each | Generation, input rows, input bytes |
| 240, 248, 256 | 8 each | Partition count, committed partitions, committed rows |
| 264, 272, 280, 288 | 8 each | Initial runs, merge rounds, merged runs, sort comparisons |
| 296 | 8 | Reserved |
| 304 | 8 | Resident-sorted row count |
| 312 | 4 | Reserved |
| 316 | 4 | Manifest CRC |

`prefix.wkj` holds fixed 80-byte commit records. Each has four u64 values at offsets 0–24 for partition ordinal, global first row, row count and commit generation. A segment SHA-256 follows at 32. Bytes 64–75 are reserved and the CRC is at 76. The corresponding file is `segments/part-<ordinal>-g<generation>.wkout`. For record `i`, generation is `i + 2`. The prefix digest starts at 32 zero bytes and extends with `SHA256(previous_digest || encoded_record)`. The reader uses only the record count published in the manifest.

Order files are synced and verified before atomic publication of the ORDERED manifest. A partition commit syncs the complete result file, renames it to the segment name, syncs that directory, syncs its journal record, then atomically replaces and syncs the manifest in its own directory. Writer recovery removes the first unreferenced segment or staging file and truncates the journal to the published count. The published prefix remains intact. The format assumes a single host and Linux filesystems with working local `flock`, `fsync` and same-directory atomic rename.
