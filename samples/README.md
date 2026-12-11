# BSON 1.1 样本

由 `tools/make_samples.py` 用项目自带 codec 生成；`MANIFEST.json` 记录每个
样本经校验器实际得到的 `code` 与零基 `offset`（服务端返回值与此一致）。
重新生成：`python3 -I tools/make_samples.py`。

## 有效样本

| 文件 | 内容 |
| --- | --- |
| `nested_valid.bson` | 3 篇拼接文档（备份流）。`root-001` 含 4 层子文档、字符串/布尔、`Int32(1234567890)`、`Int64(9000000000)` 与 `Int64(42)` 位宽对照、subtype 0x00/0x04/0x05 二进制、256 字节二进制、中文与 emoji UTF-8；`root-002` 含 subtype 0x80 的 512 字节二进制、负 int32/int64、嵌套文档；`root-003` 为最小文档。 |
| `deep_at_limit.bson` | 顶层 `_id` + 恰好 64 层 `n` 嵌套（等于默认 `MAX_DEPTH=64`），应接受。 |

## 畸形样本（`malformed/`）

| 文件 | 期望 code | offset | 覆盖的拒收类别 |
| --- | --- | --- | --- |
| `empty.bson` | `empty_stream` | 0 | 空流 |
| `bad_type_double.bson` | `unsupported_type` | 4 | 坏类型（0x01 double，不在白名单） |
| `bad_bool_value.bson` | `bad_boolean` | 8 | 坏布尔字节 `0x02` |
| `bad_utf8_string.bson` | `bad_utf8` | 11 | 字符串值非法 UTF-8（`FF FE`） |
| `bad_utf8_key.bson` | `bad_utf8` | 5 | 字段键非法 UTF-8 |
| `missing_terminator.bson` | `missing_terminator` | 4 | 声明长度 5 但缺最后的 `0x00` |
| `duplicate_key.bson` | `duplicate_key` | 25 | 同层重键 `a`（第二次出现的键起点） |
| `missing_id.bson` | `missing_id` | 0 | 顶层无 `_id` |
| `empty_id.bson` | `empty_id` | 13 | `_id` 为空字符串 |
| `bad_id_type.bson` | `bad_id_type` | 4 | `_id` 是 int32 而非字符串 |
| `truncated_value.bson` | `truncated` | 14 | 声明 30 字节、字符串声明 10 字节但流提前结束 |
| `document_too_large.bson` | `document_too_large` | 0 | 长度前缀声明 `MAX_DOC_BYTES+1`，在长度字段处即拒 |
| `bad_length.bson` | `bad_document_length` | 0 | 文档长度 3 < 5 最小值 |
| `too_deep.bson` | `depth_exceeded` | 475 | 65 层嵌套，超过 `MAX_DEPTH=64` |
| `second_doc_bad.bson` | `duplicate_key` | 45 | 流内第二篇畸形；偏移为相对整个流的绝对偏移（第一篇长 31） |

所有畸形样本通过 `POST /api/v1/bson`（带任意 `X-Request-Id`）上传都应得到
4xx JSON，且整批拒收后 `/api/v1/stats` 的 `version/documents/receipts` 不变。

也可以直接从运行中的服务下载：`curl -O http://localhost:8080/samples/nested_valid.bson`
（样本路由仅允许 `[A-Za-z0-9._/-]+` 文件名并限制在本目录内，因此
`samples/opmsg/...` 子目录也可经 `/samples/opmsg/<name>` 读取）。

## OP_MSG（MongoDB 2013）样本

由 `tools/make_samples.py` 用 `bsonarchive.opmsg` 的帧构造器生成、并用同一
解析器实际校验；`MANIFEST.json` 的 `opmsg` 段记录每个文件的帧结构或
期望 `code/frame/offset`。所有帧均为小端 `MsgHeader`（opCode=2013）。

### 有效帧（`opmsg/`）

| 文件 | flags | 内容 |
| --- | --- | --- |
| `good_insert_crc.opmsg` | `0x1`（CRC-32C 正确） | 单帧 `insert:"archive"` + `documents` 序列 3 篇：`opmsg-001`（嵌套/int32/int64/布尔/二进制/中文）、`opmsg-002`（subtype 0x80）、`opmsg-003` |
| `good_insert_nocrc.opmsg` | `0x0` | 单帧 insert + `documents` 两篇 `opmsg-b1`/`opmsg-b2`（无校验位） |
| `good_delete_crc.opmsg` | `0x1` | 单帧 `delete:"archive"` + `deletes` 序列两条简化描述符 `{"_id":"opmsg-001"}`、`{"_id":"opmsg-002"}` |
| `good_delete_qshape_crc.opmsg` | `0x1` | 抓包形删除描述符 `{"q":{"_id":"opmsg-003"},"limit":1}` |
| `good_mixed_concat.opmsg` | 帧 0 `0x0`、帧 1/2 `0x1` | 三帧拼接：insert `mix-1,mix-2` → delete `mix-1` → insert `mix-3`；整批提交后 `mix-1` 删、`mix-2/mix-3` 活 |

按上表顺序把 `good_insert_crc` → `good_delete_crc` → `good_delete_qshape_crc`
→ `good_insert_nocrc` → `good_mixed_concat` 依次 `POST /api/v1/opmsg`
（各自带单号）可演示完整回放；删除早于插入的独立文件单独提交时，删不存在
的 `_id` 同样返回 200（幂等无副作用）。

### 坏帧（`opmsg/malformed/`，均应 `POST /api/v1/opmsg` 返回 400）

| 文件 | 期望 code | frame | offset | 覆盖类别 |
| --- | --- | --- | --- | --- |
| `empty.opmsg` | `empty_opmsg_stream` | 0 | 0 | 空流 |
| `truncated_header.opmsg` | `opmsg_bad_header` | 0 | 0 | 头不足 16 字节 |
| `bad_opcode.opmsg` | `opmsg_bad_opcode` | 0 | 12 | opCode≠2013（偏移指 opcode 字段） |
| `bad_flags.opmsg` | `opmsg_bad_flags` | 0 | 16 | flag=0x2（仅允许位 0） |
| `bad_checksum.opmsg` | `opmsg_bad_checksum` | 0 | 88 | CRC 尾字节被翻转 |
| `bad_length_small.opmsg` | `opmsg_bad_length` | 0 | 0 | messageLength=19<20 |
| `bad_length_exceeds.opmsg` | `opmsg_bad_length` | 0 | 0 | 声明 2 GiB+ 超出体剩余（不分配） |
| `bad_section_type.opmsg` | `opmsg_bad_section_type` | 0 | 20 | payloadType=0x09 |
| `bad_sequence_size.opmsg` | `opmsg_bad_sequence` | 0 | 21 | sequence size 越出帧界 |
| `empty_sequence.opmsg` | `opmsg_empty_sequence` | 0 | 21 | type-1 序列 0 篇文档 |
| `missing_command.opmsg` | `opmsg_missing_command_section` | 0 | 0 | 只有 type-1 段、无 type-0 命令段 |
| `wrong_identifier.opmsg` | `opmsg_section_mismatch` | 0 | 47 | insert 配了 id=`docs` 的序列 |
| `inner_unsupported_type.opmsg` | `unsupported_type` | 0 | 65 | documents 内出现 double 0x01 |
| `inner_bad_utf8.opmsg` | `bad_utf8` | 0 | 66 | 内层文档键非法 UTF-8 |
| `delete_missing_id.opmsg` | `opmsg_bad_delete_target` | 0 | 59 | deletes 条目无 `_id`/`q._id` |
| `delete_empty_id.opmsg` | `empty_id` | 0 | 72 | `_id` 为空串（内层 BSON 校验） |
| `second_frame_bad_flags.opmsg` | `opmsg_bad_flags` | 1 | 104 | 第二帧 flag 错（帧号/绝对偏移） |

所有坏帧整批拒收后 `/api/v1/stats` 的 `version/documents/receipts` 不变，
服务继续存活。重新生成全部样本与 MANIFEST：`python3 -I tools/make_samples.py`。
