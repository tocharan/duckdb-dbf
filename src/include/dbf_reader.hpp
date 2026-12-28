#pragma once

#include "duckdb.hpp"
#include "duckdb/common/file_system.hpp"
#include <vector>
#include <string>

namespace duckdb {
struct DbfHeader {
	uint8_t m_iType;
	char m_arcLastUpdate[3];
	uint32_t m_uNumRecords;
	uint16_t m_uFirstRecordOffset;
	uint16_t m_uRecordSize;
	char m_uReserved[15];
	uint8_t m_fFlags;
	uint8_t m_uCodePageMark;
	char m_uReserved2[2];
};

#pragma pack(push)
#pragma pack(1)
struct DbfRecord {
	char m_archName[11];
	char chFieldType;
	uint32_t m_uDisplacement;
	uint8_t m_uLength;
	uint8_t m_uDecimalPlaces;
	uint8_t m_fFlags;
	uint32_t m_uNextValue;
	uint8_t m_uStepValue;
	char m_uReserved[8];
};
#pragma pack(pop)

enum class DbfType : uint8_t {
	CHARACTER = 'C',
	NUMERIC = 'N',
	LOGICAL = 'L', // 1 byte
	DATE = 'D',    // 8 bytes
	FLOAT = 'F',
	INTEGER = 'I', // 4 bytes
	MEMO = 'M',
	TIMESTAMP = '@', // 8 bytes first 4 date and next 4 time
	DATETIME = 'T',  // FoxPro: 4 byte julian day, 4 byte milliseconds since midnight
	CURRENCY = 'Y',  // FoxPro: 8 byte integer scaled by 10000
	VARCHAR = 'V',
	VARBINARY = 'Q',
	NULL_FLAGS = '0', // FoxPro: hidden _NullFlags column
	DOUBLE = 'O',     // 8 bytes
	BINARY = 'B',
	INVALID = 0
};

struct DbfField {
	std::string name;
	DbfType type;
	uint8_t length;
	uint8_t decimal_count;
	//! Offset of the field within the record, not counting the delete flag
	idx_t offset = 0;
	//! Bit of this field in _NullFlags, only valid if nullable is set
	bool nullable = false;
	idx_t null_bit = 0;
};

class DbfReader {
public:
	DbfReader(ClientContext &context, const std::string &file_path);
	~DbfReader();

	void Open();

	const std::vector<DbfField> &GetFields() const {
		return fields;
	}
	uint32_t GetRecordCount() const {
		return header.m_uNumRecords;
	}
	uint16_t GetRecordLength() const {
		return header.m_uRecordSize;
	}
	uint16_t GetHeaderLength() const {
		return header.m_uFirstRecordOffset;
	}

	//! Reads the next active record, column_ids[i] is the field that is written to output column i
	bool ReadNextRecord(DataChunk &output, idx_t &output_idx, const vector<column_t> &column_ids);

private:
	ClientContext &context;
	std::string file_path;
	unique_ptr<FileHandle> handle;
	DbfHeader header;
	std::vector<DbfField> fields;
	idx_t current_record = 0;

	//! The memo file (.fpt), opened when the first memo is read
	unique_ptr<FileHandle> memo_handle;
	uint16_t memo_block_size = 0;

	//! Location of the _NullFlags column within the record
	idx_t null_flags_offset = 0;
	idx_t null_flags_length = 0;

	void ReadHeader();
	void OpenMemoFile();
	bool IsNull(const DbfField &field, const std::vector<uint8_t> &record_data) const;
	Value ReadValue(const DbfField &field, const std::vector<uint8_t> &record_data);
	Value ReadMemo(const DbfField &field, const_data_ptr_t data);
	inline void stripUnicode(std::string &str) {
		/*
		not going to support unicode now. just remove the offending chars
		*/
		str.erase(remove_if(str.begin(), str.end(), [](unsigned char ch) { return !(ch >= 0 && ch < 128); }),
		          str.end());
	}
};

} // namespace duckdb
